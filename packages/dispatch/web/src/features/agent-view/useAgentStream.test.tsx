import { afterEach, beforeEach, expect, jest, spyOn, test } from "bun:test";
import {
  AGENT_STREAM_TRANSCRIPT_SEQ,
  type AgentStreamConversationFrame,
  type AgentStreamFrame,
  type AgentStreamHistoryPage,
  type AgentStreamReplay,
  type AgentStreamReplayNeededFrame,
} from "@legion/contracts";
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
import { ApiError, api } from "../../api/client";
import { liveSocketFor } from "../../api/live-socket";
import type { DeliveryLiveBody, DeliveryLiveView } from "../../api/types";
import {
  // biome-ignore lint/style/noRestrictedImports: This test names the live visit, not a link.
  AGENT_LIVE_PATH,
  INBOX_PATH,
} from "../../app-route-paths";
import * as browserTimings from "../../lib/browser-timings";
import * as rum from "../../lib/rum";
import { type AgentStreamState, useAgentStream } from "./useAgentStream";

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

/** The replay Dispatch passes on after a subscription. Dispatch relays the session's frames
 *  unread, so a frame may be one the view drops. */
function replay(
  socket: FakeLiveSocket,
  session: string,
  data: Partial<Omit<AgentStreamReplay, "frames">> & { readonly frames?: readonly unknown[] } = {
    earlier: null,
  }
): void {
  act(() =>
    socket.receive({
      type: "agent",
      sub: subscription(socket, session),
      event: "replay",
      data: { frames: [], session_id: session, v: 1, ...data },
    })
  );
}

function turn(id: string, at: number, seq: number): Extract<AgentStreamFrame, { kind: "message" }> {
  return {
    kind: "message",
    message: { at, id, parts: [{ text: id, type: "text" }], role: "user", streaming: false },
    seq,
    v: 1,
  };
}

function chain(id: string, seq: number, changed = false): AgentStreamConversationFrame {
  return { id, kind: "conversation", seq, v: 1, ...(changed && { changed: true as const }) };
}

function liveFrame(socket: FakeLiveSocket, session: string, data: unknown): void {
  act(() =>
    socket.receive({ type: "agent", sub: subscription(socket, session), event: "frame", data })
  );
}

function pressEarlier(stream: AgentStreamState): Promise<void> {
  const control = stream.history.control;
  if (control?.kind !== "page" || control.disabled) throw new Error("no earlier turns to load");
  return control.load(() => {});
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

/** Lets the reads the hook issues by itself run one after another: a press reading on, a line's
 *  automatic reads. A read whose answer the row holds back stays out. */
async function settleReads(): Promise<void> {
  for (let round = 0; round < 10; round += 1) await act(async () => {});
}

// `replays` is what tells the transcript it was rebuilt, so it counts the first subscription's
// replay and the one that follows each time the socket sends the subscription again - here after
// Dispatch rotated the socket at its age, which the page answers by reopening at once.
test("rotation counts each replay and keeps turns and metadata that the new replay omits", () => {
  const { result } = renderStream(PLANNER);
  const first = sockets.latest();
  act(() => first.open());
  expect(result.current.replays).toBe(0);

  const commands = [{ name: "compact", source: "builtin" }] as const;
  replay(first, PLANNER, {
    conversation: chain("same chain", 19),
    earlier: null,
    frames: [
      turn("kept", 1, 20),
      { commands, kind: "commands", seq: 21, v: 1 },
      { contextWindow: 100, kind: "context", seq: 22, tokens: 50, v: 1 },
    ],
  });
  expect(result.current).toMatchObject({ replays: 1, status: "live" });

  act(() => first.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
  const second = sockets.latest();
  expect(second).not.toBe(first);
  act(() => second.open());
  expect(result.current.replays).toBe(1);
  replay(second, PLANNER, {
    conversation: chain("same chain", 22),
    earlier: null,
    frames: [turn("new", 2, 23), { kind: "context-cleared", seq: 24, v: 1 }],
  });
  expect(result.current).toMatchObject({ replays: 2, status: "live" });
  expect(result.current.conversation.messages.map((message) => message.id)).toEqual([
    "kept",
    "new",
  ]);
  expect(result.current.conversation.commands).toEqual(commands);
  expect(result.current.conversation.context).toBeUndefined();

  // A rolling downgrade can temporarily serve a replay without a conversation id.
  replay(second, PLANNER, { frames: [turn("legacy", 3, 25)] });
  expect(result.current.conversation.messages.map(({ id }) => id)).toEqual([
    "kept",
    "new",
    "legacy",
  ]);

  // A branch change while the viewer was away can be discovered from a delayed replay.
  // Live frames of the new branch can arrive first, even if that smaller replay omits them.
  act(() => second.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
  const third = sockets.latest();
  act(() => third.open());
  liveFrame(third, PLANNER, turn("new branch live", 4, 27));
  replay(third, PLANNER, { conversation: chain("new chain", 26), earlier: null });
  expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(["new branch live"]);
  expect(result.current.conversation.commands).toEqual(commands);
  expect(result.current.replays).toBe(4);
});

test("a queued notice from a discarded branch does not restart the replacement's replay", () => {
  const { result } = renderStream(PLANNER);
  const socket = sockets.latest();
  act(() => socket.open());
  responder(socket, PLANNER, true);
  replay(socket, PLANNER, {
    conversation: chain("old", 10),
    earlier: null,
    frames: [turn("old turn", 1, 11)],
  });
  liveFrame(socket, PLANNER, chain("new", 30, true));
  expect(socket.subscribes()).toHaveLength(2);
  replay(socket, PLANNER, {
    conversation: chain("new", 30, true),
    earlier: null,
    frames: [turn("new turn", 2, 31)],
  });
  liveFrame(socket, PLANNER, { kind: "replay-needed", seq: 29, v: 1 });
  expect(socket.subscribes()).toHaveLength(2);
  expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(["new turn"]);
});

test.each([true, false])(
  "a watch after restart recovers missed turns outside the replay tail (announces chain: %s)",
  async (announcesChain) => {
    const read = spyOn(api, "getAgentStreamHistory").mockResolvedValue({
      frames: [turn("t2", 2, 12), turn("t3", 3, 101), turn("t4", 4, 102)],
      kind: "history",
      session_id: PLANNER,
      v: 1,
    });
    try {
      const { result } = renderStream(PLANNER);
      const socket = sockets.latest();
      act(() => socket.open());
      responder(socket, PLANNER, true);
      replay(socket, PLANNER, {
        ...(announcesChain && { conversation: chain("same chain", 10) }),
        earlier: null,
        frames: [turn("t1", 1, 11), turn("t2", 2, 12)],
      });
      expect(socket.subscribes()).toHaveLength(1);

      // The relay still has its first answer: the next tick sends only a watch to the new process.
      if (announcesChain) liveFrame(socket, PLANNER, chain("same chain", 100));
      const notice: AgentStreamReplayNeededFrame = { kind: "replay-needed", seq: 103, v: 1 };
      liveFrame(socket, PLANNER, notice);
      expect(socket.subscribes()).toHaveLength(2);

      // The new reply can time out while live turns continue. The gap still starts after t2.
      responder(socket, PLANNER, false);
      liveFrame(socket, PLANNER, turn("t6", 6, 104));
      expect(result.current.history.gaps).toEqual([{ beforeMessageId: "t6", kind: "waiting" }]);
      liveFrame(socket, PLANNER, notice);
      expect(socket.subscribes()).toHaveLength(2);

      responder(socket, PLANNER, true);
      await act(async () =>
        replay(socket, PLANNER, {
          ...(announcesChain && { conversation: chain("same chain", 100) }),
          earlier: "before t5",
          frames: [turn("t5", 5, 103)],
          unwatchedThrough: notice.seq,
        })
      );
      await waitFor(() => expect(result.current.history.gaps).toEqual([]));
      expect(read.mock.calls.map((call) => call[1])).toEqual(["before t5"]);
      expect(result.current.conversation.messages.map(({ id }) => id)).toEqual([
        "t1",
        "t2",
        "t3",
        "t4",
        "t5",
        "t6",
      ]);
      expect(result.current.replays).toBe(2);
      expect(socket.subscribes()).toHaveLength(2);
    } finally {
      read.mockRestore();
    }
  }
);

test("an initial replay covers its queued notice even when a history page is still needed", () => {
  const { result } = renderStream(PLANNER);
  const socket = sockets.latest();
  act(() => socket.open());
  responder(socket, PLANNER, true);
  replay(socket, PLANNER, {
    earlier: "before newest",
    // The newest live frame does not itself give the sequence of the unwatched writes.
    frames: [turn("newest", 4, 104)],
    unwatchedThrough: 103,
  });
  const notice: AgentStreamReplayNeededFrame = { kind: "replay-needed", seq: 103, v: 1 };
  liveFrame(socket, PLANNER, notice);
  liveFrame(socket, PLANNER, notice);
  liveFrame(socket, PLANNER, { ...notice, seq: Number.MAX_SAFE_INTEGER + 1 });
  liveFrame(socket, PLANNER, { ...notice, seq: 105, v: 2 });
  expect(socket.subscribes()).toHaveLength(1);
  expect(result.current.replays).toBe(1);
  expect(result.current.history.control?.kind).toBe("page");
  expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(["newest"]);
});

test("a publisher's first watch asks a mounted view to recover turns missed across two restarts", async () => {
  const { result } = renderStream(PLANNER);
  const socket = sockets.latest();
  act(() => socket.open());
  const initialChain = chain("same chain", 10);
  const initialNotice: AgentStreamReplayNeededFrame = { kind: "replay-needed", seq: 11, v: 1 };
  responder(socket, PLANNER, true);
  replay(socket, PLANNER, {
    conversation: initialChain,
    earlier: null,
    frames: [turn("t1", 1, 12), turn("t2", 2, 13)],
    unwatchedThrough: initialNotice.seq,
  });
  // The relay forwards the explicit replay before the queued frames.
  liveFrame(socket, PLANNER, initialChain);
  liveFrame(socket, PLANNER, initialNotice);
  expect(socket.subscribes()).toHaveLength(1);
  expect(result.current.replays).toBe(1);

  // A process wrote t3 while unwatched and exited. Its replacement's first watch
  // announces state to the already open relay, which did not ask for a replay.
  const restartedChain = chain(initialChain.id, 100);
  const restartedNotice: AgentStreamReplayNeededFrame = { kind: "replay-needed", seq: 101, v: 1 };
  liveFrame(socket, PLANNER, restartedChain);
  expect(socket.subscribes()).toHaveLength(1);
  liveFrame(socket, PLANNER, restartedNotice);
  expect(socket.subscribes()).toHaveLength(2);

  const newest = turn("t4", 4, 102);
  responder(socket, PLANNER, true);
  liveFrame(socket, PLANNER, newest);
  expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(["t1", "t2", "t4"]);
  expect(result.current.history.gaps).toEqual([{ beforeMessageId: "t4", kind: "waiting" }]);

  const beforeT4 = "before t4";
  replay(socket, PLANNER, {
    conversation: restartedChain,
    earlier: beforeT4,
    frames: [newest],
    unwatchedThrough: restartedNotice.seq,
  });
  expect(socket.subscribes()).toHaveLength(2);
  expect(result.current.replays).toBe(2);
  expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(["t1", "t2", "t4"]);
  const gap = result.current.history.gaps[0];
  expect(gap).toMatchObject({ beforeMessageId: "t4", disabled: false, kind: "gap" });
  if (gap?.kind !== "gap") throw new Error("expected an inline history control");

  const read = spyOn(api, "getAgentStreamHistory").mockResolvedValue({
    frames: [
      turn("t1", 1, AGENT_STREAM_TRANSCRIPT_SEQ),
      turn("t2", 2, AGENT_STREAM_TRANSCRIPT_SEQ),
      turn("t3", 3, AGENT_STREAM_TRANSCRIPT_SEQ),
    ],
    kind: "history",
    session_id: PLANNER,
    v: 1,
  } satisfies AgentStreamHistoryPage);
  try {
    await act(() => gap.load());
    expect(read.mock.calls.map(([session, before]) => [session, before])).toEqual([
      [PLANNER, beforeT4],
    ]);
    expect(result.current.conversation.messages.map(({ id }) => id)).toEqual([
      "t1",
      "t2",
      "t3",
      "t4",
    ]);
    expect(result.current.history.gaps).toEqual([]);
  } finally {
    read.mockRestore();
  }
});

test.each([true, false])(
  "a bounded retry leaves a gap after the first replay times out (watermark: %s)",
  async (hasWatermark) => {
    const read = spyOn(api, "getAgentStreamHistory").mockResolvedValue({
      frames: [turn("t1", 1, 1), turn("t2", 2, 1), turn("t3", 3, 1), turn("t4", 4, 1)],
      kind: "history",
      session_id: PLANNER,
      v: 1,
    });
    try {
      const { result } = renderStream(PLANNER);
      const socket = sockets.latest();
      act(() => socket.open());
      // The timeout and successful retry have the same verdict, so the relay reports it only once.
      responder(socket, PLANNER, true);
      liveFrame(socket, PLANNER, turn("t3", 3, 103));
      expect(result.current.replays).toBe(0);
      replay(socket, PLANNER, {
        earlier: "before t5",
        frames: [turn("t5", 5, 205)],
        ...(hasWatermark && { unwatchedThrough: 205 }),
      });
      if (hasWatermark) liveFrame(socket, PLANNER, { kind: "replay-needed", seq: 205, v: 1 });
      expect(socket.subscribes()).toHaveLength(1);
      expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(["t3", "t5"]);
      const gap = result.current.history.gaps[0];
      expect(gap).toMatchObject({
        beforeMessageId: "t5",
        disabled: false,
        error: false,
        kind: "gap",
      });
      if (gap?.kind !== "gap") throw new Error("expected an inline history control");
      await act(() => gap.load());
      expect(read.mock.calls.map((call) => call[1])).toEqual(["before t5"]);
      expect(result.current.history.gaps).toEqual([]);
    } finally {
      read.mockRestore();
    }
  }
);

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
    replay(socket, PLANNER, {
      earlier: null,
      frames: [snapshot("replayed", 1), snapshot("replayed", 2, ""), invalid],
    });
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
    replay(socket, PLANNER, { earlier: null, frames: [snapshot("new", 3, "")] });
    frame(snapshot("new", 4));
    await paint();
    expect(mark).toHaveBeenCalledTimes(1);

    // A pending live draw must not complete against the rebuilt transcript.
    const pending = snapshot("pending", 5);
    frame(pending);
    replay(socket, PLANNER, { earlier: null, frames: [pending] });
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

test("a settled replay can probe history without treating a relay failure as an old plugin", async () => {
  const read = spyOn(api, "getAgentStreamHistory").mockRejectedValue(
    new ApiError(503, { code: "STREAM_UNAVAILABLE" })
  );
  try {
    const { result } = renderStream(PLANNER);
    const socket = sockets.latest();
    act(() => socket.open());
    expect(read).not.toHaveBeenCalled();
    await act(async () => replay(socket, PLANNER, {}));
    expect(read).toHaveBeenCalledWith(PLANNER, "probe", expect.any(AbortSignal));
    expect(result.current.history.control).toBeUndefined();
    expect(result.current.status).toBe("live");
  } finally {
    read.mockRestore();
  }
});

test("an expired history cursor falls back to the newer replay on the next press", async () => {
  const read = spyOn(api, "getAgentStreamHistory")
    .mockResolvedValueOnce({
      earlier: "page cursor from old host",
      frames: [turn("first page", 2, 1)],
      kind: "history",
      session_id: PLANNER,
      v: 1,
    })
    .mockRejectedValueOnce(new ApiError(409, { code: "AGENT_HISTORY_NO_ANSWER" }))
    .mockResolvedValueOnce({
      frames: [turn("start", 1, 1)],
      kind: "history",
      session_id: PLANNER,
      v: 1,
    });
  try {
    const { result } = renderStream(PLANNER);
    const first = sockets.latest();
    act(() => first.open());
    replay(first, PLANNER, { earlier: "old host", frames: [turn("live", 3, 2)] });
    await act(() => pressEarlier(result.current));

    act(() => first.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
    const second = sockets.latest();
    act(() => second.open());
    replay(second, PLANNER, { earlier: "new host" });
    await act(() => pressEarlier(result.current));
    expect(read.mock.calls.map((call) => call[1])).toEqual([
      "old host",
      "page cursor from old host",
    ]);
    expect(result.current.history.control).toMatchObject({ error: true, kind: "page" });

    await act(() => pressEarlier(result.current));
    expect(read.mock.calls.map((call) => call[1])).toEqual([
      "old host",
      "page cursor from old host",
      "new host",
    ]);
    expect(result.current.conversation.messages.map((message) => message.id)).toEqual([
      "start",
      "first page",
      "live",
    ]);
    expect(result.current.history.control).toBeUndefined();
  } finally {
    read.mockRestore();
  }
});

test.each(["press first", "replay first"])(
  "an empty Claude Code restart replay preserves a retryable top (%s)",
  async (order) => {
    const read = spyOn(api, "getAgentStreamHistory")
      .mockRejectedValueOnce(new ApiError(409, { code: "AGENT_HISTORY_NO_ANSWER" }))
      .mockResolvedValueOnce({
        frames: Array.from({ length: 10 }, (_, index) => turn(`t${index + 1}`, index + 1, 1)),
        kind: "history",
        session_id: PLANNER,
        v: 1,
      });
    try {
      const { result } = renderStream(PLANNER);
      const first = sockets.latest();
      act(() => first.open());
      responder(first, PLANNER, true);
      replay(first, PLANNER, {
        earlier: "old before t11",
        frames: Array.from({ length: 30 }, (_, index) =>
          turn(`t${index + 11}`, index + 11, index + 11)
        ),
      });

      let socket = first;
      if (order === "replay first") {
        act(() => first.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
        socket = sockets.latest();
        act(() => socket.open());
        responder(socket, PLANNER, true);
        replay(socket, PLANNER, { earlier: "restarted tail" });
      }
      await act(() => pressEarlier(result.current));
      expect(read.mock.calls.map((call) => call[1])).toEqual(["old before t11"]);
      expect(result.current.history.control).toMatchObject({ error: true, kind: "page" });
      expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(
        Array.from({ length: 30 }, (_, index) => `t${index + 11}`)
      );

      if (order === "press first") {
        responder(socket, PLANNER, true);
        expect(result.current.history.control).toMatchObject({ disabled: true, kind: "page" });
        replay(socket, PLANNER, { earlier: "restarted tail" });
      }
      await act(() => pressEarlier(result.current));
      expect(read.mock.calls.map((call) => call[1])).toEqual(["old before t11", "restarted tail"]);
      expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(
        Array.from({ length: 40 }, (_, index) => `t${index + 1}`)
      );
      expect(result.current.history).toEqual({ control: undefined, gaps: [], pages: 1 });

      liveFrame(socket, PLANNER, turn("t41", 41, 41));
      expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(
        Array.from({ length: 41 }, (_, index) => `t${index + 1}`)
      );
      expect(result.current.history).toEqual({ control: undefined, gaps: [], pages: 1 });
    } finally {
      read.mockRestore();
    }
  }
);

test("a turn received before the missing first replay stays on the older side of a gap", async () => {
  const read = spyOn(api, "getAgentStreamHistory")
    .mockResolvedValueOnce({
      earlier: "before t3",
      frames: [turn("t3", 3, 1), turn("t4", 4, 1)],
      kind: "history",
      session_id: PLANNER,
      v: 1,
    })
    .mockResolvedValueOnce({
      frames: [turn("t1", 1, 1), turn("t2", 2, 1)],
      kind: "history",
      session_id: PLANNER,
      v: 1,
    });
  try {
    const { result } = renderStream(PLANNER);
    const first = sockets.latest();
    act(() => first.open());
    responder(first, PLANNER, true);
    liveFrame(first, PLANNER, turn("t3", 3, 3));
    expect(result.current.replays).toBe(0);

    act(() => first.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
    const second = sockets.latest();
    act(() => second.open());
    responder(second, PLANNER, true);
    replay(second, PLANNER, {
      earlier: "before t5",
      frames: [turn("t5", 5, 5), turn("t6", 6, 6)],
    });
    expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(["t3", "t5", "t6"]);
    expect(result.current.history.control).toMatchObject({ disabled: false, kind: "page" });
    expect(result.current.history.gaps).toMatchObject([{ beforeMessageId: "t5", kind: "gap" }]);

    await act(() => {
      const gap = result.current.history.gaps[0];
      if (gap?.kind !== "gap") throw new Error("expected an inline history control");
      return gap.load();
    });
    expect(result.current.conversation.messages.map(({ id }) => id)).toEqual([
      "t3",
      "t4",
      "t5",
      "t6",
    ]);
    expect(result.current.history.gaps).toEqual([]);

    await act(() => pressEarlier(result.current));
    expect(read.mock.calls.map((call) => call[1])).toEqual(["before t5", "before t3"]);
    expect(result.current.conversation.messages.map(({ id }) => id)).toEqual([
      "t1",
      "t2",
      "t3",
      "t4",
      "t5",
      "t6",
    ]);
    expect(result.current.history).toEqual({ control: undefined, gaps: [], pages: 2 });
  } finally {
    read.mockRestore();
  }
});

// R1 makes no exception for a view that does not know yet whether its first turn is the session's
// first: while the session holds an older turn, the top says so and has a control that reaches it
// (dispatch://LINUX-2507/comment/0fc4a260-afb3-4075-9d09-1ea73dfde2e3). Here the first replay
// never arrived, t3 came live, and the reconnect replay starts at t5: t1 and t2 are older than t3.
test("a view whose first replay never arrived shows the top line while older turns exist", async () => {
  const pages = new Map<string, { earlier?: string; frames: AgentStreamFrame[] }>([
    ["before t5", { earlier: "before t3", frames: [turn("t3", 3, 1), turn("t4", 4, 1)] }],
    ["before t3", { frames: [turn("t1", 1, 1), turn("t2", 2, 1)] }],
  ]);
  const read = spyOn(api, "getAgentStreamHistory").mockImplementation(async (_session, before) => {
    const page = pages.get(before);
    if (page === undefined) throw new ApiError(409, { code: "AGENT_HISTORY_NO_ANSWER" });
    return {
      ...(page.earlier === undefined ? {} : { earlier: page.earlier }),
      frames: page.frames,
      kind: "history",
      session_id: PLANNER,
      v: 1,
    };
  });
  try {
    const { result } = renderStream(PLANNER);
    const first = sockets.latest();
    act(() => first.open());
    responder(first, PLANNER, true);
    liveFrame(first, PLANNER, turn("t3", 3, 3));
    expect(result.current.replays).toBe(0);

    act(() => first.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
    const second = sockets.latest();
    act(() => second.open());
    responder(second, PLANNER, true);
    replay(second, PLANNER, {
      earlier: "before t5",
      frames: [turn("t5", 5, 5), turn("t6", 6, 6)],
    });
    expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(["t3", "t5", "t6"]);
    expect(result.current.history.control).toMatchObject({ disabled: false, kind: "page" });

    for (let press = 0; press < 5 && result.current.history.control?.kind === "page"; press += 1) {
      const shown = result.current.conversation.messages.length;
      await act(() => pressEarlier(result.current));
      const control = result.current.history.control;
      // A press adds at least one turn or shows an error.
      expect(
        result.current.conversation.messages.length > shown ||
          (control?.kind === "page" && control.error)
      ).toBe(true);
    }
    expect(result.current.conversation.messages.map(({ id }) => id)).toEqual([
      "t1",
      "t2",
      "t3",
      "t4",
      "t5",
      "t6",
    ]);
    expect(result.current.history).toMatchObject({ control: undefined, gaps: [] });
  } finally {
    read.mockRestore();
  }
});

// A press reads on past a page the session answered with an older cursor and no turn, such as a
// page of tool results, and keeps the reader's place until a page adds a turn. Only a read that
// fails shows the error (dispatch://LINUX-2507/comment/4df06745-b65a-4f87-bd33-e1382fa378a8).
test("a top press reads on past a page with no turn and shows an error only for a failed read", async () => {
  type Page = Awaited<ReturnType<typeof api.getAgentStreamHistory>>;
  const page = (earlier: string, frames: AgentStreamFrame[]): Page => ({
    earlier,
    frames,
    kind: "history",
    session_id: PLANNER,
    v: 1,
  });
  const listed: AgentStreamFrame = {
    kind: "tool-result",
    result: { at: 2, isError: false, output: "listed", toolCallId: "list", toolName: "bash" },
    seq: AGENT_STREAM_TRANSCRIPT_SEQ,
    v: 1,
  };
  const older = turn("t2", 2, AGENT_STREAM_TRANSCRIPT_SEQ);
  const continuation = Promise.withResolvers<Page>();
  const read = spyOn(api, "getAgentStreamHistory")
    .mockResolvedValueOnce(page("before list", [listed]))
    .mockReturnValueOnce(continuation.promise)
    .mockResolvedValueOnce(page("before t1", [older]))
    .mockRejectedValueOnce(new ApiError(503, { code: "STREAM_UNAVAILABLE" }));
  try {
    const { result } = renderStream(PLANNER);
    const socket = sockets.latest();
    act(() => socket.open());
    replay(socket, PLANNER, { earlier: "before t3", frames: [turn("t3", 3, 3), turn("t4", 4, 4)] });
    const ids = () => result.current.conversation.messages.map(({ id }) => id);
    const shownAtKeepPlace: number[] = [];
    const control = result.current.history.control;
    if (control?.kind !== "page" || control.disabled) throw new Error("no earlier turns to load");
    await act(() => control.load(() => shownAtKeepPlace.push(ids().length)));
    await act(async () => {});
    expect(read.mock.calls.map((call) => call[1])).toEqual(["before t3", "before list"]);
    expect(result.current.history.control).toMatchObject({
      disabled: true,
      error: false,
      kind: "page",
    });

    await act(async () => continuation.resolve(page("before t2", [older])));
    // The press kept the reader's place before each page it applied, t2's page among them.
    expect(shownAtKeepPlace).toEqual([2, 2]);
    expect(ids()).toEqual(["t2", "t3", "t4"]);
    expect(result.current.history.control).toMatchObject({
      disabled: false,
      error: false,
      kind: "page",
    });
    await act(async () => {});
    expect(read).toHaveBeenCalledTimes(2);

    // A duplicate page reads on too; the continuation read that fails shows the top's error.
    await act(() => pressEarlier(result.current));
    await act(async () => {});
    expect(read.mock.calls.map((call) => call[1])).toEqual([
      "before t3",
      "before list",
      "before t2",
      "before t1",
    ]);
    expect(result.current.history.control).toMatchObject({
      disabled: false,
      error: true,
      kind: "page",
    });
    expect(ids()).toEqual(["t2", "t3", "t4"]);
  } finally {
    read.mockRestore();
  }
});

// While the page is away, the session can write more than one replay holds, so the replay of the
// reconnect starts after the newest turn the view kept. The turns between are still on the host:
// the view keeps its turns and must still reach those, not draw the two runs as one conversation.
test("a replay that starts after every turn the view kept leaves the turns between reachable", async () => {
  const read = spyOn(api, "getAgentStreamHistory").mockResolvedValue({
    frames: [turn("t1", 1, 1), turn("t2", 2, 1), turn("t3", 3, 1)],
    kind: "history",
    session_id: PLANNER,
    v: 1,
  } satisfies AgentStreamHistoryPage);
  try {
    const { result } = renderStream(PLANNER);
    const first = sockets.latest();
    act(() => first.open());
    replay(first, PLANNER, { earlier: null, frames: [turn("t1", 1, 2)] });
    expect(result.current.history.control).toBeUndefined();

    act(() => first.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
    const second = sockets.latest();
    act(() => second.open());
    replay(second, PLANNER, { earlier: "before t4", frames: [turn("t4", 4, 5)] });
    expect(result.current.conversation.messages.map((message) => message.id)).toEqual(["t1", "t4"]);
    expect(result.current.history.gaps[0]).toMatchObject({ kind: "gap" });

    await act(() => {
      const gap = result.current.history.gaps[0];
      if (gap?.kind !== "gap") throw new Error("no gap to load");
      return gap.load();
    });
    expect(read).toHaveBeenCalledWith(PLANNER, "before t4", expect.any(AbortSignal));
    expect(result.current.conversation.messages.map((message) => message.id)).toEqual([
      "t1",
      "t2",
      "t3",
      "t4",
    ]);
  } finally {
    read.mockRestore();
  }
});

test("a cursorless replay after an outage keeps both sets of turns with a notice between them", async () => {
  const read = spyOn(api, "getAgentStreamHistory").mockRejectedValue(
    new ApiError(409, { code: "AGENT_HISTORY_NO_ANSWER" })
  );
  try {
    const { result } = renderStream(PLANNER);
    const first = sockets.latest();
    act(() => first.open());
    await act(async () => replay(first, PLANNER, { frames: [turn("kept", 1, 1)] }));
    expect(result.current.history).toEqual({
      control: { kind: "unavailable" },
      gaps: [],
      pages: 0,
    });

    act(() => first.restart());
    await waitFor(() => expect(sockets.latest()).not.toBe(first));
    const second = sockets.latest();
    act(() => second.open());
    responder(second, PLANNER, true);
    liveFrame(second, PLANNER, turn("live before replay", 5, 6));
    await act(async () => replay(second, PLANNER, { frames: [turn("new start", 4, 5)] }));
    expect(result.current.conversation.messages.map(({ id }) => id)).toEqual([
      "kept",
      "new start",
      "live before replay",
    ]);
    expect(result.current.history).toEqual({
      control: { kind: "unavailable" },
      gaps: [{ beforeMessageId: "new start", kind: "unavailable" }],
      pages: 0,
    });
    expect(read.mock.calls.map((call) => call[1])).toEqual(["probe", "probe"]);
  } finally {
    read.mockRestore();
  }
});

test("a metadata-only reconnect marks the first new live turn and a replacement chain clears the gap", () => {
  const { result } = renderStream(PLANNER);
  const first = sockets.latest();
  act(() => first.open());
  replay(first, PLANNER, {
    conversation: chain("old", 1),
    earlier: null,
    frames: [turn("oldest kept", 1, 2), turn("newest kept", 2, 3)],
  });

  act(() => first.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
  const second = sockets.latest();
  act(() => second.open());
  responder(second, PLANNER, true);
  const context = { contextWindow: 100, kind: "context", seq: 4, tokens: 50, v: 1 } as const;
  replay(second, PLANNER, { frames: [context] });
  expect(result.current.conversation.context).toEqual(context);
  expect(result.current.conversation.messages.map(({ id }) => id)).toEqual([
    "oldest kept",
    "newest kept",
  ]);
  expect(result.current.history.gaps).toEqual([]);

  liveFrame(second, PLANNER, turn("first new live", 5, 5));
  expect(result.current.conversation.messages.map(({ id }) => id)).toEqual([
    "oldest kept",
    "newest kept",
    "first new live",
  ]);
  expect(result.current.history.gaps).toEqual([
    { beforeMessageId: "first new live", kind: "unavailable" },
  ]);

  const replacement = chain("new", 6, true);
  liveFrame(second, PLANNER, replacement);
  replay(second, PLANNER, { conversation: replacement, earlier: null });
  liveFrame(second, PLANNER, turn("new chain live", 7, 7));
  expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(["new chain live"]);
  expect(result.current.history.gaps).toEqual([]);
});

test("a failed native restore leaves a pageable gap before the first new live turn", async () => {
  const lastPage = Promise.withResolvers<Awaited<ReturnType<typeof api.getAgentStreamHistory>>>();
  const read = spyOn(api, "getAgentStreamHistory")
    .mockRejectedValueOnce(new ApiError(409, { code: "AGENT_HISTORY_NO_ANSWER" }))
    .mockResolvedValueOnce({
      earlier: "before t6",
      frames: [turn("t6", 6, 1)],
      kind: "history",
      session_id: PLANNER,
      v: 1,
    })
    .mockReturnValueOnce(lastPage.promise);
  try {
    const { result } = renderStream(PLANNER);
    const first = sockets.latest();
    act(() => first.open());
    replay(first, PLANNER, { earlier: null, frames: [turn("t1", 1, 1), turn("t2", 2, 2)] });

    act(() => first.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
    const second = sockets.latest();
    act(() => second.open());
    responder(second, PLANNER, true);
    const failedRestore = {
      earlier: "tail",
      frames: [{ commands: [], kind: "commands", seq: 3, v: 1 }],
    } satisfies Partial<AgentStreamReplay>;
    replay(second, PLANNER, failedRestore);
    replay(second, PLANNER, failedRestore);
    expect(result.current.history).toEqual({ control: undefined, gaps: [], pages: 0 });
    expect(read).not.toHaveBeenCalled();

    const live = turn("t5", 5, 5);
    const snapshot = { ...live, message: { ...live.message, streaming: true } };
    liveFrame(second, PLANNER, snapshot);
    expect(result.current.history.gaps).toMatchObject([
      { beforeMessageId: "t5", error: false, kind: "gap" },
    ]);
    await act(async () => {});
    expect(result.current.history.gaps).toMatchObject([
      { beforeMessageId: "t5", error: true, kind: "gap" },
    ]);
    expect(result.current.history.control).toBeUndefined();
    expect(read.mock.calls.map((call) => call[1])).toEqual(["tail"]);
    expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(["t1", "t2", "t5"]);

    responder(second, PLANNER, true);
    replay(second, PLANNER, { earlier: "restored tail", frames: [snapshot] });
    expect(result.current.history.gaps).toMatchObject([
      { beforeMessageId: "t5", error: false, kind: "gap" },
    ]);
    await act(async () => {});
    // The tail page adds t6 but does not prove adjacency to t5. The next page does.
    expect(result.current.history.gaps).toMatchObject([
      { beforeMessageId: "t5", error: false, kind: "gap" },
      { beforeMessageId: "t6", error: false, kind: "gap" },
    ]);
    await act(async () => {
      lastPage.resolve({
        frames: [turn("t2", 2, 1), turn("t3", 3, 1), turn("t4", 4, 1), turn("t5", 5, 1)],
        kind: "history",
        session_id: PLANNER,
        v: 1,
      });
    });
    expect(read.mock.calls.map((call) => call[1])).toEqual(["tail", "restored tail", "before t6"]);
    expect(result.current.history).toEqual({ control: undefined, gaps: [], pages: 2 });
    expect(result.current.conversation.messages.map(({ id }) => id)).toEqual([
      "t1",
      "t2",
      "t3",
      "t4",
      "t5",
      "t6",
    ]);
    // The held turn keeps the live snapshot and the sequence it was first seen at: neither the
    // replayed snapshot nor the page's transcript copy moves it (`firstSequence`).
    expect(result.current.conversation.messages.find(({ id }) => id === "t5")).toEqual({
      ...snapshot.message,
      firstSequence: snapshot.seq,
    });
  } finally {
    read.mockRestore();
  }
});

test("a history reply in flight is discarded when the view changes session", async () => {
  const page = {
    frames: [turn("planner history", 1, 1)],
    kind: "history",
    session_id: PLANNER,
    v: 1,
  } satisfies AgentStreamHistoryPage;
  const answer = Promise.withResolvers<typeof page>();
  const read = spyOn(api, "getAgentStreamHistory").mockReturnValue(answer.promise);
  try {
    const { result, rerender } = renderStream(PLANNER);
    const socket = sockets.latest();
    act(() => socket.open());
    replay(socket, PLANNER, { earlier: "private cursor" });
    let loading: Promise<void> | undefined;
    act(() => {
      loading = pressEarlier(result.current);
    });

    rerender({ id: REVIEWER });
    replay(socket, REVIEWER, { earlier: null, frames: [turn("reviewer", 2, 1)] });
    expect(read.mock.calls[0]?.[2].aborted).toBe(true);
    await act(async () => {
      answer.resolve(page);
      await loading;
    });
    expect(result.current.conversation.messages.map((message) => message.id)).toEqual(["reviewer"]);
    expect(result.current.history.pages).toBe(0);
  } finally {
    read.mockRestore();
  }
});

test("a same-session notice clears turns and results, cancels a pending page, and uses the new cursor", async () => {
  const fresh = {
    frames: [turn("new history", 1, 1)],
    kind: "history",
    session_id: PLANNER,
    v: 1,
  } satisfies AgentStreamHistoryPage;
  const pending = Promise.withResolvers<typeof fresh>();
  const read = spyOn(api, "getAgentStreamHistory")
    .mockReturnValueOnce(pending.promise)
    .mockResolvedValueOnce(fresh);
  try {
    const { result } = renderStream(PLANNER);
    const socket = sockets.latest();
    act(() => socket.open());
    replay(socket, PLANNER, {
      conversation: chain("old", 10),
      earlier: "old cursor",
      frames: [
        turn("abandoned", 3, 11),
        {
          kind: "tool-result",
          result: {
            at: 4,
            isError: false,
            output: "old output",
            toolCallId: "tool",
            toolName: "read",
          },
          seq: 12,
          v: 1,
        },
      ],
    });
    const oldSubscription = subscription(socket, PLANNER);
    let loading: Promise<void> | undefined;
    act(() => {
      loading = pressEarlier(result.current);
    });

    const notice = chain("new", 20, true);
    liveFrame(socket, PLANNER, notice);
    expect(subscription(socket, PLANNER)).not.toBe(oldSubscription);
    expect(sockets.latest()).toBe(socket);
    expect(read.mock.calls[0]?.[2].aborted).toBe(true);
    expect(result.current.conversation.messages).toEqual([]);
    expect(result.current.conversation.results).toEqual({});
    expect(result.current.history).toEqual({ control: undefined, gaps: [], pages: 0 });

    replay(socket, PLANNER, {
      conversation: notice,
      earlier: "fresh cursor",
      frames: [turn("new tail", 2, 21)],
    });
    // A frame and announcement queued before the replay cannot bring the old chain back.
    liveFrame(socket, PLANNER, turn("queued old live turn", 4, 19));
    liveFrame(socket, PLANNER, chain("old", 10, true));
    await act(async () => {
      pending.resolve({ ...fresh, frames: [turn("abandoned history", 1, 1)] });
      await loading;
    });
    expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(["new tail"]);
    await act(() => pressEarlier(result.current));
    expect(read.mock.calls.map((call) => call[1])).toEqual(["old cursor", "fresh cursor"]);
    expect(result.current.conversation.messages.map(({ id }) => id)).toEqual([
      "new history",
      "new tail",
    ]);
    expect(result.current.history).toEqual({ control: undefined, gaps: [], pages: 1 });
  } finally {
    read.mockRestore();
  }
});

test.each([true, false])("a duplicate page needs coverage to clear a gap (%s)", async (covered) => {
  const frames = Array.from({ length: 5 }, (_, i) => turn(`t${i + 1}`, i + 1, i + 1));
  const read = spyOn(api, "getAgentStreamHistory").mockResolvedValue({
    frames: covered ? frames : frames.slice(-1),
    kind: "history",
    session_id: PLANNER,
    v: 1,
  });
  try {
    const { result } = renderStream(PLANNER);
    const first = sockets.latest();
    act(() => first.open());
    replay(first, PLANNER, { earlier: null, frames: frames.slice(0, 4) });

    act(() => first.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
    const second = sockets.latest();
    act(() => second.open());
    responder(second, PLANNER, true);
    replay(second, PLANNER, { earlier: "tail" });
    liveFrame(second, PLANNER, turn("t5", 5, 5));
    expect(result.current.history.gaps).toMatchObject([
      { beforeMessageId: "t5", error: false, kind: "gap" },
    ]);
    await act(async () => {});
    expect(read.mock.calls.map((call) => call[1])).toEqual(["tail"]);
    expect(result.current.conversation.messages.map(({ id }) => id)).toEqual([
      "t1",
      "t2",
      "t3",
      "t4",
      "t5",
    ]);
    if (covered) {
      expect(result.current.history.gaps).toEqual([]);
    } else {
      expect(result.current.history.gaps).toMatchObject([
        { beforeMessageId: "t5", disabled: false, error: true, kind: "gap" },
      ]);
    }
  } finally {
    read.mockRestore();
  }
});

// t2 and its result r1 arrive live, a restarted session replays only its tail cursor, a press
// reads it, and t3 arrives live before the answer [r1]. The press reads on (round 11, rule 2) at
// the line before t3 to the session's first record, but no page proves which record precedes t3,
// so the line keeps its error. A retry reads the same page again and can prove no more there, so
// it asks for a fresh replay, whose cursor's page proves that r1 precedes t3. That replay starts a
// new connection, which drops the proof that t2 precedes r1 (rule 1), so the next automatic read
// proves it again and closes the line.
test("a retry of a gap whose read reached the first record asks for a replay that closes it", async () => {
  type Page = Awaited<ReturnType<typeof api.getAgentStreamHistory>>;
  const page = (earlier: string | undefined, frames: AgentStreamFrame[]): Page => ({
    ...(earlier !== undefined && { earlier }),
    frames,
    kind: "history",
    session_id: PLANNER,
    v: 1,
  });
  const result1 = (seq: number): AgentStreamFrame => ({
    kind: "tool-result",
    result: { at: 3, isError: false, output: "r1 output", toolCallId: "r1", toolName: "read" },
    seq,
    v: 1,
  });
  const stored = result1(AGENT_STREAM_TRANSCRIPT_SEQ);
  const pages: Partial<Record<string, Page>> = {
    "before r1": page(undefined, [
      turn("t1", 1, AGENT_STREAM_TRANSCRIPT_SEQ),
      turn("t2", 2, AGENT_STREAM_TRANSCRIPT_SEQ),
    ]),
    "before t3": page("before r1", [stored]),
  };
  // The tail as the restarted session held it before it wrote t3, answered once t3 has arrived.
  const tail = Promise.withResolvers<Page>();
  const read = spyOn(api, "getAgentStreamHistory").mockImplementation(async (_session, before) => {
    if (before === "tail") return tail.promise;
    const answer = pages[before];
    if (answer === undefined) throw new Error(`no page before ${before}`);
    return answer;
  });
  try {
    const { result } = renderStream(PLANNER);
    const socket = sockets.latest();
    act(() => socket.open());
    responder(socket, PLANNER, true);
    liveFrame(socket, PLANNER, turn("t2", 2, 2));
    liveFrame(socket, PLANNER, result1(3));
    replay(socket, PLANNER, { earlier: "tail" });
    let press: Promise<void> | undefined;
    act(() => {
      press = pressEarlier(result.current);
    });
    liveFrame(socket, PLANNER, turn("t3", 4, 4));
    await act(async () => {
      tail.resolve(page("before r1", [stored]));
      await press;
    });
    await settleReads();
    const ids = () => result.current.conversation.messages.map(({ id }) => id);
    expect(read.mock.calls.map((call) => call[1])).toEqual(["tail", "before r1"]);
    expect(ids()).toEqual(["t1", "t2", "t3"]);
    expect(result.current.history).toMatchObject({
      control: undefined,
      gaps: [{ beforeMessageId: "t3", error: true, kind: "gap" }],
    });

    const sub = subscription(socket, PLANNER);
    await act(() => {
      const gap = result.current.history.gaps[0];
      if (gap?.kind !== "gap") throw new Error("expected an inline history control");
      return gap.load();
    });
    await act(async () => {});
    expect(read.mock.calls.map((call) => call[1])).toEqual(["tail", "before r1", "before r1"]);
    expect(result.current.history.gaps).toMatchObject([
      { beforeMessageId: "t3", error: true, kind: "gap" },
    ]);
    expect(subscription(socket, PLANNER)).not.toBe(sub);

    responder(socket, PLANNER, true);
    replay(socket, PLANNER, { earlier: "before t3", frames: [turn("t3", 4, 4)] });
    await settleReads();
    // Rule 1 of round 11 changes this assertion: the proof that t2 precedes r1 came from a page of
    // the subscription the retry ended, so a page of the new one, before r1, proves it again.
    expect(read.mock.calls.map((call) => call[1])).toEqual([
      "tail",
      "before r1",
      "before r1",
      "before t3",
      "before r1",
    ]);
    expect(ids()).toEqual(["t1", "t2", "t3"]);
    expect(result.current.history).toEqual({ control: undefined, gaps: [], pages: 5 });
  } finally {
    read.mockRestore();
  }
});

test("an expired top press resubscribes despite an inline gap and the replay restarts both walks", async () => {
  const frames = Array.from({ length: 10 }, (_, i) => turn(`t${i + 1}`, i + 1, i + 1));
  const read = spyOn(api, "getAgentStreamHistory")
    .mockRejectedValueOnce(new ApiError(503, { code: "STREAM_UNAVAILABLE" }))
    .mockRejectedValueOnce(new ApiError(409, { code: "AGENT_HISTORY_NO_ANSWER" }))
    .mockResolvedValueOnce({
      earlier: "new before t5",
      frames: frames.slice(4, 8),
      kind: "history",
      session_id: PLANNER,
      v: 1,
    })
    .mockResolvedValueOnce({
      frames: frames.slice(0, 4),
      kind: "history",
      session_id: PLANNER,
      v: 1,
    });
  try {
    const { result } = renderStream(PLANNER);
    const first = sockets.latest();
    act(() => first.open());
    replay(first, PLANNER, { earlier: "old before t5", frames: frames.slice(4, 6) });

    act(() => first.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
    const second = sockets.latest();
    act(() => second.open());
    const sub = subscription(second, PLANNER);
    responder(second, PLANNER, true);
    await act(async () =>
      replay(second, PLANNER, { earlier: "old before t9", frames: frames.slice(8) })
    );
    expect(result.current.history.gaps).toMatchObject([
      { beforeMessageId: "t9", error: true, kind: "gap" },
    ]);

    await act(() => pressEarlier(result.current));
    expect(read.mock.calls.map((call) => call[1])).toEqual(["old before t9", "old before t5"]);
    expect(subscription(second, PLANNER)).not.toBe(sub);
    responder(second, PLANNER, true);
    await act(async () =>
      replay(second, PLANNER, { earlier: "new before t9", frames: frames.slice(8) })
    );
    expect(result.current.history.gaps).toEqual([]);
    expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(
      frames.slice(4).map(({ message }) => message.id)
    );

    await act(() => pressEarlier(result.current));
    expect(read.mock.calls.map((call) => call[1])).toEqual([
      "old before t9",
      "old before t5",
      "new before t9",
      "new before t5",
    ]);
    expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(
      frames.map(({ message }) => message.id)
    );
    expect(result.current.history).toEqual({ control: undefined, gaps: [], pages: 2 });
  } finally {
    read.mockRestore();
  }
});

type HistoryAnswer = Awaited<ReturnType<typeof api.getAgentStreamHistory>>;

function historyPage(earlier: string | undefined, frames: AgentStreamFrame[]): HistoryAnswer {
  return {
    ...(earlier !== undefined && { earlier }),
    frames,
    kind: "history",
    session_id: PLANNER,
    v: 1,
  };
}

/** a20's tool results r<first> to r<last>, stamped after a20 as the host stamps them. */
function toolResults(first: number, last: number): AgentStreamFrame[] {
  return Array.from({ length: last - first + 1 }, (_, offset): AgentStreamFrame => {
    const at = 20_010 + first + offset;
    const id = `r${first + offset}`;
    return {
      kind: "tool-result",
      result: { at, isError: false, output: id, toolCallId: id, toolName: "bash" },
      seq: at,
      v: 1,
    };
  });
}

// Case 1a of review thread PRRT_kwDORFy7ds7AKJ8o through the hook. The host's order once U is
// published: u10, a20, U at 20005, r1–r60, a100. A relay `ended` is an end of the view's
// connection to the session (round 11, rule 1): it stops the read in flight, and the view drops
// what the replay before it proved, so the line before a100 stays until a page delivers U.
test("a relay ended frame stops the read and drops what the connection proved", async () => {
  const u10 = turn("u10", 10_000, 10_000);
  const a20 = turn("a20", 20_000, 20_000);
  const steered = turn("U", 20_005, 20_071);
  const a100 = turn("a100", 100_000, 100_000);
  const stopped = Promise.withResolvers<HistoryAnswer>();
  const delivered = Promise.withResolvers<HistoryAnswer>();
  const read = spyOn(api, "getAgentStreamHistory")
    .mockReturnValueOnce(stopped.promise)
    .mockResolvedValueOnce(historyPage("before:r22", toolResults(22, 39)))
    .mockReturnValueOnce(delivered.promise);
  try {
    const { result } = renderStream(PLANNER);
    const socket = sockets.latest();
    act(() => socket.open());
    const ended = () =>
      act(() =>
        socket.receive({ type: "ended", sub: subscription(socket, PLANNER), reason: "behind" })
      );
    // Meanwhile r40–r60, U and a100 are published.
    const resubscribed = () => {
      responder(socket, PLANNER, true);
      replay(socket, PLANNER, { earlier: "before:r40", frames: [...toolResults(40, 60), a100] });
    };
    const ids = () => result.current.conversation.messages.map(({ id }) => id);
    responder(socket, PLANNER, true);
    // The view opens during the tool batch, before U is published.
    replay(socket, PLANNER, { earlier: null, frames: [u10, a20, ...toolResults(1, 39)] });
    expect(result.current.history).toEqual({ control: undefined, gaps: [], pages: 0 });

    ended();
    resubscribed();
    const line = { beforeMessageId: "a100", error: false, kind: "gap" };
    expect(result.current.history.gaps).toMatchObject([line]);
    await settleReads();
    expect(read.mock.calls.map((call) => call[1])).toEqual(["before:r40"]);

    // The relay ends the view again while that read is out: the read stops, and its answer is
    // dropped.
    ended();
    expect(read.mock.calls[0]?.[2]?.aborted).toBe(true);
    await act(async () => stopped.resolve(historyPage("before:r22", toolResults(22, 39))));
    expect(result.current.history.pages).toBe(0);

    // r22–r39 lie side by side, but nothing the new connection read joins them to a20: the line
    // stays, with the page's cursor and no error, and the next automatic read goes out.
    resubscribed();
    await settleReads();
    expect(read.mock.calls.map((call) => call[1])).toEqual([
      "before:r40",
      "before:r40",
      "before:r22",
    ]);
    expect(result.current.history).toMatchObject({ gaps: [{ ...line, disabled: true }], pages: 1 });
    expect(ids()).toEqual(["u10", "a20", "a100"]);

    await act(async () =>
      delivered.resolve(historyPage("before:a20", [a20, steered, ...toolResults(1, 21)]))
    );
    expect(ids()).toEqual(["u10", "a20", "U", "a100"]);
    expect(result.current.history).toEqual({ control: undefined, gaps: [], pages: 2 });
  } finally {
    read.mockRestore();
  }
});

// Review thread PRRT_kwDORFy7ds7AKJ9w (round 11, rule 2): every press of the top control reads on,
// whatever cursor it reads. a20 arrives live before the first replay, and the replay holds only
// tool results, so the top control reads the pending line's cursor before:r40.
test("a press of a pending top control reads on through pages of tool results to a turn, with no error", async () => {
  const u10 = turn("u10", 10_000, AGENT_STREAM_TRANSCRIPT_SEQ);
  const a20 = turn("a20", 20_000, 20_000);
  const continuation = Promise.withResolvers<HistoryAnswer>();
  const read = spyOn(api, "getAgentStreamHistory")
    .mockResolvedValueOnce(historyPage("before:r22", toolResults(22, 39)))
    .mockReturnValueOnce(continuation.promise)
    .mockResolvedValueOnce(historyPage("before:u10", [u10, a20]));
  try {
    const { result } = renderStream(PLANNER);
    const socket = sockets.latest();
    act(() => socket.open());
    responder(socket, PLANNER, true);
    liveFrame(socket, PLANNER, a20);
    replay(socket, PLANNER, { earlier: "before:r40", frames: toolResults(40, 60) });
    expect(result.current.history).toMatchObject({
      control: { disabled: false, error: false, kind: "page" },
      gaps: [],
    });

    await act(() => pressEarlier(result.current));
    await settleReads();
    // The page gave an older cursor and no turn, so the press reads it by itself.
    expect(read.mock.calls.map((call) => call[1])).toEqual(["before:r40", "before:r22"]);
    expect(result.current.history.control).toMatchObject({
      disabled: true,
      error: false,
      kind: "page",
    });

    await act(async () => continuation.resolve(historyPage("before:r1", toolResults(1, 21))));
    await settleReads();
    // u10 is a turn: the press stops there, and the top offers the next page with no error.
    expect(read.mock.calls.map((call) => call[1])).toEqual([
      "before:r40",
      "before:r22",
      "before:r1",
    ]);
    expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(["u10", "a20"]);
    expect(result.current.history).toMatchObject({
      control: { disabled: false, error: false, kind: "page" },
      gaps: [],
      pages: 3,
    });
  } finally {
    read.mockRestore();
  }
});

/** A plugin whose pages of tool results go round two cursors, A and B, from `first`. */
function spyOnCursorsGoingRound(first: string) {
  const pages: Partial<Record<string, HistoryAnswer>> = {
    [first]: historyPage("A", toolResults(1, 1)),
    A: historyPage("B", toolResults(2, 2)),
    B: historyPage("A", toolResults(3, 3)),
  };
  return spyOn(api, "getAgentStreamHistory").mockImplementation(async (_session, before) => {
    const answer = pages[before];
    if (answer === undefined) throw new Error(`no page before ${before}`);
    return answer;
  });
}

// Round 11, rule 3: within one press, and within one line's automatic reads, the reads stop when
// the session gives back a cursor that run has read, and that place shows its error.
test("a press whose pages go round two cursors stops at the repeat with an error", async () => {
  const read = spyOnCursorsGoingRound("before t3");
  try {
    const { result } = renderStream(PLANNER);
    const socket = sockets.latest();
    act(() => socket.open());
    replay(socket, PLANNER, { earlier: "before t3", frames: [turn("t3", 30_000, 30_000)] });
    await act(() => pressEarlier(result.current));
    await settleReads();
    expect(read.mock.calls.map((call) => call[1])).toEqual(["before t3", "A", "B"]);
    expect(result.current.history.control).toMatchObject({
      disabled: false,
      error: true,
      kind: "page",
    });
  } finally {
    read.mockRestore();
  }
});

test("a line's automatic reads stop at a repeated cursor, and a retry press asks for one fresh replay", async () => {
  const read = spyOnCursorsGoingRound("before t9");
  try {
    const { result } = renderStream(PLANNER);
    const first = sockets.latest();
    act(() => first.open());
    replay(first, PLANNER, { earlier: null, frames: [turn("t1", 10_000, 10_000)] });
    act(() => first.drop(LIVE_SOCKET_MAX_AGE_CLOSE));
    const second = sockets.latest();
    act(() => second.open());
    responder(second, PLANNER, true);
    replay(second, PLANNER, { earlier: "before t9", frames: [turn("t9", 90_000, 90_000)] });
    await settleReads();
    expect(read.mock.calls.map((call) => call[1])).toEqual(["before t9", "A", "B"]);
    expect(result.current.history.gaps).toMatchObject([
      { beforeMessageId: "t9", disabled: false, error: true, kind: "gap" },
    ]);

    // The press starts a new run: B gives A, new to it, and the automatic read of A gives B, which
    // the run has read. The retry can prove no more, so it asks for a fresh replay instead.
    const sub = subscription(second, PLANNER);
    await act(() => {
      const gap = result.current.history.gaps[0];
      if (gap?.kind !== "gap") throw new Error("expected an inline history control");
      return gap.load();
    });
    await settleReads();
    expect(read.mock.calls.map((call) => call[1])).toEqual(["before t9", "A", "B", "B", "A"]);
    expect(result.current.history.gaps).toMatchObject([
      { beforeMessageId: "t9", error: true, kind: "gap" },
    ]);
    expect(subscription(second, PLANNER)).not.toBe(sub);
  } finally {
    read.mockRestore();
  }
});

// The relay can report a responder with no replay (`onResponder`), which pauses the view as every
// end does. A pending line's walk ends there too, but the line must stand: no replay may follow to
// find the hole after t2 again, so the next live turn turns the pending line into its line.
test("a pending line stands across a responder with no replay, and the next live turn draws it as a line", () => {
  const { result } = renderStream(PLANNER);
  const socket = sockets.latest();
  act(() => socket.open());
  responder(socket, PLANNER, true);
  replay(socket, PLANNER, { earlier: null, frames: [turn("t1", 1, 1), turn("t2", 2, 2)] });
  // An empty replay with a cursor leaves a pending line after t2.
  responder(socket, PLANNER, true);
  replay(socket, PLANNER, { earlier: "tail", frames: [] });
  expect(result.current.history.gaps).toEqual([]);

  responder(socket, PLANNER, true);
  liveFrame(socket, PLANNER, turn("t5", 5, 5));
  expect(result.current.conversation.messages.map(({ id }) => id)).toEqual(["t1", "t2", "t5"]);
  expect(result.current.history.gaps).toMatchObject([
    { beforeMessageId: "t5", error: false, kind: "gap" },
  ]);
});
