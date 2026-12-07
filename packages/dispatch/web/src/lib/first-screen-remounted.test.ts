import { expect, jest, spyOn, test } from "bun:test";

import { realClock } from "../__tests__/fake-clock";
import type * as BrowserTimings from "./browser-timings";
import * as rum from "./rum";

type Paint = {
  readonly element: Element | null;
  readonly identifier: string;
  readonly renderTime: number;
};

// The first screen is timed to the moment the page first draws its main content. The live view
// can paint its thread, remove those elements and draw them again before Chromium delivers the
// first paint's Element Timing entry. Chromium then delivers that entry with `element` null,
// because its element is no longer connected. The mark keeps the first paint of an element that
// the front view's main content held. A paint of an element that was never in the front view does
// not count, whether or not it is still connected.
test.each([
  ["the front thread is drawn again", "front", 20],
  ["a background view's thread was painted first", "background", 40],
] as const)(
  "a live first screen where %s reports the first front paint",
  async (_, first, expected) => {
    // A static import would share the page-lifetime observer across cases.
    const timings: typeof BrowserTimings = await import(`./browser-timings.ts?remounted-${first}`);
    const tracking = spyOn(rum, "rumTracking").mockReturnValue(true);
    const mark = spyOn(rum, "rumMark").mockImplementation(() => {});
    const reset = spyOn(rum, "setRumUser").mockReturnValue("changed");
    const startView = spyOn(rum, "startRumView").mockImplementation(() => {});
    const originalURL = location.href;
    const hidden = Object.getOwnPropertyDescriptor(document, "hidden");
    const observer = Object.getOwnPropertyDescriptor(globalThis, "PerformanceObserver");
    const session = "00000000-0000-4000-8000-000000000021";
    const path = `/agents/${session}/live`;
    const main = document.createElement("main");
    main.id = "main-content";
    const view = (front: boolean) => {
      const host = document.createElement("div");
      host.dataset.front = String(front);
      host.dataset.sessionId = session;
      main.append(host);
      return host;
    };
    const turn = (host: Element) => {
      const content = document.createElement("p");
      content.setAttribute("elementtiming", "agent-live-content");
      content.getBoundingClientRect = () => new DOMRect(0, 40, 400, 30);
      host.append(content);
      return content;
    };
    document.body.append(main);

    let notify: ((list: { getEntries: () => Paint[] }) => void) | undefined;
    class ElementObserver {
      static readonly supportedEntryTypes = ["element"];
      constructor(callback: (list: { getEntries: () => Paint[] }) => void) {
        notify = callback;
      }
      observe() {}
      takeRecords() {
        return [];
      }
    }
    // Chromium's entry gives its element only while that element is connected.
    const paint = (element: Element, renderTime: number): Paint => ({
      get element() {
        return element.isConnected ? element : null;
      },
      identifier: "agent-live-content",
      renderTime,
    });

    jest.useFakeTimers();
    const now = spyOn(performance, "now").mockReturnValue(0);
    let pendingFrame: FrameRequestCallback | undefined;
    const requestFrame = spyOn(globalThis, "requestAnimationFrame").mockImplementation(
      (callback) => {
        pendingFrame = callback;
        return 1;
      }
    );
    const cancelFrame = spyOn(globalThis, "cancelAnimationFrame").mockImplementation(() => {
      pendingFrame = undefined;
    });
    const runFrame = (at: number) => {
      now.mockReturnValue(at);
      const callback = pendingFrame;
      pendingFrame = undefined;
      callback?.(at);
    };
    try {
      Object.defineProperty(document, "hidden", { configurable: true, value: false });
      Object.defineProperty(globalThis, "PerformanceObserver", {
        configurable: true,
        value: ElementObserver,
      });
      history.replaceState(null, "", path);
      // The observer is under test, not the page-lifetime navigation listeners.
      const listeners = spyOn(window, "addEventListener").mockImplementation(() => {});
      try {
        timings.observeBrowserTimings();
      } finally {
        listeners.mockRestore();
      }
      // The first thread: in the front view, or in a view that never becomes the front one.
      const firstHost = view(first === "front");
      const firstTurn = turn(firstHost);
      timings.startBrowserVisit(path, "/agents/:sessionId/live", "live", undefined);
      runFrame(16);
      // The thread is drawn again: its first elements leave the page before Chromium reports them.
      firstTurn.remove();
      if (first === "background") firstHost.remove();
      const front = first === "front" ? firstHost : view(true);
      const redrawn = turn(front);
      await Promise.resolve();
      runFrame(32);
      runFrame(48);
      jest.advanceTimersByTime(20);
      now.mockReturnValue(70);
      notify?.({
        getEntries: () => [paint(firstTurn, first === "front" ? 20 : 10), paint(redrawn, 40)],
      });
      now.mockReturnValue(2_000);
      jest.advanceTimersByTime(2_000);

      expect(mark).toHaveBeenCalledTimes(1);
      expect(mark).toHaveBeenCalledWith("dispatch.first-screen", {
        duration_ms: expected,
        render_source: "element",
      });
    } finally {
      timings.identifyBrowserUser(undefined);
      main.remove();
      history.replaceState(null, "", originalURL);
      if (hidden === undefined) Reflect.deleteProperty(document, "hidden");
      else Object.defineProperty(document, "hidden", hidden);
      if (observer === undefined) Reflect.deleteProperty(globalThis, "PerformanceObserver");
      else Object.defineProperty(globalThis, "PerformanceObserver", observer);
      requestFrame.mockRestore();
      cancelFrame.mockRestore();
      now.mockRestore();
      realClock();
      startView.mockRestore();
      reset.mockRestore();
      mark.mockRestore();
      tracking.mockRestore();
    }
  }
);
