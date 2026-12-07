import { jest, spyOn } from "bun:test";

import type { ElementPaint } from "../lib/browser-timing-draws";
import * as rum from "../lib/rum";
import { realClock } from "./fake-clock";

/** What the code under test reads of an Element Timing entry. */
type Paint = Pick<ElementPaint, "element" | "identifier" | "renderTime">;

/** The Element Timing entry of `element`'s paint at `renderTime`. Like Chromium's, it gives its
 *  element only while that element is connected. */
export function elementPaint(element: Element, renderTime: number): Paint {
  return {
    get element() {
      return element.isConnected ? element : null;
    },
    identifier: element.getAttribute("elementtiming") ?? "",
    renderTime,
  };
}

/** RUM tracking on, with its marks and view starts caught rather than sent. `setRumUser` answers
 *  `user`, as `lib/rum.ts` answers the page load's first identity ("navigation") and a later one
 *  ("changed"). */
export function spyOnRum(user: "changed" | "navigation") {
  const tracking = spyOn(rum, "rumTracking").mockReturnValue(true);
  const mark = spyOn(rum, "rumMark").mockImplementation(() => {});
  const setUser = spyOn(rum, "setRumUser").mockReturnValue(user);
  const startView = spyOn(rum, "startRumView").mockImplementation(() => {});
  return {
    mark,
    startView,
    mockRestore() {
      startView.mockRestore();
      setUser.mockRestore();
      mark.mockRestore();
      tracking.mockRestore();
    },
  };
}

/** A stand-in for Chromium's Element Timing observer on a shown page. It keeps the page's own
 *  `document.hidden` and `PerformanceObserver` when it is made; `install` shows the page and puts
 *  the stand-in in place, `emit` delivers entries to the observer the code under test made, and
 *  `restore` puts back what it kept. */
export function elementTimingObserver() {
  const hidden = Object.getOwnPropertyDescriptor(document, "hidden");
  const observer = Object.getOwnPropertyDescriptor(globalThis, "PerformanceObserver");

  type Notify = (list: { getEntries: () => readonly Partial<Paint>[] }) => void;
  let notify: Notify | undefined;
  class ElementObserver {
    static readonly supportedEntryTypes = ["element"];
    constructor(callback: Notify) {
      notify = callback;
    }
    observe() {}
    takeRecords() {
      return [];
    }
  }

  return {
    install() {
      Object.defineProperty(document, "hidden", { configurable: true, value: false });
      Object.defineProperty(globalThis, "PerformanceObserver", {
        configurable: true,
        value: ElementObserver,
      });
    },
    emit(entries: readonly Partial<Paint>[]) {
      notify?.({ getEntries: () => entries });
    },
    restore() {
      if (hidden === undefined) Reflect.deleteProperty(document, "hidden");
      else Object.defineProperty(document, "hidden", hidden);
      if (observer === undefined) Reflect.deleteProperty(globalThis, "PerformanceObserver");
      else Object.defineProperty(globalThis, "PerformanceObserver", observer);
    },
  };
}

/** `emitPaint` delivers the paint of `element` at `renderTime`, so a caller that gives no
 *  `element` delivers its entries with `emit`. */
export function mockFirstScreen(
  main: HTMLElement,
  element?: Element,
  renderTime?: number,
  checkCallback?: (callback: FrameRequestCallback | undefined) => void
) {
  const rumSpies = spyOnRum("changed");
  const { mark } = rumSpies;
  const originalURL = location.href;
  const elementTiming = elementTimingObserver();
  document.body.append(main);

  jest.useFakeTimers();
  const now = spyOn(performance, "now").mockReturnValue(0);
  let pendingFrame: FrameRequestCallback | undefined;
  const requestFrame = spyOn(globalThis, "requestAnimationFrame").mockImplementation((callback) => {
    pendingFrame = callback;
    return 1;
  });
  const cancelFrame = spyOn(globalThis, "cancelAnimationFrame").mockImplementation(() => {
    pendingFrame = undefined;
  });

  return {
    mark,
    now,
    get pendingFrame() {
      return pendingFrame;
    },
    runFrame(at: number) {
      now.mockReturnValue(at);
      const callback = pendingFrame;
      pendingFrame = undefined;
      checkCallback?.(callback);
      callback?.(at);
    },
    emitPaint() {
      elementTiming.emit([{ element, renderTime }]);
    },
    emit(entries: readonly Paint[]) {
      elementTiming.emit(entries);
    },
    observe(path: string, observeBrowserTimings: () => void) {
      elementTiming.install();
      history.replaceState(null, "", path);
      // The observer is under test, not the page-lifetime navigation listeners.
      const listeners = spyOn(window, "addEventListener").mockImplementation(() => {});
      try {
        observeBrowserTimings();
      } finally {
        listeners.mockRestore();
      }
    },
    restore() {
      main.remove();
      history.replaceState(null, "", originalURL);
      elementTiming.restore();
      requestFrame.mockRestore();
      cancelFrame.mockRestore();
      now.mockRestore();
      realClock();
      rumSpies.mockRestore();
    },
  };
}
