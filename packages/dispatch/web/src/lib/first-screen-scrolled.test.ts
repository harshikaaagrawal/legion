import { expect, jest, test } from "bun:test";

import { mockFirstScreen } from "../__tests__/first-screen-timing";
import type * as BrowserTimings from "./browser-timings";

// The issue page's Conversation tab scrolls its header, the issue's main content, above the
// viewport right after the first paint. Chromium reports the header's Element Timing entry after
// that scroll. The entry's renderTime is the exact paint of the main content, which happened while
// the header was on screen. The first-screen mark carries that renderTime, as it does on the
// Inbox and the spec tab, whether or not the frame bound was already saved.
test.each(["after the frame bound", "before the frame bound"] as const)(
  "a first screen whose main content scrolls away %s keeps its Element Timing paint",
  async (when) => {
    // A static import would share the page-lifetime observer across cases.
    const timings: typeof BrowserTimings = await import(`./browser-timings.ts?scrolled-${when}`);
    const main = document.createElement("main");
    main.id = "main-content";
    const header = document.createElement("h1");
    header.setAttribute("elementtiming", "issue-page-content");
    let scrolled = false;
    // Chromium measured the header's top at -292 after the scroll.
    header.getBoundingClientRect = () =>
      scrolled ? new DOMRect(0, -292, 400, 30) : new DOMRect(0, 37, 400, 30);
    main.append(header);

    const screen = mockFirstScreen(main, header, 20);
    const { mark, now } = screen;
    try {
      screen.observe("/issues/EXAMPLE-1/conversation", timings.observeBrowserTimings);
      timings.startBrowserVisit(
        "/issues/EXAMPLE-1/conversation",
        "/issues/:key/*",
        "issue",
        "EXAMPLE-1"
      );
      screen.runFrame(16);
      if (when === "after the frame bound") screen.runFrame(32);
      scrolled = true;
      main.append(document.createElement("div"));
      await Promise.resolve();
      screen.runFrame(48);
      jest.advanceTimersByTime(65);
      now.mockReturnValue(97);
      screen.emitPaint();
      now.mockReturnValue(2_000);
      jest.advanceTimersByTime(2_000);

      expect(mark).toHaveBeenCalledTimes(1);
      expect(mark).toHaveBeenCalledWith("dispatch.first-screen", {
        duration_ms: 20,
        issue_key: "EXAMPLE-1",
        render_source: "element",
      });
    } finally {
      timings.identifyBrowserUser(undefined);
      screen.restore();
    }
  }
);
