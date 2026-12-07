import { beforeAll, expect, spyOn, test } from "bun:test";
import {
  DISPATCH_TIMING_HEADER,
  DISPATCH_TIMING_ID_HEADER,
} from "@legion/contracts/dispatch-api-limits";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, render, waitFor, within } from "@testing-library/react";
import { MemoryRouter } from "react-router-dom";

import { nextFrame } from "../../__tests__/frames";
import { api } from "../../api/client";
import type { Ask } from "../../api/types";
import { identifyBrowserUser, startBrowserVisit } from "../../lib/browser-timings";
import * as rum from "../../lib/rum";
import { warmMarkdownRenderer } from "../refs/markdown-engine";
import { buildIssuePath } from "../refs/page-routes";
import { Margin } from "./Margin";
import { MarginProvider } from "./margin-context";
import { anchoredAsk, issue } from "./margin-fixture";

beforeAll(async () => {
  await warmMarkdownRenderer();
});

/** A press the browser made: React hands the handlers this native event, and the named presses
 *  time only trusted ones. */
function trustedClick(target: Element): void {
  const event = new MouseEvent("click", { bubbles: true, cancelable: true, button: 0 });
  Object.defineProperty(event, "isTrusted", { value: true });
  target.dispatchEvent(event);
}

const tabs = [["spec"], ["conversation"]] as const;
test.each(tabs)("the %s margin uses a fixed action without a named mark", async (tab) => {
  const ask: Ask = {
    ...anchoredAsk,
    anchor: tab === "conversation" ? anchoredAsk.anchor : null,
    id: "00000000-0000-4000-8000-0000000000a1",
  };
  const tracking = spyOn(rum, "rumTracking").mockReturnValue(true);
  const mark = spyOn(rum, "rumMark").mockImplementation(() => {});
  const reset = spyOn(rum, "setRumUser").mockReturnValue("changed");
  const startView = spyOn(rum, "startRumView").mockImplementation(() => {});
  const hidden = Object.getOwnPropertyDescriptor(document, "hidden");
  Object.defineProperty(document, "hidden", { configurable: true, value: false });
  const rect = spyOn(Element.prototype, "getBoundingClientRect").mockReturnValue(
    new DOMRect(0, 0, 20, 20)
  );
  const originalURL = location.href;
  const shell = document.createElement("div");
  const main = document.createElement("main");
  main.id = "main-content";
  const margin = document.createElement("div");
  margin.dataset.testid = "desktop-margin-shell";
  shell.append(main, margin);
  document.body.append(shell);
  const timingId = "6b8adbc8-9422-4055-9250-4d858c646d17";
  const answeredAsk: Ask = {
    ...ask,
    answer: { at: "2026-09-10T00:01:00Z", selected: ["Ship"], text: null, user: "alice" },
    state: "answered",
  };
  const queryClient = new QueryClient({
    defaultOptions: {
      mutations: { retry: false },
      queries: { retry: false, staleTime: Number.POSITIVE_INFINITY },
    },
  });
  queryClient.setQueryData(["issue", issue.key], issue);
  queryClient.setQueryData(["inbox"], [ask]);
  queryClient.setQueryData(["asks", issue.key], []);
  queryClient.setQueryData(["user-state"], {});
  queryClient.setQueryData(["comments", issue.key], []);
  const getAsk = spyOn(api, "getAsk").mockResolvedValue({
    answers: [],
    ask,
    claimant: null,
    edits: [],
    followers: [],
    replies: [],
    route: null,
    route_holder: null,
    route_status: null,
    route_status_reason: null,
  });
  const getIssue = spyOn(api, "getIssue").mockResolvedValue(issue);
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([]);
  const listIssueAsks = spyOn(api, "listIssueAsks").mockResolvedValue([]);
  // Use the real transport and a valid response timing ID. A margin answer must not opt in.
  const answerPath = `/api/v1/asks/${ask.id}/answer`;
  async function answerFetch(input: RequestInfo | URL): Promise<Response> {
    const url = new URL(input instanceof Request ? input.url : String(input), location.href);
    if (url.pathname !== answerPath) {
      throw new Error(`unexpected request ${url.pathname}`);
    }
    return Response.json(answeredAsk, { headers: { [DISPATCH_TIMING_ID_HEADER]: timingId } });
  }
  answerFetch.preconnect = () => {};
  const fetchAnswer = spyOn(globalThis, "fetch").mockImplementation(answerFetch);
  const path = buildIssuePath({ key: issue.key, kind: tab });
  history.replaceState(null, "", path);
  startBrowserVisit(path, "/issues/:key/*", "issue", issue.key);
  const view = render(
    <MemoryRouter initialEntries={[path]}>
      <QueryClientProvider client={queryClient}>
        <MarginProvider>
          <Margin />
        </MarginProvider>
      </QueryClientProvider>
    </MemoryRouter>,
    { container: margin }
  );
  try {
    const needsYou = await waitFor(() => {
      const card = margin.querySelector<HTMLElement>(
        `[data-margin-item="${ask.id}"][data-margin-section="needs-you"]`
      );
      if (card === null) throw new Error("no Needs you card");
      return card;
    });
    const ship = await within(needsYou).findByRole("radio", { name: "Ship" });
    await act(async () => trustedClick(ship));
    const answer = within(needsYou).getByRole("button", { name: "Answer" });
    expect(answer).toHaveAttribute("data-dd-action-name", "Issue answer");
    await act(async () => trustedClick(answer));
    const write = await waitFor(() => {
      const sent = fetchAnswer.mock.calls.find(([input]) => input === answerPath);
      if (sent === undefined) throw new Error("margin answer was not sent");
      return sent[1];
    });
    expect(write?.method).toBe("POST");
    expect(new Headers(write?.headers).has(DISPATCH_TIMING_HEADER)).toBe(false);
    for (const _ of [0, 1, 2, 3]) await nextFrame();
    expect(mark.mock.calls.map(([name]) => name)).not.toContain("dispatch.issue.answer");
  } finally {
    view.unmount();
    identifyBrowserUser(undefined);
    shell.remove();
    history.replaceState(null, "", originalURL);
    if (hidden === undefined) Reflect.deleteProperty(document, "hidden");
    else Object.defineProperty(document, "hidden", hidden);
    fetchAnswer.mockRestore();
    listIssueAsks.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    getAsk.mockRestore();
    rect.mockRestore();
    startView.mockRestore();
    reset.mockRestore();
    mark.mockRestore();
    tracking.mockRestore();
  }
});
