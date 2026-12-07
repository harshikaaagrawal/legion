import { beforeAll, expect, spyOn, test } from "bun:test";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { render, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { MemoryRouter } from "react-router-dom";

import { api } from "../../api/client";
import type { Ask } from "../../api/types";
import { warmMarkdownRenderer } from "../refs/markdown-engine";
import { buildIssuePath } from "../refs/page-routes";
import { Margin } from "./Margin";
import { MarginProvider } from "./margin-context";
import { anchoredAsk, issue } from "./margin-fixture";

beforeAll(async () => {
  await warmMarkdownRenderer();
});

const unanchoredAsk: Ask = {
  ...anchoredAsk,
  anchor: null,
  id: "00000000-0000-4000-8000-0000000000b1",
  question: "Approve the release?",
};

// An issue-level ask answered from the margin's Needs you leaves that list as the answer goes
// out, before Dispatch answers, even with no RUM configured.
test("an unanchored margin ask leaves Needs you while its answer is still out", async () => {
  const user = userEvent.setup();
  const queryClient = new QueryClient({
    defaultOptions: {
      mutations: { retry: false },
      queries: { retry: false, staleTime: Number.POSITIVE_INFINITY },
    },
  });
  queryClient.setQueryData(["issue", issue.key], issue);
  queryClient.setQueryData(["inbox"], [unanchoredAsk]);
  queryClient.setQueryData(["asks", issue.key], []);
  queryClient.setQueryData(["user-state"], {});
  queryClient.setQueryData(["comments", issue.key], []);
  const getAsk = spyOn(api, "getAsk").mockResolvedValue({
    answers: [],
    ask: unanchoredAsk,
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
  const held = Promise.withResolvers<Ask>();
  const answerAsk = spyOn(api, "answerAsk").mockReturnValue(held.promise);
  const view = render(
    <MemoryRouter initialEntries={[buildIssuePath({ key: issue.key, kind: "issue" })]}>
      <QueryClientProvider client={queryClient}>
        <MarginProvider>
          <Margin />
        </MarginProvider>
      </QueryClientProvider>
    </MemoryRouter>
  );
  const needsYou = () =>
    document.querySelector(
      `[data-margin-item="${unanchoredAsk.id}"][data-margin-section="needs-you"]`
    );
  try {
    const card = await waitFor(() => {
      const found = needsYou();
      if (!(found instanceof HTMLElement)) throw new Error("no Needs you card");
      return found;
    });
    await user.click(await within(card).findByRole("radio", { name: "Ship" }));
    await user.click(within(card).getByRole("button", { name: "Answer" }));
    await waitFor(() => expect(answerAsk).toHaveBeenCalled());
    await waitFor(() => expect(needsYou()).toBeNull(), { timeout: 2000 });
  } finally {
    held.resolve({
      ...unanchoredAsk,
      answer: { at: "2026-09-10T00:01:00Z", selected: ["Ship"], text: null, user: "alice" },
      state: "answered",
    });
    view.unmount();
    answerAsk.mockRestore();
    listIssueAsks.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    getAsk.mockRestore();
  }
});
