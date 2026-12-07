import { afterEach, expect, type Mock, spyOn, test } from "bun:test";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { ReactNode } from "react";
import { MemoryRouter, useLocation, useNavigate } from "react-router-dom";

import { type Commits, recordCommits } from "../../__tests__/commits";
import { answerAgentStates } from "../../__tests__/send-answers";
import { api } from "../../api/client";
import { whoAmIQuery } from "../../api/queries";
import type { Agent, MyRepliesResponse, UserAgentStates } from "../../api/types";
import { useAgentWorkspace } from "../agent-view/agent-workspace";
import { liveViewsOf } from "../agent-view/live-views";
import { AgentWorkspaceNavigation } from "../refs/WorkspaceLink";
import { Sidebar } from "./Sidebar";

/**
 * The rail's Agents list (INFRA-812, R1): the heading that still opens the Agents page, the
 * person's pinned agents under it, oldest pin first, and the controls that fold the list and
 * unpin a row. And the rail's Inbox link, marked while the number it carries is still to come.
 */

const PLANNER = "planner-session";
const REVIEWER = "reviewer-session";
const TESTER = "tester-session";

function agent(sessionId: string, title: string): Agent {
  return {
    capabilities: ["aside"],
    dir: "/workspaces/legion",
    host: "build-host",
    last_activity: null,
    last_seen: Date.now(),
    machine_id: "build-host",
    open_asks: 0,
    roles: [],
    session_id: sessionId,
    state: "running",
    title,
  };
}

const spies: { mockRestore: () => void }[] = [];
const clients: QueryClient[] = [];

afterEach(() => {
  cleanup();
  for (const client of clients.splice(0)) liveViewsOf(client).signOut("alice");
  window.sessionStorage.removeItem("dispatch.agents.open:alice");
  window.sessionStorage.removeItem("dispatch.agents.last-live:alice");
  for (const spy of spies.splice(0)) spy.mockRestore();
});

/** The address the rail moved to, and the Back the browser's own would do. */
function Probe(): ReactNode {
  const location = useLocation();
  const navigate = useNavigate();
  return (
    <div>
      <span data-testid="address">{location.pathname}</span>
      <button onClick={() => navigate(-1)} type="button">
        Back
      </button>
    </div>
  );
}

function Rail(): ReactNode {
  const workspace = useAgentWorkspace("alice", false);
  return (
    <AgentWorkspaceNavigation.Provider value={workspace.navigation}>
      <Sidebar user={{ event_head: "0", kind: "user", login: "alice" }} />
      <Probe />
    </AgentWorkspaceNavigation.Provider>
  );
}

/** The rail, signed in as alice, with `agentState` her per-agent state and `listed` the sessions
 *  Dispatch lists. `entries` is the history it is rendered over, newest last, and `commits`, when
 *  given, records each commit of the rail. */
function renderRail({
  agentState = {},
  commits,
  entries = ["/"],
  listed = [agent(PLANNER, "Planner"), agent(REVIEWER, "Reviewer"), agent(TESTER, "Tester")],
}: {
  agentState?: UserAgentStates;
  commits?: Commits<null>;
  entries?: string[];
  listed?: Agent[];
} = {}): { putAgentState: Mock<typeof api.putAgentState>; queryClient: QueryClient } {
  spies.push(
    spyOn(api, "whoAmI").mockResolvedValue({ event_head: "0", kind: "user", login: "alice" }),
    spyOn(api, "getInbox").mockResolvedValue([]),
    spyOn(api, "getCredentialPending").mockResolvedValue(null),
    // The rail reads the two fault counts on every page; this deployment has written no
    // priority, so its entry carries no number and these rows are about the agents alone.
    spyOn(api, "listPriorities").mockResolvedValue({
      empty: "No priority is live now, so the list is empty.",
      priorities: [],
      priority_work_parked: { by_priority: {}, count: 0, issues: [] },
      work_under_no_priority: { by_project: {}, count: 0, issues: [] },
    }),
    spyOn(api, "listIssues").mockResolvedValue([]),
    spyOn(api, "listProjects").mockResolvedValue([]),
    spyOn(api, "listAgents").mockResolvedValue(listed),
    spyOn(api, "getMyAgentState").mockResolvedValue(agentState)
  );
  // Dispatch answers a state write with the session's whole state, `pinned_at` gone once the
  // viewer unpins it.
  const putAgentState = answerAgentStates().mockImplementation(async (session, input) => {
    const { pinned_at: held, ...rest } = agentState[session] ?? {};
    return input.pinned === true ? { ...rest, pinned_at: "2026-09-14T12:00:00Z" } : rest;
  });
  spies.push(putAgentState);
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  clients.push(queryClient);
  queryClient.setQueryData(whoAmIQuery().queryKey, {
    event_head: "0",
    kind: "user",
    login: "alice",
  });
  render(
    <MemoryRouter initialEntries={entries} initialIndex={entries.length - 1}>
      <QueryClientProvider client={queryClient}>
        {commits === undefined ? (
          <Rail />
        ) : (
          <commits.Recorded host={null}>
            <Rail />
          </commits.Recorded>
        )}
      </QueryClientProvider>
    </MemoryRouter>
  );
  return { putAgentState, queryClient };
}

/** The rows under the Agents heading, as the rail draws them. */
function pinnedRows(): HTMLElement[] {
  const list = document.getElementById("rail-pinned-agents");
  if (list === null) throw new Error("the rail has no pinned-agents list");
  return [...list.querySelectorAll("li")];
}

/** Each pinned row's text, in the order the rail draws them. */
function rowTexts(): (string | null)[] {
  return pinnedRows().map((row) => row.textContent);
}

/** What the rail's Inbox link draws, read from the DOM React has just committed: its word and
 *  its number, then `marked` while it carries `data-inbox-count-pending`; `(no link)` while the
 *  rail still draws its placeholder in its place. */
function drawnInbox(): string {
  const link = document.querySelector('nav[aria-label="Navigation"] a[href="/"]');
  if (link === null) return "(no link)";
  const words = [...link.children].map((child) => child.textContent).join(" ");
  return link.hasAttribute("data-inbox-count-pending") ? `${words} marked` : words;
}

const pins: UserAgentStates = {
  // Keyed in neither pin order nor name order: the rail orders by `pinned_at`.
  [TESTER]: { pinned_at: "2026-09-14T00:00:03Z", unread_replies: 0 },
  [PLANNER]: { pinned_at: "2026-09-14T00:00:01Z", unread_replies: 2 },
  [REVIEWER]: { pinned_at: "2026-09-14T00:00:02Z", unread_replies: 0 },
};

// Exactly the person's pins, in the order they pinned them, each carrying what R1 asks of a row:
// its running state, its name and its unread count. A session Dispatch lists but they have not
// pinned is in no rail row at all.
test("the rail lists the pinned agents, oldest pin first, with their state and unread count", async () => {
  const unpinned = agent("other-session", "Nobody pinned me");
  renderRail({
    agentState: { ...pins, "other-session": { unread_replies: 5 } },
    listed: [
      agent(PLANNER, "Planner"),
      agent(REVIEWER, "Reviewer"),
      agent(TESTER, "Tester"),
      unpinned,
    ],
  });

  await screen.findByRole("link", { name: "Planner" });
  await waitFor(() => expect(rowTexts()).toHaveLength(3));
  expect(rowTexts()).toEqual(["Planner2", "Reviewer", "Tester"]);
  expect(screen.queryByRole("link", { name: "Nobody pinned me" })).toBeNull();
  const rows = pinnedRows();
  expect(
    within(rows[0] as HTMLElement)
      .getByRole("img")
      .getAttribute("aria-label")
  ).toBe("Running");
});

// The row's state mark is the registry's answer, not a pin's: a session the person pinned that
// is no longer running says so rather than reading as live.
test("a pinned session Dispatch no longer lists reads as not running", async () => {
  renderRail({
    agentState: { [PLANNER]: { pinned_at: "2026-09-14T00:00:01Z", unread_replies: 0 } },
    listed: [agent(REVIEWER, "Reviewer")],
  });

  await waitFor(() => expect(rowTexts()).toHaveLength(1));
  const rows = pinnedRows();
  await waitFor(() =>
    expect(
      within(rows[0] as HTMLElement)
        .getByRole("img")
        .getAttribute("aria-label")
    ).toBe("Not running")
  );
});

test("pinned rows do not display the state of their open or sleeping views", async () => {
  const { queryClient } = renderRail({ agentState: pins });

  await waitFor(() => expect(rowTexts()).toHaveLength(3));
  const views = liveViewsOf(queryClient);
  act(() => {
    views.show(PLANNER);
    views.show(REVIEWER);
  });
  expect(rowTexts()).toEqual(["Planner2", "Reviewer", "Tester"]);
});

// A person who has pinned nothing is told where the pin is, rather than left with a heading over
// nothing.
test("the rail says where the pin is when nothing is pinned", async () => {
  renderRail();

  expect(
    await screen.findByText(
      "Pin an agent on the Agents page, or in its live view, to keep it here."
    )
  ).toBeTruthy();
  expect(document.getElementById("rail-pinned-agents")?.tagName).toBe("P");
});

// The heading is still the link to the Agents page; the chevron beside it folds the rows.
test("the Agents heading folds its rows and still opens the Agents page", async () => {
  const user = userEvent.setup();
  renderRail({ agentState: pins });

  await waitFor(() => expect(rowTexts()).toHaveLength(3));
  // The heading keeps its unread pill beside its name, so it reads `Agents New replies 2`.
  expect(screen.getByRole("link", { name: "Agents New replies 2" }).getAttribute("href")).toBe(
    "/agents"
  );
  const fold = screen.getByRole("button", { name: "Hide pinned agents" });
  expect(fold.getAttribute("aria-expanded")).toBe("true");
  expect(fold.getAttribute("aria-controls")).toBe("rail-pinned-agents");

  await user.click(fold);
  expect(document.getElementById("rail-pinned-agents")).toBeNull();
  expect(screen.getByRole("link", { name: "Agents New replies 2" }).getAttribute("href")).toBe(
    "/agents"
  );

  await user.click(screen.getByRole("button", { name: "Show pinned agents" }));
  expect(rowTexts()).toHaveLength(3);
});

// Unpinning from the rail writes the person's state, as the Agents row and the live view do, and
// the row goes with the pin.
test("a rail row unpins its agent", async () => {
  const user = userEvent.setup();
  const { putAgentState } = renderRail({ agentState: pins });

  await waitFor(() => expect(rowTexts()).toHaveLength(3));
  // A row comes with the pins and its name with the agent list, a read that can answer later.
  await user.click(await screen.findByRole("button", { name: "Unpin Reviewer from the sidebar" }));

  await waitFor(() => expect(rowTexts()).toEqual(["Planner2", "Tester"]));
  expect(putAgentState.mock.calls.map(([session, input]) => [session, input])).toEqual([
    [REVIEWER, { pinned: false }],
  ]);
});

// Moving between pinned agents from the rail is one step of the reader's: Back leaves the live
// views for the page they came from, rather than walking back through every agent they looked
// at. A rail row followed from another page pushes, so Back returns to that page.
test("a move between pinned agents from the rail replaces the address, and one from another page pushes", async () => {
  const user = userEvent.setup();
  renderRail({ agentState: pins, entries: ["/", `/agents/${PLANNER}/live`] });

  await waitFor(() => expect(rowTexts()).toHaveLength(3));
  await user.click(await screen.findByRole("link", { name: "Reviewer" }));
  expect(screen.getByTestId("address").textContent).toBe(`/agents/${REVIEWER}/live`);

  await user.click(screen.getByRole("button", { name: "Back" }));
  expect(screen.getByTestId("address").textContent).toBe("/");

  await user.click(screen.getByRole("link", { name: "Tester" }));
  expect(screen.getByTestId("address").textContent).toBe(`/agents/${TESTER}/live`);
  await user.click(screen.getByRole("button", { name: "Back" }));
  expect(screen.getByTestId("address").textContent).toBe("/");
});

// The rail's Inbox link carries `data-inbox-count-pending` while a read its number adds up is
// still answering, and loses it in the commit that draws the number that read answered: no commit
// draws the number still marked, or the link unmarked without it. A page read for its layout waits
// on that mark (`e2e/review-routes.ts`), so a mark that went a commit early or late would let it
// read a number about to change, or hold it past the number's own commit.
test("the rail's Inbox link is marked while a read of its number is out, and loses the mark in the commit that draws the number", async () => {
  const unread = Promise.withResolvers<MyRepliesResponse>();
  spies.push(spyOn(api, "listMyReplies").mockReturnValue(unread.promise));
  const commits = recordCommits<null>(drawnInbox);
  const { queryClient } = renderRail({ commits });

  // The link is drawn once the inbox, the pinned issues and the projects have answered, and the
  // unread total is then the one read still out.
  await waitFor(() => expect(queryClient.isFetching()).toBe(1));
  expect(drawnInbox()).toBe("Inbox marked");

  const fromAnswer = commits.markAt(document, "answer");
  document.dispatchEvent(new Event("answer"));
  await act(async () => {
    unread.resolve({ as_of: "2026-09-14T12:00:00Z", limit: 1, offset: 0, rows: [], total: 2 });
    await unread.promise;
  });
  const drawn = fromAnswer()
    .map((commit) => commit.drawn)
    .filter((state) => state !== "Inbox marked");
  expect(drawn.length).toBeGreaterThan(0);
  expect(drawn).toEqual(drawn.map(() => "Inbox 2"));
});
