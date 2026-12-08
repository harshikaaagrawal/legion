import { afterEach, beforeAll, describe, expect, jest, setSystemTime, spyOn, test } from "bun:test";
import { SEARCH_QUERY_MAX } from "@legion/contracts/dispatch-tools-constants";
import { type ProseMirrorNode, Schema } from "@legion/proof-editor/display";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
// biome-ignore lint/style/noRestrictedImports: this file keeps the row hold's bare pointerover/pointerout with a relatedTarget, the motion hold's bare pointermove and its pointerleave, a blur naming no target, the Enter presses whose survival only fireEvent reports, and the reader's wheel in the reading column, which user-event has no form for.
import { act, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import type { UserEvent } from "@testing-library/user-event";
import userEvent from "@testing-library/user-event";
import { useRef } from "react";
import { MemoryRouter, Route, Routes } from "react-router-dom";
import { disarm } from "../../__tests__/armed-press";
import { commentDeliveryFields } from "../../__tests__/comment-fixture";
import {
  drawnPick,
  type HeldNotifications,
  holdNotifications,
  recordCommits,
} from "../../__tests__/commits";
import { type FakeEditor, fakeDocumentRuntime } from "../../__tests__/document-runtime";
import { realClock, tick } from "../../__tests__/fake-clock";
import { afterFrameAndTasks } from "../../__tests__/frames";
import { heldNotDisabled } from "../../__tests__/held-press";
import { pickIn } from "../../__tests__/issue-picks";
import { keyedAttempt } from "../../__tests__/keyed-attempt";
import { type FocusMove, layRowsOut, watchMoves } from "../../__tests__/laid-out-rows";
import {
  rows as listRows,
  optionNames,
  panelOf,
  pickNamed,
  textBoxes,
} from "../../__tests__/list-picks";
import { permutations } from "../../__tests__/permutations";
import { expectSameElements } from "../../__tests__/same-elements";
import { endWindowScroll, type WatchedScroll, watchScrolls } from "../../__tests__/scroll-box";
import {
  answerAskSnoozes,
  answerInboxDismisses,
  answerInboxReads,
  answerIssuePatches,
} from "../../__tests__/send-answers";
import { stopTheLateWrite } from "../../__tests__/stop-late-write";
import { userOnFakeClock } from "../../__tests__/user";
import { wholeText } from "../../__tests__/whole-text";
import { ApiError, api, NetworkError, RequestTimeoutError } from "../../api/client";
import { eventRefreshTargets } from "../../api/event-refresh";
import { dismissedThreadsQuery, inboxThreadsQuery, projectsQuery } from "../../api/queries";
import { refreshQueries } from "../../api/query-refresh";
import type {
  ApprovalGateLine,
  Artifact,
  ArtifactReview,
  AskRead,
  Comment,
  CredentialPendingRow,
  DispatchEvent,
  InboxRow,
  Issue,
  IssueDetails,
  MyRepliesResponse,
  MyReplyRow,
  Project,
} from "../../api/types";
import { focusableIn, focusLost, pressMadeIn } from "../../components/focus-place";
import { credentialPendingQuery } from "../credentials/pending";
import { IssueHeader } from "../issue/IssueHeader";
import { stateForIssue } from "../issue/pins";
import { idlePriorityWrite } from "../issue-page/shared-controls-fixture";
import { MarginProvider } from "../margin/margin-context";
import { issue as issueFixture, specArtifact } from "../margin/margin-fixture";
import { warmMarkdownRenderer } from "../refs/markdown-engine";
import { KeymapProvider } from "../shell/KeymapProvider";
import { appKeymap, DIALOG_SCOPE, takesText } from "../shell/keymap";
import { userPreferenceStorageKey } from "../shell/userPreference";
import { ViewportAnchor } from "../shell/ViewportAnchor";
import { replyRow } from "../threads/replies-fixture";
import { KEYED_SEND_ATTEMPT_MS, SendStoppedError, stoppedWriteNote } from "../writes/keyed-write";
import { SnoozeWrites } from "./ask-snooze-fixture";
import { Inbox } from "./Inbox";
import {
  FIXTURE_PROJECT_DEFAULT,
  installInboxApiMocks,
  issueAsk,
  mockAskReads,
  withWaitingOnPerson,
} from "./inbox-fixture";
import {
  address,
  headings,
  holdThreadsRead,
  inboxIssue,
  mockIssueReads,
  movableReadingPaneWidth,
  narrowIssueOf,
  RouteProbe,
  renderInbox,
  rowIds,
  selectedIds,
  shortRow,
  soon,
} from "./inbox-page-fixture";
import type { InboxRoute } from "./inbox-route";
import { MARK_ALL_STOPPED_TEXT } from "./mark-all";
import { SnoozeControl } from "./SnoozeControl";

// The rows draw through the shared renderer, whose Markdown engine loads lazily, and they run in
// random order, so the file loads the engine before its first row, whichever row that is.
beforeAll(async () => {
  await warmMarkdownRenderer();
});

// A row that pins the clock (`setSystemTime`) and is ended by the command's guard never reaches
// its own `finally`, so the real clock comes back here too, before the next row.
afterEach(() => {
  setSystemTime();
});

const mocks = installInboxApiMocks();

/** A question on a project document. It has no issue, so the person it reaches is its project's
 *  default assignee - `projectDefault`, `null` for a row the server resolved nobody for. */
function artifactAsk(projectDefault: string | null = FIXTURE_PROJECT_DEFAULT): InboxRow {
  const row: InboxRow = {
    anchor: null,
    answer: null,
    artifact_id: "artifact-1",
    asked_of: null,
    asked_of_at: null,
    asked_of_by: null,
    author: { id: "session-1", kind: "session" },
    created_at: "2026-09-11T00:00:00Z",
    document: { name: "Design notes", project: "CORE", slug: "design-notes" },
    block_id: null,
    edited_at: null,
    id: "ask-1",
    issue_key: null,
    kind: "question",
    last_reply: null,
    multiple: false,
    opened_event_id: 1,
    options: [],
    thread: {
      answers: [],
      claimant: null,
      edits: [],
      followers: [],
      replies: [],
      route: null,
      route_status: null,
      route_holder: null,
      route_status_reason: null,
    },
    question: "Does this design need review?",
    priority: null,
    priority_from: null,
    resolved_priority: null,
    snoozed_until: null,
    state: "open",
    waiting_on: "human",
    urgency: "med",
  };
  return withWaitingOnPerson(row, projectDefault);
}

test("a cold Inbox hydrates every ask thread from its one list response", async () => {
  const rows = Array.from({ length: 20 }, (_, index) => {
    const row = issueAsk({
      id: `ask-${index + 1}`,
      question: `Question ${index + 1}`,
    });
    return {
      ...row,
      thread: {
        answers: [],
        edits: [],
        claimant: null,
        followers: [],
        route: null,
        route_status: null,
        route_holder: null,
        route_status_reason: null,
        replies: [
          {
            ...commentDeliveryFields(),
            anchor: null,
            ask_id: row.id,
            author: { id: "session-1", kind: "session" as const },
            body: `Reply ${index + 1}`,
            created_at: "2026-09-11T01:00:00Z",
            edited_at: null,
            id: `reply-${index + 1}`,
            issue_key: row.issue_key,
            reply_to: null,
            resolved: false,
            resolved_at: null,
            resolved_by: null,
            suggestion: null,
            turn: "agent" as const,
          },
        ],
      },
    };
  });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = spyOn(api, "getAsk").mockRejectedValue(new Error("per-row fetch"));
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false, staleTime: 30_000 } },
  });
  const view = render(
    <MemoryRouter>
      <QueryClientProvider client={queryClient}>
        <Inbox pane={false} />
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    await waitFor(() =>
      expect(
        rows.map(
          (row) => queryClient.getQueryData<AskRead>(["ask-thread", row.id])?.replies?.[0]?.body
        )
      ).toEqual(rows.map((row) => row.thread.replies?.[0]?.body))
    );
    expect(getInbox).toHaveBeenCalledTimes(1);
    await waitFor(() => expect(getAsk).toHaveBeenCalledTimes(0));
    await waitFor(() => expect(mocks.getReferences).toHaveBeenCalledTimes(0));
  } finally {
    view.unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("an unchanged old Inbox cache does not refetch every thread on remount", async () => {
  const row = issueAsk({
    id: "ask-old",
    thread: {
      answers: [],
      edits: [],
      claimant: null,
      followers: [],
      route: null,
      route_status: null,
      route_holder: null,
      route_status_reason: null,
      replies: [
        {
          ...commentDeliveryFields(),
          anchor: null,
          ask_id: "ask-old",
          author: { id: "session-1", kind: "session" },
          body: "Still current.",
          created_at: "2026-09-11T01:00:00Z",
          edited_at: null,
          id: "reply-old",
          issue_key: "CORE-1",
          reply_to: null,
          resolved: false,
          resolved_at: null,
          resolved_by: null,
          suggestion: null,
          turn: "agent",
        },
      ],
    },
  });
  const getInbox = spyOn(api, "getInbox").mockImplementation(
    () => new Promise<InboxRow[]>(() => {})
  );
  const getAsk = spyOn(api, "getAsk").mockRejectedValue(new Error("old cache must not refresh"));
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false, staleTime: 30_000 } },
  });
  queryClient.setQueryData(["inbox"], [row], { updatedAt: Date.now() - 30_001 });
  const view = render(
    <MemoryRouter>
      <QueryClientProvider client={queryClient}>
        <Inbox pane={false} />
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    await screen.findByText("Still current.");
    await waitFor(() => expect(getAsk).toHaveBeenCalledTimes(0));
  } finally {
    view.unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("Inbox labels an artifact-owned ask with its project and document page link", async () => {
  const ask = artifactAsk();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([ask]);
  const getAsk = spyOn(api, "getAsk").mockResolvedValue({
    ask,
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  });
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  // A document ask has no issue, so it reaches its project's default assignee: that person's
  // list is where it shows.
  const view = render(
    <MemoryRouter initialEntries={[`/?assignee=${FIXTURE_PROJECT_DEFAULT}`]}>
      <QueryClientProvider client={queryClient}>
        <Inbox />
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    await screen.findByText("CORE · Design notes");
    expect(screen.getByRole("link", { name: "CORE · Design notes" })).toHaveAttribute(
      "href",
      "/projects/CORE/documents/design-notes?ask=ask-1"
    );
  } finally {
    view.unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("Inbox puts every ask waiting on the viewer under Waiting on you", async () => {
  const askA = issueAsk({ id: "ask-a" });
  const askB = issueAsk({
    id: "ask-b",
    issue: { assignee: "alice", key: "CORE-2", title: "Other issue" },
    issue_key: "CORE-2",
    question: "Which format?",
  });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([askA, askB]);
  const getAsk = spyOn(api, "getAsk").mockImplementation(async (id: string) => ({
    ask: id === askA.id ? askA : askB,
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  }));
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const view = render(
    <MemoryRouter initialEntries={["/?group=waiting-on"]}>
      <QueryClientProvider client={queryClient}>
        <Inbox />
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    await screen.findByText("Which approach?");
    expect(
      screen.getAllByRole("heading", { level: 2 }).map((heading) => heading.textContent)
    ).toEqual(["Waiting on you (2)"]);
  } finally {
    view.unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("Inbox keeps rows waiting on agents below Waiting on you without duplicating rows", async () => {
  const askA = issueAsk({ id: "ask-a" });
  const askB = issueAsk({
    id: "ask-b",
    issue: { assignee: "alice", key: "CORE-2", title: "Other issue" },
    issue_key: "CORE-2",
    last_reply: { author: { id: "alice", kind: "user" }, created_at: "2026-09-11T01:00:00Z" },

    waiting_on: "agent",
    question: "Which format?",
  });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([askA, askB]);
  const getAsk = spyOn(api, "getAsk").mockImplementation(async (id: string) => ({
    ask: id === askA.id ? askA : askB,
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  }));
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const view = render(
    <MemoryRouter initialEntries={["/?group=waiting-on"]}>
      <QueryClientProvider client={queryClient}>
        <Inbox pane={false} />
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    await screen.findByText("Which approach?");
    const headings = screen
      .getAllByRole("heading", { level: 2 })
      .map((heading) => heading.textContent);
    expect(headings).toEqual(["Waiting on you (1)", "Waiting on agents (1)"]);
    expect(screen.getByText(wholeText("Waiting on session:session-…"))).toBeTruthy();
    // No `?agent=`, so no agent filter to clear.
    expect(screen.queryByRole("button", { name: /^Remove Asks from / })).not.toBeInTheDocument();
  } finally {
    view.unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("Inbox keeps an agent's latest reply on its Waiting-on-you row", async () => {
  const askA = issueAsk({
    id: "ask-a",
    last_reply: {
      author: { id: "session-2", kind: "session" },
      created_at: "2026-09-11T01:00:00Z",
    },
  });
  const askB = issueAsk({
    id: "ask-b",
    issue: { assignee: "alice", key: "CORE-2", title: "Other issue" },
    issue_key: "CORE-2",
    last_reply: { author: { id: "alice", kind: "user" }, created_at: "2026-09-11T02:00:00Z" },

    waiting_on: "agent",
    question: "Which format?",
  });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([askA, askB]);
  const getAsk = spyOn(api, "getAsk").mockImplementation(async (id: string) => ({
    ask: id === askA.id ? askA : askB,
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  }));
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const view = render(
    <MemoryRouter>
      <QueryClientProvider client={queryClient}>
        <Inbox pane={false} />
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    await screen.findByText("Which approach?");
    expect(screen.getByText(wholeText("session:session-… replied"))).toBeTruthy();
  } finally {
    view.unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("Inbox partitions by waiting_on: an agent's progress note keeps its ask under Waiting on agents", async () => {
  const noted = issueAsk({
    id: "ask-noted",
    last_reply: {
      author: { id: "session-1", kind: "session" },
      created_at: "2026-09-11T01:00:00Z",
    },
    question: "Which auditor?",
    waiting_on: "agent",
  });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([noted]);
  const getAsk = spyOn(api, "getAsk").mockResolvedValue({
    ask: noted,
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  });
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const view = render(
    <MemoryRouter initialEntries={["/?group=waiting-on"]}>
      <QueryClientProvider client={queryClient}>
        <Inbox pane={false} />
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    await screen.findByText("Which auditor?");
    const headings = screen
      .getAllByRole("heading", { level: 2 })
      .map((heading) => heading.textContent);
    expect(headings).toEqual(["Waiting on agents (1)"]);
    expect(screen.queryByText(wholeText("session:session-… replied"))).not.toBeInTheDocument();
    expect(screen.getByText(wholeText("Waiting on session:session-…"))).toBeTruthy();
  } finally {
    view.unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("Inbox preserves server priority order within Waiting on you", async () => {
  const p2 = issueAsk({
    created_at: new Date(Date.now() - 2 * 24 * 60 * 60 * 1000).toISOString(),
    id: "ask-p2",
    priority: 2,
    question: "P2 earlier action",
  });
  const p0 = issueAsk({
    created_at: new Date(Date.now() - 35 * 60 * 1000).toISOString(),
    id: "ask-p0",
    priority: 0,
    question: "P0 later action",
  });
  const agentWaits = issueAsk({
    id: "ask-agent",
    last_reply: { author: { id: "alice", kind: "user" }, created_at: new Date().toISOString() },

    waiting_on: "agent",
    question: "Waiting on agent",
  });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([p0, agentWaits, p2]);
  const getAsk = spyOn(api, "getAsk").mockImplementation(async (id: string) => ({
    ask: [p0, p2, agentWaits].find((ask) => ask.id === id) ?? p0,
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  }));
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const view = render(
    <MemoryRouter initialEntries={["/?group=waiting-on&sort=priority"]}>
      <QueryClientProvider client={queryClient}>
        <Inbox pane={false} />
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    await screen.findByRole("heading", { name: "Waiting on you (2)" });
    expect(
      screen
        .getAllByTestId(/^ask-ask-/)
        .filter(
          (card) =>
            card.closest("[data-inbox-section]")?.getAttribute("data-inbox-section") === "human"
        )
        .map((card) => card.dataset.testid)
    ).toEqual(["ask-ask-p0", "ask-ask-p2"]);
    // The banner is gone from this page; the row's own needs-you control carries its count, and
    // its accessible name carries every word the banner said (INFRA-3135, R7).
    expect(screen.getByRole("button", { name: "Blocked on you: 2 items, oldest 2d" })).toBeTruthy();
  } finally {
    view.unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }

  const emptyInbox = spyOn(api, "getInbox").mockResolvedValue([]);
  const emptyView = render(
    <MemoryRouter>
      <QueryClientProvider
        client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}
      >
        <Inbox />
      </QueryClientProvider>
    </MemoryRouter>
  );
  try {
    const emptyState = await screen.findByRole("region", { name: "Inbox empty state" });
    expect(within(emptyState).getByText("Nothing needs you")).toBeTruthy();
    expect(screen.queryByText(/Blocked on you:/)).not.toBeInTheDocument();
  } finally {
    emptyView.unmount();
    emptyInbox.mockRestore();
  }
});

// Owner grouping, and the `N more` jump between bands that went with it, are gone: the list is
// banded by the reader's own Group by now (`features/inbox/grouping.ts`). What survives of those
// tests is the rule that a band's heading is a label and not a row.
test("j enters a band at its first row instead of its heading", async () => {
  const user = userEvent.setup();
  const above = inboxIssue("ask-above", "CORE-9", "Above");
  const first = inboxIssue("ask-first", "CORE-1", "First");
  const second = inboxIssue("ask-second", "CORE-1", "Second");
  const rows = [above, first, second];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });

  try {
    await screen.findByTestId("ask-ask-first");
    const heading = screen.getByRole("button", { name: "Waiting on you (3)" });
    const aboveRow = screen.getByTestId("ask-ask-above").closest<HTMLElement>("[data-inbox-row]");
    const firstRow = screen.getByTestId("ask-ask-first").closest<HTMLElement>("[data-inbox-row]");
    if (aboveRow === null || firstRow === null) throw new Error("Inbox row missing");

    await user.keyboard("j");
    expect(aboveRow).toHaveFocus();
    await user.keyboard("j");
    expect(firstRow).toHaveFocus();
    expect(document.activeElement).not.toBe(heading);
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("k enters a band at its last row instead of its heading", async () => {
  const user = userEvent.setup();
  const first = inboxIssue("ask-first", "CORE-1", "First");
  const second = inboxIssue("ask-second", "CORE-1", "Second");
  const below = inboxIssue("ask-below", "CORE-9", "Below");
  const rows = [first, second, below];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });

  try {
    await screen.findByTestId("ask-ask-first");
    const heading = screen.getByRole("button", { name: "Waiting on you (3)" });
    const lastRow = rowIds().at(-1);
    const belowRow = document.querySelector<HTMLElement>(`[data-inbox-row="${lastRow}"]`);
    const secondToLast = document.querySelector<HTMLElement>(
      `[data-inbox-row="${rowIds().at(-2)}"]`
    );
    if (belowRow === null || secondToLast === null) throw new Error("Inbox row missing");

    await user.keyboard("k");
    expect(belowRow).toHaveFocus();
    await user.keyboard("k");
    expect(secondToLast).toHaveFocus();
    expect(document.activeElement).not.toBe(heading);
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// The table of the reader's inputs reads a key by what its binding declares (`effectOf`, which
// runs nothing). Below 1280 px with no row open, `y` on a thread row presses the row's own copy
// control and moves nobody; an ask's short row draws no copy control, and on it the key opens
// the row's reading view, which moves the reader.
test("below 1280 px with no row open, `y` reads as moving nobody on a thread row and as moving the reader on an ask's short row", async () => {
  const rows = [inboxIssue("ask-a", "CORE-1", "Which approach?")];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const threads = holdThreadsRead();
  const { unmount } = renderInbox();
  const effectOfY = () => appKeymap.effectOf(new KeyboardEvent("keydown", { key: "y" }));

  try {
    await waitFor(() => expect(rowIds()).toEqual(["ask-a"]));
    await threads.land([replyRow("c1")]);
    await waitFor(() => expect([...rowIds()].sort()).toEqual(["ask-a", "reply:c1"]));

    act(() => {
      shortRow("reply:c1").focus();
    });
    expect(effectOfY()).toBe("moves nothing");
    act(() => {
      shortRow("ask-a").focus();
    });
    expect(effectOfY()).toBe("moves the reader");
  } finally {
    unmount();
    threads.restore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

function secretRequest(overrides: Partial<CredentialPendingRow> = {}): CredentialPendingRow {
  return {
    approve_url: "https://secrets.example.com/approve/record-1",
    dispatch_scopes: null,
    identifiers: ["DEMO_API_KEY"],
    kind: "agent_secret",
    reason: "",
    record_id: "record-1",
    requested_at: new Date(Date.now() - 3 * 60 * 60 * 1000).toISOString(),
    session: { enrollment: null, request: null },
    ...overrides,
  };
}

test("a credential request alone is listed and counted by the Blocked on you control, and nothing says nothing needs you", async () => {
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([]);
  mocks.getCredentialPending.mockResolvedValue({ pending: [secretRequest()] });
  // A listed request names what the broker can still offer; this one needs no machine code.
  const getCredentialCapabilities = spyOn(api, "getCredentialCapabilities").mockResolvedValue({
    dispatch_sign_in: false,
    machine_code_page: false,
  });
  const { unmount } = renderInbox();
  try {
    const request = await screen.findByRole("link", { name: /Secret request.*DEMO_API_KEY/s });
    expect(request).toHaveAttribute("href", "https://secrets.example.com/approve/record-1");
    expect(screen.getByRole("button", { name: "Blocked on you: 1 item, oldest 3h" })).toBeTruthy();
    expect(screen.queryByRole("region", { name: "Inbox empty state" })).not.toBeInTheDocument();
    expect(screen.queryByText("Nothing needs you")).not.toBeInTheDocument();
  } finally {
    unmount();
    getCredentialCapabilities.mockRestore();
    getInbox.mockRestore();
  }
});

// INFRA-3921: an expired credential request stays in the section until somebody dismisses it, but
// nobody can decide it, so nothing waits on the reader there: the Inbox still says nothing needs
// them, draws no number on Blocked on you, and lists the expired request above that, marked and
// with Dismiss.
test("an expired credential request alone is listed with Dismiss, and the Inbox still says nothing needs you", async () => {
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([]);
  mocks.getCredentialPending.mockResolvedValue({
    pending: [
      secretRequest({
        expires_at: new Date(Date.now() - 60 * 60 * 1000).toISOString(),
        state: "expired",
      }),
    ],
  });
  const getCredentialCapabilities = spyOn(api, "getCredentialCapabilities").mockResolvedValue({
    dispatch_sign_in: false,
    machine_code_page: false,
  });
  const { unmount } = renderInbox();
  try {
    const emptyState = await screen.findByRole("region", { name: "Inbox empty state" });
    expect(within(emptyState).getByText("Nothing needs you")).toBeTruthy();
    const blocked = screen.getByRole("button", { name: "Blocked on you" });
    expect(blocked).toHaveTextContent(/^Blocked on you$/);
    expect(blocked).toHaveAttribute("aria-pressed", "false");
    const section = screen.getByRole("region", { name: "Credential requests" });
    expect(within(section).getByText("Expired")).toBeTruthy();
    expect(
      within(section).getByRole("button", { name: "Dismiss expired secret request DEMO_API_KEY" })
    ).toBeTruthy();
    expect(within(section).queryByRole("link")).not.toBeInTheDocument();
  } finally {
    unmount();
    getCredentialCapabilities.mockRestore();
    getInbox.mockRestore();
  }
});

test("the Blocked on you control counts credential requests beside the asks waiting on you, oldest of either", async () => {
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([
    issueAsk({ created_at: new Date().toISOString() }),
  ]);
  mocks.getCredentialPending.mockResolvedValue({
    pending: [
      secretRequest({ requested_at: new Date(Date.now() - 2 * 24 * 60 * 60 * 1000).toISOString() }),
    ],
  });
  // A listed request names what the broker can still offer; this one needs no machine code.
  const getCredentialCapabilities = spyOn(api, "getCredentialCapabilities").mockResolvedValue({
    dispatch_sign_in: false,
    machine_code_page: false,
  });
  const { unmount } = renderInbox();
  try {
    await screen.findByRole("link", { name: /Secret request.*DEMO_API_KEY/s });
    expect(
      await screen.findByRole("button", { name: "Blocked on you: 2 items, oldest 2d" })
    ).toBeTruthy();
  } finally {
    unmount();
    getCredentialCapabilities.mockRestore();
    getInbox.mockRestore();
  }
});

test("a credential list that fails to load keeps the Inbox from saying nothing needs you", async () => {
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([]);
  mocks.getCredentialPending.mockRejectedValue(
    new ApiError(503, { code: "AGENT_SECRETS_UNAVAILABLE" })
  );
  const { unmount } = renderInbox();
  try {
    expect(await screen.findByText("Couldn't load credential requests.")).toBeTruthy();
    expect(screen.queryByRole("region", { name: "Inbox empty state" })).not.toBeInTheDocument();
  } finally {
    unmount();
    getInbox.mockRestore();
  }
});

// F2 item 3: `Blocked on you · N` counted a credential request as none while its list was out or
// its first read had failed, so the number beside the control was a number of a read nobody had
// answered. It names its narrowing alone until both of its reads are in.
test("the switch's count is the needs-you count, and no number while it is not known", async () => {
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([issueAsk()]);
  const listed = Promise.withResolvers<{ pending: CredentialPendingRow[] }>();
  mocks.getCredentialPending.mockReturnValue(listed.promise);
  const getCredentialCapabilities = spyOn(api, "getCredentialCapabilities").mockResolvedValue({
    dispatch_sign_in: false,
    machine_code_page: false,
  });
  const { unmount } = renderInbox();
  try {
    // The control is there, since an ask already waits; its count is not, since the requests it
    // would add are unread.
    const control = await screen.findByRole("button", { name: "Blocked on you" });
    expect(control.textContent).toBe("Blocked on you");
    expect(control).toHaveAttribute("title", "Blocked on you");
    expect(screen.queryByText(/Blocked on you · \d/)).not.toBeInTheDocument();

    listed.resolve({ pending: [secretRequest()] });
    const counted = await screen.findByRole("button", {
      name: /^Blocked on you: 2 items, oldest /,
    });
    expect(counted.textContent).toBe("Blocked on you 2");
  } finally {
    unmount();
    getCredentialCapabilities.mockRestore();
    getInbox.mockRestore();
  }
});

test("Blocked on you draws no number after the credential list's first read failed", async () => {
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([issueAsk()]);
  mocks.getCredentialPending.mockRejectedValue(
    new ApiError(503, { code: "AGENT_SECRETS_UNAVAILABLE" })
  );
  const { unmount } = renderInbox();
  try {
    expect(await screen.findByText("Couldn't load credential requests.")).toBeTruthy();
    expect(screen.getByRole("button", { name: "Blocked on you" }).textContent).toBe(
      "Blocked on you"
    );
  } finally {
    unmount();
    getInbox.mockRestore();
  }
});

test("Inbox narrows to one agent's asks from ?agent and clears back to the whole inbox", async () => {
  const user = userEvent.setup();
  const fromPlanner = issueAsk({ id: "ask-planner", question: "Planner question" });
  const plannerWaits = issueAsk({
    id: "ask-planner-waits",
    last_reply: { author: { id: "alice", kind: "user" }, created_at: new Date().toISOString() },

    waiting_on: "agent",
    question: "Planner waits on alice",
  });
  const fromReviewer = issueAsk({
    author: { id: "reviewer-session", kind: "session", origin: { session_title: "Reviewer" } },
    id: "ask-reviewer",
    question: "Reviewer question",
  });
  const rows = [fromPlanner, plannerWaits, fromReviewer];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = spyOn(api, "getAsk").mockImplementation(async (id: string) => ({
    ask: rows.find((ask) => ask.id === id) ?? fromPlanner,
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  }));
  const listAgents = spyOn(api, "listAgents").mockResolvedValue([
    {
      capabilities: [],
      dir: "/w",
      host: "m",
      last_activity: null,
      last_seen: Date.now(),
      machine_id: "m",
      open_asks: 2,
      roles: [],
      session_id: "session-1",
      state: "live",
      title: "Planner",
    },
  ]);
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const view = render(
    <MemoryRouter initialEntries={["/?agent=session-1&group=waiting-on"]}>
      <QueryClientProvider client={queryClient}>
        <RouteProbe />
        <Inbox />
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    await screen.findByText("Planner question");
    expect(screen.getByText("Planner waits on alice")).toBeTruthy();
    expect(screen.queryByText("Reviewer question")).not.toBeInTheDocument();
    expect(
      screen.getAllByRole("heading", { level: 2 }).map((heading) => heading.textContent)
    ).toEqual(["Waiting on you (1)", "Waiting on agents (1)"]);
    const chip = await screen.findByRole("button", { name: "Remove Asks from Planner filter" });
    expect(chip.textContent).toBe("Asks from Planner×");
    // The agent's live link sits beside the chip, in the chip's own box, never inside it.
    const box = chip.parentElement?.parentElement;
    if (box === null || box === undefined) throw new Error("the agent chip is drawn in no box");
    const live = within(box).getByRole("link", { name: "Open live conversation with Planner" });
    expect(live).toHaveAttribute("href", "/agents/session-1/live");
    expect(chip.contains(live)).toBe(false);
    // The switch counts the whole inbox, which would contradict the filtered list, so it is not
    // drawn beside an agent filter.
    expect(screen.queryByRole("group", { name: "Inbox section" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /^Blocked on you\b/ })).not.toBeInTheDocument();

    await user.click(chip);
    await waitFor(() => expect(screen.getByTestId("location").textContent).toBe("/"));
  } finally {
    view.unmount();
    listAgents.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// The Agents page's Needs you link named `section` beside the agent before it named the agent
// alone. Such an address reads as the agent narrowing alone: every ask of the agent's on
// the reader's work is listed, the switch is not drawn, and the address drops `section` with a
// replace, so Back leaves for the page before rather than to an address the Inbox does not draw.
test("an address with an agent and section=needs-you lists every ask of the agent's and drops section with a replace", async () => {
  const user = userEvent.setup();
  const fromPlanner = issueAsk({ id: "ask-planner", question: "Planner question" });
  const plannerWaits = issueAsk({
    id: "ask-planner-waits",
    last_reply: { author: { id: "alice", kind: "user" }, created_at: new Date().toISOString() },

    waiting_on: "agent",
    question: "Planner waits on alice",
  });
  const rows = [fromPlanner, plannerWaits];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const listAgents = spyOn(api, "listAgents").mockResolvedValue([]);
  const { unmount } = renderInbox([
    "/agents",
    "/?agent=session-1&section=needs-you&group=waiting-on",
  ]);

  try {
    await screen.findByText("Planner question");
    await waitFor(() =>
      expect(screen.getByTestId("location").textContent).toBe("/?agent=session-1&group=waiting-on")
    );
    expect(screen.getByText("Planner waits on alice")).toBeTruthy();
    expect(
      screen.getAllByRole("heading", { level: 2 }).map((heading) => heading.textContent)
    ).toEqual(["Waiting on you (1)", "Waiting on agents (1)"]);
    // No live agent carries the title, so the chip falls back to the asks' author label.
    expect(
      screen.getByRole("button", { name: "Remove Asks from session:session-… filter" }).textContent
    ).toBe("Asks from session:session-…×");
    expect(screen.queryByRole("group", { name: "Inbox section" })).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "History back" }));
    await waitFor(() => expect(screen.getByTestId("location").textContent).toBe("/agents"));
  } finally {
    unmount();
    listAgents.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("Inbox filtered to an agent with no open asks says so and still offers to clear", async () => {
  const user = userEvent.setup();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([issueAsk()]);
  const getAsk = spyOn(api, "getAsk").mockResolvedValue({
    ask: issueAsk(),
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  });
  const listAgents = spyOn(api, "listAgents").mockResolvedValue([]);
  const view = render(
    <MemoryRouter initialEntries={["/?agent=idle-session"]}>
      <QueryClientProvider
        client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}
      >
        <RouteProbe />
        <Inbox />
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    const emptyState = await screen.findByRole("region", { name: "Inbox empty state" });
    // A session the registry does not list and no listed ask names reads by its short id.
    expect(within(emptyState).getByText("No open asks from session:idle-ses…")).toBeTruthy();
    expect(screen.queryByText("Which approach?")).not.toBeInTheDocument();
    await user.click(
      screen.getByRole("button", { name: "Remove Asks from session:idle-ses… filter" })
    );
    await waitFor(() => expect(screen.getByTestId("location").textContent).toBe("/"));
  } finally {
    view.unmount();
    listAgents.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

/** The agent `?agent=session-1` names, as the registry lists it, by `title`. */
function plannerAgents(title = "Planner") {
  return spyOn(api, "listAgents").mockResolvedValue([
    {
      capabilities: [],
      dir: "/w",
      host: "m",
      last_activity: null,
      last_seen: Date.now(),
      machine_id: "m",
      open_asks: 1,
      roles: [],
      session_id: "session-1",
      state: "live",
      title,
    },
  ]);
}

/** Tailwind's own definitions of the utilities the chips line and the agent chip's box are laid
 *  out by. happy-dom applies a stylesheet it is given but lays nothing out, so how wide a box may
 *  be is read from its computed style with these in the document. */
const CHIP_WIDTH_CSS =
  ".flex{display:flex}.inline-flex{display:inline-flex}.shrink-0{flex-shrink:0}.min-w-0{min-width:0}.max-w-full{max-width:100%}" +
  String.raw`.\[\&\>\*\]\:shrink-0>*{flex-shrink:0}`;

// The chips line holds no control wider than itself: a chip whose words do not fit is cut short
// with an ellipsis by its own `max-w-full`. The agent narrowing's chip sits in a box with the
// agent's live link, and the line keeps each box it holds from shrinking, so that box must be no
// wider than the line itself, and the chip's own box must give way to the link inside it, so the
// link stays in the line too. Each box from the line's child down to the chip is read from its
// computed style: it is no wider than the box it is in where its `max-width` is that box's width,
// or where it may shrink (`flex-shrink` above 0) below its words (`min-width: 0`) in a flex box.
test("an agent title longer than the chips line draws the agent chip no wider than the line, beside its live link", async () => {
  const title = `Planner of ${"the release train ".repeat(12).trim()}`;
  const fromPlanner = issueAsk({ id: "ask-planner", question: "Planner question" });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([fromPlanner]);
  const getAsk = mockAskReads([fromPlanner]);
  const listAgents = plannerAgents(title);
  const css = document.createElement("style");
  css.textContent = CHIP_WIDTH_CSS;
  document.head.appendChild(css);
  const view = render(
    <MemoryRouter initialEntries={["/?agent=session-1"]}>
      <QueryClientProvider
        client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}
      >
        <Inbox />
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    const chip = await screen.findByRole("button", { name: `Remove Asks from ${title} filter` });
    await waitFor(() => expect(chip.textContent).toBe(`Asks from ${title}×`));
    const strip = chip.closest<HTMLElement>("[data-chip-strip]");
    if (strip === null) throw new Error("the agent chip is drawn outside the chips line");
    // Each box from the line's own child down to the chip, outermost first, by its tag and mark.
    const boxes: HTMLElement[] = [];
    for (
      let box: HTMLElement | null = chip;
      box !== null && box !== strip;
      box = box.parentElement
    ) {
      boxes.unshift(box);
    }
    const named = (box: HTMLElement) =>
      `${box.tagName.toLowerCase()}${box.hasAttribute("data-agent-name") ? "[data-agent-name]" : ""}${box === chip ? '[data-control="chip"]' : ""}`;
    const gives = (box: HTMLElement) => {
      const style = getComputedStyle(box);
      const parent = box.parentElement;
      const inFlex = parent !== null && getComputedStyle(parent).display.endsWith("flex");
      return inFlex && style.flexShrink !== "0" && style.minWidth === "0";
    };
    const [agentBox, chipBox] = boxes;
    const link = within(strip).getByRole("link", {
      name: `Open live conversation with ${title}`,
    });
    expect({
      boxes: boxes.map(
        (box) =>
          `${named(box)}: ${getComputedStyle(box).maxWidth === "100%" || gives(box) ? "no wider than its box" : "as wide as its words"}`
      ),
      link:
        agentBox?.contains(link) && chipBox !== undefined && gives(chipBox)
          ? "the chip gives way to the live link in its box"
          : "the chip keeps its words' width beside the live link",
    }).toEqual({
      boxes: boxes.map((box) => `${named(box)}: no wider than its box`),
      link: "the chip gives way to the live link in its box",
    });
  } finally {
    view.unmount();
    css.remove();
    listAgents.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("the agent narrowing is the row's shared chip, and its press leaves for the Inbox it narrowed as a link does", async () => {
  const user = userEvent.setup();
  const rows = [issueAsk({ id: "ask-planner", question: "Planner question" })];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const listAgents = plannerAgents();
  const narrowed = "/?agent=session-1&q=Planner&assignee=everyone&group=waiting-on&type=question";
  const { unmount } = renderInbox(["/agents", narrowed]);
  try {
    // Found by its name alone, so a chip drawn as anything but the shared one is read, not missed.
    const chip = await screen.findByLabelText("Remove Asks from Planner filter");
    const type = screen.getByRole("button", { name: "Remove Type: Question filter" });
    expect([chip.tagName, chip.getAttribute("data-control"), chip.className]).toEqual([
      "BUTTON",
      "chip",
      type.className,
    ]);
    expect(chip.textContent).toBe("Asks from Planner×");

    await user.click(chip);
    // The agent, the Type narrowing and the banding go; who the list is for and the text stay.
    await waitFor(() =>
      expect(screen.getByTestId("location").textContent).toBe("/?q=Planner&assignee=everyone")
    );
    expect(screen.queryByLabelText("Remove Asks from Planner filter")).not.toBeInTheDocument();
    // The press pushed an entry, as following a link does: Back gives the agent's asks back.
    await user.click(screen.getByRole("button", { name: "History back" }));
    await waitFor(() => expect(screen.getByTestId("location").textContent).toBe(narrowed));
  } finally {
    unmount();
    listAgents.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("under a host that owns the filter, the agent chip's press tells the host and leaves the address", async () => {
  const user = userEvent.setup();
  const rows = [issueAsk({ id: "ask-planner", question: "Planner question" })];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const listAgents = plannerAgents();
  const changes: InboxRoute[] = [];
  const view = render(
    <MemoryRouter initialEntries={["/agents"]}>
      <QueryClientProvider
        client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}
      >
        <RouteProbe />
        <Inbox
          filter={{ agent: "session-1", assignees: [], group: "waiting-on", q: "Planner" }}
          keymapScope={DIALOG_SCOPE}
          onFilterChange={(next) => changes.push(next)}
        />
      </QueryClientProvider>
    </MemoryRouter>
  );
  try {
    await user.click(await screen.findByLabelText("Remove Asks from Planner filter"));
    // The host is told what every other chip's removal tells it, and the page under it stays.
    expect(changes).toEqual([{ assignees: [], item: undefined, q: "Planner" }]);
    expect(screen.getByTestId("location").textContent).toBe("/agents");
  } finally {
    view.unmount();
    listAgents.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("a row being typed into stays under Waiting on you when an agent's note flips its turn, keeps its draft, and moves once the reader leaves it", async () => {
  const user = userEvent.setup();
  const askA = issueAsk({ id: "ask-a" });
  const askB = issueAsk({
    id: "ask-b",
    issue: { assignee: "alice", key: "CORE-2", title: "Other issue" },
    issue_key: "CORE-2",
    options: [{ label: "Ship" }, { label: "Hold" }],
    question: "Which format?",
  });
  const askC = issueAsk({
    id: "ask-c",
    issue: { assignee: "alice", key: "CORE-3", title: "Third issue" },
    issue_key: "CORE-3",
    priority: 0,
    question: "Brand new ask",
  });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([askA, askB]);
  const getAsk = spyOn(api, "getAsk").mockImplementation(async (id: string) => ({
    ask: [askA, askB, askC].find((ask) => ask.id === id) ?? askA,
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  }));
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const view = render(
    <MemoryRouter initialEntries={["/?group=waiting-on"]}>
      <QueryClientProvider client={queryClient}>
        <Inbox pane={false} />
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    const card = await screen.findByTestId("ask-ask-b");
    await user.click(await within(card).findByRole("radio", { name: "Ship" }));
    const field = within(card).getByLabelText("Your answer");
    await user.clear(field);
    await user.click(field);
    await user.paste("Ship it after the audit");
    field.focus();

    // An agent's progress note hands the turn to the agent while a P0 ask arrives above: the row
    // the reader is typing into stays where they see it, with the new turn on its card.
    act(() => {
      queryClient.setQueryData<InboxRow[]>(
        ["inbox"],
        [
          askC,
          askA,
          {
            ...askB,
            last_reply: {
              author: { id: "session-1", kind: "session" },
              created_at: "2026-09-11T01:00:00Z",
            },
            waiting_on: "agent",
          },
        ]
      );
    });

    const moved = screen.getByTestId("ask-ask-b");
    expect(within(moved).getByLabelText<HTMLTextAreaElement>("Your answer").value).toBe(
      "Ship it after the audit"
    );
    expect(within(moved).getByRole<HTMLInputElement>("radio", { name: "Ship" }).checked).toBe(true);
    expect(field).toHaveFocus();
    expect(moved).toBe(card);
    expect(headings()).toEqual(["Waiting on you (3)"]);
    // The list sorts itself now (newest first), and the held row keeps its place after ask-a.
    expect(rowIds()).toEqual(["ask-a", "ask-b", "ask-c"]);
    expect(moved.closest("[data-inbox-section]")?.getAttribute("data-inbox-section")).toBe("human");
    expect(screen.getByTestId("turn-ask-b").textContent).toBe("Waiting on session:session-…");

    // Their focus leaves the row: it takes its place under Waiting on agents, draft intact.
    // Their pointer, which the clicks above put on the row, leaves with it: the row is held by
    // either hand, and only a reader off it entirely sees it move.
    await user.pointer({ target: document.body });
    act(() => field.blur());
    await waitFor(() =>
      expect(headings()).toEqual(["Waiting on you (2)", "Waiting on agents (1)"])
    );
    expect(moved.closest("[data-inbox-section]")?.getAttribute("data-inbox-section")).toBe("agent");
    expect(within(moved).getByLabelText<HTMLTextAreaElement>("Your answer").value).toBe(
      "Ship it after the audit"
    );
  } finally {
    view.unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("the reader's own Ask back keeps the row under Waiting on you, unscrolled, until they leave it", async () => {
  const user = userEvent.setup();
  const askA = issueAsk({ id: "ask-a" });
  const askB = issueAsk({
    id: "ask-b",
    issue: { assignee: "alice", key: "CORE-2", title: "Other issue" },
    issue_key: "CORE-2",
    question: "Which format?",
  });
  const askC = issueAsk({
    id: "ask-c",
    issue: { assignee: "alice", key: "CORE-3", title: "Third issue" },
    issue_key: "CORE-3",
    question: "Third question?",
  });
  let inboxRows = [askA, askB, askC];
  let repliesB: Comment[] = [];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => inboxRows);
  const getAsk = spyOn(api, "getAsk").mockImplementation(async (id: string) => ({
    ask: [askA, askB, askC].find((ask) => ask.id === id) ?? askA,
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: id === askB.id ? repliesB : [],
  }));
  // The server records the clarification: the turn is the agent's, and the inbox says so on
  // the next refetch.
  const createComment = spyOn(api, "createComment").mockImplementation(async (issueKey, input) => {
    const reply: Comment = {
      anchor: null,
      ask_id: input.ask_id ?? null,
      author: { id: "alice", kind: "user" },
      body: input.body ?? "",
      created_at: "2026-09-11T02:00:00Z",
      edited_at: null,
      id: "reply-1",
      issue_key: issueKey,
      reply_to: null,
      resolved: false,
      resolved_at: null,
      resolved_by: null,
      suggestion: null,
      turn: "agent",
      ...commentDeliveryFields(),
    };
    repliesB = [reply];
    inboxRows = [
      askA,
      {
        ...askB,
        last_reply: { author: reply.author, created_at: reply.created_at },
        waiting_on: "agent",
      },
      askC,
    ];
    return reply;
  });
  const geometry = stackRows();
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });

  try {
    const card = await screen.findByTestId("ask-ask-b");
    const row = card.closest<HTMLElement>("[data-inbox-row]");
    if (row === null) throw new Error("ask-b row missing");
    // user-event's hover sends a fixed mouse sequence; the row's hold reads this pointerover alone.
    fireEvent.pointerOver(row);
    const draft = within(card).getByLabelText("Your answer");
    await user.clear(draft);
    await user.click(draft);
    await user.paste("Ship what, exactly?");
    // Ask back is the card's menu's; the split button's action then reads Ask back.
    await user.click(within(card).getByRole("button", { name: "More actions" }));
    await user.click(await screen.findByRole("menuitem", { name: "Ask back" }));
    const askBack = within(card).getByRole("button", { name: "Ask back" });
    act(() => {
      askBack.focus();
    });
    await user.click(askBack);

    // The reply lands in the card's thread and the card says whose turn it is; Ask back, its
    // text sent, refuses its emptied box and keeps the reader's focus, as a refused button does
    // (`RefusableButton`), so the focus stays inside the row. The row
    // does not leave from under the reader's hand, and the view is not dragged after it.
    await within(card).findByText("Ship what, exactly?");
    await waitFor(() =>
      expect(screen.getByTestId("turn-ask-b").textContent).toBe("Waiting on session:session-…")
    );
    expect(createComment).toHaveBeenCalledWith(
      "CORE-2",
      {
        ask_id: "ask-b",
        body: "Ship what, exactly?",
      },
      keyedAttempt
    );
    expect(askBack).toHaveFocus();
    expect(row).toContainElement(askBack);
    expect(row).toHaveAttribute("data-inbox-section", "human");
    expect(rowIds()).toEqual(["ask-a", "ask-b", "ask-c"]);
    expect(headings()).toEqual(["Waiting on you (3)"]);
    expect(geometry.scrollBy).not.toHaveBeenCalled();

    // Pointer and focus leave the row (here, k moving focus to the row above): it takes its place
    // under Waiting on agents; the row above did not move, so the view stays.
    // user-event's unhover can set no relatedTarget, which is what the row's release reads.
    fireEvent.pointerOut(row, { relatedTarget: document.body });
    // user-event has no bare pointerleave: unhover sends a whole mouse sequence instead.
    fireEvent.pointerLeave(row);
    const rowAbove = document.querySelector<HTMLElement>('[data-inbox-row="ask-a"]');
    if (rowAbove === null) throw new Error("ask-a row missing");
    act(() => rowAbove.focus());
    await waitFor(() => expect(row).toHaveAttribute("data-inbox-section", "agent"));
    expect(rowIds()).toEqual(["ask-a", "ask-c", "ask-b"]);
    expect(headings()).toEqual(["Waiting on you (2)", "Waiting on agents (1)"]);
    expect(geometry.scrollBy).not.toHaveBeenCalled();
  } finally {
    unmount();
    geometry.restore();
    createComment.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("an ask answered elsewhere stays in place with its recorded answer while the reader is in its row, then leaves", async () => {
  const user = userEvent.setup();
  const askA = issueAsk({ id: "ask-a" });
  const askB = issueAsk({
    id: "ask-b",
    issue: { assignee: "alice", key: "CORE-2", title: "Other issue" },
    issue_key: "CORE-2",
    question: "Which format?",
  });
  const answeredB: InboxRow = {
    ...askB,
    answer: { at: "2026-09-11T03:00:00Z", selected: [], text: "JSON, always.", user: "bob" },
    state: "answered",
  };
  let threadB = askB;
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([askA, askB]);
  const getAsk = spyOn(api, "getAsk").mockImplementation(async (id: string) => ({
    ask: id === askA.id ? askA : threadB,
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  }));
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const view = render(
    <MemoryRouter>
      <QueryClientProvider client={queryClient}>
        <Inbox pane={false} />
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    const card = await screen.findByTestId("ask-ask-b");
    const field = within(card).getByLabelText("Your answer");
    await user.clear(field);
    await user.click(field);
    await user.paste("Half-typed");
    field.focus();
    const row = card.closest<HTMLElement>("[data-inbox-row]");
    if (row === null) throw new Error("ask-b row missing");

    // Bob answers it in his own tab: the server drops it from the inbox and the thread records
    // the answer.
    threadB = answeredB;
    await act(async () => {
      queryClient.setQueryData<InboxRow[]>(["inbox"], [askA]);
      await queryClient.invalidateQueries({ queryKey: ["ask-thread", "ask-b"] });
    });

    const kept = await screen.findByTestId("ask-ask-b");
    expect(kept.closest("[data-inbox-row]")).toBe(row);
    expect(within(kept).getByText("bob")).toBeTruthy();
    // The answer is Markdown (`MarkdownBody`), empty until the lazy Markdown engine loads.
    expect(await within(kept).findByText("JSON, always.")).toBeTruthy();
    // The answer form is gone; the row keeps keyboard focus so j/k/Escape still start here.
    expect(row).toHaveFocus();

    // Moving on (here, j/k moving focus to the next row) releases it.
    const otherRow = document.querySelector<HTMLElement>('[data-inbox-row="ask-a"]');
    if (otherRow === null) throw new Error("ask-a row missing");
    act(() => otherRow.focus());
    await waitFor(() => expect(screen.queryByTestId("ask-ask-b")).not.toBeInTheDocument());
    expect(screen.getByTestId("ask-ask-a")).toBeTruthy();
  } finally {
    view.unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// The same answer from elsewhere, in the shell's main content, as the app shell draws it. The
// reader's click on the answer field has been answered, so no press of theirs is live when the
// card swaps to its record. Whoever caused the loss, the card hands the focus to its form's own
// row, the reader's own place, with no scroll: the Inbox keeps that row in the list with the
// recorded answer while it holds the focus, and no other row takes it.
test("an ask answered elsewhere while the reader's focus is in its form hands the focus to its own row, which stays in the list with its record", async () => {
  const user = userEvent.setup();
  const askA = issueAsk({ id: "ask-a" });
  const askB = issueAsk({
    id: "ask-b",
    issue: { assignee: "alice", key: "CORE-2", title: "Other issue" },
    issue_key: "CORE-2",
    question: "Which format?",
  });
  const answeredB: InboxRow = {
    ...askB,
    answer: { at: "2026-09-11T03:00:00Z", selected: [], text: "JSON, always.", user: "bob" },
    state: "answered",
  };
  let threadB = askB;
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([askA, askB]);
  const getAsk = spyOn(api, "getAsk").mockImplementation(async (id: string) => ({
    ask: id === askA.id ? askA : threadB,
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  }));
  const scrolls: WatchedScroll[] = [];
  const stopWatching = watchScrolls((scroll) => scrolls.push(scroll));
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const view = render(
    <MemoryRouter>
      <QueryClientProvider client={queryClient}>
        <main>
          <Inbox pane={false} />
        </main>
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    const card = await screen.findByTestId("ask-ask-b");
    const row = card.closest<HTMLElement>("[data-inbox-row]");
    if (row === null) throw new Error("ask-b row missing");
    const field = within(card).getByLabelText("Your answer");
    await user.click(field);
    await afterFrameAndTasks();
    expect(field).toHaveFocus();

    // Bob answers it in his own tab: the server drops it from the inbox and the thread records
    // the answer.
    threadB = answeredB;
    await act(async () => {
      queryClient.setQueryData<InboxRow[]>(["inbox"], [askA]);
      await queryClient.invalidateQueries({ queryKey: ["ask-thread", "ask-b"] });
    });
    // The card swaps to its record, and the answer form goes with the focus in it.
    const kept = await screen.findByTestId("ask-ask-b");
    // The answer is Markdown (`MarkdownBody`), empty until the lazy Markdown engine loads.
    expect(await within(kept).findByText("JSON, always.")).toBeTruthy();
    expect(field).not.toBeInTheDocument();
    await afterFrameAndTasks();

    expect(row).toHaveFocus();
    expect(kept.closest("[data-inbox-row]")).toBe(row);
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(scrolls).toEqual([]);
  } finally {
    view.unmount();
    stopWatching();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// The same answer from elsewhere in the list layout, with the Inbox's keys mounted as well: the
// card hands the focus to its own row, which the Inbox keeps in its place with the record, so the
// Inbox's `j` steps from there onto the next row, as it does from any row, and nothing scrolls.
// The held row leaves once the focus has left it.
test("in the list, an ask answered elsewhere under the reader's focus keeps it on the ask's own row, and j then focuses the next row", async () => {
  const user = userEvent.setup();
  const askA = issueAsk({ id: "ask-a" });
  const askB = issueAsk({
    id: "ask-b",
    issue: { assignee: "alice", key: "CORE-2", title: "Other issue" },
    issue_key: "CORE-2",
    question: "Which format?",
  });
  const askC = issueAsk({
    id: "ask-c",
    issue: { assignee: "alice", key: "CORE-3", title: "Third issue" },
    issue_key: "CORE-3",
    question: "Which owner?",
  });
  const answeredB: InboxRow = {
    ...askB,
    answer: { at: "2026-09-11T03:00:00Z", selected: [], text: "JSON, always.", user: "bob" },
    state: "answered",
  };
  let threadB = askB;
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([askA, askB, askC]);
  const getAsk = spyOn(api, "getAsk").mockImplementation(async (id: string) => ({
    ask: id === askB.id ? threadB : id === askC.id ? askC : askA,
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  }));
  const scrolls: WatchedScroll[] = [];
  const stopWatching = watchScrolls((scroll) => scrolls.push(scroll));
  const { queryClient, unmount } = renderInbox("/", { pane: false });

  try {
    const card = await screen.findByTestId("ask-ask-b");
    const row = card.closest<HTMLElement>("[data-inbox-row]");
    if (row === null) throw new Error("ask-b row missing");
    const field = within(card).getByLabelText("Your answer");
    await user.click(field);
    await afterFrameAndTasks();
    expect(field).toHaveFocus();

    // Bob answers it in his own tab: the server drops it from the inbox and the thread records
    // the answer, and the card swaps to its record with the focus in its form.
    threadB = answeredB;
    await act(async () => {
      queryClient.setQueryData<InboxRow[]>(["inbox"], [askA, askC]);
      await queryClient.invalidateQueries({ queryKey: ["ask-thread", "ask-b"] });
    });
    const kept = await screen.findByTestId("ask-ask-b");
    expect(await within(kept).findByText("JSON, always.")).toBeTruthy();
    expect(field).not.toBeInTheDocument();
    await afterFrameAndTasks();
    expect(row).toHaveFocus();
    expect(rowIds()).toEqual(["ask-a", "ask-b", "ask-c"]);
    expect(scrolls).toEqual([]);

    await user.keyboard("j");
    expect(shortRow("ask-c")).toHaveFocus();
    await waitFor(() => expect(rowIds()).toEqual(["ask-a", "ask-c"]));
    expect(scrolls).toEqual([]);
  } finally {
    unmount();
    stopWatching();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("the reader's own answer leaves the Inbox on the next read, even though their focus and pointer were on the row", async () => {
  const user = userEvent.setup();
  const askA = issueAsk({ id: "ask-a" });
  const askB = issueAsk({
    id: "ask-b",
    issue: { assignee: "alice", key: "CORE-2", title: "Other issue" },
    issue_key: "CORE-2",
    options: [{ label: "Ship" }, { label: "Hold" }],
    question: "Which format?",
  });
  let inboxRows = [askA, askB];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => inboxRows);
  const getAsk = spyOn(api, "getAsk").mockImplementation(async (id: string) => ({
    ask: id === askA.id ? askA : askB,
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  }));
  const answerAsk = spyOn(api, "answerAsk").mockImplementation(async () => {
    inboxRows = [askA];
    return {
      ...askB,
      answer: { at: "2026-09-11T03:00:00Z", selected: ["Ship"], text: "", user: "alice" },
      state: "answered",
    };
  });
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const view = render(
    <MemoryRouter>
      <QueryClientProvider client={queryClient}>
        <Inbox pane={false} />
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    const card = await screen.findByTestId("ask-ask-b");
    const row = card.closest<HTMLElement>("[data-inbox-row]");
    if (row === null) throw new Error("ask-b row missing");
    const preceding = document.querySelector<HTMLElement>('[data-inbox-row="ask-a"]');
    if (preceding === null) throw new Error("The preceding row was not drawn");
    const precedingControl = focusableIn(preceding)
      .filter((control) => !takesText(control))
      .at(-1);
    expect(precedingControl).toBeDefined();
    // user-event's hover sends a fixed mouse sequence; the row's hold reads this pointerover alone.
    fireEvent.pointerOver(row);
    await user.click(await within(card).findByRole("radio", { name: "Ship" }));
    const answer = within(card).getByRole("button", { name: "Answer" });
    answer.focus();
    await user.click(answer);

    await waitFor(() => expect(screen.queryByTestId("ask-ask-b")).not.toBeInTheDocument());
    expect(screen.getByTestId("ask-ask-a")).toBeTruthy();
    await waitFor(() => expect(precedingControl).toHaveFocus());
    expect(answerAsk).toHaveBeenCalledTimes(1);
  } finally {
    view.unmount();
    answerAsk.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("in the list, the reader's own answer hands the focus to the first control of the row now in the answered row's place", async () => {
  const user = userEvent.setup();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?", {
    options: [{ label: "Ship" }],
  });
  const next = inboxIssue("ask-b", "CORE-2", "Which format?");
  const inserted = inboxIssue("ask-c", "CORE-3", "Which replacement?");
  const read = Promise.withResolvers<InboxRow[]>();
  const getInbox = spyOn(api, "getInbox")
    .mockResolvedValueOnce([first, next])
    .mockReturnValue(read.promise);
  const getAsk = mockAskReads([first, next, inserted]);
  const answerAsk = spyOn(api, "answerAsk").mockResolvedValue({
    ...first,
    answer: { at: "2026-09-11T03:00:00Z", selected: ["Ship"], text: "", user: "alice" },
    state: "answered",
  });
  const { unmount } = renderInbox("/", { pane: false });
  try {
    await waitFor(() => expect(rowIds()).toEqual([first.id, next.id]));
    const card = within(screen.getByTestId("ask-ask-a"));
    await user.click(await card.findByRole("radio", { name: "Ship" }));
    const send = card.getByRole<HTMLButtonElement>("button", { name: "Answer" });
    act(() => send.focus());
    await user.keyboard("{Enter}");

    await waitFor(() => expect(getInbox).toHaveBeenCalledTimes(2));
    expect(rowIds()).toEqual([first.id, next.id]);
    expect(heldNotDisabled(send, "Answer")).toBe(true);
    expect(send).toHaveFocus();

    await act(async () => read.resolve([inserted]));
    await screen.findByTestId("ask-ask-c");
    await waitFor(() => expect(within(shortRow(inserted.id)).getByRole("checkbox")).toHaveFocus());
    expect(rowIds()).toEqual([inserted.id]);
    expect(getInbox).toHaveBeenCalledTimes(2);
    expect(answerAsk).toHaveBeenCalledTimes(1);
  } finally {
    unmount();
    answerAsk.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("a row whose answer the server refused is held under the reader's focus when the server drops it, though an earlier answer of theirs to it landed", async () => {
  const user = userEvent.setup();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?");
  const second = inboxIssue("ask-b", "CORE-2", "Which format?");
  let served = [first, second];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads([first, second]);
  const answerAsk = spyOn(api, "answerAsk")
    .mockImplementationOnce(async () => {
      served = [first];
      return {
        ...second,
        answer: { at: "2026-09-11T03:00:00Z", selected: [], text: "JSON", user: "alice" },
        state: "answered",
      };
    })
    .mockRejectedValueOnce(new ApiError(409, { code: "ISSUE_CLOSED", error: "CORE-2 is closed" }));
  const { queryClient, unmount } = renderInbox("/", { pane: false });
  const answer = async () => {
    const card = within(await screen.findByTestId("ask-ask-b"));
    const field = card.getByLabelText("Your answer");
    await user.click(field);
    await user.paste("JSON");
    await user.click(card.getByRole("button", { name: "Answer" }));
    return { card, field };
  };
  try {
    await answer();
    await waitFor(() => expect(rowIds()).toEqual([first.id]));

    served = [first, second];
    await act(async () => queryClient.invalidateQueries({ queryKey: ["inbox"] }));
    const { card, field } = await answer();
    expect(await card.findByRole("alert")).toBeInTheDocument();
    expect(answerAsk).toHaveBeenCalledTimes(2);
    const row = field.closest("[data-inbox-row]");
    act(() => field.focus());

    served = [first];
    await act(async () => queryClient.invalidateQueries({ queryKey: ["inbox"] }));
    await afterFrameAndTasks();
    expect(rowIds()).toEqual([first.id, second.id]);
    expect(screen.getByTestId("ask-ask-b").closest("[data-inbox-row]")).toBe(row);
    expect(field).toHaveFocus();
  } finally {
    unmount();
    answerAsk.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test.each(["Answer", "Reply"] as const)(
  "a focused drawer %s keeps its row, form, draft and focus when a read omits the row before the write is refused",
  async (action) => {
    const user = userEvent.setup();
    const ask = inboxIssue(
      "ask-a",
      "CORE-1",
      "Which approach?",
      action === "Reply"
        ? {
            answer: { at: "2026-09-11T03:00:00Z", selected: [], text: "Ship it.", user: "bob" },
            state: "answered",
          }
        : {}
    );
    const next = inboxIssue("ask-b", "CORE-2", "Which format?");
    const thread = replyRow(ask.id, {
      issue: { key: "CORE-1", title: "First issue" },
      kind: "ask",
      ref: "/issues/CORE-1/asks/ask-a",
      subject: ask.question,
    });
    const id = action === "Answer" ? ask.id : `reply:${ask.id}`;
    const rows = action === "Answer" ? [ask, next] : [next];
    const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
    const getAsk = mockAskReads([ask, next]);
    const getIssue = mockIssueReads();
    const listMyReplies = spyOn(api, "listMyReplies").mockResolvedValue(
      threadsAnswer(action === "Reply" ? [thread] : [])
    );
    const refusal = Promise.withResolvers<never>();
    const answerAsk = spyOn(api, "answerAsk").mockReturnValue(refusal.promise);
    const createComment = spyOn(api, "createComment").mockReturnValue(refusal.promise);
    const write = action === "Answer" ? answerAsk : createComment;
    const { queryClient, unmount } = renderInbox("/?group=none", { pane: false });
    try {
      await waitFor(() => expect(rowIds()).toEqual([id, next.id]));
      const row = shortRow(id);
      const fieldName = action === "Answer" ? "Your answer" : "Reply";
      const field = await within(row).findByRole("textbox", { name: fieldName });
      await user.click(field);
      await user.paste("Keep this draft visible.");
      const send = within(row).getByRole<HTMLButtonElement>("button", { name: action });
      const form = send.closest("form");
      if (form === null) throw new Error(`${action} form missing`);
      act(() => send.focus());
      await user.keyboard("{Enter}");
      await waitFor(() => expect(write).toHaveBeenCalledTimes(1));
      const busy = action === "Answer" ? "Answering…" : "Replying…";
      expect(heldNotDisabled(send, busy)).toBe(true);
      expect(send).toHaveFocus();

      // The other row's new words prove the read was drawn while the POST still waits.
      getInbox.mockResolvedValue([{ ...next, question: "Which format after the read?" }]);
      listMyReplies.mockResolvedValue(threadsAnswer([]));
      await act(async () => queryClient.invalidateQueries());
      await within(shortRow(next.id)).findByText("Which format after the read?");
      expect(rowIds()).toEqual([id, next.id]);
      expect(shortRow(id)).toBe(row);
      expect(row).toContainElement(form);
      expect(within(form).getByRole("textbox", { name: fieldName })).toBe(field);
      expect(field).toHaveValue("Keep this draft visible.");
      expect(heldNotDisabled(send, busy)).toBe(true);
      expect(send).toHaveFocus();

      await act(async () => {
        refusal.reject(new ApiError(400, { error: "Dispatch refused this send." }));
        await refusal.promise.catch(() => undefined);
      });
      expect(await within(form).findByRole("alert")).toHaveTextContent(
        action === "Answer" ? "Could not save your answer." : "Could not post your reply."
      );
      await afterFrameAndTasks();
      expect(rowIds()).toEqual([id, next.id]);
      expect(shortRow(id)).toBe(row);
      expect(row).toContainElement(form);
      expect(within(form).getByRole("textbox", { name: fieldName })).toBe(field);
      expect(field).toHaveValue("Keep this draft visible.");
      expect(within(form).getByRole("button", { name: action })).toBe(send);
      expect(send).toHaveFocus();
      expect(within(form).getByRole("button", { name: "Retry" })).toBeInTheDocument();
    } finally {
      unmount();
      createComment.mockRestore();
      answerAsk.mockRestore();
      listMyReplies.mockRestore();
      getIssue.mockRestore();
      getAsk.mockRestore();
      getInbox.mockRestore();
    }
  }
);

test.each([false, true])(
  "a later refused Decline keeps its row, dialog, note and focus when the earlier Answer's read drops the ask (pane=%s)",
  async (pane) => {
    const width = movableReadingPaneWidth(1440);
    const user = userEvent.setup();
    const first = inboxIssue("ask-a", "CORE-1", "Which approach?", {
      options: [{ label: "Ship" }],
    });
    const second = inboxIssue("ask-b", "CORE-2", "Which format?");
    const response = Promise.withResolvers<InboxRow>();
    const refusal = Promise.withResolvers<never>();
    const read = Promise.withResolvers<InboxRow[]>();
    const getInbox = spyOn(api, "getInbox")
      .mockResolvedValueOnce([first, second])
      .mockReturnValue(read.promise);
    const getAsk = mockAskReads([first, second]);
    const getIssue = mockIssueReads();
    const answerAsk = spyOn(api, "answerAsk").mockReturnValue(response.promise);
    const declineAsk = spyOn(api, "declineAsk").mockReturnValue(refusal.promise);
    const { unmount } = renderInbox("/?item=ask-a", { pane });
    try {
      const card = within(await screen.findByTestId("ask-ask-a"));
      await user.click(await card.findByRole("radio", { name: "Ship" }));
      await user.click(card.getByRole("button", { name: "Answer" }));
      await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(1));
      // Decline to answer is the card's menu's.
      await user.click(card.getByRole("button", { name: "More actions" }));
      await user.click(await screen.findByRole("menuitem", { name: "Decline to answer" }));
      const dialog = screen.getByRole("dialog", { name: "Decline to answer" });
      const note = within(dialog).getByLabelText("Note (optional)");
      await user.type(note, "Not mine to decide.");
      const decline = within(dialog).getByRole("button", { name: "Decline to answer" });
      act(() => decline.focus());
      await user.keyboard("{Enter}");
      await waitFor(() => expect(declineAsk).toHaveBeenCalledTimes(1));

      await act(async () => {
        response.resolve({
          ...first,
          answer: { at: "2026-09-11T03:00:00Z", selected: ["Ship"], text: "", user: "alice" },
          state: "answered",
        });
        await response.promise;
      });
      await waitFor(() => expect(getInbox).toHaveBeenCalledTimes(2));
      await act(async () => {
        refusal.reject(new ApiError(409, { code: "ASK_CLOSED", error: "This ask is answered." }));
        await refusal.promise.catch(() => undefined);
      });
      expect(await within(dialog).findByRole("alert")).toHaveTextContent("This ask is answered.");

      await act(async () => read.resolve([second]));
      await afterFrameAndTasks();
      await afterFrameAndTasks();
      expect(rowIds()).toEqual([first.id, second.id]);
      expect(screen.getByRole("dialog", { name: "Decline to answer" })).toBe(dialog);
      expect(note).toHaveValue("Not mine to decide.");
      expect(within(dialog).getByRole("alert")).toHaveTextContent("This ask is answered.");
      expect(decline).toHaveFocus();
      expect(answerAsk).toHaveBeenCalledTimes(1);
      expect(declineAsk).toHaveBeenCalledTimes(1);

      await user.click(within(dialog).getByRole("button", { name: "Cancel" }));
      await waitFor(() => expect(rowIds()).toEqual([second.id]));
      expect(screen.queryByRole("dialog", { name: "Decline to answer" })).not.toBeInTheDocument();
    } finally {
      unmount();
      declineAsk.mockRestore();
      answerAsk.mockRestore();
      getAsk.mockRestore();
      getInbox.mockRestore();
      getIssue.mockRestore();
      width.restore();
    }
  }
);

test("a later refused Retry of an older question back does not inherit an Answer's success, even at the same clock time", async () => {
  setSystemTime(new Date("2026-09-11T02:00:00Z"));
  const user = userEvent.setup();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?", {
    options: [{ label: "Ship" }],
  });
  const second = inboxIssue("ask-b", "CORE-2", "Which format?");
  const response = Promise.withResolvers<InboxRow>();
  const refusal = Promise.withResolvers<Comment>();
  const retried = Promise.withResolvers<Comment>();
  const read = Promise.withResolvers<InboxRow[]>();
  const getInbox = spyOn(api, "getInbox")
    .mockResolvedValueOnce([first, second])
    .mockReturnValue(read.promise);
  const getAsk = mockAskReads([first, second]);
  const answerAsk = spyOn(api, "answerAsk").mockReturnValue(response.promise);
  const createComment = spyOn(api, "createComment")
    .mockReturnValueOnce(refusal.promise)
    .mockReturnValueOnce(retried.promise);
  const { unmount } = renderInbox("/", { pane: false });
  try {
    const card = within(await screen.findByTestId("ask-ask-a"));
    await user.click(card.getByLabelText("Your answer"));
    await user.paste("Which shipment?");
    // Ask back is the card's menu's; the split button's action then reads Ask back.
    await user.click(card.getByRole("button", { name: "More actions" }));
    await user.click(await screen.findByRole("menuitem", { name: "Ask back" }));
    await user.click(card.getByRole("button", { name: "Ask back" }));
    await waitFor(() => expect(createComment).toHaveBeenCalledTimes(1));
    await act(async () => {
      refusal.reject(new ApiError(400, { error: "Dispatch refused this comment." }));
      await refusal.promise.catch(() => undefined);
    });
    const alert = await card.findByRole("alert");
    expect(alert).toHaveTextContent("Could not send your clarification.");
    // Answer instead is the card's menu's; the split button's action then reads Answer again.
    await user.click(card.getByRole("button", { name: "More actions" }));
    await user.click(await screen.findByRole("menuitem", { name: "Answer instead" }));
    await user.click(card.getByRole("radio", { name: "Ship" }));
    await user.click(card.getByRole("button", { name: "Answer" }));
    await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(1));
    await act(async () => {
      response.resolve({
        ...first,
        answer: { at: "2026-09-11T03:00:00Z", selected: ["Ship"], text: "", user: "alice" },
        state: "answered",
      });
      await response.promise;
    });
    await waitFor(() => expect(getInbox).toHaveBeenCalledTimes(2));
    await card.findByRole("button", { name: "Answer" });
    const retry = within(alert).getByRole("button", { name: "Retry" });
    act(() => retry.focus());
    await user.keyboard("{Enter}");
    await waitFor(() => expect(createComment).toHaveBeenCalledTimes(2));
    const field = card.getByLabelText("Your answer");
    act(() => field.focus());
    await act(async () => {
      retried.reject(new ApiError(400, { error: "Dispatch refused this comment again." }));
      await retried.promise.catch(() => undefined);
    });
    await card.findByRole("alert");
    await act(async () => read.resolve([second]));
    await afterFrameAndTasks();
    await afterFrameAndTasks();
    expect(rowIds()).toEqual([first.id, second.id]);
    expect(card.getByRole("alert")).toHaveTextContent("Could not send your clarification.");
    expect(card.getByRole("button", { name: "Retry" })).toBeInTheDocument();
    expect(field).toHaveFocus();
    expect(createComment.mock.calls.map(([issue, input]) => [issue, input])).toEqual([
      ["CORE-1", { ask_id: first.id, body: "Which shipment?" }],
      ["CORE-1", { ask_id: first.id, body: "Which shipment?" }],
    ]);
  } finally {
    unmount();
    createComment.mockRestore();
    answerAsk.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    setSystemTime();
  }
});

test("a live read removes an own Answer's list row before its committed response arrives, but holds the pane's Send and then hands focus on once", async () => {
  const width = movableReadingPaneWidth(1440);
  const user = userEvent.setup();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?", {
    options: [{ label: "Ship" }],
  });
  const next = inboxIssue("ask-b", "CORE-2", "Which format?");
  let served = [first, next];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads([first, next]);
  const getIssue = mockIssueReads();
  const response = Promise.withResolvers<InboxRow>();
  const answerAsk = spyOn(api, "answerAsk").mockReturnValue(response.promise);
  const { queryClient, unmount } = renderInbox("/?item=ask-a");
  const moves = watchMoves();
  try {
    const card = within(await screen.findByTestId("ask-ask-a"));
    await user.click(await card.findByRole("radio", { name: "Ship" }));
    const send = card.getByRole<HTMLButtonElement>("button", { name: "Answer" });
    act(() => send.focus());
    await user.keyboard("{Enter}");
    await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(1));
    // No optimistic removal: the read still lists the ask while the POST is out.
    expect(rowIds()).toEqual([first.id, next.id]);
    expect(heldNotDisabled(send, "Answering…")).toBe(true);
    expect(send).toHaveFocus();

    served = [{ ...next, question: "Which format after the commit?" }];
    await act(async () => queryClient.refetchQueries({ queryKey: ["inbox"] }));
    await within(shortRow(next.id)).findByText("Which format after the commit?");
    expect(rowIds()).toEqual([next.id]);
    expect(address()).toBe("/?item=ask-a");
    expect(card.getByRole("button", { name: "Answering…" })).toBe(send);
    expect(heldNotDisabled(send, "Answering…")).toBe(true);
    expect(send).toHaveFocus();
    expect(
      moves.focused.filter(({ target }) => target === screen.getByTestId("inbox-pane-scroller"))
    ).toEqual([]);

    await act(async () => {
      response.resolve({
        ...first,
        answer: { at: "2026-09-11T03:00:00Z", selected: ["Ship"], text: "", user: "alice" },
        state: "answered",
      });
      await response.promise;
    });
    await screen.findByTestId("ask-ask-b");
    const scroller = screen.getByTestId("inbox-pane-scroller");
    await waitFor(() => expect(scroller).toHaveFocus());
    expect(address()).toBe("/?item=ask-b");
    expect(rowIds()).toEqual([next.id]);
    expect(moves.focused.filter(({ target }) => target === scroller)).toEqual([
      { options: { preventScroll: true }, target: scroller },
    ]);
    expect(moves.scrolled).not.toContain(scroller);
  } finally {
    unmount();
    moves.restore();
    answerAsk.mockRestore();
    getIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    width.restore();
  }
});

test.each([
  { movesFocus: false, name: "focuses the next pane scroller without scrolling it" },
  { movesFocus: true, name: "leaves focus on the control the reader moved to" },
])("in the reading column an own Send $name", async ({ movesFocus }) => {
  const width = movableReadingPaneWidth(1440);
  const user = userEvent.setup();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?", {
    options: [{ label: "Ship" }, { label: "Hold" }],
  });
  const next = inboxIssue("ask-b", "CORE-2", "Which format?");
  const read = Promise.withResolvers<InboxRow[]>();
  const getInbox = spyOn(api, "getInbox")
    .mockResolvedValueOnce([first, next])
    .mockReturnValue(read.promise);
  const getAsk = mockAskReads([first, next]);
  const getIssue = mockIssueReads();
  const answerAsk = spyOn(api, "answerAsk").mockResolvedValue({
    ...first,
    answer: { at: "2026-09-11T03:00:00Z", selected: ["Ship"], text: "", user: "alice" },
    state: "answered",
  });
  const { unmount } = renderInbox("/?item=ask-a");
  const moves = watchMoves();
  try {
    const card = within(await screen.findByTestId("ask-ask-a"));
    await user.click(await card.findByRole("radio", { name: "Ship" }));
    const send = card.getByRole("button", { name: "Answer" });
    act(() => send.focus());
    await user.keyboard("{Enter}");
    await waitFor(() => expect(getInbox).toHaveBeenCalledTimes(2));
    expect(address()).toBe("/?item=ask-a");
    expect(send).toHaveFocus();

    const elsewhere = screen.getByRole("button", { name: "History back" });
    if (movesFocus) act(() => elsewhere.focus());
    await act(async () => read.resolve([next]));
    await screen.findByTestId("ask-ask-b");
    const scroller = screen.getByTestId("inbox-pane-scroller");
    await waitFor(() => expect(movesFocus ? elsewhere : scroller).toHaveFocus());
    expect(address()).toBe("/?item=ask-b");
    expect(moves.focused.filter(({ target }) => target === scroller)).toEqual(
      movesFocus ? [] : [{ options: { preventScroll: true }, target: scroller }]
    );
    expect(moves.scrolled).not.toContain(scroller);
  } finally {
    unmount();
    moves.restore();
    answerAsk.mockRestore();
    getIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    width.restore();
  }
});

/** How many rows the list holds as X is sent: X alone (`one row`), or X and the other row Y
 *  (`two rows`). */
type OwnSendSize = "one row" | "two rows";

/** An own Send on row X, alone in the list or beside the other row Y (`size`), its write held
 *  until `land`: an own Answer on the ask X, or an own Reply on X, the thread of an answered ask.
 *  `layout` is where it is sent from: the reading column beside the list from 1280 px (`column`),
 *  or the reading view a pick of X opens in the list's place below that width (`view`). The case
 *  puts up its own `getInbox` and `listMyReplies` from what Dispatch lists at first (`asks`,
 *  `threads`) before `render`, which draws the Inbox, inside the page's `main` where `main` says
 *  (`renderInbox`); `withoutX` is what Dispatch lists once X has left. `pickAndSend` waits for the
 *  rows in the list, picks X and sends from its column or view, and answers the rows listed before
 *  that pick. `restore` unmounts the Inbox first. */
function heldOwnSend(
  send: "Answer" | "Reply",
  layout: "column" | "view" = "column",
  size: OwnSendSize = "two rows"
) {
  const user = userEvent.setup();
  const narrow = layout === "column" ? widenToReadingPane() : () => {};
  const asked = inboxIssue("ask-a", "CORE-1", "Which approach?", {
    options: [{ label: "Ship" }],
  });
  const next = inboxIssue("ask-b", "CORE-2", "Which format?");
  const settled = issueAsk({
    answer: { at: "2026-09-11T03:00:00Z", selected: [], text: "Ship it.", user: "bob" },
    id: "ask-done",
    issue: { assignee: "bob", key: "CORE-3", title: "Bob's issue" },
    issue_key: "CORE-3",
    question: "Which approach?",
    state: "answered",
  });
  const thread = replyRow("ask-done", {
    issue: { key: "CORE-3", title: "Bob's issue" },
    kind: "ask",
    ref: "/issues/CORE-3/asks/ask-done",
    subject: "Which approach?",
  });
  const sent = send === "Answer" ? asked.id : "reply:ask-done";
  const getAsk = mockAskReads([asked, next, settled]);
  const getIssue = mockIssueReads();
  const answer = Promise.withResolvers<InboxRow>();
  const answerAsk = spyOn(api, "answerAsk").mockReturnValue(answer.promise);
  const reply = Promise.withResolvers<Comment>();
  const createComment = spyOn(api, "createComment").mockReturnValue(reply.promise);
  let unmount = () => {};
  const withoutX = size === "two rows" ? [next] : [];
  return {
    asks: send === "Answer" ? [asked, ...withoutX] : withoutX,
    land: async () => {
      if (send === "Answer") {
        answer.resolve({
          ...asked,
          answer: { at: "2026-09-11T03:00:00Z", selected: ["Ship"], text: "", user: "alice" },
          state: "answered",
        });
        await answer.promise;
      } else {
        reply.resolve(postedComment("CORE-3", "ask-done", "Thanks, shipping it."));
        await reply.promise;
      }
    },
    next,
    pickAndSend: async (): Promise<string[]> => {
      if (layout === "column") await screen.findByTestId("inbox-pane");
      await waitFor(() => {
        expect(rowIds()).toContain(sent);
        if (size === "two rows") expect(rowIds()).toContain("ask-b");
      });
      const listed = rowIds();
      await user.click(shortRow(sent));
      await waitFor(() => expect(selectedIds()).toEqual([sent]));
      const pane = within(await screen.findByTestId("inbox-pane"));
      if (send === "Answer") {
        await user.click(await pane.findByRole("radio", { name: "Ship" }));
        await user.click(pane.getByRole("button", { name: "Answer" }));
        await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(1));
      } else {
        await user.click(await pane.findByRole("textbox", { name: "Reply" }));
        await user.paste("Thanks, shipping it.");
        await user.click(pane.getByRole("button", { name: "Reply" }));
        await waitFor(() => expect(createComment).toHaveBeenCalledTimes(1));
      }
      return listed;
    },
    render: ({ main = false }: { main?: boolean } = {}) => {
      const rendered = renderInbox("/", { main });
      unmount = rendered.unmount;
      return rendered.queryClient;
    },
    restore: () => {
      unmount();
      narrow();
      createComment.mockRestore();
      answerAsk.mockRestore();
      getIssue.mockRestore();
      getAsk.mockRestore();
    },
    sent,
    threads: send === "Reply" ? [thread] : [],
    user,
    withoutX,
  };
}

// An own Answer, or an own Reply on an ask's thread, sent from the column, whose row the list holds
// past a live read once the reader has picked another row, keeps that row when the reader picks it
// again: the write is still out, so the row stays where they saw it, with the focus the click gave
// it, until the write lands. It then follows the read, and the focus goes to the column's own focus
// stop rather than to the body.
test.each(["Answer", "Reply"] as const)(
  "an own %s's row the list held past a live read stays listed when the reader picks it again, until its write lands",
  async (send) => {
    const own = heldOwnSend(send);
    const { next, sent, user } = own;
    let served = own.asks;
    const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
    const listMyReplies = spyOn(api, "listMyReplies").mockResolvedValue(threadsAnswer(own.threads));
    const queryClient = own.render();
    try {
      const listed = await own.pickAndSend();

      await user.click(shortRow("ask-b"));
      await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
      served = [{ ...next, question: "Which format after the commit?" }];
      listMyReplies.mockResolvedValue(threadsAnswer([]));
      await act(async () => {
        await queryClient.invalidateQueries();
      });
      await within(shortRow("ask-b")).findByText("Which format after the commit?");
      expect(rowIds()).toEqual(listed);

      await user.click(shortRow(sent));
      await afterFrameAndTasks();
      expect(rowIds()).toEqual(listed);
      expect(selectedIds()).toEqual([sent]);
      expect(shortRow(sent)).toHaveFocus();

      await act(own.land);
      await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
      await afterFrameAndTasks();
      expect(rowIds()).toEqual(["ask-b"]);
      expect(within(screen.getByTestId("inbox-pane")).getByTestId("ask-ask-b")).toBeTruthy();
      expect(screen.getByTestId("inbox-pane-scroller")).toHaveFocus();
    } finally {
      own.restore();
      listMyReplies.mockRestore();
      getInbox.mockRestore();
    }
  }
);

/** A step of the reader's after an own Send from row X in the reading column or view, its write
 *  held: a pick of the other row Y; a way back to X, a pick of its row or Escape from its pane;
 *  below 1280 px, Back to the Inbox list from X's reading view (`Back`); a live read that leaves
 *  X out; and the write's answer, at which the server drops nothing itself (`land`), or whose
 *  read-back leaves X out as the server's own dismissal at the write does (`land dropping X`), or
 *  whose read-back is held (`answer`) until it answers without X (`read-back dropping X`). */
type OwnSendStep =
  | "pick Y"
  | "pick X"
  | "Escape"
  | "Back"
  | "read"
  | "land"
  | "land dropping X"
  | "answer"
  | "read-back dropping X";

/** Whether `step` brings a read that leaves X out. */
function readDropsX(step: OwnSendStep): boolean {
  return step === "read" || step === "land dropping X" || step === "read-back dropping X";
}

/** What the rules say a step of an order leaves (`ownSendListing`), for a way back to X what the
 *  reader does at it, for a read taken in after a press where that press goes down, and whether
 *  the reader's hand is where their own press between the rows put it. */
interface OwnSendAfter {
  /** Whether the list holds X, or `"either"` where the rules allow both: X the only row, under the
   *  reader's hand at a read once the write has answered (`ownSendListing`). */
  readonly listed: boolean | "either";
  /** For a way back to X, what the reader does: `"taken"`, they come back to X's row; `"nothing"`,
   *  they press Escape in X's column once X's row has gone, which finds no row to go back to and
   *  does nothing; `"no input"`, the way back is none the reader can make, so they press nothing.
   *  Each of the last two leaves the focus where it was and the list as it was. Absent for every
   *  other step. */
  readonly back?: "taken" | "nothing" | "no input";
  /** For a read the list takes in after a press (`after a press`), where the press goes down
   *  (`pressOverList`): `"on a row"`, on the row that holds the focus; `"between rows"`, on the
   *  rows' root. Absent for every step with no press. */
  readonly press?: "on a row" | "between rows";
  /** Whether the reader's hand is on the press's own spot, where their own press between the rows
   *  put the focus (`pressOverList`), and no step of theirs has moved it since: a pick, or a way
   *  back to X's row. */
  readonly atPress: boolean;
}

/** What the rules say each step of `order` leaves with the list of `size`, sent from X's reading
 *  column or view (`layout`) and its reads taken in by `timing`, or null for an order in which the
 *  read-back answers before the write it reads back. Before the read the list holds X. At the
 *  read, X leaves while the column or the reading view shows it; while it shows Y, or nothing
 *  once Back has closed X's reading view, the list keeps X past the read, and from then on until
 *  the write answers, whichever row the reader picks. Once the write has answered and the read has
 *  left X out, X is gone, but for the hand rule beside the read: the reader's hand keeps X where
 *  its band holds another row, and with X the only row the rules allow either outcome (`"either"`):
 *  the hand keeps X, or X leaves with its band. The first read after the write's answer, its
 *  read-back, leaves X out whoever's hand is on it. The reader's hand is where their focus is: the
 *  pane, or the row they came to; a pick of Y puts it on Y's row and the column on Y. A pick of X
 *  comes back to X's row while the list holds it; with the row gone there is nothing to click.
 *  Escape comes back to X's row only from X's pane, while the list holds the row. From the pane
 *  with the row gone and the write out, the column still shows X (`ownSendHeld`), and Escape finds
 *  no row to go back to. Elsewhere Escape is no way back to X, so the reader presses nothing: with
 *  the write answered and the row gone the column shows Y, whose row Escape would come back to,
 *  with the hand on Y's row Escape would clear the focus, and from the spot a press between the
 *  rows put the hand on, it has no row or column to go back from. Back comes before every read
 *  that leaves X out, so the list holds X then: it closes the view, which then shows nothing, and
 *  the return to the list puts the reader's hand on X's row. After a press (`after a press`), the
 *  list takes in every read but the answer whose read-back it holds (`answer`) after a press of
 *  the reader's, made while the list is in sight, beside the column or once Back has closed the
 *  view, and holds a row (`press`): on the row the hand is on, Y's, or X's while the list holds
 *  it, where the hand stays; else between the rows, which takes the hand off the pane, or off
 *  wherever the focus went as X's row left, and puts it on the press's own spot, where
 *  `pressOverList` says that press puts the focus (`atPress`). */
function ownSendListing(
  order: readonly OwnSendStep[],
  size: OwnSendSize,
  layout: "column" | "view",
  timing: OwnSendTiming
): OwnSendAfter[] | null {
  let hand: "pane" | "X" | "Y" | "press's spot" = "pane";
  let shown: "X" | "Y" | undefined = "X";
  let inSight = layout === "column";
  let read = false;
  let kept = false;
  let underHand: boolean | "either" = false;
  let landed = false;
  const listed = (): boolean | "either" => !read || (landed ? underHand : kept);
  const after: OwnSendAfter[] = [];
  for (const step of order) {
    let back: OwnSendAfter["back"];
    let press: OwnSendAfter["press"];
    // The press goes down before the step's read answers, on the list as the last step left it.
    if (
      timing === "after a press" &&
      (step === "land" || readDropsX(step)) &&
      inSight &&
      (size === "two rows" || listed() === true)
    ) {
      press = hand === "Y" || (hand === "X" && listed() === true) ? "on a row" : "between rows";
      if (press === "between rows") hand = "press's spot";
    }
    if (step === "pick Y") {
      hand = "Y";
      shown = "Y";
      underHand = false;
    } else if (step === "pick X") {
      back = listed() ? "taken" : "no input";
    } else if (step === "Escape") {
      back = hand !== "pane" ? "no input" : listed() ? "taken" : landed ? "no input" : "nothing";
    } else if (step === "Back") {
      hand = "X";
      shown = undefined;
      inSight = true;
    } else if (step === "read") {
      read = true;
      // A write answered first, its read-back still listing X, left X a plain row: a hand keeps it
      // where its band holds another row, and with X the only row either outcome stands.
      if (landed) underHand = hand !== "X" ? false : size === "two rows" ? true : "either";
      else kept = shown !== "X";
    } else if (step === "land" || step === "answer") {
      landed = true;
    } else {
      if (step === "read-back dropping X" && !landed) return null;
      read = true;
      landed = true;
    }
    if (back === "taken") {
      hand = "X";
      shown = "X";
    }
    after.push({
      atPress: hand === "press's spot",
      listed: listed(),
      ...(back === undefined ? {} : { back }),
      ...(press === undefined ? {} : { press }),
    });
  }
  return after;
}

/** The ways the write's answer and the reads around it go, each mixed in with the reader's steps:
 *  a live read and a write's answer at which the server drops nothing itself, a write's answer
 *  whose read-back is the read that leaves X out, and that read-back held past the answer. */
const OWN_SEND_ENDS = [
  ["read", "land"],
  ["land dropping X"],
  ["answer", "read-back dropping X"],
] as const satisfies readonly (readonly OwnSendStep[])[];

/** Both sizes of the list as X is sent (`OwnSendSize`). */
const OWN_SEND_SIZES = ["one row", "two rows"] as const satisfies readonly OwnSendSize[];

/** How a table of own Sends has the list take in each read: as it settles (`at once`); by a commit
 *  after it settled, the pointer travelling over the list meanwhile, the motion hold keeping the
 *  old rows until the pointer leaves (`later`, `travelOverList`); or by a commit a task after the
 *  reader lets go of a press they made on the list during that travel and held until the read
 *  settled, the hold keeping the old rows through the press (`after a press`, `pressOverList`,
 *  which says where that press goes down and where it puts the focus). */
type OwnSendTiming = "at once" | "later" | "after a press";

/** Every timing of the list's reads (`OwnSendTiming`). */
const OWN_SEND_TIMINGS = [
  "at once",
  "later",
  "after a press",
] as const satisfies readonly OwnSendTiming[];

/** Holds the list's reads as `timing` says (`OwnSendTiming`), from before a read answers: by
 *  nothing (`at once`), by the pointer's travel over the list (`later`, `travelOverList`), or by a
 *  press during that travel (`after a press`, `pressOverList`). Answers the call that ends the
 *  hold, or null where nothing holds them. */
async function holdListReads(
  timing: OwnSendTiming,
  queryClient: QueryClient
): Promise<(() => Promise<void>) | null> {
  if (timing === "at once") return null;
  return timing === "later" ? travelOverList() : pressOverList(queryClient);
}

/** An order's case for a table of own Sends: the Send, the list's size as X is sent, how its reads
 *  are adopted, the order's title, the order, and what the rules say each step leaves
 *  (`ownSendListing`, from X's reading column or view as `layout` says); none for an order the
 *  rules exclude, nor for an order that picks Y where X is the only row. */
function ownSendCase(
  send: "Answer" | "Reply",
  layout: "column" | "view",
  size: OwnSendSize,
  timing: OwnSendTiming,
  order: readonly OwnSendStep[]
) {
  const after = ownSendListing(order, size, layout, timing);
  return after === null || (size === "one row" && order.includes("pick Y"))
    ? []
    : [[send, size, timing, order.join(", "), order, after] as const];
}

/** Every order of the reader's steps beside the column, each way back to X, with a pick of Y and
 *  without one, with what the rules say each step leaves (`ownSendListing`), for an own Answer and
 *  for an own Reply on an ask's thread, with each end of `OWN_SEND_ENDS`, X the only row or beside
 *  Y (`OWN_SEND_SIZES`): an order that picks Y runs only beside Y. Each order runs with each timing
 *  of `OWN_SEND_TIMINGS`: each read adopted as it settles (`at once`); adopted by a commit after it
 *  settled (`later`), the motion hold keeping the old rows meanwhile; and adopted a task after the
 *  reader lets go of a press they made on the list during that travel (`after a press`), the hold
 *  keeping the old rows through the press. That press goes down, and puts the focus, where
 *  `pressOverList` says (`OwnSendAfter.press`), and the focus stays there until the reader's next
 *  step moves it (`ownSendThrough`). */
const ownSendOrders = (["Answer", "Reply"] as const).flatMap((send) =>
  OWN_SEND_SIZES.flatMap((size) =>
    OWN_SEND_TIMINGS.flatMap((timing) =>
      OWN_SEND_ENDS.flatMap((ends) =>
        (["pick X", "Escape"] as const).flatMap((back) =>
          [
            ...permutations<OwnSendStep>([back, ...ends]),
            ...permutations<OwnSendStep>(["pick Y", back, ...ends]),
          ].flatMap((order) => ownSendCase(send, "column", size, timing, order))
        )
      )
    )
  )
);

/** Every order of the reader's steps below 1280 px, where X is sent from its reading view, with
 *  what the rules say each step leaves (`ownSendListing`), for an own Answer and for an own Reply
 *  on an ask's thread, with each end of `OWN_SEND_ENDS`, X the only row or beside Y
 *  (`OWN_SEND_SIZES`): the reader stays in the view, or presses Back to the Inbox list before
 *  every read that leaves X out. A read adopted later or after a press (`ownSendOrders`) needs the
 *  pointer on the list, which the view hides, so only the orders with Back run with those
 *  timings, the pointer travelling over the list, and pressing the row that holds the focus, once
 *  the reader is back on it. */
const viewOwnSendOrders = (["Answer", "Reply"] as const).flatMap((send) =>
  OWN_SEND_SIZES.flatMap((size) =>
    OWN_SEND_TIMINGS.flatMap((timing) =>
      OWN_SEND_ENDS.flatMap((ends) => [
        ...(timing === "at once" ? permutations<OwnSendStep>(ends) : []),
        ...[...permutations<OwnSendStep>(["Back", ...ends])].filter(
          (order) => order.indexOf("Back") < order.findIndex(readDropsX)
        ),
      ]).flatMap((order) => ownSendCase(send, "view", size, timing, order))
    )
  )
);

/** The motion hold's settle time, `useMotionHold`'s default `settleMs`: a timer of this length that
 *  a pointer move over the list sets is the hold's own. */
const MOTION_HOLD_SETTLE_MS = 400;

/** The pointer travelling over the list, inside the rows' own root, until the returned call leaves
 *  it. Its one move arms the motion hold (`useMotionHold`), and the test holds the settle timer
 *  that move sets in place of the clock: that timer never runs, so the hold keeps the rows it drew
 *  however long a step takes, under any load, and takes in the read it kept exactly when the
 *  returned call leaves the list. Only the timers of the settle time that the move itself sets are
 *  held; every other timer stays real. No interval runs, so nothing is left to clear. */
async function travelOverList(): Promise<() => Promise<void>> {
  const realTimeout = window.setTimeout.bind(window);
  let held = 0;
  await act(async () => {
    const settleTimer = spyOn(window, "setTimeout").mockImplementation(((
      handler: TimerHandler,
      delay?: number,
      ...rest: unknown[]
    ) => {
      if (delay !== MOTION_HOLD_SETTLE_MS) return realTimeout(handler, delay, ...rest);
      held += 1;
      // An id no real timer has, so the hold's own clear of it clears nothing else.
      return -held;
    }) as typeof window.setTimeout);
    try {
      travel();
    } finally {
      settleTimer.mockRestore();
    }
  });
  if (held === 0) throw new Error("the pointer's move armed no motion hold over the list");
  return async () => {
    await act(async () => rest());
  };
}

/** The pointer pressed on the list during its travel (`travelOverList`), held down until the
 *  returned call lets it go. A press made while the pointer travels keeps the list's read until
 *  after `pointerup` (`useMotionHold`): the hold keeps the rows it drew while the press is held,
 *  however long, and takes in the read it kept a task after the window's `pointerup`. The press
 *  goes down where the travelling pointer is, on the list, and moves the focus as a mouse press
 *  does (`pressDown`): onto the element it goes down on, or the nearest one around it, that takes
 *  the focus (`PRESS_FOCUSABLE`). Where the focus is on a row or on a control in one, inside the
 *  rows' own root (`rowsRoot`), it goes down on that element, and the focus stays on it. Anywhere
 *  else, in the reading column, the reading view or the page around the list, it goes down on
 *  that root, between the rows, a spot that takes no focus, so the focus moves onto the list
 *  where a hand-off has given the list a stop of its own (`focusOwnStop`), else onto the page's
 *  `main`, which the app draws around the Inbox (`renderInbox`'s `main`), and onto the body only
 *  where neither takes it. It selects nothing and opens nothing: the pointer moves on before it
 *  lets go, so the returned call lets go with the window's `pointerup` and no click, waits for
 *  the hold's task and for the reads to settle (`queryClient`), and then leaves the list. Like any
 *  press of the reader's off the control of a press still armed, it ends that press
 *  (`focus-place.ts`); a press on that control, an own Send that holds the focus, keeps it live. */
async function pressOverList(queryClient: QueryClient): Promise<() => Promise<void>> {
  const leave = await travelOverList();
  const root = rowsRoot();
  const focused = document.activeElement;
  const pressed = focused !== null && root.contains(focused) ? focused : root;
  pressDown(pressed, pressed.closest<HTMLElement>(PRESS_FOCUSABLE));
  return async () => {
    await act(async () => {
      window.dispatchEvent(new PointerEvent("pointerup"));
      // The hold's own `setTimeout(…, 0)`, queued at that release, runs before this task does.
      await afterTask();
    });
    await waitFor(() => expect(queryClient.isFetching()).toBe(0));
    await afterFrameAndTasks();
    await leave();
  };
}

/** Whether the loss at step `at` of `order` is the reader's (`focusEmptyList`): the own Send's
 *  record stays armed from the press until the first read after its write is adopted, so the loss
 *  at every step is the reader's but at a live read once the write has answered with the server
 *  dropping nothing (`land`): that answer's read-back, adopted by then, was the first read after
 *  the write, and nothing of the reader's is armed at the live read. */
function readerLoss(order: readonly OwnSendStep[], at: number): boolean {
  return order[at] !== "read" || !order.slice(0, at).includes("land");
}

/** Runs `order` after an own `send` from X's reading column or view (`heldOwnSend` in `layout`,
 *  with the list of `size`, drawn inside the page's `main` as the app draws it), with each read
 *  adopted at once, later or after a press (`OwnSendTiming`), and holds the page after every step
 *  to the rules: the list holds X exactly where `expected` says (`ownSendListing`), and each press
 *  goes down where it says (`OwnSendAfter.press`); the focus is somewhere other than the body.
 *  Where X is the only row, the list holds no row once X has left, and the step that takes X's
 *  column or view away too leaves no row and no column or view stop: from then on the focus is on
 *  the list's own stop where that loss was the reader's (`readerLoss`), else on the body, and that
 *  step moves no focus and scrolls nothing. The reader's own press between the rows comes before
 *  both: from that press until a step of theirs moves the focus again, a pick or a way back to
 *  X's row, the focus is where the press put it (`pressOverList`, `OwnSendAfter.atPress`), and
 *  nothing moves it or scrolls. Where the rules allow either (`"either"`), the page takes one of
 *  two outcomes, and any other fails: X stays listed with the focus on its row, or X leaves at
 *  that step with no column or view stop left, a loss none of the reader's, so the focus is on the
 *  body, and nothing moved it or scrolled. */
async function ownSendThrough(
  layout: "column" | "view",
  size: OwnSendSize,
  send: "Answer" | "Reply",
  timing: OwnSendTiming,
  order: readonly OwnSendStep[],
  expected: readonly OwnSendAfter[]
): Promise<void> {
  const own = heldOwnSend(send, layout, size);
  const { sent, user } = own;
  let served = own.asks;
  let threadRows = own.threads;
  /** Whether the list is in sight, where the pointer can travel over its rows: beside the column,
   *  and below 1280 px once Back has closed the reading view. */
  let listShown = layout === "column";
  /** The reads the write's answer brings, held from `answer` to `read-back dropping X`. */
  let readBack: ReturnType<typeof Promise.withResolvers<void>> | undefined;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => {
    await readBack?.promise;
    return served;
  });
  const listMyReplies = spyOn(api, "listMyReplies").mockImplementation(async () => {
    await readBack?.promise;
    return threadsAnswer(threadRows);
  });
  const queryClient = own.render({ main: true });
  const moves = watchMoves();
  try {
    await own.pickAndSend();
    expect(screen.getByTestId("inbox-pane").contains(document.activeElement)).toBe(true);

    /** The step that left X the only row no row and no column or view stop, once one has. */
    let lostAt: number | undefined;
    /** Where the reader's last press between the rows put the focus (`pressOverList`). */
    let pressSpot: Element | null = null;
    for (const [at, step] of order.entries()) {
      const after = order.slice(0, at + 1).join(", ");
      const back = expected[at]?.back;
      /** Where the step's press went down, as the focus it left says (`pressOverList`). */
      let pressed: OwnSendAfter["press"];
      /** What the page has moved before the step, its focuses up to the end of the step's press
       *  where it has one: the focus that press moves is the reader's own. */
      const before = {
        focused: moves.focused.length,
        scrolled: moves.scrolled.length,
        scrollY: window.scrollY,
      };
      if (step === "pick Y") {
        await user.click(shortRow("ask-b"));
        await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
      } else if (step === "Back") {
        const view = within(screen.getByTestId("inbox-reading-view"));
        await user.click(view.getByRole("button", { name: "Back to the Inbox list" }));
        await waitFor(() =>
          expect(screen.queryByTestId("inbox-reading-view")).not.toBeInTheDocument()
        );
        listShown = true;
        expect(selectedIds()).toEqual([]);
        expect(shortRow(sent)).toHaveFocus();
      } else if (step === "pick X" || step === "Escape") {
        if (back === "taken") {
          if (step === "pick X") await user.click(shortRow(sent));
          else await user.keyboard("{Escape}");
          await afterFrameAndTasks();
          expect(selectedIds()).toEqual([sent]);
          expect(shortRow(sent)).toHaveFocus();
        } else {
          const focused = document.activeElement;
          const before = { rows: rowIds(), selected: selectedIds() };
          if (back === "nothing") await user.keyboard("{Escape}");
          await afterFrameAndTasks();
          expect({
            after,
            focusMoved: document.activeElement !== focused,
            rows: rowIds(),
            selected: selectedIds(),
          }).toEqual({ after, focusMoved: false, ...before });
        }
      } else {
        // The server leaves X out from a live read on, and from the answer of a write it
        // dismissed X at: the reads after it read it so.
        if (readDropsX(step)) {
          served = own.withoutX;
          threadRows = [];
        }
        // A read adopted later: the pointer travels over the list from before the read answers
        // until it has settled, and then leaves the list. A read adopted after a press: the
        // pointer presses the list during that travel, on the row that holds the focus, else
        // between the rows, and holds the press until the read has settled, then lets go, and the
        // list takes the read in a task after that release, before the pointer leaves. A list
        // that draws no row, once X the only row has left, holds nothing back, so its read is
        // adopted at once. `answer` holds its read-back, which answers at `read-back dropping X`.
        const settle =
          step !== "answer" && listShown && rowIds().length > 0
            ? await holdListReads(timing, queryClient)
            : null;
        if (timing === "after a press" && settle !== null) {
          pressed = rowsRoot().contains(document.activeElement) ? "on a row" : "between rows";
          if (pressed === "between rows") pressSpot = document.activeElement;
          before.focused = moves.focused.length;
        }
        try {
          if (step === "read-back dropping X") {
            await act(async () => readBack?.resolve());
            readBack = undefined;
          } else {
            if (step === "answer") readBack = Promise.withResolvers<void>();
            const reads = getInbox.mock.calls.length;
            await act(async () => {
              if (step === "read") await queryClient.invalidateQueries();
              else await own.land();
            });
            await waitFor(() => expect(getInbox.mock.calls.length).toBeGreaterThan(reads));
          }
          if (settle !== null) {
            await waitFor(() => expect(queryClient.isFetching()).toBe(0));
            await afterFrameAndTasks();
          }
        } finally {
          await settle?.();
        }
      }
      if (readBack === undefined) await waitFor(() => expect(queryClient.isFetching()).toBe(0));
      await afterFrameAndTasks();
      const rule = expected[at]?.listed;
      const listed = rule === "either" ? rowIds().includes(sent) : rule;
      const alone = size === "one row" && listed === false;
      if (alone && lostAt === undefined && screen.queryByTestId("inbox-pane") === null) {
        lostAt = at;
      }
      const byReader = lostAt === undefined || readerLoss(order, lostAt);
      const atPress = expected[at]?.atPress === true;
      // The focus is where the reader's own press between the rows put it, from that press until
      // they move it, else on the body from a loss none of the reader's on, and in either nothing
      // moves it or scrolls.
      const onBody = !atPress && !byReader;
      const quiet = atPress || (lostAt === at && !byReader);
      expect({
        after,
        focusLost: focusLost(),
        listed: rowIds().includes(sent),
        press: pressed,
        ...(atPress ? { onPressSpot: document.activeElement === pressSpot } : {}),
        ...(alone ? { rows: rowIds() } : {}),
        // Where the rules allow either outcome, X kept has the focus on its row, and X gone leaves
        // no column or view stop at this very step.
        ...(rule === "either"
          ? {
              lostHere: lostAt === at,
              onRow: listed && document.activeElement === shortRow(sent),
            }
          : {}),
        ...(lostAt === undefined || atPress
          ? {}
          : { onListStop: document.activeElement === screen.getByTestId("inbox-list") }),
        ...(quiet
          ? {
              focused: moves.focused.length - before.focused,
              scrolled: moves.scrolled.length - before.scrolled,
              scrollY: window.scrollY,
            }
          : {}),
      }).toEqual({
        after,
        focusLost: onBody,
        listed,
        press: expected[at]?.press,
        ...(atPress ? { onPressSpot: true } : {}),
        ...(alone ? { rows: [] } : {}),
        ...(rule === "either" ? { lostHere: !listed, onRow: listed } : {}),
        ...(lostAt === undefined || atPress ? {} : { onListStop: byReader }),
        ...(quiet ? { focused: 0, scrolled: 0, scrollY: before.scrollY } : {}),
      });
    }
  } finally {
    own.restore();
    moves.restore();
    listMyReplies.mockRestore();
    getInbox.mockRestore();
  }
}

// After an own Answer, or an own Reply on an ask's thread, sent from the column with its write
// held, each order of the reader's steps (`OwnSendStep`), with X the only row or beside Y, with
// each read adopted at once, later or after a press (`OwnSendTiming`), leaves the focus where the
// rules say after every step, and the list holds X exactly where the rules say
// (`ownSendListing`): off the body, but with X the only row, once X and its column have gone, on
// the list's own stop where the reader caused that loss, else on the body (`readerLoss`), and
// where the reader's own press between the rows put it (`pressOverList`), from that press until a
// step of theirs moves it.
test.each(ownSendOrders)(
  "an own %s from the reading column with %s listed, its reads adopted %s, places the focus and lists its row by the rules through %s",
  async (send, size, timing, _title, order, expected) => {
    await ownSendThrough("column", size, send, timing, order, expected);
  }
);

// Below 1280 px the same holds of an own Answer, or an own Reply on an ask's thread, sent from X's
// reading view, with X the only row or beside Y: whether the reader stays in the view, or goes
// Back to the Inbox list, whose return puts the focus on X's row, before the read that takes X
// away.
test.each(viewOwnSendOrders)(
  "an own %s from the reading view below 1280 px with %s listed, its reads adopted %s, places the focus and lists its row by the rules through %s",
  async (send, size, timing, _title, order, expected) => {
    await ownSendThrough("view", size, send, timing, order, expected);
  }
);

// Below 1280 px, the reader sends an own Answer from X's reading view and goes Back to the Inbox
// list, whose return puts the focus on X's row. The read the write's answer brings takes X away
// under that focus, which goes where X stood: the next row's own stop, else the row before it,
// else the list's own stop.
test.each([
  { at: "the next row's own stop", listed: ["ask-a", "ask-b"], lands: "ask-b", sent: "ask-a" },
  {
    at: "the row before it, from the last row",
    listed: ["ask-a", "ask-b"],
    lands: "ask-a",
    sent: "ask-b",
  },
  {
    at: "the list's own stop, from the only row",
    listed: ["ask-a"],
    lands: undefined,
    sent: "ask-a",
  },
])(
  "below 1280 px, an own Answer's row that leaves after Back to the Inbox list hands its focus to $at",
  async ({ listed, lands, sent }) => {
    const user = userEvent.setup();
    const rows = listed.map((id, at) =>
      inboxIssue(id, `CORE-${at + 1}`, `Question ${at + 1}?`, { options: [{ label: "Ship" }] })
    );
    const asked = rows.find((row) => row.id === sent);
    if (asked === undefined) throw new Error(`${sent} is not listed`);
    let served = rows;
    const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
    const getAsk = mockAskReads(rows);
    const getIssue = mockIssueReads();
    const answer = Promise.withResolvers<InboxRow>();
    const answerAsk = spyOn(api, "answerAsk").mockReturnValue(answer.promise);
    const { unmount } = renderInbox();
    try {
      await waitFor(() => expect(rowIds()).toEqual([...listed]));
      await user.click(shortRow(asked.id));
      const view = within(await screen.findByTestId("inbox-reading-view"));
      await user.click(await view.findByRole("radio", { name: "Ship" }));
      await user.click(view.getByRole("button", { name: "Answer" }));
      await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(1));
      await user.click(view.getByRole("button", { name: "Back to the Inbox list" }));
      await waitFor(() =>
        expect(screen.queryByTestId("inbox-reading-view")).not.toBeInTheDocument()
      );
      expect(shortRow(asked.id)).toHaveFocus();

      served = rows.filter((row) => row !== asked);
      await act(async () => {
        answer.resolve({
          ...asked,
          answer: { at: "2026-09-11T03:00:00Z", selected: ["Ship"], text: "", user: "alice" },
          state: "answered",
        });
        await answer.promise;
      });
      await waitFor(() => expect(rowIds()).toEqual(listed.filter((id) => id !== asked.id)));
      await afterFrameAndTasks();
      expect(document.activeElement).toBe(
        lands === undefined ? screen.getByTestId("inbox-list") : shortRow(lands)
      );
    } finally {
      unmount();
      answerAsk.mockRestore();
      getIssue.mockRestore();
      getAsk.mockRestore();
      getInbox.mockRestore();
    }
  }
);

/** A thread's own composer Send, its write held until `land`: Dispatch lists the comment thread
 *  `comment-1` (`reply:comment-1`) above the ask `ask-b`, with each card's issue, comments and
 *  agents, and `land` answers the reader's reply in that thread. `sendFromColumn` waits for both
 *  rows, picks the thread's row and sends the reader's reply from the box of its reading column,
 *  until the write is out. `leaveThreadOut` has every read from then on leave the thread out, as
 *  Dispatch reads it once the reader has answered. A case waits on `createComment` and
 *  `listMyReplies`, and `restore` puts every read back, as the function `listThreads` answers
 *  does. */
function heldThreadSend() {
  const next = inboxIssue("ask-b", "CORE-2", "Which format?");
  const root: Comment = {
    ...postedComment("CORE-1", "", "The retry budget is too small."),
    ask_id: null,
    author: { id: "bob", kind: "user" },
    id: "comment-1",
    turn: null,
  };
  let threadRows = [
    replyRow("comment-1", {
      issue: { key: "CORE-1", title: "Fix the thing" },
      subject: "The retry budget",
      unread: false,
      unread_count: 0,
    }),
  ];
  const sent = Promise.withResolvers<Comment>();
  const createComment = spyOn(api, "createComment").mockReturnValue(sent.promise);
  const listMyReplies = spyOn(api, "listMyReplies").mockImplementation(async () =>
    threadsAnswer(threadRows)
  );
  const mocks = [
    spyOn(api, "getInbox").mockResolvedValue([next]),
    mockAskReads([next]),
    mockIssueReads(),
    listMyReplies,
    spyOn(api, "listComments").mockResolvedValue([root]),
    spyOn(api, "listAgents").mockResolvedValue([]),
    createComment,
  ];
  return {
    createComment,
    land: async () => {
      sent.resolve({
        ...root,
        author: { id: "alice", kind: "user" },
        body: "Agreed, raising it.",
        id: "comment-2",
        reply_to: "comment-1",
      });
      await sent.promise;
    },
    leaveThreadOut: () => {
      threadRows = [];
    },
    listMyReplies,
    restore: () => {
      for (const mock of mocks) mock.mockRestore();
    },
    sendFromColumn: async (user: UserEvent) => {
      await waitFor(() => expect(rowIds()).toEqual(["reply:comment-1", "ask-b"]));
      await user.click(shortRow("reply:comment-1"));
      await waitFor(() => expect(selectedIds()).toEqual(["reply:comment-1"]));
      const pane = within(screen.getByTestId("inbox-pane"));
      await user.click(await pane.findByRole("textbox", { name: "Reply" }));
      await user.paste("Agreed, raising it.");
      await user.click(pane.getByRole("button", { name: "Send" }));
      await waitFor(() => expect(createComment).toHaveBeenCalledTimes(1));
    },
  };
}

// A thread's own composer Send from the column follows a live read while the column shows its row,
// as an ask's Send does. The reader picked another row and came back to the thread's row by a pick,
// so the focus is in that row as the read takes it away: the focus goes to the column's own stop,
// and the write's answer leaves it off the body.
test("a thread's own Send from the reading column hands the focus of its row to the column's stop when a live read takes the row", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const own = heldThreadSend();
  const { queryClient, unmount } = renderInbox();
  try {
    await own.sendFromColumn(user);

    await user.click(shortRow("ask-b"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    await user.click(shortRow("reply:comment-1"));
    await afterFrameAndTasks();
    expect(selectedIds()).toEqual(["reply:comment-1"]);
    expect(shortRow("reply:comment-1")).toHaveFocus();

    own.leaveThreadOut();
    await act(async () => {
      await queryClient.invalidateQueries();
    });
    await waitFor(() => expect(queryClient.isFetching()).toBe(0));
    await afterFrameAndTasks();
    expect(rowIds()).toEqual(["ask-b"]);
    expect(screen.getByTestId("inbox-pane-scroller")).toHaveFocus();

    await act(own.land);
    await waitFor(() => expect(queryClient.isFetching()).toBe(0));
    await afterFrameAndTasks();
    expect(rowIds()).toEqual(["ask-b"]);
    expect(focusLost()).toBe(false);
  } finally {
    unmount();
    narrow();
    own.restore();
  }
});

// A thread's own composer Send from the column, its read-back taken in after a press: the pointer
// travels over the list and presses it before the write's answer comes, and holds the press while
// that answer and its read-back settle, Dispatch's read-back leaving the thread out. A press made
// during the pointer's travel keeps the list's read until after `pointerup` (`useMotionHold`), so
// through the press the list keeps drawing the thread's row, with the column on it. The focus is
// on the column's Send, off the list's rows, so the press goes down between the rows and puts the
// focus on the page's `main` (`pressOverList`). Once the reader lets go, the list takes that read
// in: the row leaves and the column shows the next row. The reader's own press took the focus, so
// it stays where that press put it, and nothing moves it or scrolls.
test("a thread's own Send from the reading column whose read-back the list takes in after a press between the rows leaves the focus on the page's main, where the press put it", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const own = heldThreadSend();
  const { queryClient, unmount } = renderInbox("/", { main: true });
  const moves = watchMoves();
  try {
    await own.sendFromColumn(user);
    expect(screen.getByTestId("inbox-pane").contains(document.activeElement)).toBe(true);

    const letGo = await pressOverList(queryClient);
    const main = screen.getByRole("main");
    expect(document.activeElement).toBe(main);
    const pressed = {
      focused: moves.focused.length,
      scrolled: moves.scrolled.length,
      scrollY: window.scrollY,
    };
    own.leaveThreadOut();
    const reads = own.listMyReplies.mock.calls.length;
    await act(own.land);
    await waitFor(() => expect(own.listMyReplies.mock.calls.length).toBeGreaterThan(reads));
    await waitFor(() => expect(queryClient.isFetching()).toBe(0));
    await afterFrameAndTasks();
    expect(rowIds()).toEqual(["reply:comment-1", "ask-b"]);
    expect(selectedIds()).toEqual(["reply:comment-1"]);
    expect(document.activeElement).toBe(main);

    await letGo();
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    await afterFrameAndTasks();
    expect(rowIds()).toEqual(["ask-b"]);
    expect(within(screen.getByTestId("inbox-pane")).getByTestId("ask-ask-b")).toBeTruthy();
    expect({
      focused: moves.focused.length - pressed.focused,
      onMain: document.activeElement === main,
      scrolled: moves.scrolled.length - pressed.scrolled,
      scrollY: window.scrollY,
    }).toEqual({ focused: 0, onMain: true, scrolled: 0, scrollY: pressed.scrollY });
  } finally {
    unmount();
    moves.restore();
    narrow();
    own.restore();
  }
});

// A thread card's own composer Send in the drawer (`pane={false}`), which draws the thread's box
// in its row: Dispatch's read-back after the write's answer leaves the thread out, and the list
// takes that read in at once, later or after a press (`OwnSendTiming`). The focus is on the box's
// own Send, in the row, so that press goes down on the Send and leaves the focus on it
// (`pressOverList`). Until the list takes the read in, it keeps drawing the row, with the focus on
// the box's Send. Then the row leaves with its box, and the focus the box held goes where the row
// stood (`landAfterOwnSend`): to the first control of the row now in its place, never to the
// body. The box's press is still live as the row leaves (`useInboxComposerHold`), so that loss is
// the press's doing.
test.each([...OWN_SEND_TIMINGS])(
  "a thread card's own Send in the drawer, its read-back adopted %s, hands its box's focus to the first control of the row now in its place",
  async (timing) => {
    const user = userEvent.setup();
    const own = heldThreadSend();
    const { queryClient, unmount } = renderInbox("/?group=none", { pane: false });
    try {
      await waitFor(() => expect(rowIds()).toEqual(["reply:comment-1", "ask-b"]));
      const row = shortRow("reply:comment-1");
      await user.click(await within(row).findByRole("textbox", { name: "Reply" }));
      await user.paste("Agreed, raising it.");
      const send = within(row).getByRole("button", { name: "Send" });
      act(() => send.focus());
      await user.keyboard("{Enter}");
      await waitFor(() => expect(own.createComment).toHaveBeenCalledTimes(1));

      const letGo = await holdListReads(timing, queryClient);
      own.leaveThreadOut();
      const reads = own.listMyReplies.mock.calls.length;
      await act(own.land);
      await waitFor(() => expect(own.listMyReplies.mock.calls.length).toBeGreaterThan(reads));
      await waitFor(() => expect(queryClient.isFetching()).toBe(0));
      await afterFrameAndTasks();
      if (letGo !== null) {
        expect(rowIds()).toEqual(["reply:comment-1", "ask-b"]);
        expect(within(row).getByRole("button", { name: "Send" })).toHaveFocus();
        await letGo();
        await waitFor(() => expect(queryClient.isFetching()).toBe(0));
        await afterFrameAndTasks();
      }
      expect(rowIds()).toEqual(["ask-b"]);
      expect(
        within(shortRow("ask-b")).getByRole("checkbox", { name: "Select CORE-2: Which format?" })
      ).toHaveFocus();
      expect(focusLost()).toBe(false);
    } finally {
      unmount();
      own.restore();
    }
  }
);

/** What the priority list named `Priority of <issueKey>` inside `scope`, a CSS selector, draws
 *  (`drawnPick`), or `(none)` while none is drawn there. Its trigger is named by the list's name
 *  first (`MultiSelect`). */
function drawnPriority(scope: string, issueKey: string): string {
  const trigger = [
    ...document.querySelectorAll<HTMLElement>(`${scope} [aria-haspopup="listbox"]`),
  ].find((node) => {
    const [named = ""] = node.getAttribute("aria-labelledby")?.split(" ") ?? [];
    return document.getElementById(named)?.textContent === `Priority of ${issueKey}`;
  });
  return trigger === undefined ? "(none)" : drawnPick(trigger);
}

// A pick of P2 on a P1 row under `?priority=P1` takes the row out of the filter, and the Inbox
// holds it in place while the reader's hand is on it (`heldRow`), in the band another P1 row
// keeps on the page. The held row is drawn as the Inbox holds it now, not as it was last drawn,
// so its picker draws the pick in every commit from the press on: before TanStack Query tells
// the Inbox of the pick, after it, and after the save lands and the Inbox is read again.
test("a priority pick that takes the row under the reader's hand out of the priority filter draws the pick from the press through the landing", async () => {
  const user = userEvent.setup();
  const ask = inboxIssue("ask-p1", "CORE-1", "Ship it at P1?", { priority: 1 });
  const other = inboxIssue("ask-other", "CORE-2", "Which format?", { priority: 1 });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([ask, other]);
  const getAsk = mockAskReads([ask, other]);
  const save = Promise.withResolvers<Issue>();
  const patchIssue = answerIssuePatches().mockImplementation(() => save.promise);
  const commits = recordCommits<null>(() => drawnPriority('[data-inbox-row="ask-p1"]', "CORE-1"));
  const { queryClient, unmount } = renderInbox("/?priority=P1", { commits, pane: false });
  let notifications: HeldNotifications | undefined;
  try {
    await screen.findByText("Ship it at P1?");
    const row = rowOf("ask-p1");
    // user-event's hover sends a fixed mouse sequence; the row's hold reads this pointerover alone.
    fireEvent.pointerOver(row);
    const priority = within(row).getByRole("button", { name: pickNamed("Priority of CORE-1") });
    await user.click(priority);
    const p2 = within(panelOf(priority)).getByRole("option", { name: "P2" });
    const fromPick = commits.markAt(p2, "click");
    notifications = holdNotifications();
    await user.click(p2);
    await waitFor(() =>
      expect(patchIssue).toHaveBeenCalledWith("CORE-1", { priority: 2 }, keyedAttempt)
    );
    notifications.tell();
    const reads = getInbox.mock.calls.length;
    getInbox.mockResolvedValue([{ ...ask, priority: 2 }, other]);
    await act(async () => {
      save.resolve({ ...narrowIssueOf(ask, "alice"), priority: 2 });
      await save.promise;
    });
    await waitFor(() => expect(getInbox.mock.calls.length).toBeGreaterThan(reads));
    await waitFor(() => expect(queryClient.isFetching()).toBe(0));

    // The hand is still on the row, which the filter no longer lists.
    expect(rowIds()).toContain("ask-p1");
    expect(fromPick().map(({ drawn }) => drawn)).toEqual(fromPick().map(() => "P2 P2"));
  } finally {
    notifications?.tell();
    unmount();
    patchIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// Grouped by priority, a pick of P0 on the one P2 row moves it out of a band no other row is in.
// The reader's hand is on the row - the focus is in its priority list, and the pick gives it back
// to the list's trigger - so the row is kept where they saw it, and its band is drawn with it:
// the row, its trigger and the focus on it stay, through the save and the read after it.
test("a priority pick that moves the row under the reader's hand out of a band it was alone in keeps the row, its band and the focus on its trigger", async () => {
  const user = userEvent.setup();
  const alone = inboxIssue("ask-p2", "CORE-1", "Ship it at P2?", { priority: 2 });
  const other = inboxIssue("ask-p1", "CORE-2", "Which format?", { priority: 1 });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([alone, other]);
  const getAsk = mockAskReads([alone, other]);
  const save = Promise.withResolvers<Issue>();
  const patchIssue = answerIssuePatches().mockImplementation(() => save.promise);
  const { queryClient, unmount } = renderInbox("/", { pane: false });
  try {
    await screen.findByText("Ship it at P2?");
    const row = rowOf("ask-p2");
    const trigger = within(row).getByRole("button", { name: pickNamed("Priority of CORE-1") });
    await user.click(trigger);
    await user.keyboard("p0");
    await user.keyboard("{Enter}");
    await waitFor(() =>
      expect(patchIssue).toHaveBeenCalledWith("CORE-1", { priority: 0 }, keyedAttempt)
    );
    expect(rowOf("ask-p2"), "the row was drawn anew").toBe(row);
    expect(trigger, "the pick left the focus off the row's priority").toHaveFocus();
    expect(
      headings().some((heading) => heading.startsWith("P2")),
      "the P2 band went"
    ).toBe(true);

    const reads = getInbox.mock.calls.length;
    getInbox.mockResolvedValue([{ ...alone, priority: 0 }, other]);
    await act(async () => {
      save.resolve({ ...narrowIssueOf(alone, "alice"), priority: 0 });
      await save.promise;
    });
    await waitFor(() => expect(getInbox.mock.calls.length).toBeGreaterThan(reads));
    await waitFor(() => expect(queryClient.isFetching()).toBe(0));
    expect(rowOf("ask-p2"), "the row was drawn anew once the save landed").toBe(row);
    expect(trigger, "the landing left the focus off the row's priority").toHaveFocus();
    expect(trigger).toHaveAccessibleName("Priority of CORE-1 P0");
  } finally {
    unmount();
    patchIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// The reading column keeps a question whose row has left the list while the reader has an
// unsent answer in its box (`paneRow`). A pick of P2 in the column's own priority picker, under
// `?priority=P1`, takes the row out of the list; the kept question is drawn as the Inbox holds it
// now, so the column's picker draws the pick in every commit from the press on, through the
// landing.
test("a priority pick in the reading column that takes its question out of the priority filter draws the pick from the press through the landing, while an unsent answer keeps the question there", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const askA = inboxIssue("ask-a", "CORE-1", "Which approach?", { priority: 1 });
  const askB = inboxIssue("ask-b", "CORE-2", "Which format?", { priority: 1 });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([askA, askB]);
  const getAsk = mockAskReads([askA, askB]);
  const getIssue = mockIssueReads();
  const save = Promise.withResolvers<Issue>();
  const patchIssue = answerIssuePatches().mockImplementation(() => save.promise);
  const commits = recordCommits<null>(() => drawnPriority('[data-testid="inbox-pane"]', "CORE-1"));
  const { queryClient, unmount } = renderInbox("/?priority=P1", { commits });
  let notifications: HeldNotifications | undefined;
  try {
    await screen.findByTestId("inbox-pane");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));
    const pane = screen.getByTestId("inbox-pane");
    const draft = within(pane).getByLabelText("Your answer");
    await user.clear(draft);
    await user.click(draft);
    await user.paste("Whichever the mirror already holds.");
    const priority = within(pane).getByRole("button", { name: pickNamed("Priority of CORE-1") });
    await user.click(priority);
    const p2 = within(panelOf(priority)).getByRole("option", { name: "P2" });
    const fromPick = commits.markAt(p2, "click");
    notifications = holdNotifications();
    await user.click(p2);
    await waitFor(() =>
      expect(patchIssue).toHaveBeenCalledWith("CORE-1", { priority: 2 }, keyedAttempt)
    );
    notifications.tell();
    const reads = getInbox.mock.calls.length;
    getInbox.mockResolvedValue([{ ...askA, priority: 2 }, askB]);
    await act(async () => {
      save.resolve({ ...narrowIssueOf(askA, "alice"), priority: 2 });
      await save.promise;
    });
    await waitFor(() => expect(getInbox.mock.calls.length).toBeGreaterThan(reads));
    await waitFor(() => expect(queryClient.isFetching()).toBe(0));

    // The list no longer holds the question, and the column still shows it.
    expect(rowIds()).toEqual(["ask-b"]);
    expect(fromPick().map(({ drawn }) => drawn)).toEqual(fromPick().map(() => "P2 P2"));
  } finally {
    notifications?.tell();
    unmount();
    narrow();
    patchIssue.mockRestore();
    getIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// Under typed search only the reader's own typing drops a row at once. A server edit of the text
// the search reads - here the question of the row whose answer box the reader is typing in -
// takes that row out of the typed words' match, and the Inbox holds it where it was, as last
// drawn, with the half-typed answer and the focus still in its box, through each read after.
test("a server edit that takes the row under the reader's hand out of the typed search keeps the row, its half-typed answer and the focus", async () => {
  const user = userEvent.setup();
  const askA = inboxIssue("ask-a", "CORE-1", "Ship it?");
  const askB = inboxIssue("ask-b", "CORE-2", "Ship the docs?");
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([askA, askB]);
  const getAsk = mockAskReads([askA, askB]);
  const { queryClient, unmount } = renderInbox("/?q=ship", { pane: false });
  try {
    const card = await screen.findByTestId("ask-ask-a");
    const draft = within(card).getByLabelText("Your answer");
    await user.clear(draft);
    await user.click(draft);
    await user.paste("Ship it on Friday");
    expect(draft).toHaveFocus();

    getInbox.mockResolvedValue([{ ...askA, question: "Rename it?" }, askB]);
    for (const read of ["first", "second"]) {
      await act(async () => {
        await queryClient.refetchQueries({ queryKey: ["inbox"] });
      });
      expect(rowIds(), `after the ${read} read`).toContain("ask-a");
    }
    const kept = within(screen.getByTestId("ask-ask-a")).getByLabelText("Your answer");
    expect(kept).toHaveValue("Ship it on Friday");
    expect(kept).toHaveFocus();
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// The row a server edit took out of the typed search stays held, and it is still drawn as the
// Inbox holds it: a pick of P2 in it draws P2 in every commit from the press on, before TanStack
// Query tells the Inbox of it, after, and after the save lands and the Inbox is read again.
test("a priority pick on a row held after a server edit took it out of the typed search draws the pick from the press through the landing", async () => {
  const user = userEvent.setup();
  const ask = inboxIssue("ask-p1", "CORE-1", "Ship it at P1?", { priority: 1 });
  const other = inboxIssue("ask-b", "CORE-2", "Ship the docs?", { priority: 1 });
  const renamed = { ...ask, question: "Rename it?" };
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([ask, other]);
  const getAsk = mockAskReads([ask, other]);
  const save = Promise.withResolvers<Issue>();
  const patchIssue = answerIssuePatches().mockImplementation(() => save.promise);
  const commits = recordCommits<null>(() => drawnPriority('[data-inbox-row="ask-p1"]', "CORE-1"));
  const { queryClient, unmount } = renderInbox("/?q=ship", { commits, pane: false });
  let notifications: HeldNotifications | undefined;
  try {
    await screen.findByTestId("ask-ask-p1");
    // user-event's hover sends a fixed mouse sequence; the row's hold reads this pointerover alone.
    fireEvent.pointerOver(rowOf("ask-p1"));
    getInbox.mockResolvedValue([renamed, other]);
    await act(async () => {
      await queryClient.refetchQueries({ queryKey: ["inbox"] });
    });
    expect(rowIds()).toContain("ask-p1");

    const priority = within(rowOf("ask-p1")).getByRole("button", {
      name: pickNamed("Priority of CORE-1"),
    });
    await user.click(priority);
    const p2 = within(panelOf(priority)).getByRole("option", { name: "P2" });
    const fromPick = commits.markAt(p2, "click");
    notifications = holdNotifications();
    await user.click(p2);
    await waitFor(() =>
      expect(patchIssue).toHaveBeenCalledWith("CORE-1", { priority: 2 }, keyedAttempt)
    );
    notifications.tell();
    const reads = getInbox.mock.calls.length;
    getInbox.mockResolvedValue([{ ...renamed, priority: 2 }, other]);
    await act(async () => {
      save.resolve({ ...narrowIssueOf(ask, "alice"), priority: 2 });
      await save.promise;
    });
    await waitFor(() => expect(getInbox.mock.calls.length).toBeGreaterThan(reads));
    await waitFor(() => expect(queryClient.isFetching()).toBe(0));

    expect(rowIds()).toContain("ask-p1");
    expect(fromPick().map(({ drawn }) => drawn)).toEqual(fromPick().map(() => "P2 P2"));
  } finally {
    notifications?.tell();
    unmount();
    patchIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// The hold under the typed words lasts only while the reader's words are those: once they type,
// the row a server edit took out of the search is tested against their words again, and goes at
// once, though the pointer still rests on it.
test("a row held after a server edit took it out of the typed search goes once the reader types more words", async () => {
  const user = userEvent.setup();
  const askA = inboxIssue("ask-a", "CORE-1", "Ship it?");
  const askB = inboxIssue("ask-b", "CORE-2", "Ship the docs?");
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([askA, askB]);
  const getAsk = mockAskReads([askA, askB]);
  const { queryClient, unmount } = renderInbox("/?q=ship", { pane: false });
  try {
    await screen.findByTestId("ask-ask-a");
    // user-event's hover sends a fixed mouse sequence; the row's hold reads this pointerover alone.
    fireEvent.pointerOver(rowOf("ask-a"));
    getInbox.mockResolvedValue([{ ...askA, question: "Rename it?" }, askB]);
    await act(async () => {
      await queryClient.refetchQueries({ queryKey: ["inbox"] });
    });
    expect(rowIds()).toContain("ask-a");

    await user.type(screen.getByRole("searchbox", { name: "Search asks" }), " docs");
    await waitFor(() => expect(rowIds()).toEqual(["ask-b"]));
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("pasting past the Inbox search cap drops an emoji that would be split in the address", async () => {
  const user = userEvent.setup();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([]);
  const { unmount } = renderInbox();
  try {
    await user.click(await screen.findByRole("searchbox", { name: "Search asks" }));
    await user.paste(`${"x".repeat(SEARCH_QUERY_MAX - 1)}😀y`);
    expect(address()).toBe(`/?q=${"x".repeat(SEARCH_QUERY_MAX - 1)}`);
  } finally {
    unmount();
    getInbox.mockRestore();
  }
});

test("after the reader's own answer fails, an answer from elsewhere still holds the row they are in", async () => {
  const user = userEvent.setup();
  const askA = issueAsk({ id: "ask-a" });
  const askB = issueAsk({
    id: "ask-b",
    issue: { assignee: "alice", key: "CORE-2", title: "Other issue" },
    issue_key: "CORE-2",
    question: "Which format?",
  });
  let threadB = askB;
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([askA, askB]);
  const getAsk = spyOn(api, "getAsk").mockImplementation(async (id: string) => ({
    ask: id === askA.id ? askA : threadB,
    answers: [],
    edits: [],
    claimant: null,
    followers: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
    replies: [],
  }));
  const answerAsk = spyOn(api, "answerAsk").mockRejectedValue(new Error("offline"));
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  const view = render(
    <MemoryRouter>
      <QueryClientProvider client={queryClient}>
        <Inbox pane={false} />
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    const card = await screen.findByTestId("ask-ask-b");
    const row = card.closest<HTMLElement>("[data-inbox-row]");
    if (row === null) throw new Error("ask-b row missing");
    const field = within(card).getByLabelText("Your answer");
    await user.clear(field);
    await user.click(field);
    await user.paste("JSON");
    const answer = within(card).getByRole("button", { name: "Answer" });
    act(() => {
      answer.focus();
    });
    await user.click(answer);
    // The optimistic removal does not take the row from under the reader: it stays, and the
    // failure shows on it.
    await waitFor(() => expect(within(card).getByRole("alert")).toBeTruthy());
    expect(answerAsk).toHaveBeenCalledTimes(1);
    expect(within(card).getByLabelText<HTMLTextAreaElement>("Your answer").value).toBe("JSON");
    act(() => {
      field.focus();
    });

    // Bob answers it meanwhile: the reader is still in the row, so it stays.
    threadB = {
      ...askB,
      answer: { at: "2026-09-11T03:00:00Z", selected: [], text: "YAML.", user: "bob" },
      state: "answered",
    };
    await act(async () => {
      queryClient.setQueryData<InboxRow[]>(["inbox"], [askA]);
      await queryClient.invalidateQueries({ queryKey: ["ask-thread", "ask-b"] });
    });

    const kept = await screen.findByTestId("ask-ask-b");
    expect(kept.closest("[data-inbox-row]")).toBe(row);
    // The answer is Markdown (`MarkdownBody`), empty until the lazy Markdown engine loads.
    expect(await within(kept).findByText("YAML.")).toBeTruthy();
  } finally {
    view.unmount();
    answerAsk.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("an ask card offers backlinks only when the batched count says it has some", async () => {
  const user = userEvent.setup();
  const cited = issueAsk({ id: "ask-cited", referenced_by_count: 2 });
  const uncited = issueAsk({ id: "ask-uncited", referenced_by_count: 0 });
  const rows = [cited, uncited];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/", { pane: false });

  try {
    const citedCard = await screen.findByTestId("ask-ask-cited");
    const uncitedCard = screen.getByTestId("ask-ask-uncited");
    expect(within(citedCard).getByRole("button", { name: "Referenced by (2)" })).toBeTruthy();
    expect(within(uncitedCard).queryByText(/Referenced by/)).not.toBeInTheDocument();
    // The count came with the list: no card fetches the graph until the reader opens one.
    await waitFor(() => expect(mocks.getReferences).toHaveBeenCalledTimes(0));

    await user.click(within(citedCard).getByRole("button", { name: "Referenced by (2)" }));
    await waitFor(() => expect(mocks.getReferences).toHaveBeenCalledTimes(1));
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("an unavailable backlink list stays quiet beside an ask card", async () => {
  const user = userEvent.setup();
  const row = issueAsk({ id: "ask-backlink", referenced_by_count: 1 });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([row]);
  const getAsk = mockAskReads([row]);
  mocks.getReferences.mockRejectedValue(new Error("offline"));
  const { unmount } = renderInbox("/", { pane: false });

  try {
    const card = await screen.findByTestId("ask-ask-backlink");
    await user.click(within(card).getByRole("button", { name: "Referenced by (1)" }));
    expect(await within(card).findByText("Referenced by unavailable.")).toBeTruthy();
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    expect(within(card).getByRole("button", { name: "Retry" })).toBeTruthy();
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

/** Who the filter's popover lists: `GET /users`, read on its first open. */
function mockPeople() {
  return spyOn(api, "listUsers").mockResolvedValue([{ login: "alice" }, { login: "bob" }]);
}

/** Hands the question of the card under `scope` to `login`, from the card's split-button menu
 *  and the people picker it opens (`PeoplePicker`). */
async function handOnFromMenu(user: UserEvent, scope: HTMLElement, login: string): Promise<void> {
  await user.click(await within(scope).findByRole("button", { name: "More actions" }));
  await user.click(await screen.findByRole("menuitem", { name: /^Hand this question to/ }));
  const picker = await screen.findByRole("dialog", { name: "Hand this question to" });
  await user.click(await within(picker).findByRole("button", { name: new RegExp(`^${login}`) }));
}

/** The bar's one **Filter** button, which reveals the five fields it opens. The caller hands its
 *  own user: this file's rows read where the pointer rests, and a user of this helper's own would
 *  leave it somewhere the test does not know about. */
async function openFilterFields(user: UserEvent): Promise<void> {
  const filter = screen.getByRole("button", { name: /^Filter(?: · \d+)?$/ });
  if (filter.getAttribute("aria-expanded") !== "true") await user.click(filter);
}

async function filterTrigger(user: UserEvent): Promise<HTMLElement> {
  await openFilterFields(user);
  return screen.getByRole("button", { name: "Filter by assignee" });
}

/** Opens the assignee filter if it is shut and toggles one of its rows. The popover is portalled
 *  onto the body, so its options are reached from the screen rather than from the list, and from
 *  its own listbox rather than from the screen: every open ask's card carries a people picker of
 *  its own (the hand-on control), whose options name the same people. */
async function toggleAssignee(user: UserEvent, option: RegExp) {
  const trigger = await filterTrigger(user);
  if (trigger.getAttribute("aria-expanded") !== "true") await user.click(trigger);
  const listbox = await screen.findByRole("listbox", { name: "Assignee options" });
  await user.click(await within(listbox).findByRole("option", { name: option }));
}

const ROW_HEIGHT = 200;

/** A fixed geometry happy-dom lacks: rows stacked in DOM order, ROW_HEIGHT each, so a row that
 *  changes place in the list changes its measured top and the ViewportAnchor would scroll after
 *  it; `scrollBy` records whether it did. */
function stackRows() {
  const rect = spyOn(Element.prototype, "getBoundingClientRect").mockImplementation(function (
    this: Element
  ) {
    const all = [...document.querySelectorAll("[data-inbox-row]")];
    const index = all.indexOf(this);
    const top = index === -1 ? 0 : index * ROW_HEIGHT;
    const height = index === -1 ? all.length * ROW_HEIGHT : ROW_HEIGHT;
    return {
      bottom: top + height,
      height,
      left: 0,
      right: 800,
      toJSON: () => ({}),
      top,
      width: 800,
      x: 0,
      y: top,
    };
  });
  const scrollBy = spyOn(window, "scrollBy").mockImplementation(() => {});
  return {
    restore: () => {
      rect.mockRestore();
      scrollBy.mockRestore();
    },
    scrollBy,
  };
}

/** One listed row by its ask id, for the controls that sit on it. */
function rowOf(askId: string): HTMLElement {
  const row = screen.getByTestId(`ask-${askId}`).closest<HTMLElement>("[data-inbox-row]");
  if (row === null) throw new Error(`${askId} row missing`);
  return row;
}

/** The reader, the other person, the issue nobody holds and a document question - every side of
 *  the assignee filter in one list. Neither of the last two names anybody of its own, so both
 *  reach their project's default assignee, as the server resolves them. */
function filterRows(): InboxRow[] {
  return [
    issueAsk({ id: "ask-mine" }),
    issueAsk({
      id: "ask-bob",
      issue: { assignee: "bob", key: "CORE-2", title: "Bob's issue" },
      issue_key: "CORE-2",
      question: "Bob's question?",
    }),
    issueAsk({
      id: "ask-orphan",
      issue: { assignee: null, key: "CORE-3", title: "Nobody's issue" },
      issue_key: "CORE-3",
      question: "Orphan question?",
    }),
    artifactAsk(),
  ];
}

test("an address without ?assignee= lists the reader's own questions alone, under no view switch", async () => {
  const user = userEvent.setup();
  const rows = filterRows();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/?group=waiting-on");
  try {
    await screen.findByText("Which approach?");
    expect(rowIds()).toEqual(["ask-mine"]);
    expect(headings()).toEqual(["Waiting on you (1)"]);
    expect((await filterTrigger(user)).textContent).toBe("Assignee · you");
    // The Mine/Everyone switch is gone; the filter is the only way to change who the list is for.
    expect(screen.queryByRole("button", { name: "Mine" })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: "Everyone" })).not.toBeInTheDocument();
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("picking another person lists their questions at ?assignee=<email>, under Waiting on a person", async () => {
  const user = userEvent.setup();
  const rows = filterRows();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const listUsers = mockPeople();
  const { unmount } = renderInbox("/?group=waiting-on");
  try {
    await screen.findByText("Which approach?");
    // The reader's own list is the one band that can say "you".
    expect(headings()).toEqual(["Waiting on you (1)"]);

    await toggleAssignee(user, /bob/);
    await toggleAssignee(user, /alice/);

    await screen.findByText("Bob's question?");
    expect(screen.getByTestId("location").textContent).toBe("/?assignee=bob&group=waiting-on");
    expect(rowIds()).toEqual(["ask-bob"]);
    expect(headings()).toEqual(["Waiting on a person (1)"]);
  } finally {
    unmount();
    listUsers.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("?assignee=everyone lists every open question, the document ones included", async () => {
  const user = userEvent.setup();
  const rows = filterRows();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/?assignee=everyone");
  try {
    await screen.findByText("Bob's question?");
    // Which rows, not their order: the order is the reader's own Sort by (newest first here).
    expect([...rowIds()].sort()).toEqual(["ask-1", "ask-bob", "ask-mine", "ask-orphan"]);
    expect((await filterTrigger(user)).textContent).toBe("Assignee · everyone");
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("?assignee=unassigned lists nothing, and the two rows nobody was handed are their project's", async () => {
  const user = userEvent.setup();
  const rows = filterRows();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const unheld = renderInbox("/?assignee=unassigned");
  try {
    // Every question reaches somebody - the person it was handed to, its issue's assignee, else
    // its project's default - so the filter for what nobody holds keeps no row at all.
    expect(await screen.findByText("Nothing matches this filter")).toBeTruthy();
    expect(rowIds()).toEqual([]);
    expect((await filterTrigger(user)).textContent).toBe("Assignee · Unassigned");
  } finally {
    unheld.unmount();
  }

  // The same two rows under the person their project names: neither is missing, both are hers.
  const theirs = renderInbox(`/?assignee=${FIXTURE_PROJECT_DEFAULT}`);
  try {
    await screen.findByText("Orphan question?");
    expect([...rowIds()].sort()).toEqual(["ask-1", "ask-orphan"]);
    // Nobody is left to take either: the issue's question is already held.
    expect(screen.queryByRole("button", { name: /Assign .* to me/ })).not.toBeInTheDocument();
  } finally {
    theirs.unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("an address naming somebody who has never signed in lists nothing and refuses nothing", async () => {
  const user = userEvent.setup();
  const rows = filterRows();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/?assignee=zoe@example.com");
  try {
    expect(await screen.findByText("Nothing matches this filter")).toBeTruthy();
    expect(rowIds()).toEqual([]);
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
    // A filter read from the address says what it is filtering by, listed person or not.
    expect((await filterTrigger(user)).textContent).toBe("Assignee · zoe@example.com");
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// What `AssigneeFilter.test.tsx` proved of this control before the Inbox drew it inside its own
// filter panel (INFRA-3135): the words its trigger says, when the people are read, how its rows
// are ordered and detailed, how the search finds Unassigned, and that a filter read from the
// address survives a people list that never arrives.

/** Opens the assignee control if it is shut, and hands its trigger back. */
async function openAssignee(user: UserEvent): Promise<HTMLElement> {
  const trigger = await filterTrigger(user);
  if (trigger.getAttribute("aria-expanded") !== "true") await user.click(trigger);
  return trigger;
}

/** Each row of the assignee control's own listbox, as its whole text: the tick, the label, then
 *  the muted detail the reader's own row carries. Read from that listbox rather than from the
 *  screen, because every open ask's card carries a people picker of its own. */
async function assigneeOptionTexts(): Promise<string[]> {
  const listbox = await screen.findByRole("listbox", { name: "Assignee options" });
  return within(listbox)
    .getAllByRole("option")
    .map((option) => option.textContent ?? "");
}

test("the assignee control's trigger counts a selection of several rather than naming one", async () => {
  const user = userEvent.setup();
  const rows = filterRows();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/?assignee=alice&assignee=bob");
  try {
    await screen.findByText("Bob's question?");
    expect((await filterTrigger(user)).textContent).toBe("Assignee · 2");
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("the people are read on the assignee control's first open and then kept, never on a render", async () => {
  const user = userEvent.setup();
  const rows = filterRows();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const listUsers = mockPeople();
  const { unmount } = renderInbox();
  try {
    await screen.findByText("Which approach?");
    // An Inbox nobody filters costs no read of who has signed in.
    expect(listUsers).not.toHaveBeenCalled();

    const trigger = await openAssignee(user);
    await screen.findByRole("option", { name: /bob/ });
    expect(listUsers).toHaveBeenCalledTimes(1);

    await user.click(trigger);
    await user.click(trigger);
    await screen.findByRole("option", { name: /bob/ });
    expect(listUsers).toHaveBeenCalledTimes(1);
  } finally {
    unmount();
    listUsers.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("the assignee options list Unassigned first, then the logins, and detail the reader's own row", async () => {
  const user = userEvent.setup();
  const rows = filterRows();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const listUsers = mockPeople();
  const { unmount } = renderInbox("/?assignee=everyone");
  try {
    await screen.findByText("Bob's question?");
    await openAssignee(user);
    // The detail runs into the label in `textContent`: each row ends with how many rows that
    // value holds, counted under the other four fields' filters, and the reader's own says so
    // first. Unassigned reads 0: the two rows nobody holds or was handed fall to their project's
    // default assignee (`FIXTURE_PROJECT_DEFAULT`), as the server's third step puts them.
    expect(await assigneeOptionTexts()).toEqual(["Unassigned0", "aliceyou · 1", "bob1"]);

    await user.type(screen.getByRole("combobox", { name: "Search people" }), "unas");
    expect(await assigneeOptionTexts()).toEqual(["Unassigned0"]);
  } finally {
    unmount();
    listUsers.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// The Filter panel counts each value under every filter that is on but its control's own, and
// the typed text is no filter there, as on `main`: text that hides the reader's own question
// leaves it counted under their name, so the counts read what the filters keep, whatever is typed.
test("text typed that hides a row leaves that row counted in the Filter panel", async () => {
  const user = userEvent.setup();
  const rows = filterRows();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const listUsers = mockPeople();
  const { unmount } = renderInbox("/?assignee=everyone");
  try {
    await screen.findByText("Bob's question?");
    await user.type(screen.getByRole("searchbox", { name: "Search asks" }), "Bob");
    await waitFor(() => expect(rowIds()).toEqual(["ask-bob"]));
    await openAssignee(user);
    expect(await assigneeOptionTexts()).toEqual(["Unassigned0", "aliceyou · 1", "bob1"]);
  } finally {
    unmount();
    listUsers.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

/** Each row of one filter field's own listbox (`label`, as `DIMENSION_LABELS` names it), by the
 *  name it is read out as (`optionNames`). Escape closes the list again, so the next read opens
 *  its own. */
async function fieldOptionNames(user: UserEvent, label: string): Promise<string[]> {
  await openFilterFields(user);
  await user.click(screen.getByRole("button", { name: `Filter by ${label.toLowerCase()}` }));
  const names = optionNames(await screen.findByRole("listbox", { name: `${label} options` }));
  await user.keyboard("{Escape}");
  return names;
}

/** Whether an option's name carries a count of rows (`, 2 rows`). */
const COUNTED = /, \d+ rows?$/;

// INFRA-3135, round 25's B2, by the architect's ruling of 2026-11-24 08:07Z: a count beside a
// value is drawn only once the data it counts has answered. The Type list counted the thread kinds
// over the rows read so far, so while the reader's thread read was out or refused it offered
// "Reply, 0 rows" with two reply threads waiting. The questions' count is the Inbox's own read's,
// which answered, so it stands throughout. Every other field counts asks and threads together, so
// none of its values carries a count until the thread read has answered.
test("the Type list draws no count for the thread kinds while the thread read is out or refused, nor does any other field, and the read's counts once it answers", async () => {
  const user = userEvent.setup();
  const asks = [
    issueAsk({ id: "ask-1", question: "First question?" }),
    issueAsk({ id: "ask-2", question: "Second question?" }),
  ];
  const threads = [replyRow("c1"), replyRow("c2")];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(asks);
  const getAsk = mockAskReads(asks);
  const getIssue = mockIssueReads();
  const listComments = spyOn(api, "listComments").mockResolvedValue([]);
  const listMyReplies = spyOn(api, "listMyReplies");
  const listUsers = mockPeople();
  try {
    for (const how of ["held", "refused"] as const) {
      listMyReplies.mockReset();
      // Held: the read is never answered. Refused: Dispatch answers it 500.
      if (how === "held") listMyReplies.mockReturnValue(new Promise<never>(() => {}));
      else {
        listMyReplies.mockRejectedValue(
          new ApiError(500, { code: "TEST_REFUSED", error: "test refusal" })
        );
      }
      const { queryClient, unmount } = renderInbox();
      try {
        await screen.findByText("Second question?");
        // The read is out, or Dispatch has refused it.
        await waitFor(() => expect(listMyReplies).toHaveBeenCalled());
        await waitFor(() =>
          expect(queryClient.getQueryState(inboxThreadsQuery().queryKey)?.status).toBe(
            how === "held" ? "pending" : "error"
          )
        );
        expect(rowIds()).toHaveLength(2);
        expect(await fieldOptionNames(user, "Type"), `thread read ${how}`).toEqual([
          "Question, 2 rows",
          "Decision, 0 rows",
          "Approval, 0 rows",
          "Reply",
          "Agent message",
        ]);
        for (const label of ["Priority", "Assignee"]) {
          const names = await fieldOptionNames(user, label);
          expect(names.length, `thread read ${how}: ${label}'s values`).toBeGreaterThan(0);
          expect(
            names.filter((name) => COUNTED.test(name)),
            `thread read ${how}: ${label} counts asks and threads`
          ).toEqual([]);
        }
      } finally {
        unmount();
      }
    }
    // The control: the same Inbox with its thread read answered counts both reply threads.
    listMyReplies.mockReset();
    listMyReplies.mockResolvedValue({
      as_of: "2026-10-12T00:00:00Z",
      limit: 200,
      offset: 0,
      rows: threads,
      total: threads.length,
    });
    const { unmount } = renderInbox();
    try {
      await waitFor(() => expect(rowIds()).toHaveLength(4));
      expect(await fieldOptionNames(user, "Type")).toEqual([
        "Question, 2 rows",
        "Decision, 0 rows",
        "Approval, 0 rows",
        "Reply, 2 rows",
        "Agent message, 0 rows",
      ]);
      for (const label of ["Priority", "Assignee"]) {
        const names = await fieldOptionNames(user, label);
        expect(names.length, `${label}'s values`).toBeGreaterThan(0);
        expect(names.filter((name) => !COUNTED.test(name))).toEqual([]);
      }
    } finally {
      unmount();
    }
  } finally {
    listUsers.mockRestore();
    listMyReplies.mockRestore();
    listComments.mockRestore();
    getIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// A count beside a value is drawn only once the read the listed rows come from has answered,
// never as a 0 that stands for "not read yet". The Dismissed view's bar does not wait for its
// thread read: while that read is out, and once it is refused, the Type list offers each thread
// kind with no count; once it answers, it counts the threads it lists. The Dismissed view lists
// no ask, whatever that read says, and the asks' own read answered before the bar was drawn,
// so each ask kind keeps its count of 0 throughout.
test.each(["out", "refused", "answered"] as const)(
  "the Dismissed view drops Blocked on you and counts the types with known counts when its read is %s",
  async (how) => {
    const user = userEvent.setup();
    const rows = [issueAsk()];
    const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
    const getAsk = mockAskReads(rows);
    const listMyReplies = spyOn(api, "listMyReplies").mockImplementation(async () => {
      if (how === "refused") throw new ApiError(500, { code: "TEST_REFUSED" });
      if (how === "out") return new Promise<never>(() => {});
      return {
        as_of: "2026-10-12T00:00:00Z",
        limit: 50,
        offset: 0,
        rows: [replyRow("d1"), replyRow("d2")],
        total: 2,
      };
    });
    const { queryClient, unmount } = renderInbox("/?section=needs-you&group=none");
    try {
      await screen.findByText("Which approach?");
      await user.click(screen.getByRole("button", { name: "View" }));
      await user.click(screen.getByRole("radio", { name: "Dismissed" }));
      expect(address()).toBe("/?show=dismissed&group=none");
      expect(screen.queryByRole("group", { name: "Inbox section" })).not.toBeInTheDocument();
      const status = how === "out" ? "pending" : how === "refused" ? "error" : "success";
      await waitFor(() =>
        expect(queryClient.getQueryState(dismissedThreadsQuery().queryKey)?.status).toBe(status)
      );
      if (how === "answered") {
        await waitFor(() => expect(rowIds()).toHaveLength(2));
      }
      expect(await fieldOptionNames(user, "Type")).toEqual([
        "Question, 0 rows",
        "Decision, 0 rows",
        "Approval, 0 rows",
        how === "answered" ? "Reply, 2 rows" : "Reply",
        how === "answered" ? "Agent message, 0 rows" : "Agent message",
      ]);
    } finally {
      unmount();
      listMyReplies.mockRestore();
      getAsk.mockRestore();
      getInbox.mockRestore();
    }
  }
);

test("a failed people read says so and leaves the assignee filter working from the address", async () => {
  const user = userEvent.setup();
  const rows = filterRows();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const listUsers = spyOn(api, "listUsers").mockRejectedValue(new Error("users unreachable"));
  const { unmount } = renderInbox("/?assignee=carol@example.com");
  try {
    await screen.findByText("Nothing matches this filter");
    await openAssignee(user);
    await screen.findByText("Could not load the people list.");
    // What the address filters by is still there to see and to switch off.
    expect(await assigneeOptionTexts()).toEqual(["Unassigned0", "✓carol@example.com0"]);

    const listbox = await screen.findByRole("listbox", { name: "Assignee options" });
    await user.click(within(listbox).getByRole("option", { name: /carol/ }));
    expect(screen.getByTestId("location").textContent).toBe("/?assignee=everyone");
    await user.click(within(listbox).getByRole("option", { name: /Unassigned/ }));
    expect(screen.getByTestId("location").textContent).toBe("/?assignee=unassigned");
  } finally {
    unmount();
    listUsers.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("a selected person the people list does not hold is still a row of the assignee control", async () => {
  const user = userEvent.setup();
  const rows = filterRows();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const listUsers = mockPeople();
  const { unmount } = renderInbox("/?assignee=carol@example.com");
  try {
    await screen.findByText("Nothing matches this filter");
    await openAssignee(user);
    expect(await assigneeOptionTexts()).toEqual([
      "Unassigned0",
      "aliceyou · 1",
      "bob1",
      "✓carol@example.com0",
    ]);
  } finally {
    unmount();
    listUsers.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("an empty list speaks for whoever it was for: nothing needs you, or nothing needs anyone", async () => {
  const rows = filterRows();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(
    rows.filter((row) => row.id !== "ask-mine")
  );
  const getAsk = mockAskReads(rows);
  const own = renderInbox();
  try {
    expect(await screen.findByText("Nothing needs you")).toBeTruthy();
  } finally {
    own.unmount();
  }
  getInbox.mockResolvedValue([]);
  const cleared = renderInbox("/?assignee=everyone");
  try {
    expect(await screen.findByText("Nothing needs anyone")).toBeTruthy();
  } finally {
    cleared.unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("a filter change replaces the history entry instead of piling one up per pick", async () => {
  const user = userEvent.setup();
  const rows = filterRows();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const listUsers = mockPeople();
  const { unmount } = renderInbox(["/agents", "/"]);
  try {
    await screen.findByText("Which approach?");
    await toggleAssignee(user, /bob/);
    await waitFor(() =>
      expect(screen.getByTestId("location").textContent).toBe("/?assignee=alice&assignee=bob")
    );

    await user.click(screen.getByRole("button", { name: "History back" }));
    // Back leaves the Inbox altogether: the pick replaced the entry it was made on.
    await waitFor(() => expect(screen.getByTestId("location").textContent).toBe("/agents"));
  } finally {
    unmount();
    listUsers.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("a caller supplying onFilterChange (the Inbox drawer) keeps the filter local: the address is untouched", async () => {
  const user = userEvent.setup();
  const rows = filterRows();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const listUsers = mockPeople();
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  const changes: InboxRoute[] = [];
  const view = render(
    <MemoryRouter>
      <QueryClientProvider client={queryClient}>
        <RouteProbe />
        <Inbox
          filter={{}}
          keymapScope={DIALOG_SCOPE}
          onFilterChange={(next) => changes.push(next)}
        />
      </QueryClientProvider>
    </MemoryRouter>
  );
  try {
    await screen.findByText("Which approach?");
    await toggleAssignee(user, /bob/);
    expect(changes).toEqual([{ assignees: ["alice", "bob"] }]);
    expect(screen.getByTestId("location").textContent).toBe("/");
    // The caller owns the filter, so the page it is embedded on lists what it lists.
    expect(screen.queryByText("Bob's question?")).not.toBeInTheDocument();
  } finally {
    view.unmount();
    listUsers.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("Assign to me PATCHes the viewer's lowercase login and keeps its row until the save lands", async () => {
  const user = userEvent.setup();
  // A row the server resolved nobody for, which is what the Unassigned filter and "Assign to
  // me" are written against: every project names a default assignee now, so this is a row an
  // older server answers, and the control's own behaviour is what this reads.
  const orphan = issueAsk(
    {
      id: "ask-orphan",
      issue: { assignee: null, key: "CORE-3", title: "Nobody's issue" },
      issue_key: "CORE-3",
      question: "Orphan question?",
    },
    null
  );
  const rows = [orphan];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const save = Promise.withResolvers<Issue>();
  const patchIssue = answerIssuePatches().mockImplementation(() => save.promise);
  const { unmount } = renderInbox("/?assignee=unassigned", { pane: false });
  try {
    await screen.findByText("Orphan question?");
    await user.click(screen.getByRole("button", { name: "Assign CORE-3 to me" }));
    await waitFor(() =>
      expect(patchIssue).toHaveBeenCalledWith("CORE-3", { assignee: "alice" }, keyedAttempt)
    );
    // The optimistic assignment takes the row out of this filter at once; the live write keeps
    // it on screen, so `Assigning…` is shown by the control the reader clicked.
    await waitFor(() =>
      expect(screen.getByRole("button", { name: "Assign CORE-3 to me" }).textContent).toBe(
        "Assigning…"
      )
    );
    expect(rowIds()).toEqual(["ask-orphan"]);
    // Once the server has recorded it, the refetched inbox carries the new assignee, and with
    // it the person the row waits on (`coalesce(a.asked_of, i.assignee, p.default_assignee)`,
    // which the server resolves).
    getInbox.mockResolvedValue([
      {
        ...orphan,
        issue: { assignee: "alice", key: "CORE-3", title: "Nobody's issue" },
        waiting_on_person: "alice",
      },
    ]);
    await act(async () => {
      save.resolve(narrowIssueOf(orphan, "alice"));
      await save.promise;
    });
    // Nobody's no longer, the row leaves this filter once the save settles and the refetch
    // lands.
    await waitFor(() => expect(rowIds()).toEqual([]));
  } finally {
    unmount();
    patchIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("a refused Assign to me keeps its row under the Unassigned filter, with the reason and a working Retry", async () => {
  const user = userEvent.setup();
  const orphan = issueAsk(
    {
      id: "ask-orphan",
      issue: { assignee: null, key: "CORE-3", title: "Nobody's issue" },
      issue_key: "CORE-3",
      question: "Orphan question?",
    },
    null
  );
  const rows = [orphan];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const firstSave = Promise.withResolvers<Issue>();
  let attempts = 0;
  const patchIssue = answerIssuePatches().mockImplementation(async () => {
    attempts += 1;
    return attempts === 1 ? firstSave.promise : narrowIssueOf(orphan, "alice");
  });
  const { unmount } = renderInbox("/?assignee=unassigned", { pane: false });
  try {
    await screen.findByText("Orphan question?");
    await user.click(screen.getByRole("button", { name: "Assign CORE-3 to me" }));
    // Assigned optimistically, the row matches nothing this filter lists - and stays.
    await waitFor(() =>
      expect(screen.getByRole("button", { name: "Assign CORE-3 to me" }).textContent).toBe(
        "Assigning…"
      )
    );
    expect(rowIds()).toEqual(["ask-orphan"]);

    await act(async () => {
      firstSave.reject(
        new ApiError(409, { code: "ISSUE_CLOSED", error: "CORE-3 is closed; reopen it first" })
      );
      await firstSave.promise.catch(() => undefined);
    });
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("CORE-3 is closed; reopen it first");
    expect(rowIds()).toEqual(["ask-orphan"]);

    getInbox.mockResolvedValue([
      {
        ...orphan,
        issue: { assignee: "alice", key: "CORE-3", title: "Nobody's issue" },
        waiting_on_person: "alice",
      },
    ]);
    await user.click(within(alert).getByRole("button", { name: /Retry/ }));
    await waitFor(() => expect(patchIssue).toHaveBeenCalledTimes(2));
    await waitFor(() => expect(rowIds()).toEqual([]));
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  } finally {
    unmount();
    patchIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

/** What the reader sees of a row's control through a write: each drawing `commits` recorded, told
 *  once for each run of commits that drew it. */
function drawnChanges(commits: readonly { readonly drawn: string }[]): string[] {
  return commits
    .map(({ drawn }) => drawn)
    .filter((drawn, at, all) => at === 0 || all[at - 1] !== drawn);
}

/** What the row of `askId` draws of its Assign to me for `issueKey`: the button, held
 *  (`aria-disabled`, `held-press.ts`) or free, and its words; `(no button)`, or `(no row)` while
 *  the list draws no such row. */
function drawnAssign(askId: string, issueKey: string): string {
  const row = document.querySelector(`[data-inbox-row="${askId}"]`);
  if (row === null) return "(no row)";
  const button = row.querySelector(`button[aria-label="Assign ${issueKey} to me"]`);
  if (button === null) return "(no button)";
  const held = button.getAttribute("aria-disabled") === "true" ? "held" : "free";
  return `${held} ${button.textContent}`;
}

// Under the Unassigned filter the optimistic assignment takes the row out of the filter, and the
// Inbox keeps the row while the save is out (`AskAssignWritesProvider`). It lets go of the row in
// the commit that draws the save's answer, while the button is still held from the press
// (`useHeldThroughAnswer`), so the button goes with its row while it is held, and keeps the focus
// and takes no second press until then.
test("Assign to me stays held until it goes with its row, in the commit that draws its answer", async () => {
  const user = userEvent.setup();
  const orphan = issueAsk(
    {
      id: "ask-orphan",
      issue: { assignee: null, key: "CORE-3", title: "Nobody's issue" },
      issue_key: "CORE-3",
      question: "Orphan question?",
    },
    null
  );
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([orphan]);
  const getAsk = mockAskReads([orphan]);
  const save = Promise.withResolvers<Issue>();
  const patchIssue = answerIssuePatches().mockImplementation(() => save.promise);
  const commits = recordCommits<null>(() => drawnAssign("ask-orphan", "CORE-3"));
  const { unmount } = renderInbox("/?assignee=unassigned", { commits, pane: false });
  try {
    await screen.findByText("Orphan question?");
    const button = screen.getByRole("button", { name: "Assign CORE-3 to me" });
    const fromPress = commits.markAt(button, "click");
    await user.click(button);
    await waitFor(() =>
      expect(patchIssue).toHaveBeenCalledWith("CORE-3", { assignee: "alice" }, keyedAttempt)
    );
    getInbox.mockResolvedValue([
      {
        ...orphan,
        issue: { assignee: "alice", key: "CORE-3", title: "Nobody's issue" },
        waiting_on_person: "alice",
      },
    ]);
    await act(async () => {
      save.resolve(narrowIssueOf(orphan, "alice"));
      await save.promise;
    });
    await waitFor(() => expect(rowIds()).toEqual([]));

    // The commit that draws the answer is the one the row goes in: the button is held until
    // then.
    expect(drawnChanges(fromPress())).toEqual(["held Assigning…", "(no row)"]);
  } finally {
    unmount();
    patchIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// The hand-on's optimistic `waiting_on_person` takes the row out of the reader's own list as
// the write starts, which would unmount the card holding the control: the list holds the write
// itself, by ask, through the context it provides (`AskHandOnWritesContext`), and keeps the row
// while the write is out, so the refusal is shown where the reader pressed rather than lost to a
// remount.
test("a refused hand-on keeps its row in the reader's own list, with the reason and a working Retry", async () => {
  const user = userEvent.setup();
  // Handed to alice on an issue bob holds, so the row is alice's and handing it back to bob
  // takes it out of her list.
  const mine = issueAsk({
    asked_of: "alice",
    id: "ask-mine",
    issue: { assignee: "bob", key: "CORE-4", title: "Bob's issue" },
    issue_key: "CORE-4",
    question: "Hand this on?",
  });
  const rows = [mine];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const people = mockPeople();
  const firstHandOn = Promise.withResolvers<InboxRow>();
  let attempts = 0;
  const handedBack = { ...mine, asked_of: null, waiting_on_person: "bob" };
  const handAskTo = spyOn(api, "handAskTo").mockImplementation(async () => {
    attempts += 1;
    return attempts === 1 ? firstHandOn.promise : handedBack;
  });
  const { unmount } = renderInbox("/", { pane: false });
  try {
    await screen.findByText("Hand this on?");
    await handOnFromMenu(user, rowOf("ask-mine"), "bob");
    await waitFor(() => expect(handAskTo).toHaveBeenCalledWith("ask-mine", "bob", keyedAttempt));
    // Handed on optimistically, the row waits on somebody else - and stays.
    await waitFor(() => expect(screen.getByText("Handing on…")).toBeTruthy());
    expect(rowIds()).toEqual(["ask-mine"]);

    await act(async () => {
      firstHandOn.reject(
        new ApiError(409, {
          code: "ASK_NOT_OPEN",
          error: "only open asks may be handed to another person",
        })
      );
      await firstHandOn.promise.catch(() => undefined);
    });
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent("only open asks may be handed to another person");
    expect(rowIds()).toEqual(["ask-mine"]);

    // The card's own Retry writes again; the row leaves once the server takes it and the
    // refetched inbox says bob waits on it.
    getInbox.mockResolvedValue([handedBack]);
    await user.click(within(alert).getByRole("button", { name: /Retry/ }));
    await waitFor(() => expect(handAskTo).toHaveBeenCalledTimes(2));
    await waitFor(() => expect(rowIds()).toEqual([]));
    expect(screen.queryByRole("alert")).not.toBeInTheDocument();
  } finally {
    unmount();
    handAskTo.mockRestore();
    people.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// An open panel reads a press outside it in the capture phase, so a control that stops a press
// from reaching the row under it cannot keep the Filter panel open, or let two cards' menus stand
// open at once. The card's More actions opens its menu (`SplitButton`), which stops the presses
// inside it.
test("a press on a card's More actions closes the open Filter panel, and another card's open menu", async () => {
  const user = userEvent.setup();
  const rows = [
    issueAsk({ id: "ask-a", question: "First question?" }),
    issueAsk({
      id: "ask-b",
      issue: { assignee: "alice", key: "CORE-2", title: "Other thing" },
      issue_key: "CORE-2",
      question: "Second question?",
    }),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const people = mockPeople();
  const { unmount } = renderInbox("/", { pane: false });
  const moreActions = (askId: string) =>
    within(rowOf(askId)).getByRole("button", { name: "More actions" });
  const menus = () => screen.queryAllByRole("menu", { name: "More actions" });
  try {
    await screen.findByText("Second question?");
    await openFilterFields(user);
    expect(screen.getByRole("dialog", { name: "Filter" })).toBeTruthy();
    await user.click(moreActions("ask-a"));
    expect(
      screen.queryByRole("dialog", { name: "Filter" }),
      "a press on More actions left the Filter panel open"
    ).toBeNull();
    await waitFor(() => expect(menus()).toHaveLength(1));
    const first = menus()[0];

    await user.click(moreActions("ask-b"));
    expect(
      first,
      "a press on another card's More actions left the first menu open"
    ).not.toBeInTheDocument();
    expect(menus()).toHaveLength(1);
    expect(moreActions("ask-b")).toHaveAttribute("aria-expanded", "true");
  } finally {
    unmount();
    people.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("a sibling ask of the same issue leaving the list does not drop an in-flight Assign to me: its refusal still shows", async () => {
  const user = userEvent.setup();
  // Two rows the server resolved nobody for, which is what "Assign to me" is written against.
  const askA = issueAsk(
    {
      id: "ask-a",
      issue: { assignee: null, key: "CORE-3", title: "Nobody's issue" },
      issue_key: "CORE-3",
      question: "Question A?",
    },
    null
  );
  const askB = issueAsk(
    {
      id: "ask-b",
      issue: { assignee: null, key: "CORE-3", title: "Nobody's issue" },
      issue_key: "CORE-3",
      question: "Question B?",
    },
    null
  );
  const rows = [askA, askB];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const save = Promise.withResolvers<Issue>();
  const patchIssue = answerIssuePatches().mockImplementation(() => save.promise);
  const { queryClient, unmount } = renderInbox("/?assignee=everyone", { pane: false });
  try {
    await screen.findByText("Question A?");
    const rowA = () => screen.getByTestId("ask-ask-a").closest<HTMLElement>("[data-inbox-row]");
    await user.click(
      within(rowA() as HTMLElement).getByRole("button", { name: "Assign CORE-3 to me" })
    );
    await waitFor(() => expect(patchIssue).toHaveBeenCalledTimes(1));
    // Both rows are the viewer's optimistically, so B loses its own control; A's write is live.
    await waitFor(() =>
      expect(
        within(rowA() as HTMLElement).getByRole("button", { name: "Assign CORE-3 to me" })
          .textContent
      ).toBe("Assigning…")
    );
    expect(
      within(rowOf("ask-b")).queryByRole("button", { name: /Assign .* to me/ })
    ).not.toBeInTheDocument();

    // B is answered elsewhere and leaves the list while A's save is still in flight.
    act(() => {
      queryClient.setQueriesData<InboxRow[]>({ queryKey: ["inbox"] }, (current) =>
        current?.filter((row) => row.id !== "ask-b")
      );
    });
    await waitFor(() => expect(screen.queryByText("Question B?")).not.toBeInTheDocument());
    expect(
      within(rowA() as HTMLElement).getByRole("button", { name: "Assign CORE-3 to me" })
    ).toBeTruthy();

    // The server refuses: A rolls back, and its own control shows the reason.
    await act(async () => {
      save.reject(
        new ApiError(409, { code: "ISSUE_CLOSED", error: "CORE-3 is closed; reopen it first" })
      );
      await save.promise.catch(() => undefined);
    });
    const alert = await within(rowA() as HTMLElement).findByRole("alert");
    expect(alert).toHaveTextContent("CORE-3 is closed; reopen it first");
    expect(rowIds()).toContain("ask-a");
  } finally {
    unmount();
    patchIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("Blocked on you counts the reader's own questions, and does not move when the filter widens", async () => {
  const mine = issueAsk({ id: "ask-mine" });
  const bobs = issueAsk({
    id: "ask-bob",
    issue: { assignee: "bob", key: "CORE-2", title: "Bob's issue" },
    issue_key: "CORE-2",
    question: "Bob's question?",
  });
  // Nobody is named on this issue, so its question reaches the project's default assignee.
  const orphan = issueAsk({
    id: "ask-orphan",
    issue: { assignee: null, key: "CORE-3", title: "Nobody's issue" },
    issue_key: "CORE-3",
    question: "Orphan question?",
  });
  const rows = [mine, bobs, orphan];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const own = renderInbox();
  try {
    await screen.findByText("Which approach?");
    expect(rowIds()).toEqual(["ask-mine"]);
    // One question of the three is on the reader's own issue; the needs-you control counts
    // that one, as the banner it replaced did (INFRA-3135, R7).
    expect(screen.getByRole("button", { name: /Blocked on you: 1 item/ })).toBeTruthy();
  } finally {
    own.unmount();
  }
  const everyone = renderInbox("/?assignee=everyone");
  try {
    await screen.findByText("Bob's question?");
    expect([...rowIds()].sort()).toEqual(["ask-bob", "ask-mine", "ask-orphan"]);
    // The list widened; what waits on the reader did not, so the control says the same thing.
    expect(screen.getByRole("button", { name: /Blocked on you: 1 item/ })).toBeTruthy();
  } finally {
    everyone.unmount();
  }
  const narrowed = renderInbox(`/?assignee=${FIXTURE_PROJECT_DEFAULT}`);
  try {
    await screen.findByText("Orphan question?");
    expect(screen.getByRole("button", { name: /Blocked on you: 1 item/ })).toBeTruthy();
  } finally {
    narrowed.unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("choosing Blocked on you narrows the list to what waits on the reader, with no chip and no count, and All takes it off", async () => {
  const user = userEvent.setup();
  const rows = filterRows();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/?assignee=everyone");
  try {
    await screen.findByText("Bob's question?");
    const all = screen.getByRole("button", { name: "All" });
    expect(all).toHaveAttribute("aria-pressed", "true");
    await user.click(screen.getByRole("button", { name: /Blocked on you: 1 item/ }));

    // The press writes the section and takes the assignee parameter off, so the list is the
    // reader's own again (INFRA-3135, R7).
    await waitFor(() =>
      expect(screen.getByTestId("location").textContent).toBe("/?section=needs-you")
    );
    expect(rowIds()).toEqual(["ask-mine"]);
    expect(screen.getByRole("button", { name: /Blocked on you: 1 item/ })).toHaveAttribute(
      "aria-pressed",
      "true"
    );
    // The switch's choice is no narrowing of the Filter panel's: no chip, no count, nothing for
    // Clear filters to take off. All is the way back.
    expect(screen.queryByRole("button", { name: /^Remove .+ filter$/ })).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Filter" })).toBeTruthy();
    expect(screen.queryByRole("button", { name: "Clear filters" })).not.toBeInTheDocument();
    await user.click(all);
    await waitFor(() => expect(screen.getByTestId("location").textContent).toBe("/"));
    expect(all).toHaveAttribute("aria-pressed", "true");
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// The number counts the whole inbox, so a press that kept a field narrowing or the search text on
// would list fewer asks than it says (R7: the page shows every item the number counts). It takes
// both off, as it takes the assignee off, and keeps how the list is sorted and banded.
test("choosing Blocked on you takes the fields and the search off, so the list holds every ask it counts", async () => {
  const user = userEvent.setup();
  const rows = [
    issueAsk({ id: "ask-mine" }),
    inboxIssue("ask-urgent", "CORE-4", "Ship the fix tonight?", { priority: 0 }),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/?priority=P0&q=ship&sort=urgency&group=waiting-on");
  try {
    await screen.findByText("Ship the fix tonight?");
    expect(rowIds()).toEqual(["ask-urgent"]);
    await user.click(screen.getByRole("button", { name: /^Blocked on you: 2 items/ }));

    await waitFor(() =>
      expect(screen.getByTestId("location").textContent).toBe(
        "/?section=needs-you&sort=urgency&group=waiting-on"
      )
    );
    expect([...rowIds()].sort()).toEqual(["ask-mine", "ask-urgent"]);
    expect(screen.getByRole("searchbox", { name: "Search asks" })).toHaveValue("");
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// Clear filters takes the Filter panel's narrowings off and leaves the switch's choice, so
// `section=needs-you` stays in the address (R8; ST7 row 6).
test("Clear filters under Blocked on you takes the field off and keeps the section", async () => {
  const user = userEvent.setup();
  const rows = filterRows();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox(
    "/?section=needs-you&q=approach&sort=urgency&group=none&type=question"
  );
  try {
    await screen.findByText("Which approach?");
    expect(screen.getByRole("button", { name: "Filter · 1" })).toBeTruthy();
    await user.click(screen.getByRole("button", { name: "Clear filters" }));
    await waitFor(() =>
      expect(screen.getByTestId("location").textContent).toBe(
        "/?section=needs-you&q=approach&sort=urgency&group=none"
      )
    );
    expect(screen.getByRole("button", { name: /^Blocked on you\b/ })).toHaveAttribute(
      "aria-pressed",
      "true"
    );
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("Snooze folds a row into Later until the reader un-snoozes it", async () => {
  const user = userEvent.setup();
  const askA = issueAsk({ id: "ask-a" });
  const askB = issueAsk({
    id: "ask-b",
    issue: { assignee: "alice", key: "CORE-2", title: "Other issue" },
    issue_key: "CORE-2",
    question: "Which format?",
  });
  // The server's answer moves with the writes, so the refetch each write triggers returns what
  // the server would now hold rather than resurrecting the pre-snooze list.
  let served: InboxRow[] = [askA, askB];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    served = served.map((row) => (row.id === id ? { ...row, snoozed_until: until } : row));
    return { snoozed_until: until };
  });
  const unsnoozeAsk = spyOn(api, "unsnoozeAsk").mockImplementation(async (id) => {
    served = served.map((row) => (row.id === id ? { ...row, snoozed_until: null } : row));
  });
  const getAsk = mockAskReads([askA, askB]);
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });
  try {
    await screen.findByText("Which format?");
    expect(headings()).toEqual(["Waiting on you (2)"]);
    expect(screen.getByRole("button", { name: /Blocked on you: 2 items/ })).toBeTruthy();

    const row = screen.getByTestId("ask-ask-b").closest<HTMLElement>("[data-inbox-row]");
    if (row === null) throw new Error("ask-b row missing");
    // The moment the reader picks is held still, so the snooze the pick writes is a moment the
    // row can name: 09:00 the next morning in the reader's own timezone. Held until the row
    // ends, so every reading of the clock the fold makes is that same moment.
    const picked = new Date();
    setSystemTime(picked);
    await pickIn(
      user,
      () => within(row).getByLabelText("Snooze CORE-2: Which format?"),
      "Tomorrow"
    );

    // Folded by default: the row leaves the list, and the band's count says where it went.
    await waitFor(() => expect(headings()).toEqual(["Waiting on you (1)", "Later (1)"]));
    expect(rowIds()).toEqual(["ask-a"]);
    expect(screen.getByRole("button", { name: /Blocked on you: 1 item/ })).toBeTruthy();
    expect(snoozeAsk).toHaveBeenCalledTimes(1);
    const [, body] = snoozeAsk.mock.calls[0] ?? [];
    const nextMorning = new Date(picked);
    nextMorning.setDate(nextMorning.getDate() + 1);
    nextMorning.setHours(9, 0, 0, 0);
    expect(body?.snoozed_until).toBe(nextMorning.toISOString());

    await user.click(screen.getByRole("button", { name: /^Later \(1\)/ }));
    const later = screen.getByTestId("ask-ask-b").closest<HTMLElement>("[data-inbox-row]");
    expect(later?.getAttribute("data-inbox-section")).toBe("later");

    await user.click(
      within(later as HTMLElement).getByRole("button", { name: "Un-snooze CORE-2: Which format?" })
    );
    await waitFor(() => expect(headings()).toEqual(["Waiting on you (2)"]));
    expect(unsnoozeAsk).toHaveBeenCalledWith("ask-b", keyedAttempt);
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(screen.getByRole("button", { name: /Blocked on you: 2 items/ })).toBeTruthy();
  } finally {
    setSystemTime();
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
    unsnoozeAsk.mockRestore();
  }
});

test("an agent's reply on a snoozed row leaves it in Later and off Waiting on you", async () => {
  const user = userEvent.setup();
  const snoozed = issueAsk({
    id: "ask-snoozed",
    question: "Which format?",
    snoozed_until: soon(),
    waiting_on: "agent",
  });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([snoozed]);
  const getAsk = mockAskReads([snoozed]);
  const { queryClient, unmount } = renderInbox("/", { pane: false });
  try {
    await waitFor(() => expect(headings()).toEqual(["Later (1)"]));
    expect(rowIds()).toEqual([]);

    // The agent answers: the turn is the reader's again and the row carries the agent's reply -
    // exactly the change that could pull a deferred ask back onto the list.
    act(() => {
      queryClient.setQueryData<InboxRow[]>(
        ["inbox"],
        [
          {
            ...snoozed,
            last_reply: {
              author: { id: "session-1", kind: "session" },
              created_at: "2026-09-11T01:00:00Z",
            },
            waiting_on: "human",
          },
        ]
      );
    });

    expect(headings()).toEqual(["Later (1)"]);
    expect(screen.queryByText("Waiting on you")).not.toBeInTheDocument();
    expect(screen.getByRole("button", { name: "Blocked on you" })).toHaveTextContent(
      /^Blocked on you$/
    );
    expect(rowIds()).toEqual([]);

    // Opening the band shows it there, still deferred, with its return time.
    await user.click(screen.getByRole("button", { name: /^Later \(1\)/ }));
    const row = await screen.findByTestId("ask-ask-snoozed");
    expect(row.closest("[data-inbox-section]")?.getAttribute("data-inbox-section")).toBe("later");
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("a snooze whose moment has passed is an ordinary row again", async () => {
  const lapsed = issueAsk({
    id: "ask-lapsed",
    question: "Which format?",
    snoozed_until: "2020-01-01T00:00:00.000Z",
  });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([lapsed]);
  const getAsk = mockAskReads([lapsed]);
  const { unmount } = renderInbox("/?group=waiting-on");
  try {
    await screen.findByText("Which format?");
    expect(headings()).toEqual(["Waiting on you (1)"]);
    expect(rowIds()).toEqual(["ask-lapsed"]);
    expect(screen.getByRole("button", { name: /Blocked on you: 1 item/ })).toBeTruthy();
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("a snooze still saving says Snoozing…, not Un-snoozing…, in the band its row is leaving", async () => {
  const user = userEvent.setup();
  const row = issueAsk({ id: "ask-b", question: "Which format?" });
  let served: InboxRow[] = [row];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  // Held open, so the render under test is the one while the write is in flight.
  let settle: (() => void) | undefined;
  const snoozeAsk = answerAskSnoozes().mockImplementation(
    (id, { snoozed_until: until }) =>
      new Promise((resolve) => {
        settle = () => {
          served = served.map((each) =>
            each.id === id ? { ...each, snoozed_until: until } : each
          );
          resolve({ snoozed_until: until });
        };
      })
  );
  const getAsk = mockAskReads([row]);
  const { unmount } = renderInbox("/", { pane: false });
  try {
    await screen.findByText("Which format?");
    const snooze = screen.getByLabelText("Snooze CORE-1: Which format?");
    await pickIn(user, () => snooze, "Tomorrow");

    // The optimistic update has already given the row the moment it is going to, and the row
    // stays in the band the reader saw it in until the save lands, but the label must say what
    // the reader did, not where the row is going. The optimistic return time is shown beside it;
    // that is the snooze being saved.
    await waitFor(() => expect(document.querySelector("[data-inbox-snoozed-until]")).toBeTruthy());
    expect(screen.getByText("Snoozing…")).toBeTruthy();
    expect(screen.queryByText("Un-snoozing…")).not.toBeInTheDocument();

    // Once it settles the row moves into Later and reports its state again, not the last thing
    // done to it.
    await act(async () => {
      settle?.();
      await Promise.resolve();
    });
    await waitFor(() => expect(headings()).toEqual(["Later (1)"]));
    await user.click(screen.getByRole("button", { name: /^Later \(1\)/ }));
    await waitFor(() =>
      expect(
        screen.getByRole("button", { name: "Un-snooze CORE-1: Which format?" }).textContent
      ).toBe("Un-snooze")
    );
    expect(screen.queryByText("Snoozing…")).not.toBeInTheDocument();
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

test("a refused snooze rolls the row back and says why, where the reader can still see it", async () => {
  const user = userEvent.setup();
  const row = issueAsk({ id: "ask-b", question: "Which format?" });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([row]);
  const snoozeAsk = answerAskSnoozes().mockRejectedValue(
    new ApiError(400, { code: "SNOOZE_INPUT", error: "snoozed_until must be in the future" })
  );
  const getAsk = mockAskReads([row]);
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });
  try {
    await screen.findByText("Which format?");
    const snooze = screen.getByLabelText("Snooze CORE-1: Which format?");
    await pickIn(user, () => snooze, "Tomorrow");

    // The row comes back to the band it was in, and the reason comes with it - the control is
    // kept mounted through the fold, so the refusal is not thrown away with the row.
    await waitFor(() => expect(headings()).toEqual(["Waiting on you (1)"]));
    expect(rowIds()).toEqual(["ask-b"]);
    expect(screen.getByText("snoozed_until must be in the future")).toBeTruthy();
    expect(screen.getByRole("button", { name: /Blocked on you: 1 item/ })).toBeTruthy();
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// A snooze is a `PUT` of the row's moment. One the reader stopped may have been saved, so the row
// neither says it failed nor shows the stopped write's own words, which are a composer's and
// speak of a message: it says what its Retry does with the snooze.
test("a snooze the reader stopped says what Retry does, not a message's words", async () => {
  const row = issueAsk({ id: "ask-b", question: "Which format?" });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([row]);
  const snoozeAsk = answerAskSnoozes().mockRejectedValue(
    new NetworkError("/api/v1/me/asks/ask-b/snooze", new TypeError("Failed to fetch"))
  );
  const getAsk = mockAskReads([row]);
  const { queryClient, unmount } = renderInbox("/?group=waiting-on", { pane: false });
  try {
    await screen.findByText("Which format?");
    jest.useFakeTimers();
    const snooze = screen.getByLabelText("Snooze CORE-1: Which format?");
    await pickIn(userOnFakeClock(), () => snooze, "Tomorrow");
    await stopTheLateWrite(queryClient);

    // The alert's paragraph, without its Retry button's name.
    expect(screen.getByRole("alert").querySelector("p")?.textContent).toBe(
      stoppedWriteNote("the snooze", "saved", {
        method: "PUT",
        stopped: new SendStoppedError(),
      })
    );
  } finally {
    realClock();
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// A press carries every value its Retry sends, the ask it is of among them: a Retry of a snooze
// the reader stopped is of that press's ask under that press's key. The list holds each write by
// its ask, so the control drawn for another ask shows none of it, and the control drawn for the
// ask again shows the stopped write and its Retry. The case draws one control for one ask, then
// for another, then for the first again.
test("a snooze's Retry is of the ask its press was of, under its key, from the control drawn for that ask again", async () => {
  jest.useFakeTimers();
  const user = userOnFakeClock();
  const snoozeAsk = answerAskSnoozes().mockRejectedValue(
    new NetworkError("/api/v1/me/asks/ask-a/snooze", new TypeError("Failed to fetch"))
  );
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  const drawn = (askId: string) => (
    <QueryClientProvider client={queryClient}>
      <SnoozeWrites>
        <SnoozeControl askId={askId} label={askId} snoozedUntil={null} />
      </SnoozeWrites>
    </QueryClientProvider>
  );
  const view = render(drawn("ask-a"));
  try {
    const snooze = screen.getByLabelText("Snooze ask-a");
    await pickIn(user, () => snooze, "Tomorrow");
    await stopTheLateWrite(queryClient);
    const stoppedKey = snoozeAsk.mock.calls[0]?.[2]?.key;
    const stopped = snoozeAsk.mock.calls.length;

    view.rerender(drawn("ask-b"));
    expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();

    view.rerender(drawn("ask-a"));
    snoozeAsk.mockImplementation(async (_id, { snoozed_until }) => ({ snoozed_until }));
    await user.click(screen.getByRole("button", { name: "Retry" }));
    await tick(1_000);

    expect(snoozeAsk).toHaveBeenCalledTimes(stopped + 1);
    const again = snoozeAsk.mock.calls.at(-1);
    expect(again?.[0]).toBe("ask-a");
    expect(again?.[2]?.key).toBe(stoppedKey);
  } finally {
    realClock();
    view.unmount();
    snoozeAsk.mockRestore();
  }
});

// The row a snooze out asks the Inbox to hold is its press's ask too: with the control drawn for
// another ask while the snooze of the first is out, the list keeps the first ask's row held,
// holds no row for the ask the control shows, and lets the first go once Dispatch answers.
test("a snooze out when the control is drawn for another ask holds the row of the ask it was pressed on", async () => {
  const user = userEvent.setup();
  const landing = Promise.withResolvers<{ snoozed_until: string }>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(() => landing.promise);
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  /** Each set of asks the list held for a snooze out, in order. */
  const held: string[][] = [];
  const onOut = (out: ReadonlySet<string>) => {
    held.push([...out]);
  };
  const drawn = (askId: string) => (
    <QueryClientProvider client={queryClient}>
      <SnoozeWrites onOut={onOut}>
        <SnoozeControl askId={askId} label={askId} snoozedUntil={null} />
      </SnoozeWrites>
    </QueryClientProvider>
  );
  const view = render(drawn("ask-a"));
  try {
    const snooze = screen.getByLabelText("Snooze ask-a");
    await pickIn(user, () => snooze, "Tomorrow");
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(1));
    expect(held).toEqual([[], ["ask-a"]]);

    view.rerender(drawn("ask-b"));
    expect(held).toEqual([[], ["ask-a"]]);

    landing.resolve({ snoozed_until: "2026-11-17T09:00:00Z" });
    await waitFor(() => expect(held.length).toBe(3));
    expect(held).toEqual([[], ["ask-a"], []]);
  } finally {
    view.unmount();
    snoozeAsk.mockRestore();
  }
});

/** What the row of `askId` draws of its Snooze control, named for `label`: the Snooze list's
 *  trigger, or Un-snooze where that is drawn instead, held (`aria-disabled`) or free; `(no row)`
 *  while the list draws no such row. */
function drawnSnooze(askId: string, label: string): string {
  const row = document.querySelector<HTMLElement>(`[data-inbox-row="${askId}"]`);
  if (row === null) return "(no row)";
  const control =
    within(row).queryByLabelText(`Snooze ${label}`) ??
    row.querySelector(`button[aria-label="Un-snooze ${label}"]`);
  if (control === null) return "(no control)";
  const held = control.getAttribute("aria-disabled") === "true" ? "held" : "free";
  return `${control.matches("[data-inbox-snooze]") ? "Snooze" : "Un-snooze"} ${held}`;
}

/** Presses what the row of `askId` draws of its Snooze control, named for `label`, as a reader
 *  would: a press of the Snooze list's trigger and a pick of Next week from the list it opens - a
 *  held trigger opens none - or a click on Un-snooze where that is drawn instead. */
async function pressDrawnSnooze(user: UserEvent, askId: string, label: string): Promise<void> {
  const row = rowOf(askId);
  const unsnooze = within(row).queryByRole("button", { name: `Un-snooze ${label}` });
  if (unsnooze === null) {
    const trigger = within(row).getByLabelText(`Snooze ${label}`);
    await user.click(trigger);
    if (trigger.getAttribute("aria-expanded") === "true") {
      await user.click(within(panelOf(trigger)).getByRole("option", { name: "Next week" }));
    }
  } else {
    await user.click(unsnooze);
  }
}

// A Snooze pick keeps its row in the band the reader saw it in while the write is out, held and
// showing the moment being saved, and the row moves into Later, which starts folded, in the commit
// after the write's answer, where the Inbox lets go of the row. The list stays drawn and held from
// the pick through that commit - the optimistic moment would draw Un-snooze in its place - and
// goes with its row in the commit its hold ends. The write is out for two frames and their tasks
// here, as a server slower than a frame keeps it, and the list's trigger keeps the focus all that
// time.
test("a Snooze pick keeps its row in its band, held, through the commit after its answer, and its row folds away with the trigger still held", async () => {
  const user = userEvent.setup();
  const askA = issueAsk({ id: "ask-a" });
  const askB = issueAsk({
    id: "ask-b",
    issue: { assignee: "alice", key: "CORE-2", title: "Other issue" },
    issue_key: "CORE-2",
    question: "Which format?",
  });
  const askC = issueAsk({
    id: "ask-c",
    issue: { assignee: "alice", key: "CORE-3", title: "Third issue" },
    issue_key: "CORE-3",
    question: "Which owner?",
  });
  let served: InboxRow[] = [askA, askB, askC];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const landing = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    await landing.promise;
    served = served.map((row) => (row.id === id ? { ...row, snoozed_until: until } : row));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads([askA, askB, askC]);
  const commits = recordCommits<null>(() => drawnSnooze("ask-b", "CORE-2: Which format?"));
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  const view = render(
    <MemoryRouter>
      <QueryClientProvider client={queryClient}>
        <KeymapProvider>
          <main>
            <commits.Recorded host={null}>
              <Inbox pane={false} />
            </commits.Recorded>
          </main>
        </KeymapProvider>
      </QueryClientProvider>
    </MemoryRouter>
  );
  try {
    await screen.findByText("Which format?");
    const bands = headings();
    const band = rowOf("ask-b").getAttribute("data-inbox-group");
    const trigger = within(rowOf("ask-b")).getByLabelText("Snooze CORE-2: Which format?");
    act(() => trigger.focus());
    await user.click(trigger);
    const tomorrow = within(panelOf(trigger)).getByRole("option", { name: "Tomorrow" });
    const fromPick = commits.markAt(tomorrow, "click");
    await user.click(tomorrow);
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(1));
    await afterFrameAndTasks();
    await afterFrameAndTasks();
    expect(trigger).toHaveFocus();
    // Out, the row is where the reader saw it, with the moment being saved before its list.
    expect(headings()).toEqual(bands);
    expect(rowIds()).toEqual(["ask-a", "ask-b", "ask-c"]);
    expect(rowOf("ask-b").getAttribute("data-inbox-group")).toBe(band);
    expect(rowOf("ask-b").querySelector("[data-inbox-snoozed-until]")).not.toBeNull();

    await act(async () => {
      landing.resolve();
      await landing.promise;
    });
    await waitFor(() => expect(rowIds()).toEqual(["ask-a", "ask-c"]));
    expect(drawnChanges(fromPick())).toEqual(["Snooze held", "(no row)"]);
    expect(screen.getByRole("button", { name: /^Later \(1\)/ })).toBeTruthy();
  } finally {
    view.unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// An Un-snooze press is held to the rule a Snooze pick is: its row stays in Later while the write
// is out, and Un-snooze stays drawn there, held, from the press through the commit after the
// answer - the optimistic moment would draw the Snooze list in its place - so it goes with its row
// in the commit its hold ends. The write is out for two frames and their tasks here, as a server
// slower than a frame keeps it. The reader has folded the band the row returns to, so the row
// leaves the page as it leaves Later.
test("an Un-snooze press keeps its button held in Later through the commit after its answer, and its row leaves Later with the button still held", async () => {
  const user = userEvent.setup();
  const askA = inboxIssue("ask-a", "CORE-1", "Which approach?");
  const askB = inboxIssue("ask-b", "CORE-2", "Which format?", { snoozed_until: soon() });
  const askC = inboxIssue("ask-c", "CORE-3", "Which owner?", { snoozed_until: soon() });
  let served: InboxRow[] = [askA, askB, askC];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const landing = Promise.withResolvers<void>();
  const unsnoozeAsk = spyOn(api, "unsnoozeAsk").mockImplementation(async (id) => {
    await landing.promise;
    served = served.map((row) => (row.id === id ? { ...row, snoozed_until: null } : row));
  });
  const getAsk = mockAskReads([askA, askB, askC]);
  const commits = recordCommits<null>(() => drawnSnooze("ask-b", "CORE-2: Which format?"));
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  const view = render(
    <MemoryRouter initialEntries={["/?group=waiting-on"]}>
      <QueryClientProvider client={queryClient}>
        <KeymapProvider>
          <main>
            <commits.Recorded host={null}>
              <Inbox pane={false} />
            </commits.Recorded>
          </main>
        </KeymapProvider>
      </QueryClientProvider>
    </MemoryRouter>
  );
  try {
    await screen.findByText("Which approach?");
    await user.click(screen.getByRole("button", { name: /^Waiting on you \(1\)/ }));
    await user.click(screen.getByRole("button", { name: /^Later \(2\)/ }));
    const button = await screen.findByRole("button", { name: "Un-snooze CORE-2: Which format?" });
    act(() => button.focus());
    const fromPress = commits.markAt(button, "click");
    await user.click(button);
    await waitFor(() => expect(unsnoozeAsk).toHaveBeenCalledTimes(1));
    await afterFrameAndTasks();
    await afterFrameAndTasks();
    // Out, the row is where the reader saw it.
    expect(rowIds()).toEqual(["ask-b", "ask-c"]);
    expect(rowOf("ask-b")).toHaveAttribute("data-inbox-section", "later");

    await act(async () => {
      landing.resolve();
      await landing.promise;
    });
    await waitFor(() => expect(rowIds()).toEqual(["ask-c"]));
    await afterFrameAndTasks();
    expect(drawnChanges(fromPress())).toEqual(["Un-snooze held", "(no row)"]);
  } finally {
    view.unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    unsnoozeAsk.mockRestore();
  }
});

// The bar's Snooze over marked rows is held to the rule a row's own pick is: each marked row stays
// in the band the reader saw it in while the write is out, and they move into Later together, in
// the commit in which the bar lets go of them, once the write lands.
test("the bar's Snooze keeps its rows in their band until its write lands", async () => {
  const user = userEvent.setup();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const landing = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    await landing.promise;
    served = served.map((each) => (each.id === id ? { ...each, snoozed_until: until } : each));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });
  try {
    await screen.findByText("Which owner?");
    await user.click(within(rowOf("ask-a")).getByRole("checkbox", { name: /^Select / }));
    await user.click(within(rowOf("ask-b")).getByRole("checkbox", { name: /^Select / }));
    await screen.findByText("2 selected");
    const picker = screen.getByLabelText("Snooze selected asks");
    await pickIn(user, () => picker, "Tomorrow");
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(2));

    // Out, both rows are where the reader saw them.
    expect(screen.getByText("Snoozing 2…")).toBeTruthy();
    expect(headings()).toEqual(["Waiting on you (3)"]);
    expect(rowIds()).toEqual(["ask-a", "ask-b", "ask-c"]);

    await act(async () => {
      landing.resolve();
      await landing.promise;
    });
    await waitFor(() => expect(rowIds()).toEqual(["ask-c"]));
    expect(headings()).toEqual(["Waiting on you (1)", "Later (2)"]);
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// The bar's Snooze deep in a long list folds the two rows marked into Later, the row marked last
// among them. The row after them moves up into its place, where the reader can see it, and the row
// itself takes the focus with no scroll. The list's first row, nine rows above the window, would
// scroll the list back to its top and throw the reader's place away.
test("a bulk Snooze deep in a long list hands the focus to the row that moves up into the place of the row marked last, with no scroll", async () => {
  const user = userEvent.setup();
  const rows = Array.from({ length: 20 }, (_, index) =>
    inboxIssue(`ask-${index + 1}`, `CORE-${index + 1}`, `Question ${index + 1}?`)
  );
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    served = served.map((each) => (each.id === id ? { ...each, snoozed_until: until } : each));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  // Each row's mark is drawn where its row stands now, 100 px a row, with the tenth row at the
  // window's top: happy-dom lays nothing out, and the hand-off reads what the reader can see.
  const laidOut = layRowsOut("[data-inbox-row]", 9);
  const moves = watchMoves();
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });
  try {
    await screen.findByText("Question 20?");
    // The rows in the order the list draws them, and the three this case reads.
    const [marked, last, next] = rowIds().slice(11, 14);
    await user.click(within(rowOf(marked)).getByRole("checkbox", { name: /^Select / }));
    await user.click(within(rowOf(last)).getByRole("checkbox", { name: /^Select / }));
    await screen.findByText("2 selected");
    const landing = rowOf(next);
    const picker = screen.getByLabelText("Snooze selected asks");
    await pickIn(user, () => picker, "Tomorrow");
    await waitFor(() => expect(rowIds()).not.toContain(last));
    expect(screen.queryByRole("toolbar", { name: "Selected rows" })).not.toBeInTheDocument();
    await waitFor(() => expect(landing).toHaveFocus());
    expect(moves.focused.at(-1)).toEqual({ options: { preventScroll: true }, target: landing });
    expect(moves.scrolled).toEqual([]);
  } finally {
    unmount();
    moves.restore();
    laidOut();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

/** Starts `window.scrollY` at `scrollY` and makes `window.scrollBy` move it, as happy-dom does
 *  not, for `layRowsDown` and `layItemsDown`. Answers the function that gives the window its own
 *  `scrollY` and `scrollBy` back. */
function scrollWindowFrom(scrollY: number): () => void {
  const scrollYWas = Object.getOwnPropertyDescriptor(window, "scrollY");
  const scrollByWas = window.scrollBy;
  const scrollTo = (value: number) =>
    Object.defineProperty(window, "scrollY", { configurable: true, value, writable: true });
  scrollTo(scrollY);
  window.scrollBy = ((x: number | ScrollToOptions, y?: number) => {
    const by = typeof x === "number" ? y : x.top;
    if (by !== undefined) scrollTo(window.scrollY + by);
  }) as typeof window.scrollBy;
  return () => {
    window.scrollBy = scrollByWas;
    if (scrollYWas === undefined) {
      Reflect.deleteProperty(window, "scrollY");
    } else {
      Object.defineProperty(window, "scrollY", scrollYWas);
    }
  };
}

/** How tall `layRowsDown` draws each row. */
const LAID_ROW_PX = 100;

/** Lays the Inbox's rows down a page the window scrolls, as happy-dom does not: each row and its
 *  mark `LAID_ROW_PX` tall, stacked in the order the list draws them below `above()`, the height
 *  of what stands above the rows now, less `window.scrollY`. The list's own box (the anchor's
 *  root) starts where the rows do. `window.scrollY` starts at `scrollY`, and `window.scrollBy`
 *  moves it (`scrollWindowFrom`), so a row the list's own scroll keeping (`ViewportAnchor`) holds
 *  in place moves the window. Every other element keeps happy-dom's own box. Answers the function
 *  that gives happy-dom its own boxes and scroll back. */
function layRowsDown(scrollY: number, above: () => number = () => 0): () => void {
  const real = Element.prototype.getBoundingClientRect;
  const scrolled = scrollWindowFrom(scrollY);
  const rect = spyOn(Element.prototype, "getBoundingClientRect").mockImplementation(function (
    this: Element
  ) {
    if (this.matches('[data-testid="inbox-list"] > *')) {
      const count = document.querySelectorAll("[data-inbox-row]").length;
      return new DOMRect(0, above() - window.scrollY, 200, count * LAID_ROW_PX);
    }
    const row = this.matches('[data-inbox-row], input[type="checkbox"]')
      ? this.closest("[data-inbox-row]")
      : null;
    if (row === null) return real.call(this);
    const rows = [...document.querySelectorAll("[data-inbox-row]")];
    const top = above() + rows.indexOf(row) * LAID_ROW_PX - window.scrollY;
    return new DOMRect(0, top, 200, LAID_ROW_PX);
  });
  return () => {
    rect.mockRestore();
    scrolled();
  };
}

/** The mark of the row `id` names, as the list draws it now. */
function markOf(id: string): HTMLElement {
  const mark = document.querySelector<HTMLElement>(
    `[data-inbox-row="${id}"] input[type="checkbox"]`
  );
  if (mark === null) throw new Error(`${id} mark missing`);
  return mark;
}

/** Lists `count` comment threads in the Inbox, and `asks`, each card's issue, comments and thread
 *  answered, which no case here asserts. Answers the function that puts the reads back. */
function listThreads(count: number, asks: readonly InboxRow[] = []): () => void {
  const threads = Array.from({ length: count }, (_, index) => replyRow(`c${index + 1}`));
  const mocks = [
    spyOn(api, "getInbox").mockResolvedValue([...asks]),
    mockAskReads(asks),
    spyOn(api, "listMyReplies").mockResolvedValue({
      as_of: "2026-10-12T00:00:00Z",
      limit: 200,
      offset: 0,
      rows: threads,
      total: threads.length,
    }),
    spyOn(api, "getIssue").mockResolvedValue({ closed_at: null } as unknown as IssueDetails),
    spyOn(api, "listComments").mockResolvedValue([]),
  ];
  return () => {
    for (const mock of mocks) mock.mockRestore();
  };
}

// The bar's Dismiss deep in the list, over a thread the reader can see. The row after it takes the
// focus (R8: the item after the last of the rows acted on is selected and its row has the keyboard
// focus) once the thread goes and that row moves up into its place: the window stays where the
// reader put it, and is not scrolled to hold the focused row where it stood.
test("a bulk Dismiss of a marked thread above the focused row leaves the window's scroll and the list's scrollTop as they were", async () => {
  const user = userEvent.setup();
  const reads = listThreads(12);
  // Held open, so the list read here is the one the press leaves behind rather than the read the
  // landed press asks for.
  const settle = Promise.withResolvers<{ dismissed: number }>();
  answerInboxDismisses().mockReturnValue(settle.promise);
  // Five rows above the window, the eighth row 200 px down it.
  const laidOut = layRowsDown(5 * LAID_ROW_PX);
  const moves = watchMoves();
  const { unmount } = renderInbox("/?group=none");
  try {
    await waitFor(() => expect(rowIds()).toHaveLength(12));
    const [marked, after] = rowIds().slice(7, 9) as [string, string];
    await user.click(markOf(marked));
    await screen.findByText("1 selected");
    const place = shortRow(marked).getBoundingClientRect().top;
    const list = screen.getByTestId("inbox-list");

    await user.click(screen.getByRole("button", { name: "Dismiss selected threads" }));
    await waitFor(() => expect(rowIds()).not.toContain(marked));
    const landing = shortRow(after);
    await waitFor(() => expect(landing).toHaveFocus());
    expect(moves.focused.at(-1)?.options).toEqual({ preventScroll: true });
    expect(landing.getBoundingClientRect().top).toBe(place);
    expect(window.scrollY).toBe(5 * LAID_ROW_PX);
    expect(list.scrollTop).toBe(0);
    expect(moves.scrolled.length).toBe(0);
  } finally {
    await act(async () => {
      settle.resolve({ dismissed: 1 });
    });
    unmount();
    moves.restore();
    laidOut();
    reads();
  }
});

// INFRA-3135, round 29 (the architect's condition (a) of 2026-11-26 05:5xZ): the bar's hand-off
// parks the focus on the mark of the row the reader marked last while that row's write is out, and
// the Inbox holds the row the reader's hand is in. A hold that read the hand alone would hold this
// row for the hand-off's own focus, the write would never be let go of, and the landing would never
// be made: the hold reads the same rows the hand-off is told of (`leavingNow`), so the row goes and
// the landing lands on the row at its place.
test("a bulk Dismiss lets the row it is taking away go though the hand-off parked the focus in it", async () => {
  const user = userEvent.setup();
  const reads = listThreads(12);
  const settle = Promise.withResolvers<{ dismissed: number }>();
  answerInboxDismisses().mockReturnValue(settle.promise);
  const laidOut = layRowsDown(0);
  const moves = watchMoves();
  const { unmount } = renderInbox("/?group=none");
  try {
    await waitFor(() => expect(rowIds()).toHaveLength(12));
    const order = rowIds();
    const marked = order.slice(2, 4);
    // The upper thread is marked last, as a reader marking upward does.
    for (const id of [...marked].reverse()) await user.click(markOf(id));
    await screen.findByText("2 selected");

    const parked = markOf(marked[0] as string);

    await user.click(screen.getByRole("button", { name: "Dismiss selected threads" }));
    // The bar goes while the rows are still listed, so the focus is parked on the mark of the row
    // marked last, which the press is taking away (`components/SelectionBar.tsx`).
    await waitFor(() => expect(moves.focused.map((move) => move.target)).toContain(parked));
    // The write is still out, and the rows go all the same.
    await waitFor(() => expect(rowIds()).toEqual(order.filter((id) => !marked.includes(id))));
    const landing = shortRow(order[4] as string);
    await waitFor(() => expect(landing).toHaveFocus());
  } finally {
    await act(async () => {
      settle.resolve({ dismissed: 2 });
    });
    unmount();
    moves.restore();
    laidOut();
    reads();
  }
});

// The same park and the same hold, under the bar's Snooze: the Inbox keeps a snoozed row in the
// band the reader saw it in until the write lands, so the park stands on that row for as long as
// the write is out. Once the write lands and the read drops the row, the hold lets it go and the
// landing is made.
test("a bulk Snooze lets the row it is taking away go though the hand-off parked the focus in it", async () => {
  const user = userEvent.setup();
  const rows = Array.from({ length: 12 }, (_, index) =>
    inboxIssue(`ask-${index + 1}`, `CORE-${index + 1}`, `Question ${index + 1}?`)
  );
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const landed = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    await landed.promise;
    served = served.map((each) => (each.id === id ? { ...each, snoozed_until: until } : each));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const laidOut = layRowsDown(0);
  const moves = watchMoves();
  const { unmount } = renderInbox("/?group=waiting-on");
  try {
    await screen.findByText("Question 12?");
    const order = rowIds();
    const marked = order[2] as string;
    await user.click(markOf(marked));
    await screen.findByText("1 selected");
    const picker = screen.getByLabelText("Snooze selected asks");
    await pickIn(user, () => picker, "Tomorrow");
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(1));
    // The row is still in its band while the write is out, so the focus is parked on its own mark
    // (`components/SelectionBar.tsx`).
    const parked = markOf(marked);
    await waitFor(() => expect(moves.focused.map((move) => move.target)).toContain(parked));

    await act(async () => {
      landed.resolve();
      await landed.promise;
    });
    await waitFor(() => expect(rowIds()).not.toContain(marked));
    const landing = shortRow(order[3] as string);
    await waitFor(() => expect(landing).toHaveFocus());
  } finally {
    unmount();
    moves.restore();
    laidOut();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// INFRA-3135, round 29 (the architect's ruling of 2026-11-26 07:42Z): a refused bulk Snooze marks
// its asks again, so its bar stays with its refusal and no hand-off runs then. The name of each
// refused ask ends at once, so when the reader then clears the selection, nothing is leaving: the
// landing is made on the mark of the row marked last, which the list holds, and nothing is owed
// after it, so a wheel of theirs moves no focus. A refused name that outlived its refusal would
// owe that landing instead, and the wheel would take the focus off the parked mark.
test("after a refused bulk Snooze, Clear selection lands on the row marked last and owes nothing", async () => {
  const user = userEvent.setup();
  const rows = Array.from({ length: 12 }, (_, index) =>
    inboxIssue(`ask-${index + 1}`, `CORE-${index + 1}`, `Question ${index + 1}?`)
  );
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => rows);
  const snoozeAsk = answerAskSnoozes().mockRejectedValue(new ApiError(409, { error: "conflict" }));
  const getAsk = mockAskReads(rows);
  const laidOut = layRowsDown(0);
  const { unmount } = renderInbox("/?group=waiting-on");
  try {
    await screen.findByText("Question 12?");
    const order = rowIds();
    const marked = order[2] as string;
    await user.click(markOf(marked));
    await screen.findByText("1 selected");
    const picker = screen.getByLabelText("Snooze selected asks");
    await pickIn(user, () => picker, "Tomorrow");
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(1));
    await screen.findByText(/Could not snooze 1 of 1/u);

    await user.click(screen.getByRole("button", { name: "Clear selection" }));
    await waitFor(() => expect(markOf(marked)).toHaveFocus());
    document.dispatchEvent(new WheelEvent("wheel", { bubbles: true }));
    await afterFrameAndTasks();
    expect(markOf(marked)).toHaveFocus();
  } finally {
    unmount();
    laidOut();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

/** The Inbox's reads and its rows' snooze writes, each held at the case's word. A read answers
 *  what Dispatch holds (`served`) when it is answered, and from `hold()` it waits until
 *  `release()`. A snooze waits until the case lets it land (`land`), when Dispatch holds its
 *  moment, or refuses it (`refuse`). */
function heldReadsAndSnoozes(rows: readonly InboxRow[]) {
  let served: InboxRow[] = [...rows];
  let holding = false;
  const heldReads: (() => void)[] = [];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => {
    if (holding) {
      const held = Promise.withResolvers<void>();
      heldReads.push(held.resolve);
      await held.promise;
    }
    return served;
  });
  /** Each snooze's verdict, by ask id: whether Dispatch takes it. */
  const verdicts = new Map<string, (taken: boolean) => void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    const verdict = Promise.withResolvers<boolean>();
    verdicts.set(id, verdict.resolve);
    if (!(await verdict.promise)) {
      throw new ApiError(400, {
        code: "SNOOZE_INPUT",
        error: "snoozed_until must be in the future",
      });
    }
    served = served.map((row) => (row.id === id ? { ...row, snoozed_until: until } : row));
    return { snoozed_until: until };
  });
  const decide = async (id: string, taken: boolean) => {
    await act(async () => {
      verdicts.get(id)?.(taken);
    });
  };
  return {
    hold: () => {
      holding = true;
    },
    land: (id: string) => decide(id, true),
    refuse: (id: string) => decide(id, false),
    release: () => {
      holding = false;
      for (const answer of heldReads.splice(0)) answer();
    },
    restore: () => {
      getInbox.mockRestore();
      snoozeAsk.mockRestore();
    },
    serve: (next: (rows: InboxRow[]) => InboxRow[]) => {
      served = next(served);
    },
    snoozeAsk,
  };
}

/** Picks Tomorrow from the row's own Snooze of the ask `askId`, named for `label`. */
async function snoozeRow(user: UserEvent, askId: string, label: string): Promise<void> {
  await pickIn(user, () => within(rowOf(askId)).getByLabelText(`Snooze ${label}`), "Tomorrow");
}

/** With the Inbox's reads held and the name of a snooze that landed still standing: the reader
 *  opens Later, where that snooze's row is listed now, marks the row `marked`, whose mark the
 *  window is scrolled past, and clears the selection. While a listed row is named as leaving, the
 *  bar's hand-off parks the focus on the list's own stop and owes its landing. `release` lets the
 *  read answer, which ends the name, and the landing is made on the mark of `marked`. */
async function clearSelectionUntilTheRead(
  user: UserEvent,
  marked: string,
  release: () => void
): Promise<void> {
  await user.click(screen.getByRole("button", { name: /^Later \(1\)/ }));
  const mark = () => within(rowOf(marked)).getByRole("checkbox", { name: /^Select / });
  await user.click(mark());
  await screen.findByText("1 selected");
  await user.click(screen.getByRole("button", { name: "Clear selection" }));
  const stop = screen.getByTestId("inbox-list");
  await waitFor(() => expect(stop).toHaveFocus());
  await afterFrameAndTasks();
  expect(stop).toHaveFocus();

  await act(async () => {
    release();
  });
  await waitFor(() => expect(mark()).toHaveFocus());
}

// A row's Snooze names its row from the pick until the list draws the first read Dispatch answers
// after the write, and a change no read made to the Inbox's data ends no name. Here the snooze
// lands while the Inbox's reads are held, and then the reader declines another ask, whose decline
// takes its row out of the Inbox's data at once (`outstanding-answers.ts`). The decline is the
// write that changes the data here, because an answer's row leaves only on the read after it.
// With Later open the snoozed row is listed, so the bar's hand-off waits for it after Clear
// selection until the read answers. A name that decline's optimistic update ended would let the
// hand-off land at once.
test("a row's Snooze that lands while the reads are held names its row until a read answers, past another write's optimistic update", async () => {
  const user = userEvent.setup();
  const declined = inboxIssue("ask-b", "CORE-2", "Which format?");
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    declined,
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
  ];
  const inbox = heldReadsAndSnoozes(rows);
  const getAsk = mockAskReads(rows);
  const declineAsk = spyOn(api, "declineAsk").mockImplementation(async () => {
    inbox.serve((served) => served.filter((row) => row.id !== "ask-b"));
    // As the server hands a declined ask back: resolved, with its resolution.
    return {
      ...declined,
      resolution: {
        actor: { id: "alice", kind: "user" },
        at: "2026-09-11T03:00:00Z",
        dispatch_words: "The person chose not to answer this question.",
        kind: "declined",
        reason: "",
      },
      state: "resolved",
    };
  });
  // The window scrolled past every row, so no mark is in sight.
  const laidOut = layRowsDown(10 * LAID_ROW_PX);
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });
  try {
    await screen.findByText("Which owner?");
    await snoozeRow(user, "ask-a", "CORE-1: Which approach?");
    await waitFor(() => expect(inbox.snoozeAsk).toHaveBeenCalledTimes(1));
    inbox.hold();
    await inbox.land("ask-a");
    await waitFor(() => expect(rowIds()).toEqual(["ask-b", "ask-c"]));

    const card = screen.getByTestId("ask-ask-b");
    await user.click(within(card).getByRole("button", { name: "More actions" }));
    await user.click(await screen.findByRole("menuitem", { name: "Decline to answer" }));
    const dialog = screen.getByRole("dialog", { name: "Decline to answer" });
    await user.click(within(dialog).getByRole("button", { name: "Decline to answer" }));
    await waitFor(() => expect(declineAsk).toHaveBeenCalledTimes(1));
    await waitFor(() => expect(rowIds()).toEqual(["ask-c"]));

    await clearSelectionUntilTheRead(user, "ask-c", inbox.release);
  } finally {
    unmount();
    inbox.release();
    laidOut();
    declineAsk.mockRestore();
    getAsk.mockRestore();
    inbox.restore();
  }
});

// A refused row Snooze puts back its own ask's moment alone (`useAskSnooze.tsx`). Here another
// ask's Snooze lands while it is out, with the Inbox's reads held, and then Dispatch refuses it:
// the ask that landed stays out of the list, in Later, though no read has placed it yet, and its
// name stands until that read answers. The list as it stood at the refused press would draw that
// ask in its band again, and that rollback, a change no read made, ends no name either.
test("a refused row Snooze rolls back its own ask alone: another ask whose Snooze landed meanwhile stays out of the list, named until a read answers", async () => {
  const user = userEvent.setup();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
  ];
  const inbox = heldReadsAndSnoozes(rows);
  const getAsk = mockAskReads(rows);
  // The window scrolled past every row, so no mark is in sight.
  const laidOut = layRowsDown(10 * LAID_ROW_PX);
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });
  try {
    await screen.findByText("Which owner?");
    await snoozeRow(user, "ask-b", "CORE-2: Which format?");
    await waitFor(() => expect(inbox.snoozeAsk).toHaveBeenCalledTimes(1));
    await snoozeRow(user, "ask-a", "CORE-1: Which approach?");
    await waitFor(() => expect(inbox.snoozeAsk).toHaveBeenCalledTimes(2));
    inbox.hold();
    await inbox.land("ask-a");
    await waitFor(() => expect(rowIds()).toEqual(["ask-b", "ask-c"]));

    await inbox.refuse("ask-b");
    await screen.findByText("snoozed_until must be in the future");
    await waitFor(() =>
      expect(rowOf("ask-b").querySelector("[data-inbox-snoozed-until]")).toBeNull()
    );
    expect(rowIds()).toEqual(["ask-b", "ask-c"]);

    await clearSelectionUntilTheRead(user, "ask-c", inbox.release);
  } finally {
    unmount();
    inbox.release();
    laidOut();
    getAsk.mockRestore();
    inbox.restore();
  }
});

// The same refusal under the bar's Dismiss, whose optimistic apply takes the rows out before its
// request is sent: the landing is made on the row now at their place before Dispatch answers, and
// the refusal that puts the rows back moves no focus. It ends the name of each row it put back
// (`useInboxSelection`'s `dismissedHere`), so a row that came back is an ordinary row again: when
// the reader marks one of them and clears the selection, nothing is leaving, the landing is made
// at once on that row's mark, and nothing is owed after it, so a wheel of theirs moves no focus. A
// name that outlived its refusal would owe that landing instead, and the wheel would take the
// focus off the mark the hand-off parked it on.
test("after a refused bulk Dismiss, Clear selection lands on a row that came back and owes nothing", async () => {
  const user = userEvent.setup();
  const reads = listThreads(12);
  // Held, so the landing after the press is made while the write is out.
  const refusal = Promise.withResolvers<{ dismissed: number }>();
  answerInboxDismisses().mockReturnValue(refusal.promise);
  const laidOut = layRowsDown(0);
  const { unmount } = renderInbox("/?group=none");
  try {
    await waitFor(() => expect(rowIds()).toHaveLength(12));
    const order = rowIds();
    const marked = order.slice(2, 4);
    for (const id of [...marked].reverse()) await user.click(markOf(id));
    await screen.findByText("2 selected");
    await user.click(screen.getByRole("button", { name: "Dismiss selected threads" }));
    await waitFor(() => expect(rowIds()).toEqual(order.filter((id) => !marked.includes(id))));
    const landing = shortRow(order[4] as string);
    await waitFor(() => expect(landing).toHaveFocus());

    await act(async () => {
      refusal.reject(new ApiError(409, { error: "conflict" }));
    });
    await screen.findByText(/could not dismiss/iu);
    await waitFor(() => expect(rowIds()).toEqual(order));
    expect(landing).toHaveFocus();

    // The lower of the two rows that came back, which the press had not marked last.
    const back = marked[1] as string;
    await user.click(markOf(back));
    await screen.findByText("1 selected");
    await user.click(screen.getByRole("button", { name: "Clear selection" }));
    // The landing waits for the foot's own pass alone (`hooks/useFootInset.ts`), not for a name.
    await afterFrameAndTasks();
    expect(screen.queryByText("1 selected")).toBeNull();
    expect(markOf(back)).toHaveFocus();
    document.dispatchEvent(new WheelEvent("wheel", { bubbles: true }));
    await afterFrameAndTasks();
    expect(markOf(back)).toHaveFocus();
  } finally {
    unmount();
    laidOut();
    reads();
  }
});

// The empty message does not exist until the last rows leave. Only the bar may deliver
// focus to it, so the list yields its pending target to the bar.
test("the bar's Dismiss of the list's last threads lands the focus once, on the empty message, and never by the bar's landing and the list's own both", async () => {
  const user = userEvent.setup();
  const reads = listThreads(2);
  const settle = Promise.withResolvers<{ dismissed: number }>();
  answerInboxDismisses().mockReturnValue(settle.promise);
  const real = HTMLElement.prototype.focus;
  /** Each focus the page asks for from the press on: what takes it, by its name, and whether a
   *  thread was still drawn as it was asked. */
  const moves: { standing: boolean; to: string }[] = [];
  let watching = false;
  const focus = spyOn(HTMLElement.prototype, "focus").mockImplementation(function (
    this: HTMLElement,
    options?: FocusOptions
  ) {
    if (watching) {
      moves.push({
        standing: document.querySelector("[data-inbox-row]") !== null,
        to: this.getAttribute("aria-label") ?? this.tagName,
      });
    }
    real.call(this, options);
  });
  const { unmount } = renderInbox("/?group=none");
  try {
    await waitFor(() => expect(rowIds()).toHaveLength(2));
    for (const id of rowIds()) await user.click(markOf(id));
    await screen.findByText("2 selected");
    const dismiss = screen.getByRole("button", { name: "Dismiss selected threads" });
    act(() => dismiss.focus());
    watching = true;
    await user.keyboard("{Enter}");
    const empty = await screen.findByRole("region", { name: "Inbox empty state" });
    await waitFor(() => expect(empty).toHaveFocus());
    // The foot's pass, the landing's own second look a microtask after it (`landNearest`), and
    // the commits after them have all run: nothing moves the focus after this.
    await afterFrameAndTasks();
    expect(empty).toHaveFocus();
    expect(
      moves.filter(({ standing }) => !standing).map(({ to }) => to),
      "the focus moves made once the threads had gone"
    ).toEqual(["Inbox empty state"]);
    expect(
      moves.filter(({ standing }) => standing).map(({ to }) => to),
      "the focus moves made while the threads stood"
    ).toEqual(["Inbox list"]);
  } finally {
    await act(async () => {
      settle.resolve({ dismissed: 2 });
    });
    unmount();
    focus.mockRestore();
    reads();
  }
});

// Beside the list, the reader's own Dismiss of the last row from the reading column's head takes
// the row and the column away and leaves no row and no column stop. The loss is the reader's, so
// the focus goes to the list's own stop (`focusEmptyList`), never to the body.
test("beside the column, the reader's own Dismiss of the last row from the column's head puts the focus on the list's own stop", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const reads = listThreads(1);
  const settle = Promise.withResolvers<{ dismissed: number }>();
  answerInboxDismisses().mockReturnValue(settle.promise);
  const { unmount } = renderInbox();
  try {
    await waitFor(() => expect(rowIds()).toEqual(["reply:c1"]));
    await user.click(shortRow("reply:c1"));
    await waitFor(() => expect(selectedIds()).toEqual(["reply:c1"]));
    const pane = within(await screen.findByTestId("inbox-pane"));
    await user.click(pane.getByRole("button", { name: /^Dismiss: / }));
    await waitFor(() => expect(rowIds()).toEqual([]));
    await afterFrameAndTasks();
    expect(screen.queryByTestId("inbox-pane")).toBeNull();
    expect(document.activeElement).toBe(screen.getByTestId("inbox-list"));
  } finally {
    await act(async () => {
      settle.resolve({ dismissed: 1 });
    });
    unmount();
    reads();
    narrow();
  }
});

// Beside the list, a live read takes the last row away while the reading column's own stop holds
// the focus and nothing of the reader's is armed: a pick of a row arms no press. The loss is none
// of the reader's, so the focus stays on the body and nothing scrolls (`causedByReader`), as on a
// page with no hand-off.
test("beside the column, a live read that takes the last row away with nothing of the reader's armed leaves the focus on the body and scrolls nothing", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  let threads = [replyRow("c1")];
  const mocks = [
    spyOn(api, "getInbox").mockResolvedValue([]),
    spyOn(api, "listMyReplies").mockImplementation(async () => threadsAnswer(threads)),
    spyOn(api, "getIssue").mockResolvedValue({ closed_at: null } as unknown as IssueDetails),
    spyOn(api, "listComments").mockResolvedValue([]),
  ];
  const { queryClient, unmount } = renderInbox();
  const moves = watchMoves();
  try {
    await waitFor(() => expect(rowIds()).toEqual(["reply:c1"]));
    await user.click(shortRow("reply:c1"));
    await waitFor(() => expect(selectedIds()).toEqual(["reply:c1"]));
    const scroller = await screen.findByTestId("inbox-pane-scroller");
    act(() => scroller.focus());
    // The pointer leaves the list, so no hand of the reader's holds the row.
    await act(async () => rest());
    const scrollY = window.scrollY;
    const focusedBefore = moves.focused.length;
    const scrolledBefore = moves.scrolled.length;

    threads = [];
    await act(async () => {
      await queryClient.invalidateQueries();
    });
    await waitFor(() => expect(rowIds()).toEqual([]));
    await afterFrameAndTasks();
    expect(screen.queryByTestId("inbox-pane")).toBeNull();
    expect(document.activeElement).toBe(document.body);
    expect(moves.focused.slice(focusedBefore)).toEqual([]);
    expect(moves.scrolled.slice(scrolledBefore)).toEqual([]);
    expect(window.scrollY).toBe(scrollY);
  } finally {
    unmount();
    moves.restore();
    for (const mock of mocks) mock.mockRestore();
    narrow();
  }
});

// The bar's Dismiss over two threads the reader marked and then scrolled above the window. Their
// whole space goes, so every row after them moves up by it: the row now at the place of the row
// marked last, and the next one, end wholly above the window. The row after the threads is the
// item the reader goes to (R8: the item after the last of the rows acted on is selected and its
// row has the keyboard focus), though it ends above the window, 300 to 200 px above its top: it
// takes the focus with no scroll of the engine's own, and is then shown whole at its nearest
// edge, the window's top, by the least scroll, those 300 px (`landNearest`), and not by the
// engine's nearest-edge scroll, which counts the root's scroll padding. The list's own scroll
// keeping moves the window no further.
test("a bulk Dismiss of marked threads that all stood above the view hands the focus to the row after them, and brings that row into view", async () => {
  const user = userEvent.setup();
  const reads = listThreads(12);
  const settle = Promise.withResolvers<{ dismissed: number }>();
  answerInboxDismisses().mockReturnValue(settle.promise);
  // Five rows above the window: the third and fourth rows, the ones marked, stand 300 and 200 px
  // above its top.
  const laidOut = layRowsDown(5 * LAID_ROW_PX);
  const moves = watchMoves();
  const { unmount } = renderInbox("/?group=none");
  try {
    await waitFor(() => expect(rowIds()).toHaveLength(12));
    const order = rowIds();
    const marked = order.slice(2, 4);
    // The upper thread is marked last, as a reader marking upward does.
    for (const id of [...marked].reverse()) await user.click(markOf(id));
    await screen.findByText("2 selected");

    await user.click(screen.getByRole("button", { name: "Dismiss selected threads" }));
    await waitFor(() => expect(rowIds()).toEqual(order.filter((id) => !marked.includes(id))));
    const landing = shortRow(order[4] as string);
    await waitFor(() => expect(landing).toHaveFocus());
    expect(moves.focused.at(-1)?.target).toBe(landing);
    expect(moves.focused.at(-1)?.options).toEqual({ preventScroll: true });
    expect(landing.getBoundingClientRect().top).toBe(0);
    expect(window.scrollY).toBe(2 * LAID_ROW_PX);
    expect(moves.scrolled.length).toBe(0);
  } finally {
    await act(async () => {
      settle.resolve({ dismissed: 2 });
    });
    unmount();
    moves.restore();
    laidOut();
    reads();
  }
});

// The bar's Dismiss over the list's last two unread threads. **Mark all read** is offered only
// while the list holds an unread thread, so it goes in the commit that takes the threads away,
// and the bar's **More**, which held it alone, goes with it. The bar is one line that never wraps
// (R8), so nothing above the list moves: the window stays where it was, and the row after the
// threads, which holds the focus, stands where the row marked last stood.
test("a bulk Dismiss of the last unread threads, whose going takes Mark all read out of the bar, moves nothing above the list, and the row after them stands at their place", async () => {
  const user = userEvent.setup();
  // Six questions newer than the threads and six older, so the threads stand between them.
  const asks = Array.from({ length: 12 }, (_, index) =>
    inboxIssue(`ask-${index + 1}`, `CORE-${index + 1}`, `Question ${index + 1}?`, {
      created_at: index < 6 ? `2026-10-13T0${index}:00:00Z` : `2026-10-0${index - 5}T00:00:00Z`,
    })
  );
  const reads = listThreads(2, asks);
  const settle = Promise.withResolvers<{ dismissed: number }>();
  answerInboxDismisses().mockReturnValue(settle.promise);
  // Five rows above the window.
  const laidOut = layRowsDown(5 * LAID_ROW_PX);
  const moves = watchMoves();
  const { unmount } = renderInbox("/?group=none");
  try {
    await waitFor(() => expect(rowIds()).toHaveLength(14));
    const order = rowIds();
    const marked = order.slice(6, 8);
    expect(marked).toEqual(["reply:c1", "reply:c2"]);
    expect(screen.getByRole("button", { name: "More" })).toBeTruthy();
    // The upper thread is marked last, as a reader marking upward does.
    for (const id of [...marked].reverse()) await user.click(markOf(id));
    await screen.findByText("2 selected");
    const place = shortRow(marked[0] as string).getBoundingClientRect().top;

    await user.click(screen.getByRole("button", { name: "Dismiss selected threads" }));
    await waitFor(() => expect(rowIds()).toEqual(order.filter((id) => !marked.includes(id))));
    expect(screen.queryByRole("button", { name: "More" })).not.toBeInTheDocument();
    // The landing waits for the foot's own pass (`hooks/useFootInset.ts`).
    await afterFrameAndTasks();
    const landing = shortRow(order[8] as string);
    await waitFor(() => expect(landing).toHaveFocus());
    expect(window.scrollY).toBe(5 * LAID_ROW_PX);
    expect(landing.getBoundingClientRect().top).toBe(place);
    expect(moves.scrolled.length).toBe(0);
  } finally {
    await act(async () => {
      settle.resolve({ dismissed: 2 });
    });
    unmount();
    moves.restore();
    laidOut();
    reads();
  }
});

// The bar's Dismiss over the list's last thread, which the reader marked and left below the
// window, 800 to 900 px down a 768 px window. No row stands after it, so the row before it, 700
// to 800 px down, takes the focus (R8: the item after the last of the rows acted on, else the
// nearest before it), and no row the press takes away stands above it, so it is shown whole at
// once: the window's bottom edge cuts it by 32 px, and the hand-off scrolls those 32 px, the least
// scroll to the window's own edge (`landNearest`), as the selection bar's own landing does. The
// engine's nearest-edge scroll (`scrollIntoView`) counts the root's `scroll-padding-bottom`, 80 px
// below 1280 px (`styles.css`), and would carry the row 80 px further up than the cut. happy-dom
// scrolls nothing, so the stub below scrolls the window as an engine does under that padding.
test("the row before a bulk Dismiss of the list's last thread, cut by the window's bottom edge by less than the root's scroll padding, is shown whole by the cut alone", async () => {
  const user = userEvent.setup();
  const reads = listThreads(12);
  const settle = Promise.withResolvers<{ dismissed: number }>();
  answerInboxDismisses().mockReturnValue(settle.promise);
  // Three rows above the window: the eleventh row stands 700 to 800 px down it, and the twelfth,
  // the one dismissed, 800 to 900 px.
  const laidOut = layRowsDown(3 * LAID_ROW_PX);
  /** The root's `scroll-padding-bottom` below 1280 px (`styles.css`). */
  const paddingPx = 80;
  const padded = spyOn(Element.prototype, "scrollIntoView").mockImplementation(function (
    this: Element
  ) {
    const edge = window.innerHeight - paddingPx;
    const { bottom } = this.getBoundingClientRect();
    if (bottom > edge) window.scrollBy({ top: bottom - edge });
  });
  const { unmount } = renderInbox("/?group=none");
  try {
    await waitFor(() => expect(rowIds()).toHaveLength(12));
    const [before, dismissed] = rowIds().slice(10, 12) as [string, string];
    await user.click(markOf(dismissed));
    await screen.findByText("1 selected");
    const landing = shortRow(before);
    const cut = landing.getBoundingClientRect().bottom - window.innerHeight;
    expect(cut).toBeGreaterThan(0);
    expect(cut).toBeLessThan(paddingPx);

    await user.click(screen.getByRole("button", { name: "Dismiss selected threads" }));
    await waitFor(() => expect(rowIds()).not.toContain(dismissed));
    await waitFor(() => expect(landing).toHaveFocus());
    await waitFor(() => expect(window.scrollY).not.toBe(3 * LAID_ROW_PX));
    // The landing's own second look, a microtask after it (`landNearest`), and the commits after
    // it have all run: nothing moves the window after this.
    await afterFrameAndTasks();
    expect(window.scrollY).toBe(3 * LAID_ROW_PX + cut);
    expect(landing.getBoundingClientRect().bottom).toBe(window.innerHeight);
    expect(landing).toHaveFocus();
  } finally {
    await act(async () => {
      settle.resolve({ dismissed: 1 });
    });
    unmount();
    padded.mockRestore();
    laidOut();
    reads();
  }
});

test("Inbox shows an alert when Mark all read is stopped", async () => {
  const reads = listThreads(1);
  answerInboxReads().mockRejectedValue(
    new NetworkError("/api/v1/me/inbox/read", new TypeError("Failed to fetch"))
  );
  const { queryClient, unmount } = renderInbox("/?group=none");
  try {
    const user = userEvent.setup();
    await user.click(await screen.findByRole("button", { name: "More" }));
    const markAll = await screen.findByRole("menuitem", { name: "Mark all read" });
    jest.useFakeTimers();
    await userOnFakeClock().click(markAll);
    await stopTheLateWrite(queryClient);

    expect(screen.getByRole("alert").textContent).toBe(MARK_ALL_STOPPED_TEXT);
  } finally {
    realClock();
    unmount();
    reads();
  }
});

// An answer from a card deep in the list, with the reader's focus moved on to a row below it
// while the answer is out. The Inbox keeps the answered row where the reader saw it until the
// answer lands, and lets it go then: the reader's own press takes it away, so the rows after it
// move up into its place, the focused one with them. The window is not scrolled to hold the
// focused row where it stood.
test("an answer that lands and takes its row away from above the focused row lets the focused row move up into its place, with no scroll", async () => {
  const user = userEvent.setup();
  const answeredAsk = inboxIssue("ask-c", "CORE-3", "Which approach?", {
    options: [{ label: "Ship" }, { label: "Hold" }],
  });
  const rows = [
    inboxIssue("ask-a", "CORE-1", "First question?"),
    inboxIssue("ask-b", "CORE-2", "Second question?"),
    answeredAsk,
    inboxIssue("ask-d", "CORE-4", "Fourth question?"),
    inboxIssue("ask-e", "CORE-5", "Fifth question?"),
    inboxIssue("ask-f", "CORE-6", "Sixth question?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads(rows);
  const landing = Promise.withResolvers<void>();
  const answerAsk = spyOn(api, "answerAsk").mockImplementation(async () => {
    await landing.promise;
    served = rows.filter((row) => row.id !== "ask-c");
    return {
      ...answeredAsk,
      answer: { at: "2026-09-11T03:00:00Z", selected: ["Ship"], text: "", user: "alice" },
      state: "answered",
    };
  });
  // One row above the window: the answered row stands 100 px down it, the focused row 300 px.
  const laidOut = layRowsDown(LAID_ROW_PX);
  const moves = watchMoves();
  const { unmount } = renderInbox("/?group=none", { pane: false });
  try {
    await waitFor(() => expect(rowIds()).toEqual(rows.map((row) => row.id)));
    const card = screen.getByTestId("ask-ask-c");
    // "Ship" is a Markdown label (`MarkdownBody`), unnamed until the lazy Markdown engine loads.
    await user.click(await within(card).findByRole("radio", { name: "Ship" }));
    await user.click(within(card).getByRole("button", { name: "Answer" }));
    await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(1));
    // Out, the row is where the reader saw it, though the answer took it out of the Inbox read.
    expect(rowIds()).toEqual(rows.map((row) => row.id));

    const focused = markOf("ask-e");
    act(() => focused.focus());
    const place = focused.getBoundingClientRect().top;
    const scrolledBefore = moves.scrolled.length;
    await act(async () => {
      landing.resolve();
      await landing.promise;
    });
    await waitFor(() => expect(rowIds()).not.toContain("ask-c"));
    expect(focused).toHaveFocus();
    expect(focused.getBoundingClientRect().top).toBe(place - LAID_ROW_PX);
    expect(window.scrollY).toBe(LAID_ROW_PX);
    expect(moves.scrolled.length).toBe(scrolledBefore);
  } finally {
    unmount();
    moves.restore();
    laidOut();
    answerAsk.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// The same for a reply, from the card of an ask's Reply row at the list's top, with the reader's
// focus moved on to a row below it while the reply is out. A read of the Inbox's threads drops the
// thread then, and the Inbox keeps its row where the reader saw it until the reply lands, and lets
// it go then: the reader's own press takes it away, so the rows after it move up into its place,
// the focused one with them. The window is not scrolled to hold the focused row where it stood.
test("a reply that lands and lets its row go from above the focused row lets the focused row move up into its place, with no scroll", async () => {
  const user = userEvent.setup();
  const asks = [
    inboxIssue("ask-a", "CORE-1", "First question?"),
    inboxIssue("ask-b", "CORE-2", "Second question?"),
    inboxIssue("ask-c", "CORE-4", "Third question?"),
  ];
  const settled = issueAsk({
    answer: { at: "2026-09-11T03:00:00Z", selected: [], text: "Ship it.", user: "bob" },
    id: "ask-done",
    issue: { assignee: "bob", key: "CORE-3", title: "Bob's issue" },
    issue_key: "CORE-3",
    question: "Which approach?",
    state: "answered",
  });
  const thread = replyRow("ask-done", {
    issue: { key: "CORE-3", title: "Bob's issue" },
    kind: "ask",
    ref: "/issues/CORE-3/asks/ask-done",
    subject: "Which approach?",
  });
  const threads = (rows: MyReplyRow[]) => ({
    as_of: "2026-10-12T00:00:00Z",
    limit: 200,
    offset: 0,
    rows,
    total: rows.length,
  });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(asks);
  const getAsk = mockAskReads([...asks, settled]);
  const getIssue = mockIssueReads();
  const listMyReplies = spyOn(api, "listMyReplies").mockResolvedValue(threads([thread]));
  const landing = Promise.withResolvers<Comment>();
  const createComment = spyOn(api, "createComment").mockReturnValue(landing.promise);
  // One row above the window, the Reply row; the focused row stands 100 px down it.
  const laidOut = layRowsDown(LAID_ROW_PX);
  const moves = watchMoves();
  const { queryClient, unmount } = renderInbox("/?group=none", { pane: false });
  try {
    await waitFor(() => expect(rowIds()).toEqual(["reply:ask-done", "ask-a", "ask-b", "ask-c"]));
    const row = shortRow("reply:ask-done");
    await user.click(await within(row).findByRole("textbox", { name: "Reply" }));
    await user.paste("Thanks, shipping it.");
    await user.click(within(row).getByRole("button", { name: "Reply" }));
    await waitFor(() => expect(createComment).toHaveBeenCalledTimes(1));
    // A read of the Inbox's threads that no longer lists this one: the row stays while the reply
    // is out.
    listMyReplies.mockResolvedValue(threads([]));
    await act(async () => {
      await queryClient.invalidateQueries();
    });
    expect(rowIds()).toEqual(["reply:ask-done", "ask-a", "ask-b", "ask-c"]);

    const focused = markOf("ask-b");
    act(() => focused.focus());
    const place = focused.getBoundingClientRect().top;
    const scrolledBefore = moves.scrolled.length;
    await act(async () => {
      landing.resolve(postedComment("CORE-3", "ask-done", "Thanks, shipping it."));
      await landing.promise;
    });
    await waitFor(() => expect(rowIds()).not.toContain("reply:ask-done"));
    expect(focused).toHaveFocus();
    expect(focused.getBoundingClientRect().top).toBe(place - LAID_ROW_PX);
    expect(window.scrollY).toBe(LAID_ROW_PX);
    expect(moves.scrolled.length).toBe(scrolledBefore);
  } finally {
    unmount();
    moves.restore();
    laidOut();
    createComment.mockRestore();
    listMyReplies.mockRestore();
    getIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// The same reply, with the reader's focus moved on to the row below before, not after, the read
// that drops the thread. Nothing of the reader's is in the Reply row when that read answers, so the
// reply's write, not the reader's hand, holds the row there: it keeps its place and its form says
// "Replying…" until the reply lands, and then the focused row moves up into its place with no new
// focus and no scroll.
test("a Reply in the drawer keeps its row until the response, then lets the focused row below move up without focus or scroll", async () => {
  const user = userEvent.setup();
  const asks = [
    inboxIssue("ask-a", "CORE-1", "First question?"),
    inboxIssue("ask-b", "CORE-2", "Second question?"),
    inboxIssue("ask-c", "CORE-4", "Third question?"),
  ];
  const settled = issueAsk({
    answer: { at: "2026-09-11T03:00:00Z", selected: [], text: "Ship it.", user: "bob" },
    id: "ask-done",
    issue: { assignee: "bob", key: "CORE-3", title: "Bob's issue" },
    issue_key: "CORE-3",
    question: "Which approach?",
    state: "answered",
  });
  const thread = replyRow("ask-done", {
    issue: { key: "CORE-3", title: "Bob's issue" },
    kind: "ask",
    ref: "/issues/CORE-3/asks/ask-done",
    subject: "Which approach?",
  });
  const threads = (rows: MyReplyRow[]) => ({
    as_of: "2026-10-12T00:00:00Z",
    limit: 200,
    offset: 0,
    rows,
    total: rows.length,
  });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(asks);
  const getAsk = mockAskReads([...asks, settled]);
  const getIssue = mockIssueReads();
  const listMyReplies = spyOn(api, "listMyReplies").mockResolvedValue(threads([thread]));
  const landing = Promise.withResolvers<Comment>();
  const createComment = spyOn(api, "createComment").mockReturnValue(landing.promise);
  // One row above the window, the Reply row; the focused row stands 100 px down it.
  const laidOut = layRowsDown(LAID_ROW_PX);
  const moves = watchMoves();
  const { queryClient, unmount } = renderInbox("/?group=none", { pane: false });
  try {
    await waitFor(() => expect(rowIds()).toEqual(["reply:ask-done", "ask-a", "ask-b", "ask-c"]));
    const row = shortRow("reply:ask-done");
    await user.click(await within(row).findByRole("textbox", { name: "Reply" }));
    await user.paste("Thanks, shipping it.");
    const send = within(row).getByRole<HTMLButtonElement>("button", { name: "Reply" });
    await user.click(send);
    await waitFor(() => expect(createComment).toHaveBeenCalledTimes(1));
    // Move the focus below the pending Reply before the live read omits its thread.
    expect(rowIds()).toEqual(["reply:ask-done", "ask-a", "ask-b", "ask-c"]);
    const focused = markOf("ask-b");
    act(() => focused.focus());
    const place = focused.getBoundingClientRect().top;
    const scrolledBefore = moves.scrolled.length;
    const focusedBefore = moves.focused.length;
    listMyReplies.mockResolvedValue(threads([]));
    await act(async () => {
      await queryClient.invalidateQueries();
    });
    expect(rowIds()).toEqual(["reply:ask-done", "ask-a", "ask-b", "ask-c"]);
    expect(heldNotDisabled(send, "Replying…")).toBe(true);
    expect(focused).toHaveFocus();
    expect(focused.getBoundingClientRect().top).toBe(place);
    expect(window.scrollY).toBe(LAID_ROW_PX);
    expect(moves.scrolled.length).toBe(scrolledBefore);
    expect(moves.focused.length).toBe(focusedBefore);

    await act(async () => {
      landing.resolve(postedComment("CORE-3", "ask-done", "Thanks, shipping it."));
      await landing.promise;
    });
    await waitFor(() => expect(rowIds()).toEqual(["ask-a", "ask-b", "ask-c"]));
    await afterFrameAndTasks();
    expect(rowIds()).toEqual(["ask-a", "ask-b", "ask-c"]);
    expect(focused).toHaveFocus();
    expect(focused.getBoundingClientRect().top).toBe(place - LAID_ROW_PX);
    expect(window.scrollY).toBe(LAID_ROW_PX);
    expect(moves.scrolled.length).toBe(scrolledBefore);
    expect(moves.focused.length).toBe(focusedBefore);
  } finally {
    unmount();
    moves.restore();
    laidOut();
    createComment.mockRestore();
    listMyReplies.mockRestore();
    getIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// The bar's Snooze deep in the list, with the pointer come to rest on a row below the marked rows
// while the write is out. The rows move into Later once it lands, and the rows after them move up
// into their place, the one under the pointer with them: the window is not scrolled to hold that
// row where it stood.
test("a bulk Snooze that lands with the pointer on a row below the marked rows lets the rows after them move up, with no scroll", async () => {
  const user = userEvent.setup();
  const rows = Array.from({ length: 12 }, (_, index) =>
    inboxIssue(`ask-${index + 1}`, `CORE-${index + 1}`, `Question ${index + 1}?`)
  );
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const landed = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    await landed.promise;
    served = served.map((each) => (each.id === id ? { ...each, snoozed_until: until } : each));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const laidOut = layRowsDown(5 * LAID_ROW_PX);
  const { unmount } = renderInbox("/?group=waiting-on");
  try {
    await screen.findByText("Question 12?");
    const [marked, last, , resting] = rowIds().slice(6, 10) as [string, string, string, string];
    await user.click(markOf(marked));
    await user.click(markOf(last));
    await screen.findByText("2 selected");
    const picker = screen.getByLabelText("Snooze selected asks");
    await pickIn(user, () => picker, "Tomorrow");
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(2));
    const row = document.querySelector<HTMLElement>(`[data-inbox-row="${resting}"]`);
    if (row === null) throw new Error(`${resting} row missing`);
    await user.hover(row);
    const before = row.getBoundingClientRect().top;

    await act(async () => {
      landed.resolve();
      await landed.promise;
    });
    await waitFor(() => expect(rowIds()).not.toContain(last));
    expect(row.getBoundingClientRect().top).toBe(before - 2 * LAID_ROW_PX);
    expect(window.scrollY).toBe(5 * LAID_ROW_PX);
  } finally {
    unmount();
    laidOut();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// The list's anchor and the bar's hand-off share one view of the rows a press is taking away. Here
// the pointer rests on a row and then travels over the list from before the bar's Snooze is picked,
// from the keyboard, until after it lands, so the motion hold keeps the read from before the pick
// and the rows it took stay drawn in their band after the write, while the hand-off still waits for
// them. The rows marked stood above the window, so the hand-off parked the focus on the list's own
// stop, and the row under the pointer is the one the anchor keeps. Once the pointer rests, the rows
// go, and the anchor lets them go with no scroll of its own: the one scroll is R8's landing
// bringing the row after them to the window's top.
test("a bulk Snooze that lands while the pointer travels over the list lets the rows it took go once the pointer rests, and only the landing scrolls", async () => {
  const user = userEvent.setup();
  const rows = Array.from({ length: 12 }, (_, index) =>
    inboxIssue(`ask-${index + 1}`, `CORE-${index + 1}`, `Question ${index + 1}?`)
  );
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const landed = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    await landed.promise;
    served = served.map((each) => (each.id === id ? { ...each, snoozed_until: until } : each));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  // Five rows above the window: the third and the fourth, which the reader marks, among them.
  const laidOut = layRowsDown(5 * LAID_ROW_PX);
  const scrolled = spyOn(window, "scrollBy");
  const { unmount } = renderInbox("/?group=waiting-on");
  try {
    await screen.findByText("Question 12?");
    const [marked, last, nextRow, , , , resting] = rowIds().slice(2, 9) as [
      string,
      string,
      string,
      string,
      string,
      string,
      string,
    ];
    await user.click(markOf(marked));
    await user.click(markOf(last));
    await screen.findByText("2 selected");
    const row = document.querySelector<HTMLElement>(`[data-inbox-row="${resting}"]`);
    if (row === null) throw new Error(`${resting} row missing`);
    await user.hover(row);
    const before = row.getBoundingClientRect().top;
    /** The pointer travelling on over the list: the motion hold's own pointermove. */
    const travel = () => fireEvent.pointerMove(row);

    const trigger = screen.getByRole("button", { name: "Snooze selected asks" });
    act(() => trigger.focus());
    await user.keyboard("{Enter}");
    travel();
    await user.keyboard("tom");
    travel();
    await user.keyboard("{Enter}");
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(2));
    travel();
    await act(async () => {
      landed.resolve();
      await landed.promise;
    });
    await waitFor(() =>
      expect(screen.queryByRole("toolbar", { name: "Selected rows" })).not.toBeInTheDocument()
    );
    await waitFor(() => expect(screen.getByTestId("inbox-list")).toHaveFocus());
    expect(rowIds()).toContain(last);
    scrolled.mockClear();

    // The pointer rests, and the rows go.
    await waitFor(() => expect(rowIds()).not.toContain(last));
    const after = shortRow(nextRow);
    await waitFor(() => expect(after).toHaveFocus());
    expect(rowIds()).not.toContain(marked);
    // The list's anchor let the snoozed rows go with no scroll of its own: the one scroll is R8's
    // landing bringing the row after them, 300 px above the window once they went, to its top.
    expect<readonly unknown[]>(scrolled.mock.calls).toEqual([[0, -3 * LAID_ROW_PX]]);
    expect(after.getBoundingClientRect().top).toBe(0);
    expect(row.getBoundingClientRect().top).toBe(before + LAID_ROW_PX);
    expect(window.scrollY).toBe(2 * LAID_ROW_PX);
  } finally {
    unmount();
    scrolled.mockRestore();
    laidOut();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

/** How tall `layItemsDown` draws a band's heading. */
const LAID_HEADING_PX = 40;

/** Lays the items of the Inbox's list down a page the window scrolls, as happy-dom does not: each
 *  row `LAID_ROW_PX` tall and every other item - a band's heading - `LAID_HEADING_PX`, stacked in
 *  the order the list draws them from the page's top, less `window.scrollY`, and every element in
 *  an item given that item's box. The list's own box (the anchor's root) holds them all, and a
 *  point of the window names the item drawn there (`document.elementFromPoint`). `window.scrollY`
 *  starts at `scrollY`, and `window.scrollBy` moves it (`scrollWindowFrom`), so a row the list's
 *  anchor holds in place moves the window. Answers the function that gives happy-dom its own
 *  boxes, points and scroll back. */
function layItemsDown(scrollY: number): () => void {
  const real = Element.prototype.getBoundingClientRect;
  const scrolled = scrollWindowFrom(scrollY);
  /** Each item of the list with its top and bottom on the page, in the list's order. */
  const laid = () => {
    let bottom = 0;
    return [...document.querySelectorAll('[data-testid="inbox-list"] > * > ul > li')].map(
      (item) => {
        const top = bottom;
        bottom += item.matches("[data-inbox-row]") ? LAID_ROW_PX : LAID_HEADING_PX;
        return { bottom, item, top };
      }
    );
  };
  const rect = spyOn(Element.prototype, "getBoundingClientRect").mockImplementation(function (
    this: Element
  ) {
    const items = laid();
    if (this.matches('[data-testid="inbox-list"] > *')) {
      return new DOMRect(0, -window.scrollY, 200, items.at(-1)?.bottom ?? 0);
    }
    const at = items.find(({ item }) => item.contains(this));
    if (at === undefined) return real.call(this);
    return new DOMRect(0, at.top - window.scrollY, 200, at.bottom - at.top);
  });
  const point = spyOn(document, "elementFromPoint").mockImplementation((_x, y) => {
    const page = y + window.scrollY;
    return laid().find(({ bottom, top }) => top <= page && page < bottom)?.item ?? null;
  });
  return () => {
    rect.mockRestore();
    point.mockRestore();
    scrolled();
  };
}

// The reader, scrolled down the list, folds the band whose toggle stands at the window's top. Its
// rows stand between the toggle and the row nearest the list's centre, which the anchor holds when
// no row is in hand. The reader's own press takes them away, so they free their space, by the
// 11:4xZ rule of INFRA-3135: the rows after them move up into their place, and the window does not
// scroll to hold the centre row against their going, which moved the toggle down by the band.
test("a band the reader folds above the list's centre row frees its rows' space: the window does not scroll and the toggle stays where it stood", async () => {
  const user = userEvent.setup();
  const rows = [
    ...[1, 2].map((n) => inboxIssue(`ask-p0-${n}`, `CORE-${n}`, `Urgent ${n}?`, { priority: 0 })),
    ...[3, 4].map((n) => inboxIssue(`ask-p1-${n}`, `CORE-${n}`, `Soon ${n}?`, { priority: 1 })),
    ...[5, 6, 7, 8, 9, 10].map((n) =>
      inboxIssue(`ask-p2-${n}`, `CORE-${n}`, `Later ${n}?`, { priority: 2 })
    ),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  // P0's heading and two rows above the window, P1's heading at its top: P1's two rows below it,
  // then P2's heading, and P2's second row across the window's centre, 384 px down it.
  const laidOut = layItemsDown(LAID_HEADING_PX + 2 * LAID_ROW_PX);
  const { unmount } = renderInbox();
  try {
    await screen.findByText("Later 10?");
    expect(headings()).toEqual(["P0 (2)", "P1 (2)", "P2 (6)"]);
    const toggle = screen.getByRole("button", { name: "P1 (2)" });
    const stood = toggle.getBoundingClientRect().top;
    expect(stood).toBe(0);

    await user.click(toggle);
    await waitFor(() => expect(toggle).toHaveAttribute("aria-expanded", "false"));
    expect(rowIds().filter((id) => id.startsWith("ask-p1-"))).toEqual([]);
    expect(window.scrollY).toBe(LAID_HEADING_PX + 2 * LAID_ROW_PX);
    expect(toggle.getBoundingClientRect().top).toBe(stood);
  } finally {
    unmount();
    laidOut();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

/** Two P0 asks, two P1 asks and six P2 asks, banded under Priority as the fold case above bands
 *  its own. */
const PRIORITY_BANDS: readonly InboxRow[] = [
  ...[1, 2].map((n) => inboxIssue(`ask-p0-${n}`, `CORE-${n}`, `Urgent ${n}?`, { priority: 0 })),
  ...[3, 4].map((n) => inboxIssue(`ask-p1-${n}`, `CORE-${n}`, `Soon ${n}?`, { priority: 1 })),
  ...[5, 6, 7, 8, 9, 10].map((n) =>
    inboxIssue(`ask-p2-${n}`, `CORE-${n}`, `Later ${n}?`, { priority: 2 })
  ),
];

// The reader, scrolled down the list, opens again the band they folded, whose toggle stands at
// the window's top. Its rows come back between the toggle and the row nearest the list's centre,
// which the anchor holds when no row is in hand. The reader's own press brings them in, so the
// anchor does not make up for them: the rows after them move down, and the window does not scroll
// to hold the centre row against their coming. Made up for, at 390x664 a band of 40 rows scrolled
// the window from 30 px to 3,630 px and left the toggle, and the focus on it, at -3,329 px, in
// Chromium, Firefox and WebKit.
test("a band the reader unfolds above the list's centre row moves the rows after it down: the window does not scroll and the toggle stays where it stood", async () => {
  const user = userEvent.setup();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([...PRIORITY_BANDS]);
  const getAsk = mockAskReads(PRIORITY_BANDS);
  // P0's heading and two rows above the window, P1's heading at its top.
  const laidOut = layItemsDown(LAID_HEADING_PX + 2 * LAID_ROW_PX);
  const { unmount } = renderInbox();
  try {
    await screen.findByText("Later 10?");
    const toggle = screen.getByRole("button", { name: "P1 (2)" });
    await user.click(toggle);
    await waitFor(() => expect(toggle).toHaveAttribute("aria-expanded", "false"));
    const stood = toggle.getBoundingClientRect().top;
    expect(stood).toBe(0);
    const next = screen.getByRole("button", { name: "P2 (6)" });
    const nextStood = next.getBoundingClientRect().top;

    await user.click(toggle);
    await waitFor(() => expect(toggle).toHaveAttribute("aria-expanded", "true"));
    expect(rowIds().filter((id) => id.startsWith("ask-p1-"))).toHaveLength(2);
    expect(window.scrollY).toBe(LAID_HEADING_PX + 2 * LAID_ROW_PX);
    expect(toggle.getBoundingClientRect().top).toBe(stood);
    expect(next.getBoundingClientRect().top).toBe(nextStood + 2 * LAID_ROW_PX);
    expect(toggle).toHaveFocus();
  } finally {
    unmount();
    laidOut();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// The rows the reader's unfold brings in go uncompensated in the commit that draws them, and in
// no other. A row a live update draws above the list's centre row after that commit is made up
// for, as any shift the reader did not cause is: the window scrolls by its height, and the toggle
// the reader pressed stays where it stood.
test("a row a live update draws above the list's centre row after a band's unfold is made up for, and the toggle stays where it stood", async () => {
  const user = userEvent.setup();
  const live = inboxIssue("ask-p0-11", "CORE-11", "Urgent 11?", { priority: 0 });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([...PRIORITY_BANDS]);
  const getAsk = mockAskReads([...PRIORITY_BANDS, live]);
  const laidOut = layItemsDown(LAID_HEADING_PX + 2 * LAID_ROW_PX);
  const { queryClient, unmount } = renderInbox();
  try {
    await screen.findByText("Later 10?");
    const toggle = screen.getByRole("button", { name: "P1 (2)" });
    await user.click(toggle);
    await waitFor(() => expect(toggle).toHaveAttribute("aria-expanded", "false"));
    await user.click(toggle);
    await waitFor(() => expect(toggle).toHaveAttribute("aria-expanded", "true"));
    const stood = toggle.getBoundingClientRect().top;
    const scrolled = window.scrollY;

    act(() => {
      queryClient.setQueryData<InboxRow[]>(["inbox"], [...PRIORITY_BANDS, live]);
    });
    await waitFor(() => expect(rowIds()).toContain("ask-p0-11"));
    expect(window.scrollY).toBe(scrolled + LAID_ROW_PX);
    expect(toggle.getBoundingClientRect().top).toBe(stood);
  } finally {
    unmount();
    laidOut();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// The band's fold after the reader opened it again is the fold it always was: its rows free their
// space, the rows after them move up, the window does not scroll, and the toggle stays where it
// stood, as at the band's first fold.
test("a band folded again after its unfold frees its rows' space as its first fold did: the window does not scroll and the toggle stays where it stood", async () => {
  const user = userEvent.setup();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([...PRIORITY_BANDS]);
  const getAsk = mockAskReads(PRIORITY_BANDS);
  const laidOut = layItemsDown(LAID_HEADING_PX + 2 * LAID_ROW_PX);
  const { unmount } = renderInbox();
  try {
    await screen.findByText("Later 10?");
    const toggle = screen.getByRole("button", { name: "P1 (2)" });
    const stood = toggle.getBoundingClientRect().top;
    await user.click(toggle);
    await waitFor(() => expect(toggle).toHaveAttribute("aria-expanded", "false"));
    await user.click(toggle);
    await waitFor(() => expect(toggle).toHaveAttribute("aria-expanded", "true"));
    const next = screen.getByRole("button", { name: "P2 (6)" });
    const nextStood = next.getBoundingClientRect().top;

    await user.click(toggle);
    await waitFor(() => expect(toggle).toHaveAttribute("aria-expanded", "false"));
    expect(rowIds().filter((id) => id.startsWith("ask-p1-"))).toEqual([]);
    expect(window.scrollY).toBe(LAID_HEADING_PX + 2 * LAID_ROW_PX);
    expect(toggle.getBoundingClientRect().top).toBe(stood);
    expect(next.getBoundingClientRect().top).toBe(nextStood - 2 * LAID_ROW_PX);
  } finally {
    unmount();
    laidOut();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// A band of 60 rows draws its first 50 and a **Show 10 more** after them. The reader, scrolled
// down the list with that band's toggle at the window's top, folds the band and opens it again.
// The item goes with the rows the fold takes away and comes with the rows the unfold draws, the
// press's own as they are, so the anchor makes up for it no more than for them: at each press the
// window does not scroll and the toggle stays where it stood. Made up for, the item moved the
// toggle by its own height at each press.
test("a band of more than a page the reader folds and unfolds above the list's centre row keeps its toggle where it stood, its Show more going and coming with its rows", async () => {
  const user = userEvent.setup();
  const rows = [
    ...[1, 2].map((n) => inboxIssue(`ask-p0-${n}`, `CORE-${n}`, `Urgent ${n}?`, { priority: 0 })),
    ...Array.from({ length: 60 }, (_, index) => index + 3).map((n) =>
      inboxIssue(`ask-p1-${n}`, `CORE-${n}`, `Soon ${n}?`, { priority: 1 })
    ),
    ...[63, 64, 65, 66, 67, 68].map((n) =>
      inboxIssue(`ask-p2-${n}`, `CORE-${n}`, `Later ${n}?`, { priority: 2 })
    ),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  // P0's heading and two rows above the window, P1's heading at its top.
  const laidOut = layItemsDown(LAID_HEADING_PX + 2 * LAID_ROW_PX);
  const { unmount } = renderInbox();
  try {
    await screen.findByText("Later 68?");
    const more = { name: "Show 10 more in P1" };
    expect(screen.queryAllByRole("button", more).length).toBe(1);
    const toggle = screen.getByRole("button", { name: "P1 (60)" });
    const stood = toggle.getBoundingClientRect().top;
    expect(stood).toBe(0);

    await user.click(toggle);
    await waitFor(() => expect(toggle).toHaveAttribute("aria-expanded", "false"));
    expect(screen.queryAllByRole("button", more).length).toBe(0);
    expect(window.scrollY).toBe(LAID_HEADING_PX + 2 * LAID_ROW_PX);
    expect(toggle.getBoundingClientRect().top).toBe(stood);

    await user.click(toggle);
    await waitFor(() => expect(toggle).toHaveAttribute("aria-expanded", "true"));
    expect(screen.queryAllByRole("button", more).length).toBe(1);
    expect(window.scrollY).toBe(LAID_HEADING_PX + 2 * LAID_ROW_PX);
    expect(toggle.getBoundingClientRect().top).toBe(stood);
  } finally {
    unmount();
    laidOut();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// A row the bar's Snooze is saving is held as a row's own Snooze pick holds it: the optimistic
// moment would draw Un-snooze, so the list stays drawn, held, with the moment being saved before
// it and `Snoozing…` on its badge, and its status says what is being saved. The hold lasts through
// the commit in which the bar lets go of the row, which is the commit the row moves into Later in.
test("the bar's Snooze holds each marked row's own Snooze, saying it is snoozing, until the rows move into Later", async () => {
  const user = userEvent.setup();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const landing = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    await landing.promise;
    served = served.map((each) => (each.id === id ? { ...each, snoozed_until: until } : each));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const marked = [
    ["ask-a", "CORE-1: Which approach?"],
    ["ask-b", "CORE-2: Which format?"],
  ] as const;
  const commits = recordCommits<null>(() =>
    marked.map(([askId, label]) => drawnSnooze(askId, label)).join(", ")
  );
  const { unmount } = renderInbox("/?group=waiting-on", { commits, pane: false });
  try {
    await screen.findByText("Which owner?");
    for (const [askId] of marked) {
      await user.click(within(rowOf(askId)).getByRole("checkbox", { name: /^Select / }));
    }
    await screen.findByText("2 selected");
    const picker = screen.getByLabelText("Snooze selected asks");
    await user.click(picker);
    const tomorrow = within(panelOf(picker)).getByRole("option", { name: "Tomorrow" });
    const fromPick = commits.markAt(tomorrow, "click");
    await user.click(tomorrow);
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(2));

    // Out, each marked row draws its Snooze held, with the moment being saved before it.
    for (const [askId, label] of marked) {
      const row = rowOf(askId);
      expect(drawnSnooze(askId, label)).toBe("Snooze held");
      expect(within(row).queryByRole("button", { name: `Un-snooze ${label}` })).toBeNull();
      expect(row.querySelector("[data-inbox-snoozed-until]")).not.toBeNull();
      expect(within(row).getByText("Snoozing…")).toBeTruthy();
      expect(within(row).getByText(`Snoozing ${label}…`)).toHaveAttribute("role", "status");
    }

    await act(async () => {
      landing.resolve();
      await landing.promise;
    });
    await waitFor(() => expect(rowIds()).toEqual(["ask-c"]));
    expect(headings()).toEqual(["Waiting on you (1)", "Later (2)"]);
    expect(drawnChanges(fromPick())).toEqual(["Snooze held, Snooze held", "(no row), (no row)"]);
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// No press on a row the bar's Snooze is saving writes while that write is out, whatever the row's
// own Snooze draws: on a row the bar is taking out of its band, and on a row in Later the bar is
// snoozing again, whose moment would draw Un-snooze, a press sends neither a snooze of its own nor
// an un-snooze to race the bar's write.
test("a press on the Snooze of a row the bar's Snooze is saving writes nothing, in its band or in Later", async () => {
  const user = userEvent.setup();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?", { snoozed_until: soon() }),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const landing = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    await landing.promise;
    served = served.map((each) => (each.id === id ? { ...each, snoozed_until: until } : each));
    return { snoozed_until: until };
  });
  const unsnoozeAsk = spyOn(api, "unsnoozeAsk").mockResolvedValue(undefined);
  const getAsk = mockAskReads(rows);
  const marked = [
    ["ask-a", "CORE-1: Which approach?"],
    ["ask-b", "CORE-2: Which format?"],
  ] as const;
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });
  try {
    await screen.findByText("Which approach?");
    await user.click(screen.getByRole("button", { name: /^Later \(1\)/ }));
    await screen.findByText("Which format?");
    for (const [askId] of marked) {
      await user.click(within(rowOf(askId)).getByRole("checkbox", { name: /^Select / }));
    }
    await screen.findByText("2 selected");
    const picker = screen.getByLabelText("Snooze selected asks");
    await pickIn(user, () => picker, "Tomorrow");
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(2));

    for (const [askId, label] of marked) await pressDrawnSnooze(user, askId, label);

    await act(async () => {
      landing.resolve();
      await landing.promise;
    });
    await waitFor(() => expect(screen.queryByText("Snoozing 2…")).not.toBeInTheDocument());
    // The bar's own snooze of each row is all that was sent.
    expect(snoozeAsk).toHaveBeenCalledTimes(2);
    expect(unsnoozeAsk).not.toHaveBeenCalled();
    await waitFor(() => expect(headings()).toEqual(["Later (2)"]));
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
    unsnoozeAsk.mockRestore();
  }
});

// A bar's Snooze Dispatch refuses for one of its rows leaves that row where the reader saw it the
// whole way: held while the write is out, and once the refusal is in, marked again under the
// reason the bar gives, with its own Snooze given back - the list free and saying nothing -
// while the row Dispatch took moves into Later.
test("a refused bar Snooze leaves its refused row where it was, with its own Snooze enabled", async () => {
  const user = userEvent.setup();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const landing = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    await landing.promise;
    if (id === "ask-b") {
      throw new ApiError(400, {
        code: "SNOOZE_INPUT",
        error: "snoozed_until must be in the future",
      });
    }
    served = served.map((each) => (each.id === id ? { ...each, snoozed_until: until } : each));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const label = "CORE-2: Which format?";
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });
  try {
    await screen.findByText("Which owner?");
    for (const askId of ["ask-a", "ask-b"]) {
      await user.click(within(rowOf(askId)).getByRole("checkbox", { name: /^Select / }));
    }
    await screen.findByText("2 selected");
    const picker = screen.getByLabelText("Snooze selected asks");
    await pickIn(user, () => picker, "Tomorrow");
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(2));
    expect(drawnSnooze("ask-b", label)).toBe("Snooze held");

    await act(async () => {
      landing.resolve();
      await landing.promise;
    });
    await screen.findByText("Could not snooze 1 of 2: snoozed_until must be in the future.");
    await waitFor(() => expect(rowIds()).toEqual(["ask-b", "ask-c"]));
    expect(headings()).toEqual(["Waiting on you (2)", "Later (1)"]);
    const row = rowOf("ask-b");
    expect(within(row).getByRole("checkbox", { name: /^Select / })).toBeChecked();
    await waitFor(() => expect(drawnSnooze("ask-b", label)).toBe("Snooze free"));
    expect(row.querySelector("[data-inbox-snoozed-until]")).toBeNull();
    expect(within(row).getByText("Snooze")).toBeTruthy();
    expect(within(row).queryByText(`Snoozing ${label}…`)).toBeNull();
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// Escape from the bulk picker is one level out, and a row the bar's own write is still taking
// away is no place to land: it folds into Later once the write lands, no press of the reader's
// live by then, and the focus would fall to the body with it. With only marked rows on the page
// there is no other row, so Escape leaves the picker for the bar, and Escape from the bar clears
// the selection while the write is still out.
test("Escape from the bulk picker while its snooze is out passes over the rows it is taking away to the bar, and a second Escape clears the selection", async () => {
  const user = userEvent.setup();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const landing = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    await landing.promise;
    served = served.map((each) => (each.id === id ? { ...each, snoozed_until: until } : each));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });
  const mark = (askId: string) => within(rowOf(askId)).getByRole("checkbox", { name: /^Select / });
  try {
    await screen.findByText("Which format?");
    await user.click(mark("ask-a"));
    await user.click(mark("ask-b"));
    await screen.findByText("2 selected");
    await user.keyboard("h");
    const picker = screen.getByLabelText("Snooze selected asks");
    expect(picker).toHaveFocus();
    await pickIn(user, () => picker, "Tomorrow");
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(2));
    // Out, both marked rows are still drawn where the reader saw them, and both are leaving.
    expect(screen.getByText("Snoozing 2…")).toBeTruthy();
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);

    await user.keyboard("{Escape}");
    expect(screen.getByRole("toolbar", { name: "Selected rows" })).toHaveFocus();
    await user.keyboard("{Escape}");
    expect(mark("ask-a")).not.toBeChecked();
    expect(mark("ask-b")).not.toBeChecked();
    expect(screen.getByText("Snoozing 2…")).toBeTruthy();

    await act(async () => {
      landing.resolve();
      await landing.promise;
    });
    await waitFor(() => expect(rowIds()).toEqual([]));
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// Escape from the bulk picker while its write is out goes to the row `h` was pressed on, when the
// write is not taking that row away. When the write is taking that row away, Escape goes to the
// first row the write is not taking away. The first pick marks two of four rows, so two rows stay:
// `h` is pressed on the second of them, and the first is where Escape would go otherwise. The
// second pick marks the first row left, `h` is pressed on that row, and Escape passes over it to
// the row after it. Each part is its own pick: while a write is out with Later folded, the marked
// rows are out of the selection's count, so `h` opens the row's own Snooze and not the bar's.
test("Escape from the bar's Snooze list while its write is out goes to the row h was pressed on, else to the first row the write is not taking away", async () => {
  const user = userEvent.setup();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
    inboxIssue("ask-d", "CORE-4", "Which date?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  // Each pick's writes wait for the landing that is current when they are sent.
  let landing = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    await landing.promise;
    served = served.map((each) => (each.id === id ? { ...each, snoozed_until: until } : each));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });
  const mark = (askId: string) => within(rowOf(askId)).getByRole("checkbox", { name: /^Select / });
  /** Opens the bar's Snooze list with `h` from where the focus stands, and picks a moment. */
  const snoozeFromHere = async () => {
    await user.keyboard("h");
    const picker = screen.getByLabelText("Snooze selected asks");
    expect(picker).toHaveFocus();
    await pickIn(user, () => picker, "Tomorrow");
  };
  const land = async () => {
    await act(async () => {
      landing.resolve();
      await landing.promise;
    });
  };
  try {
    await screen.findByText("Which date?");
    await user.click(mark("ask-a"));
    await user.click(mark("ask-b"));
    await screen.findByText("2 selected");
    // From the mark of row b, two steps down stand on row d, which is not marked.
    await user.keyboard("jj");
    expect(rowOf("ask-d")).toHaveFocus();
    await snoozeFromHere();
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(2));
    expect(screen.getByText("Snoozing 2…")).toBeTruthy();
    expect(rowIds()).toEqual(["ask-a", "ask-b", "ask-c", "ask-d"]);
    await user.keyboard("{Escape}");
    expect(rowOf("ask-d")).toHaveFocus();
    await land();
    await waitFor(() => expect(rowIds()).toEqual(["ask-c", "ask-d"]));

    landing = Promise.withResolvers<void>();
    // `h` is pressed on the mark of row c, a row the second write takes away.
    await user.click(mark("ask-c"));
    await screen.findByText("1 selected");
    await snoozeFromHere();
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(3));
    expect(screen.getByText("Snoozing 1…")).toBeTruthy();
    expect(rowIds()).toEqual(["ask-c", "ask-d"]);
    await user.keyboard("{Escape}");
    expect(rowOf("ask-d")).toHaveFocus();
    await land();
    await waitFor(() => expect(rowIds()).toEqual(["ask-d"]));
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// Escape from a control inside a row goes back to that row, even while the row's own snooze is
// saving. Here it is pressed on the row's mark, which the snooze does not hold. The write's landing
// then folds the row into Later, and that is no press's doing, so the focus stays on the body, as
// it does for every loss the reader did not cause. `j` from the body starts at the first row, as it
// does from anywhere off the list.
test("Escape onto a row whose own snooze is saving leaves the focus on the body once the write folds the row away, and j from there moves to the first row", async () => {
  const user = userEvent.setup();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const landing = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    await landing.promise;
    served = served.map((each) => (each.id === id ? { ...each, snoozed_until: until } : each));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });
  try {
    await screen.findByText("Which owner?");
    const trigger = within(rowOf("ask-b")).getByLabelText("Snooze CORE-2: Which format?");
    act(() => trigger.focus());
    await pickIn(user, () => trigger, "Tomorrow");
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(1));
    expect(drawnSnooze("ask-b", "CORE-2: Which format?")).toBe("Snooze held");
    expect(trigger).toHaveFocus();
    const mark = within(rowOf("ask-b")).getByRole("checkbox", { name: /^Select / });
    act(() => mark.focus());

    await user.keyboard("{Escape}");
    expect(rowOf("ask-b")).toHaveFocus();
    // The write is out past the Escape's own frame and task, as a server slower than a frame
    // keeps it.
    await afterFrameAndTasks();

    await act(async () => {
      landing.resolve();
      await landing.promise;
    });
    await waitFor(() => expect(rowIds()).toEqual(["ask-a", "ask-c"]));
    await afterFrameAndTasks();
    expect(document.body).toHaveFocus();

    await user.keyboard("j");
    expect(rowOf("ask-a")).toHaveFocus();
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// A snooze Dispatch never answers is bounded by the write deadline: each attempt goes silent until
// its own bound, the write is late at `SEND_DEADLINE_MS`, and the reader stops it there. The row
// is where they saw it the whole time - held while the write is out, its Snooze list given back
// once the stopped write is decided, with that write's note.
test("a snooze whose write never answers keeps its row where it was, and the stop at the deadline gives its Snooze list back with the stopped write's note", async () => {
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const snoozeAsk = answerAskSnoozes().mockImplementation(() => {
    const silent = Promise.withResolvers<{ snoozed_until: string }>();
    setTimeout(
      () =>
        silent.reject(
          new RequestTimeoutError("/api/v1/me/asks/ask-b/snooze", KEYED_SEND_ATTEMPT_MS)
        ),
      KEYED_SEND_ATTEMPT_MS
    );
    return silent.promise;
  });
  const getAsk = mockAskReads(rows);
  const { queryClient, unmount } = renderInbox("/?group=waiting-on", { pane: false });
  try {
    await screen.findByText("Which format?");
    jest.useFakeTimers();
    await pickIn(
      userOnFakeClock(),
      () => within(rowOf("ask-b")).getByLabelText("Snooze CORE-2: Which format?"),
      "Tomorrow"
    );
    await tick(1_000);
    // Out and unanswered, the row is where the reader saw it, held.
    expect(headings()).toEqual(["Waiting on you (2)"]);
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(drawnSnooze("ask-b", "CORE-2: Which format?")).toBe("Snooze held");

    await stopTheLateWrite(queryClient);

    expect(headings()).toEqual(["Waiting on you (2)"]);
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(drawnSnooze("ask-b", "CORE-2: Which format?")).toBe("Snooze free");
    expect(within(rowOf("ask-b")).getByRole("alert").querySelector("p")?.textContent).toBe(
      stoppedWriteNote("the snooze", "saved", {
        method: "PUT",
        stopped: new SendStoppedError(),
      })
    );
  } finally {
    realClock();
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// A snooze Dispatch refuses leaves its row where the reader saw it the whole way: in its band,
// held, while the write is out, and there, enabled, with the reason once the refusal is back.
test("a refused snooze keeps its row where it was while it is out, and leaves it there enabled, with the reason", async () => {
  const user = userEvent.setup();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const refusal = Promise.withResolvers<never>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(() => refusal.promise);
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });
  try {
    await screen.findByText("Which format?");
    await pickIn(
      user,
      () => within(rowOf("ask-b")).getByLabelText("Snooze CORE-2: Which format?"),
      "Tomorrow"
    );
    await waitFor(() =>
      expect(rowOf("ask-b").querySelector("[data-inbox-snoozed-until]")).not.toBeNull()
    );
    expect(headings()).toEqual(["Waiting on you (2)"]);
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(drawnSnooze("ask-b", "CORE-2: Which format?")).toBe("Snooze held");

    await act(async () => {
      refusal.reject(
        new ApiError(400, { code: "SNOOZE_INPUT", error: "snoozed_until must be in the future" })
      );
      await refusal.promise.catch(() => undefined);
    });
    await waitFor(() =>
      expect(within(rowOf("ask-b")).getByRole("alert")).toHaveTextContent(
        "snoozed_until must be in the future"
      )
    );
    expect(headings()).toEqual(["Waiting on you (2)"]);
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    await waitFor(() => expect(drawnSnooze("ask-b", "CORE-2: Which format?")).toBe("Snooze free"));
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// A refused snooze holds nothing: the next read of the Inbox places its row where Dispatch says.
// Here another device has snoozed the row meanwhile, so the read puts it in Later, which starts
// folded. The reader's hand leaves the row first, since a row under the hand is held for that
// reason alone.
test("a refused snooze holds nothing, so a read in which another device snoozed the row puts it in Later", async () => {
  const user = userEvent.setup();
  const askA = inboxIssue("ask-a", "CORE-1", "Which approach?");
  const askB = inboxIssue("ask-b", "CORE-2", "Which format?");
  let served: InboxRow[] = [askA, askB];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const snoozeAsk = answerAskSnoozes().mockRejectedValue(
    new ApiError(400, { code: "SNOOZE_INPUT", error: "snoozed_until must be in the future" })
  );
  const getAsk = mockAskReads([askA, askB]);
  const { queryClient, unmount } = renderInbox("/?group=waiting-on", { pane: false });
  try {
    await screen.findByText("Which format?");
    await pickIn(
      user,
      () => within(rowOf("ask-b")).getByLabelText("Snooze CORE-2: Which format?"),
      "Tomorrow"
    );
    await waitFor(() =>
      expect(within(rowOf("ask-b")).getByRole("alert")).toHaveTextContent(
        "snoozed_until must be in the future"
      )
    );
    await user.click(screen.getByRole("searchbox", { name: "Search asks" }));

    served = [askA, { ...askB, snoozed_until: soon() }];
    await act(async () => {
      await queryClient.refetchQueries({ queryKey: ["inbox"] });
    });

    await waitFor(() => expect(headings()).toEqual(["Waiting on you (1)", "Later (1)"]));
    expect(rowIds()).toEqual(["ask-a"]);
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// The same with a read that hands the refused row's turn to an agent: the row is drawn in the
// read's own band, and the refusal is still on it.
test("a refused snooze holds nothing, so a read that turns the row to an agent draws it under Waiting on agents", async () => {
  const user = userEvent.setup();
  const askA = inboxIssue("ask-a", "CORE-1", "Which approach?");
  const askB = inboxIssue("ask-b", "CORE-2", "Which format?");
  let served: InboxRow[] = [askA, askB];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const snoozeAsk = answerAskSnoozes().mockRejectedValue(
    new ApiError(400, { code: "SNOOZE_INPUT", error: "snoozed_until must be in the future" })
  );
  const getAsk = mockAskReads([askA, askB]);
  const { queryClient, unmount } = renderInbox("/?group=waiting-on", { pane: false });
  try {
    await screen.findByText("Which format?");
    await pickIn(
      user,
      () => within(rowOf("ask-b")).getByLabelText("Snooze CORE-2: Which format?"),
      "Tomorrow"
    );
    await waitFor(() =>
      expect(within(rowOf("ask-b")).getByRole("alert")).toHaveTextContent(
        "snoozed_until must be in the future"
      )
    );
    await user.click(screen.getByRole("searchbox", { name: "Search asks" }));

    served = [askA, { ...askB, waiting_on: "agent" }];
    await act(async () => {
      await queryClient.refetchQueries({ queryKey: ["inbox"] });
    });

    await waitFor(() => expect(rowOf("ask-b")).toHaveAttribute("data-inbox-group", "agent"));
    expect(headings()).toEqual(["Waiting on you (1)", "Waiting on agents (1)"]);
    expect(within(rowOf("ask-b")).getByRole("alert")).toHaveTextContent(
      "snoozed_until must be in the future"
    );
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// The badge's `Snoozing…` is drawn for the eye alone, so the control says what its write is doing
// to a screen reader in a polite status of its own: a snooze or an un-snooze while that write is
// out, and nothing once Dispatch has answered it.
test("a snooze or an un-snooze out says so in the control's status, which says nothing once the write lands", async () => {
  const user = userEvent.setup();
  const snoozed = Promise.withResolvers<{ snoozed_until: string }>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(() => snoozed.promise);
  const unsnoozed = Promise.withResolvers<void>();
  const unsnoozeAsk = spyOn(api, "unsnoozeAsk").mockImplementation(() => unsnoozed.promise);
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  const drawn = (snoozedUntil: string | null) => (
    <QueryClientProvider client={queryClient}>
      <SnoozeWrites>
        <SnoozeControl askId="ask-a" label="CORE-1" snoozedUntil={snoozedUntil} />
      </SnoozeWrites>
    </QueryClientProvider>
  );
  const view = render(drawn(null));
  try {
    expect(screen.getByRole("status").textContent).toBe("");
    const snooze = screen.getByLabelText("Snooze CORE-1");
    await pickIn(user, () => snooze, "Tomorrow");
    await waitFor(() => expect(screen.getByRole("status").textContent).toBe("Snoozing CORE-1…"));
    await act(async () => {
      snoozed.resolve({ snoozed_until: soon() });
      await snoozed.promise;
    });
    await waitFor(() => expect(screen.getByRole("status").textContent).toBe(""));

    view.rerender(drawn(soon()));
    await user.click(screen.getByRole("button", { name: "Un-snooze CORE-1" }));
    await waitFor(() => expect(screen.getByRole("status").textContent).toBe("Un-snoozing CORE-1…"));
    await act(async () => {
      unsnoozed.resolve();
      await unsnoozed.promise;
    });
    await waitFor(() => expect(screen.getByRole("status").textContent).toBe(""));
  } finally {
    view.unmount();
    snoozeAsk.mockRestore();
    unsnoozeAsk.mockRestore();
  }
});

// R3: every list of options a reader picks from holds a text box that narrows the options. A
// row's Snooze is the shared list's single pick of the presets: pressed, it opens with one text
// box, a typed word leaves the presets it matches, and Enter on the one left snoozes the row.
test("a row's Snooze list opens with a text box, a typed word narrows the presets, and a pick snoozes the row", async () => {
  const user = userEvent.setup();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (_id, { snoozed_until }) => ({
    snoozed_until,
  }));
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  const view = render(
    <QueryClientProvider client={queryClient}>
      <SnoozeWrites>
        <SnoozeControl askId="ask-a" label="CORE-1" snoozedUntil={null} />
      </SnoozeWrites>
    </QueryClientProvider>
  );
  try {
    const trigger = screen.getByRole("button", { name: "Snooze CORE-1" });
    expect(textBoxes().length).toBe(0);
    await user.click(trigger);
    const panel = panelOf(trigger);
    const box = within(panel).getByRole("combobox", { name: "Search snooze times" });
    expect(textBoxes().length).toBe(1);
    expect(box).toHaveFocus();
    expect(listRows(panel)).toEqual(["Later today", "Tomorrow", "Next week", "Until I clear it"]);
    await user.keyboard("week");
    expect(listRows(panel)).toEqual(["Next week"]);
    await user.keyboard("{Enter}");
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(1));
    const [askId, body] = snoozeAsk.mock.calls[0] ?? [];
    expect(askId).toBe("ask-a");
    expect(Date.parse(body?.snoozed_until ?? "")).toBeGreaterThan(Date.now());
    expect(trigger).toHaveFocus();
  } finally {
    view.unmount();
    snoozeAsk.mockRestore();
  }
});

// The same of the selection bar's Snooze, whose pick snoozes every marked ask.
test("the bar's Snooze list opens with a text box, a typed word narrows the presets, and a pick snoozes every marked ask", async () => {
  const user = userEvent.setup();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    served = served.map((each) => (each.id === id ? { ...each, snoozed_until: until } : each));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });
  try {
    await screen.findByText("Which owner?");
    for (const askId of ["ask-a", "ask-b"]) {
      await user.click(within(rowOf(askId)).getByRole("checkbox", { name: /^Select / }));
    }
    await screen.findByText("2 selected");
    const trigger = screen.getByRole("button", { name: "Snooze selected asks" });
    const boxes = textBoxes().length;
    await user.click(trigger);
    const panel = panelOf(trigger);
    const box = within(panel).getByRole("combobox", { name: "Search snooze times" });
    expect(textBoxes().length).toBe(boxes + 1);
    expect(box).toHaveFocus();
    expect(listRows(panel)).toEqual(["Later today", "Tomorrow", "Next week", "Until I clear it"]);
    await user.keyboard("tom");
    expect(listRows(panel)).toEqual(["Tomorrow"]);
    await user.keyboard("{Enter}");
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(2));
    expect(snoozeAsk.mock.calls.map(([id]) => id).sort()).toEqual(["ask-a", "ask-b"]);
    for (const [, body] of snoozeAsk.mock.calls) {
      expect(Date.parse(body.snoozed_until)).toBeGreaterThan(Date.now());
    }
    await waitFor(() => expect(rowIds()).toEqual(["ask-c"]));
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// One bar pick at a time: while its write is out the bar's Snooze is held. It is held by
// `aria-disabled`, never `disabled`, so it keeps the reader's focus, and no press of it opens its
// list - Enter, Space, an arrow, a typed character or a click - so no second pick is made and
// nothing more is sent.
test("the bar's Snooze, held while its write is out, keeps the focus and sends nothing", async () => {
  const user = userEvent.setup();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const landing = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    await landing.promise;
    served = served.map((each) => (each.id === id ? { ...each, snoozed_until: until } : each));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });
  try {
    await screen.findByText("Which owner?");
    for (const askId of ["ask-a", "ask-b"]) {
      await user.click(within(rowOf(askId)).getByRole("checkbox", { name: /^Select / }));
    }
    await screen.findByText("2 selected");
    await user.keyboard("h");
    const trigger = screen.getByRole("button", { name: "Snooze selected asks" });
    expect(trigger).toHaveFocus();
    await pickIn(user, () => trigger, "Tomorrow");
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(2));
    expect(trigger).toHaveFocus();
    expect(heldNotDisabled(trigger as HTMLButtonElement, "the bar's Snooze")).toBe(true);

    for (const keys of ["{Enter}", " ", "{ArrowDown}", "n"]) {
      await user.keyboard(keys);
      expect(trigger).toHaveAttribute("aria-expanded", "false");
      expect(trigger).toHaveFocus();
    }
    await user.click(trigger);
    expect(trigger).toHaveAttribute("aria-expanded", "false");
    expect(trigger).toHaveFocus();
    expect(document.querySelector('[role="listbox"]')).toBeNull();
    expect(snoozeAsk).toHaveBeenCalledTimes(2);

    await act(async () => {
      landing.resolve();
      await landing.promise;
    });
    await waitFor(() => expect(rowIds()).toEqual(["ask-c"]));
    expect(snoozeAsk).toHaveBeenCalledTimes(2);
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// ----------------------------------------------------------------------------------------
// The reading column (INFRA-575). Every test above this line runs at happy-dom's own 1024 px,
// and those that drive a card in its row draw the list of cards, the one screen that draws cards,
// since the page reads one row at a time at every width. Two ways:
//
// - `renderInbox`'s `pane: false` mounts the list as the Peek drawer does (its own filter,
//   `onFilterChange` and the dialog's key scope): every row that writes a filter or presses a key
//   goes this way.
// - Thirteen rows render `<Inbox pane={false} />` in a router of their own. They only read a
//   starting filter from the address: they write no filter and press no key, so the drawer's
//   props would change nothing they check.
//
// The tests below widen the window to the column; the reading view below its width is
// `Inbox.reading-view.test.tsx`'s.
// ----------------------------------------------------------------------------------------

/** happy-dom answers `matchMedia` from the dimensions of its window. */
function setInboxViewport(size: { width: number; height?: number }): () => void {
  const window_ = window as unknown as {
    happyDOM: { setViewport(size: { width: number; height?: number }): void };
    innerWidth: number;
  };
  const was = { height: window.innerHeight, width: window_.innerWidth };
  window_.happyDOM.setViewport(size);
  return () => window_.happyDOM.setViewport(was);
}

/** The reading column is drawn from 1280 px. */
function widenToReadingPane(): () => void {
  return setInboxViewport({ width: 1440 });
}

test("from 1280 px the Inbox is two columns: short rows in the list, the question in the pane", async () => {
  const narrow = widenToReadingPane();
  const first = inboxIssue("ask-a", "CORE-1", "# Which approach?\n\nThe detail.");
  const second = inboxIssue("ask-b", "CORE-2", "Which format?");
  const rows = [first, second];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  setSystemTime(new Date(Date.parse(first.created_at) + 90 * 60_000));
  const { unmount } = renderInbox();

  try {
    const list = await screen.findByTestId("inbox-list");
    const pane = await screen.findByTestId("inbox-pane");
    // The pane is the column to the right of the list: one row, the list first.
    expect(list.parentElement).toBe(pane.parentElement?.parentElement ?? null);
    expect(list.compareDocumentPosition(pane) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy();
    // The card is the pane's, never the row's; the row is the question drawn by the one
    // renderer on one line - the heading's words and the detail after them, clamped by CSS,
    // with no syntax left and no stripper of its own - beside its kind and its age.
    expect(within(list).queryByTestId("ask-ask-a")).not.toBeInTheDocument();
    expect(within(pane).getByTestId("ask-ask-a")).toBeTruthy();
    const row = shortRow("ask-a");
    expect(within(row).getByText("Which approach? The detail.")).toBeTruthy();
    expect(within(row).getByRole("img", { name: "Question" })).toBeTruthy();
    expect(within(row).getByText("CORE-1")).toBeTruthy();
    expect(row.querySelector("time")?.getAttribute("datetime")).toBe(first.created_at);
    expect(row.querySelector("time")?.textContent).toBe("1h");
    // The first row is selected when the Inbox opens, and the address says so.
    expect(selectedIds()).toEqual(["ask-a"]);
    expect(address()).toBe("/?item=ask-a");
    expect(shortRow("ask-b").getAttribute("data-inbox-selected")).toBeNull();
  } finally {
    unmount();
    setSystemTime();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

/** How tall each short row is in the case below, and how tall the list column's view is. */
const SHORT_ROW_HEIGHT = 100;
const LIST_VIEW_HEIGHT = 600;

// Beside the reading column the list scrolls in itself (`inbox-list`), and its anchor leaves the
// box's own scroll anchoring on. The pointer rests on the row at the foot of the list's view, and
// the reader scrolls the list up until that row lies wholly below the view. A refetch then grows a
// row in view by a line. The anchor keeps the row the pointer rests on wherever the scroll left
// it: that row stays where it was, below the view, and the rows above the growth move up by as
// much. Keeping the first row in view in its stead moved nothing in view. happy-dom lays nothing
// out, so the case stacks the rows itself, each SHORT_ROW_HEIGHT tall and twice that once its
// question runs on to a second line, from the list's top moved up by the list's own scroll.
test("a row the pointer rests on keeps its place after a scroll leaves it below the list's view, and a row in view that grows moves the rows above it", async () => {
  const narrow = widenToReadingPane();
  const longer = "Which approach, now that the question runs on to a second line?";
  const rows = Array.from({ length: 10 }, (_, index) =>
    inboxIssue(`ask-${index + 1}`, `CORE-${index + 1}`, `Question ${index + 1}?`)
  );
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const boxAt = (top: number, height: number) =>
    ({
      bottom: top + height,
      height,
      left: 0,
      right: 800,
      toJSON: () => ({}),
      top,
      width: 800,
      x: 0,
      y: top,
    }) as DOMRect;
  /** The list's rows stacked one under another in `list`, and the height they stack to. */
  const stacked = (list: HTMLElement) => {
    const drawn = new Map<Element, DOMRect>();
    let top = -list.scrollTop;
    for (const row of list.querySelectorAll("[data-inbox-row]")) {
      const height = row.textContent?.includes(longer) ? 2 * SHORT_ROW_HEIGHT : SHORT_ROW_HEIGHT;
      drawn.set(row, boxAt(top, height));
      top += height;
    }
    return { drawn, height: top + list.scrollTop };
  };
  const rect = spyOn(Element.prototype, "getBoundingClientRect").mockImplementation(function (
    this: Element
  ) {
    const list = document.querySelector<HTMLElement>('[data-testid="inbox-list"]');
    if (list === null) return boxAt(0, 0);
    if (this === list) return boxAt(0, LIST_VIEW_HEIGHT);
    const { drawn, height } = stacked(list);
    return drawn.get(this) ?? boxAt(-list.scrollTop, height);
  });
  const { queryClient, unmount } = renderInbox();
  try {
    await waitFor(() => expect(rowIds()).toHaveLength(rows.length));
    const list = screen.getByTestId("inbox-list");
    Object.defineProperty(list, "clientHeight", { configurable: true, value: LIST_VIEW_HEIGHT });
    Object.defineProperty(list, "scrollHeight", {
      configurable: true,
      get: () => stacked(list).height,
    });
    /** The reader scrolling the list to `top`, and the list's scroll event, which happy-dom does
     *  not raise for a change of `scrollTop`. */
    const scrollListTo = (top: number) =>
      act(() => {
        list.scrollTop = top;
        list.dispatchEvent(new Event("scroll"));
      });
    const topOf = (id: string) => shortRow(id).getBoundingClientRect().top;
    const ids = rowIds();
    const foot = ids.at(-1) ?? "";
    const above = ids[4] ?? "";
    const grows = ids[5] ?? "";
    expect(
      list.contains(document.activeElement),
      "a row holds the focus, so the case proves nothing"
    ).toBe(false);

    // The reader scrolls to the list's end, and the pointer comes to rest on its last row, at the
    // foot of the view.
    scrollListTo(400);
    // user-event's hover cannot set the point the pointer rests at; the row's hold reads this
    // pointerover alone.
    fireEvent.pointerOver(shortRow(foot), { clientX: 400, clientY: 550 });
    expect(topOf(foot)).toBe(500);

    // The reader scrolls the list up by two rows: the pointer's row lies wholly below the view.
    scrollListTo(200);
    expect(topOf(foot)).toBe(LIST_VIEW_HEIGHT + SHORT_ROW_HEIGHT);
    expect(topOf(above)).toBe(200);
    expect(topOf(grows)).toBe(300);

    // A refetch grows the row under `above` by a line.
    getInbox.mockResolvedValue(
      rows.map((row) => (row.id === grows ? { ...row, question: longer } : row))
    );
    await act(async () => {
      await queryClient.refetchQueries({ queryKey: ["inbox"] });
    });
    expect(shortRow(grows).textContent).toContain(longer);

    expect(topOf(above), "the rows above the growth stayed where they were in view").toBe(100);
    expect(topOf(foot), "the row the pointer rests on moved").toBe(
      LIST_VIEW_HEIGHT + SHORT_ROW_HEIGHT
    );
    expect(list.scrollTop).toBe(300);
  } finally {
    unmount();
    rect.mockRestore();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

const inheritedP0 = { resolved_priority: 0, priority_from: "ACME-1" } as const;
const childPriority = { ...inheritedP0, priority: null } as const;
const ownP0 = { priority: 0, resolved_priority: 0, priority_from: null } as const;

test("the Inbox ask and Reply tags show P0 and give the source in their name and tooltip", async () => {
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("own-p0", "ACME-1", "Root question", ownP0),
    inboxIssue("child", "ACME-2", "Child question", childPriority),
  ];
  const inheritedReply = replyRow("child-thread", {
    ...inheritedP0,
    issue: { key: "ACME-2", title: "Child issue" },
    project: "ACME",
    ref: "/issues/ACME-2/comments/child-thread",
  });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const threads = holdThreadsRead();
  const { unmount } = renderInbox("/?group=priority&item=own-p0");
  try {
    await threads.land([inheritedReply]);
    await screen.findByText("Root", { exact: true });
    expect(headings(), "Inbox priority band for the own P0, inherited ask and Reply").toContain(
      "P0 (3)"
    );
    for (const id of ["child", "reply:child-thread"]) {
      const tag = within(shortRow(id)).getByTitle("P0, from ACME-1");
      expect(tag, `Inbox ${id} priority tag text`).toHaveTextContent(/^P0$/);
      expect(tag, `Inbox ${id} priority tag accessible name`).toHaveAccessibleName(
        "P0, from ACME-1"
      );
    }
  } finally {
    unmount();
    narrow();
    threads.restore();
    getIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("a resolved-priority issue event moves an Inbox ask to its new priority band", async () => {
  const narrow = widenToReadingPane();
  const child = inboxIssue("child", "ACME-2", "Child question", childPriority);
  const newPriority = { ...childPriority, resolved_priority: 1 } as const;
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([child]);
  const getAsk = mockAskReads([child]);
  const getIssue = mockIssueReads();
  const { queryClient, unmount } = renderInbox("/?group=priority");
  try {
    const list = await screen.findByTestId("inbox-list");
    await within(list).findByText("Child question");
    const before = headings();
    getInbox.mockClear().mockResolvedValue([{ ...child, ...newPriority }]);
    const event: DispatchEvent = {
      type: "issue.updated",
      actor: { id: "alice", kind: "user" },
      created_at: "2026-10-12T01:00:00Z",
      id: 2,
      issue_key: "ACME-2",
      notify: false,
      payload: {
        ...narrowIssueOf(child, "alice"),
        ...newPriority,
        parent: "ACME-1",
        project: "ACME",
        number: 2,
        labels: [],
        blocked_by: [],
        external_links: [],
        claim: null,
        components: { mode: "inherit", ids: [], unknown: [], reason: null, inherited_from: null },
        created_by: { id: "alice", kind: "user" },
        ancestors: ["ACME-1"],
        changed: ["resolved_priority"],
      },
      project: "ACME",
      seq: 2,
    };
    await act(async () => {
      refreshQueries(queryClient, eventRefreshTargets(event, "alice"));
    });
    await waitFor(() =>
      expect(headings(), "Inbox priority band after the resolved-priority event").toContain(
        "P1 (1)"
      )
    );
    expect(before, "Inbox priority band before the event").toContain("P0 (1)");
    expect(headings(), "Inbox's former priority band after the event").not.toContain("P0 (1)");
    expect(shortRow("child"), "Inbox ask after its issue's priority change").toHaveTextContent(
      "Child question"
    );
    expect(getInbox, "Inbox read prompted by the event").toHaveBeenCalled();
  } finally {
    unmount();
    narrow();
    getIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

/** Whether the binding `id` of `scope` applies now, as `?` reads it. */
function bindingApplies(scope: string, id: string): boolean {
  return appKeymap
    .describe()
    .some((entry) => entry.scope === scope && entry.id === id && entry.enabled);
}

/** Draws the Inbox with the selected question's card where `width` puts it: the reading column
 *  from 1280 px, or each row's own card, which the drawer's list draws (`DrawerHostedInbox`, in
 *  the dialog's scope). Answers what undoes the width, and the scopes the card's keys and the
 *  list's own keys are registered in there. */
function inboxAt(width: "the reading column" | "a row's own card"): {
  readonly cardScope: string;
  readonly listScope: string;
  readonly narrow: () => void;
  readonly unmount: () => void;
} {
  const column = width === "the reading column";
  const narrow = column ? widenToReadingPane() : () => {};
  const { unmount } = renderInbox("/", { pane: column });
  return {
    cardScope: column ? "ask" : DIALOG_SCOPE,
    listScope: column ? "inbox" : DIALOG_SCOPE,
    narrow,
    unmount,
  };
}

// The card's keys reach the selected question from its row and from inside its card, and in each
// scope no two bindings of one key can act at once: the
// Inbox's own card keys stand down while the focus is inside a card, whose own keys act on it.
for (const width of ["the reading column", "a row's own card"] as const) {
  test(`with ${width}, no two bindings of a key act at once, from the row or inside the card`, async () => {
    const rows = [
      inboxIssue("ask-a", "CORE-1", "Which approach?", {
        options: [{ label: "Ship" }, { label: "Hold" }],
      }),
    ];
    const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
    const getAsk = mockAskReads(rows);
    const getIssue = mockIssueReads();
    const { cardScope, narrow, unmount } = inboxAt(width);
    try {
      const card = await screen.findByTestId("ask-ask-a");
      const option = await within(card).findByRole("radio", { name: "Ship" });
      act(() => shortRow("ask-a").focus());
      expect(appKeymap.conflicts()).toEqual([]);
      expect(bindingApplies(cardScope, "rewrite")).toBe(true);
      expect(bindingApplies(cardScope, "option")).toBe(true);

      act(() => option.focus());
      expect(appKeymap.conflicts()).toEqual([]);
      expect(bindingApplies(cardScope, "rewrite")).toBe(true);
      expect(bindingApplies(cardScope, "option")).toBe(true);
    } finally {
      unmount();
      narrow();
      getAsk.mockRestore();
      getInbox.mockRestore();
      getIssue.mockRestore();
    }
  });
}

// Escape is one level out, and the selection is the outermost thing a row press made: with rows
// marked for bulk snooze and the focus inside a card, Escape first takes the reader back to the
// row, then off it, and only then clears what they marked - one binding at each step.
for (const width of ["the reading column", "a row's own card"] as const) {
  test(`with ${width} and rows marked, Escape from inside a card goes back to the row before it clears the selection`, async () => {
    const user = userEvent.setup();
    const rows = [
      inboxIssue("ask-a", "CORE-1", "Which approach?", {
        options: [{ label: "Ship" }, { label: "Hold" }],
      }),
    ];
    const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
    const getAsk = mockAskReads(rows);
    const getIssue = mockIssueReads();
    const { listScope, narrow, unmount } = inboxAt(width);
    try {
      const card = await screen.findByTestId("ask-ask-a");
      const option = await within(card).findByRole("radio", { name: "Ship" });
      act(() => shortRow("ask-a").focus());
      await user.keyboard("x");
      await screen.findByText("1 selected");

      act(() => option.focus());
      expect(appKeymap.conflicts()).toEqual([]);
      expect(bindingApplies(listScope, "back")).toBe(true);
      expect(bindingApplies(listScope, "clear-selection")).toBe(false);

      await user.keyboard("{Escape}");
      expect(shortRow("ask-a")).toHaveFocus();
      expect(screen.getByText("1 selected")).toBeTruthy();
      expect(appKeymap.conflicts()).toEqual([]);

      await user.keyboard("{Escape}");
      expect(document.body).toHaveFocus();
      expect(screen.getByText("1 selected")).toBeTruthy();
      expect(appKeymap.conflicts()).toEqual([]);
      expect(bindingApplies(listScope, "clear-selection")).toBe(true);

      await user.keyboard("{Escape}");
      await waitFor(() => expect(screen.queryByText("1 selected")).not.toBeInTheDocument());
    } finally {
      unmount();
      narrow();
      getAsk.mockRestore();
      getInbox.mockRestore();
      getIssue.mockRestore();
    }
  });
}

test("a short row names its kind: a decision block, an approval request, and any other question", async () => {
  const narrow = widenToReadingPane();
  const question = inboxIssue("ask-question", "CORE-1", "Which approach?");
  const decision = inboxIssue("ask-decision", "CORE-2", "Ship behind a flag?", {
    block_artifact: { id: "artifact-1", primary: true, slug: "spec" },
    block_id: "ship_it",
  });
  const approval = inboxIssue("ask-approval", "CORE-3", "Approve spec.md (version 4)?", {
    approval: {
      artifact_id: "artifact-1",
      documents: null,
      name: "spec.md",
      requested_version: 4,
      version: 4,
    },
    approval_artifact: { name: "spec.md", primary: true, project: "CORE", slug: "spec" },
    kind: "approval",
  });
  const rows = [question, decision, approval];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    expect(within(shortRow("ask-question")).getByRole("img", { name: "Question" })).toBeTruthy();
    expect(within(shortRow("ask-decision")).getByRole("img", { name: "Decision" })).toBeTruthy();
    expect(within(shortRow("ask-approval")).getByRole("img", { name: "Approval" })).toBeTruthy();
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("?item= selects the row it names, and one the list does not hold falls back to the first", async () => {
  const narrow = widenToReadingPane();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?");
  const second = inboxIssue("ask-b", "CORE-2", "Which format?");
  const rows = [first, second];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const named = renderInbox("/?item=ask-b");

  try {
    await screen.findByTestId("inbox-pane");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(address()).toBe("/?item=ask-b");
    expect(within(screen.getByTestId("inbox-pane")).getByTestId("ask-ask-b")).toBeTruthy();
  } finally {
    named.unmount();
  }

  const gone = renderInbox("/?item=ask-answered-elsewhere");
  try {
    await screen.findByTestId("inbox-pane");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));
    // The address is rewritten to what the Inbox actually shows, so a reload lands there.
    expect(address()).toBe("/?item=ask-a");
  } finally {
    gone.unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("?item= naming a thread row whose read lands after the asks' selects that row, not the first", async () => {
  const narrow = widenToReadingPane();
  const rows = [inboxIssue("ask-a", "CORE-1", "Which approach?")];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const listComments = spyOn(api, "listComments").mockResolvedValue([]);
  const threads = holdThreadsRead();
  const { unmount } = renderInbox("/?item=reply:c1");

  try {
    // The asks' read has landed; the threads' read, where the named row is, is still out, so
    // the column takes no row of its own and the address keeps the reader's.
    await waitFor(() => expect(rowIds()).toEqual(["ask-a"]));
    expect(selectedIds()).toEqual([]);
    expect(address()).toBe("/?item=reply:c1");

    await threads.land([replyRow("c1")]);
    await waitFor(() => expect(selectedIds()).toEqual(["reply:c1"]));
    expect(address()).toBe("/?item=reply:c1");
  } finally {
    unmount();
    narrow();
    threads.restore();
    listComments.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("?item= naming a thread row whose read lands while a pointer moves over the list keeps that row until the pointer settles, and then selects it", async () => {
  const narrow = widenToReadingPane();
  const rows = [inboxIssue("ask-a", "CORE-1", "Which approach?")];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const listComments = spyOn(api, "listComments").mockResolvedValue([]);
  const threads = holdThreadsRead();
  const { unmount } = renderInbox("/?item=reply:c1");

  try {
    await waitFor(() => expect(rowIds()).toEqual(["ask-a"]));
    // A pointer travels over the list as the threads' read lands: the list keeps its rows as they
    // are until the pointer settles (`useMotionHold`), so the named row is not drawn yet, and the
    // column does not take the first row in its place.
    // user-event has no bare pointermove: hover sends a fixed mouse sequence, not the one move
    // this hold arms on.
    fireEvent.pointerMove(shortRow("ask-a"));
    await threads.land([replyRow("c1")]);
    expect(rowIds()).toEqual(["ask-a"]);
    expect(selectedIds()).toEqual([]);
    expect(address()).toBe("/?item=reply:c1");

    // Settled, the list draws the thread row, and the address the reader opened selects it.
    await waitFor(() => expect(selectedIds()).toEqual(["reply:c1"]));
    expect(address()).toBe("/?item=reply:c1");
  } finally {
    unmount();
    narrow();
    threads.restore();
    listComments.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("a thread read held during a row press cannot open the default pane before that row's click", async () => {
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const threads = holdThreadsRead();
  const { unmount } = renderInbox("/?assignee=everyone");

  try {
    await waitFor(() => expect(rowIds()).toEqual(["ask-a", "ask-b"]));
    const age = shortRow("ask-b").querySelector("time");
    if (age === null) throw new Error("ask-b has no age to press");
    // Send only the native stages of this press so the thread read lands after the move,
    // before the down. A complete user-event click cannot insert the read at that boundary.
    fireEvent.pointerMove(age);
    await threads.land([]);
    expect(selectedIds()).toEqual([]);
    fireEvent.pointerDown(age);
    expect(selectedIds()).toEqual([]);
    expect(screen.queryByTestId("inbox-pane")).not.toBeInTheDocument();
    // Release the raw press that let the read land between its stages; user-event would add another press.
    fireEvent.pointerUp(age);
    // Send only this press's click in the release's task, before the hold's release timer can run.
    fireEvent.click(age);
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(address()).toBe("/?item=ask-b&assignee=everyone");
    expect(within(screen.getByTestId("inbox-pane")).getByTestId("ask-ask-b")).toBeTruthy();
  } finally {
    unmount();
    narrow();
    threads.restore();
    getIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("a thread read that answers no rows at all (`rows: null`) still lets the column take its first row", async () => {
  const narrow = widenToReadingPane();
  const rows = [inboxIssue("ask-a", "CORE-1", "Which approach?")];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  // The server answers an Inbox with no thread in it with `rows: null` (the schema allows it):
  // the read has landed, and there is nothing for the pointer hold to hand on.
  const listMyReplies = spyOn(api, "listMyReplies").mockResolvedValue({
    as_of: "2026-10-12T02:00:00Z",
    limit: 0,
    offset: 0,
    rows: null,
    total: 0,
  });
  const { unmount } = renderInbox("/");

  try {
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));
    expect(address()).toBe("/?item=ask-a");
  } finally {
    unmount();
    narrow();
    listMyReplies.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

// The thread read starts only once the sign-in read has answered, so it can land after the asks
// read. A view whose rows are threads cannot say nothing needs the reader until it has: the next
// commit would take that back. Here the asks read lands last, once the thread read is out and the
// credential read has answered, so the first list the view draws over it is one that could say
// so; in each row below but the column's, the view's filters drop its one ask, so the view lists
// none of it.
async function landAsksWhileThreadsAreOut(
  asks: ReturnType<typeof Promise.withResolvers<InboxRow[]>>,
  rows: InboxRow[],
  queryClient: QueryClient
): Promise<void> {
  await waitFor(() => {
    expect(api.listMyReplies).toHaveBeenCalledWith(expect.objectContaining({ state: "inbox" }));
    expect(queryClient.getQueryState(credentialPendingQuery().queryKey)?.status).toBe("success");
  });
  await act(async () => {
    asks.resolve(rows);
    await asks.promise;
  });
  await screen.findByRole("region", { name: "Inbox list" });
}

test("a view of thread rows says nothing needs the reader only once its thread read has answered", async () => {
  const rows = [inboxIssue("ask-a", "CORE-1", "Which approach?")];
  const asks = Promise.withResolvers<InboxRow[]>();
  const getInbox = spyOn(api, "getInbox").mockReturnValue(asks.promise);
  const getAsk = mockAskReads(rows);
  const threads = holdThreadsRead();
  const { queryClient, unmount } = renderInbox("/?type=reply");

  try {
    await landAsksWhileThreadsAreOut(asks, rows, queryClient);
    expect(screen.queryByRole("region", { name: "Inbox empty state" })).not.toBeInTheDocument();
    expect(screen.queryByText("Nothing needs you")).not.toBeInTheDocument();
    expect(screen.getByRole("status", { name: "Loading your inbox" })).toBeTruthy();

    await threads.land([replyRow("c1")]);
    await waitFor(() => expect(rowIds()).toEqual(["reply:c1"]));
    expect(screen.queryByRole("region", { name: "Inbox empty state" })).not.toBeInTheDocument();
    expect(screen.queryByText("Nothing needs you")).not.toBeInTheDocument();
  } finally {
    unmount();
    threads.restore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("a view of thread rows whose thread read answers none says nothing needs the reader", async () => {
  const rows = [inboxIssue("ask-a", "CORE-1", "Which approach?")];
  const asks = Promise.withResolvers<InboxRow[]>();
  const getInbox = spyOn(api, "getInbox").mockReturnValue(asks.promise);
  const getAsk = mockAskReads(rows);
  const threads = holdThreadsRead();
  const { queryClient, unmount } = renderInbox("/?type=reply");

  try {
    await landAsksWhileThreadsAreOut(asks, rows, queryClient);
    expect(screen.queryByText("Nothing needs you")).not.toBeInTheDocument();

    await threads.land([]);
    const emptyState = await screen.findByRole("region", { name: "Inbox empty state" });
    expect(within(emptyState).getByText("Nothing needs you")).toBeTruthy();
    expect(screen.queryByRole("status", { name: "Loading your inbox" })).not.toBeInTheDocument();
    expect(rowIds()).toEqual([]);
  } finally {
    unmount();
    threads.restore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("a view whose Type filter names only ask types says nothing needs the reader without waiting for the thread read", async () => {
  // An approval request, which a view of questions does not list.
  const rows = [approvalRow("ask-a", "CORE-1")];
  const asks = Promise.withResolvers<InboxRow[]>();
  const getInbox = spyOn(api, "getInbox").mockReturnValue(asks.promise);
  const getAsk = mockAskReads(rows);
  const threads = holdThreadsRead();
  const { queryClient, unmount } = renderInbox("/?type=question");

  try {
    // The thread read is out, and stays out to the end of the row.
    await landAsksWhileThreadsAreOut(asks, rows, queryClient);
    const emptyState = await screen.findByRole("region", { name: "Inbox empty state" });
    expect(within(emptyState).getByText("Nothing needs you")).toBeTruthy();
    expect(screen.queryByRole("status", { name: "Loading your inbox" })).not.toBeInTheDocument();
    expect(rowIds()).toEqual([]);
  } finally {
    unmount();
    threads.restore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("a view whose assignee filter names somebody else says nothing matches it without waiting for the thread read", async () => {
  // The reader's own question, which a view of bob's rows does not list; a thread row is the
  // reader's alone, so that view lists none whatever the thread read answers.
  const rows = [inboxIssue("ask-a", "CORE-1", "Which approach?")];
  const asks = Promise.withResolvers<InboxRow[]>();
  const getInbox = spyOn(api, "getInbox").mockReturnValue(asks.promise);
  const getAsk = mockAskReads(rows);
  const threads = holdThreadsRead();
  const { queryClient, unmount } = renderInbox("/?assignee=bob");

  try {
    // The thread read is out, and stays out to the end of the row.
    await landAsksWhileThreadsAreOut(asks, rows, queryClient);
    const emptyState = await screen.findByRole("region", { name: "Inbox empty state" });
    expect(within(emptyState).getByText("Nothing matches this filter")).toBeTruthy();
    expect(screen.queryByRole("status", { name: "Loading your inbox" })).not.toBeInTheDocument();
    expect(rowIds()).toEqual([]);
  } finally {
    unmount();
    threads.restore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("a view whose Urgency filter leaves out none says nothing needs the reader without waiting for the thread read", async () => {
  // A question of medium urgency, which a view of high-urgency rows does not list; a thread row
  // has no urgency, so that view lists none whatever the thread read answers.
  const rows = [inboxIssue("ask-a", "CORE-1", "Which approach?", { urgency: "med" })];
  const asks = Promise.withResolvers<InboxRow[]>();
  const getInbox = spyOn(api, "getInbox").mockReturnValue(asks.promise);
  const getAsk = mockAskReads(rows);
  const threads = holdThreadsRead();
  const { queryClient, unmount } = renderInbox("/?urgency=high");

  try {
    // The thread read is out, and stays out to the end of the row.
    await landAsksWhileThreadsAreOut(asks, rows, queryClient);
    const emptyState = await screen.findByRole("region", { name: "Inbox empty state" });
    expect(within(emptyState).getByText("Nothing needs you")).toBeTruthy();
    expect(screen.queryByRole("status", { name: "Loading your inbox" })).not.toBeInTheDocument();
    expect(rowIds()).toEqual([]);
  } finally {
    unmount();
    threads.restore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test.each([
  ["Priority", "/?type=agent&priority=P0"],
  ["Project", "/?type=agent&project=CORE"],
] as const)(
  "a view whose %s filter leaves out none over Agent rows says nothing needs the reader without waiting for the thread read",
  async (_field, path) => {
    // A question, which a view of Agent rows does not list; an Agent row carries no priority and
    // no project, so that view lists none whatever the thread read answers.
    const rows = [inboxIssue("ask-a", "CORE-1", "Which approach?", { priority: 0 })];
    const asks = Promise.withResolvers<InboxRow[]>();
    const getInbox = spyOn(api, "getInbox").mockReturnValue(asks.promise);
    const getAsk = mockAskReads(rows);
    const threads = holdThreadsRead();
    const { queryClient, unmount } = renderInbox(path);

    try {
      // The thread read is out, and stays out to the end of the row.
      await landAsksWhileThreadsAreOut(asks, rows, queryClient);
      const emptyState = await screen.findByRole("region", { name: "Inbox empty state" });
      expect(within(emptyState).getByText("Nothing needs you")).toBeTruthy();
      expect(screen.queryByRole("status", { name: "Loading your inbox" })).not.toBeInTheDocument();
      expect(rowIds()).toEqual([]);
    } finally {
      unmount();
      threads.restore();
      getAsk.mockRestore();
      getInbox.mockRestore();
    }
  }
);

test("a view whose Priority filter admits none over Agent rows says nothing needs the reader only once its thread read has answered", async () => {
  // A question, which a view of Agent rows does not list; an Agent row carries no priority, which
  // the filter reads as none, so that view can list one, and only the thread read says whether it
  // does.
  const rows = [inboxIssue("ask-a", "CORE-1", "Which approach?")];
  const asks = Promise.withResolvers<InboxRow[]>();
  const getInbox = spyOn(api, "getInbox").mockReturnValue(asks.promise);
  const getAsk = mockAskReads(rows);
  const threads = holdThreadsRead();
  const { queryClient, unmount } = renderInbox("/?type=agent&priority=none");

  try {
    await landAsksWhileThreadsAreOut(asks, rows, queryClient);
    expect(screen.queryByRole("region", { name: "Inbox empty state" })).not.toBeInTheDocument();
    expect(screen.queryByText("Nothing needs you")).not.toBeInTheDocument();
    expect(screen.getByRole("status", { name: "Loading your inbox" })).toBeTruthy();

    await threads.land([]);
    const emptyState = await screen.findByRole("region", { name: "Inbox empty state" });
    expect(within(emptyState).getByText("Nothing needs you")).toBeTruthy();
    expect(screen.queryByRole("status", { name: "Loading your inbox" })).not.toBeInTheDocument();
  } finally {
    unmount();
    threads.restore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("a view whose Type filter names only ask types selects its first row beside the list without waiting for the thread read", async () => {
  const narrow = widenToReadingPane();
  // A question, which a view of questions lists; it lists no thread row whatever the thread read
  // answers, so the column has every row it will once the asks read has landed.
  const rows = [inboxIssue("ask-a", "CORE-1", "Which approach?")];
  const asks = Promise.withResolvers<InboxRow[]>();
  const getInbox = spyOn(api, "getInbox").mockReturnValue(asks.promise);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const threads = holdThreadsRead();
  const { queryClient, unmount } = renderInbox("/?type=question");

  try {
    // The thread read is out, and stays out to the end of the row.
    await landAsksWhileThreadsAreOut(asks, rows, queryClient);
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));
    expect(within(screen.getByTestId("inbox-pane")).getByTestId("ask-ask-a")).toBeTruthy();
  } finally {
    unmount();
    narrow();
    threads.restore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("a view whose Priority filter leaves out none over Agent rows and questions selects the row its address names without waiting for the thread read", async () => {
  const narrow = widenToReadingPane();
  // Two P0 questions, which a view of P0 questions and Agent rows lists; an Agent row carries no
  // priority, so that view lists no thread row whatever the thread read answers, and the column
  // has every row it will once the asks read has landed.
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?", { priority: 0 }),
    inboxIssue("ask-b", "CORE-2", "Which rollout?", { priority: 0 }),
  ];
  const asks = Promise.withResolvers<InboxRow[]>();
  const getInbox = spyOn(api, "getInbox").mockReturnValue(asks.promise);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const threads = holdThreadsRead();
  const { queryClient, unmount } = renderInbox("/?type=agent,question&priority=P0&item=ask-b");

  try {
    // The thread read is out, and stays out to the end of the row.
    await landAsksWhileThreadsAreOut(asks, rows, queryClient);
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(within(screen.getByTestId("inbox-pane")).getByTestId("ask-ask-b")).toBeTruthy();
  } finally {
    unmount();
    narrow();
    threads.restore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

// A dismiss takes its row off the list at once, so the row the column showed goes at the next
// commit. Where it was the last row, the list then holds no row, and the address must not keep
// the dismissed row's name: a reload or a link reads it.
test("a dismiss of the last row beside the column leaves the address naming no row", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([]);
  let threads = [replyRow("thread-1")];
  const listMyReplies = spyOn(api, "listMyReplies").mockImplementation(async () => ({
    as_of: "2026-10-12T00:00:00Z",
    limit: 200,
    offset: 0,
    rows: threads,
    total: threads.length,
  }));
  const listComments = spyOn(api, "listComments").mockResolvedValue([]);
  const getIssue = mockIssueReads();
  const dismissed = answerInboxDismisses().mockImplementation(async () => {
    threads = [];
    return { dismissed: 1 };
  });
  const { unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    await waitFor(() => expect(selectedIds()).toEqual(["reply:thread-1"]));
    expect(address()).toBe("/?item=reply%3Athread-1");

    await user.keyboard("e");

    await screen.findByRole("region", { name: "Inbox empty state" });
    expect(dismissed).toHaveBeenCalledTimes(1);
    expect(screen.queryByTestId("inbox-pane")).not.toBeInTheDocument();
    await waitFor(() => expect(address()).toBe("/"));
  } finally {
    unmount();
    narrow();
    dismissed.mockRestore();
    listComments.mockRestore();
    listMyReplies.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

// A search that leaves no row hides the item being read; it does not take it away. The selection
// and the address keep it while nothing is listed, so the reader who clears the text is back on
// that item rather than on the first row.
test("a search that leaves no row keeps the selection and ?item=, so clearing it is back on the item being read", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox("/?item=ask-b");

  try {
    await screen.findByTestId("inbox-pane");
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(selectedIds()).toEqual(["ask-b"]);

    // No row holds a "z", so the first letter already leaves the list empty.
    await user.keyboard("f");
    const box = screen.getByRole("searchbox", { name: "Search asks" });
    expect(box).toHaveFocus();
    await user.keyboard("zephyr");
    const empty = await screen.findByRole("region", { name: "Inbox empty state" });
    expect(empty).toHaveTextContent("Nothing matches this text");
    expect(screen.queryByTestId("inbox-pane")).not.toBeInTheDocument();
    expect(address()).toBe("/?item=ask-b&q=zephyr");

    await user.clear(box);
    await waitFor(() => expect(rowIds()).toEqual(["ask-a", "ask-b"]));
    expect(selectedIds()).toEqual(["ask-b"]);
    expect(address()).toBe("/?item=ask-b");
    expect(within(await screen.findByTestId("inbox-pane")).getByTestId("ask-ask-b")).toBeTruthy();
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("?item= naming a row in the folded Later band opens the band and selects it", async () => {
  const narrow = widenToReadingPane();
  const open = inboxIssue("ask-a", "CORE-1", "Which approach?");
  const later = inboxIssue("ask-later", "CORE-2", "Which format?", { snoozed_until: soon() });
  const rows = [open, later];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox("/?item=ask-later");

  try {
    await screen.findByTestId("inbox-pane");
    // A folded band renders no rows at all, so the row being there is the band being open.
    await waitFor(() => expect(rowIds()).toEqual(["ask-a", "ask-later"]));
    expect(selectedIds()).toEqual(["ask-later"]);
    expect(screen.getByRole("button", { name: /^Later \(1\)/ })).toHaveAttribute(
      "aria-expanded",
      "true"
    );
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

// A link is no press of the reader's: the band an address opens for the row it names is opened
// for this view alone, and the folds the reader keeps in their browser stay as they left them.
// Their own press on the band's toggle acts on the band as it is drawn, and writes what it leaves.
test("?item= naming a row in a band the reader folded opens the band for this view and leaves their stored folds alone, and their own fold press writes them", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const stored = userPreferenceStorageKey("alice", "inbox.folded-groups");
  const kept = JSON.stringify({ priority: ["later"] });
  window.localStorage.setItem(stored, kept);
  const open = inboxIssue("ask-a", "CORE-1", "Which approach?");
  const later = inboxIssue("ask-later", "CORE-2", "Which format?", { snoozed_until: soon() });
  const rows = [open, later];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox("/?item=ask-later");
  const toggle = () => screen.getByRole("button", { name: /^Later \(1\)/ });

  try {
    await screen.findByTestId("inbox-pane");
    // A folded band renders no rows at all, so the row being there is the band being open.
    await waitFor(() => expect(rowIds()).toEqual(["ask-a", "ask-later"]));
    expect(selectedIds()).toEqual(["ask-later"]);
    expect(toggle()).toHaveAttribute("aria-expanded", "true");
    expect(window.localStorage.getItem(stored)).toBe(kept);

    // The reader's press folds the band they see open, and the folds they keep say so.
    await user.click(toggle());
    await waitFor(() => expect(toggle()).toHaveAttribute("aria-expanded", "false"));
    expect(rowIds()).toEqual(["ask-a"]);
    expect(window.localStorage.getItem(stored)).toBe(kept);
    // And the next opens it, which they keep too.
    await user.click(toggle());
    await waitFor(() => expect(toggle()).toHaveAttribute("aria-expanded", "true"));
    expect(rowIds()).toEqual(["ask-a", "ask-later"]);
    expect(window.localStorage.getItem(stored)).toBe(JSON.stringify({ priority: [] }));
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    window.localStorage.removeItem(stored);
  }
});

// Beside the reading column the list keeps the selected row in the reader's sight as `j` walks it
// (`pane-selection.ts`), at its nearest edge by the least scroll, against the window's and each
// box's visible edges (`scrollToNearest`), the rule the selection bar lands by. Here the eighth
// row stands 700 to 800 px down a 768 px window, so `j` onto it from the seventh scrolls the
// window by the 32 px the window's bottom edge cuts it by, and the focus stays where the reader
// had it.
test("j onto a row the window's bottom edge cuts, beside the reading column, shows that row whole by the cut alone", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = Array.from({ length: 12 }, (_, index) =>
    inboxIssue(`ask-${index + 1}`, `CORE-${index + 1}`, `Question ${index + 1}?`)
  );
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const laidOut = layRowsDown(0);
  const { unmount } = renderInbox("/?group=none");
  try {
    await screen.findByTestId("inbox-pane");
    const order = rowIds();
    const [seventh, eighth] = order.slice(6, 8) as [string, string];
    const cut = shortRow(eighth).getBoundingClientRect().bottom - window.innerHeight;
    expect(cut).toBeGreaterThan(0);
    await user.click(shortRow(seventh));
    await waitFor(() => expect(selectedIds()).toEqual([seventh]));
    expect(window.scrollY).toBe(0);
    const focused = document.activeElement;

    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual([eighth]));
    await afterFrameAndTasks();
    expect(window.scrollY).toBe(cut);
    expect(shortRow(eighth).getBoundingClientRect().bottom).toBe(window.innerHeight);
    expect(document.activeElement).toBe(focused);
  } finally {
    unmount();
    laidOut();
    narrow();
    getIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("j and k move the selection down and up the list, the address following each step", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(address()).toBe("/?item=ask-b");
    expect(within(screen.getByTestId("inbox-pane")).getByTestId("ask-ask-b")).toBeTruthy();
    // The selection is state, not focus: nothing in the list took the keyboard.
    expect(document.body).toHaveFocus();

    await user.keyboard("k");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));
    expect(address()).toBe("/?item=ask-a");
    // The last row has nothing below it, and the first nothing above it.
    await user.keyboard("k");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("a click on a row selects it", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    await user.click(shortRow("ask-b"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(address()).toBe("/?item=ask-b");
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

/** The Inbox on a route of its own, as the app mounts it (`app.tsx`): a link out of the list
 *  unmounts it, so the address a followed link leaves behind is the link's. */
function renderRoutedInbox() {
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  const view = render(
    <MemoryRouter initialEntries={["/"]}>
      <QueryClientProvider client={queryClient}>
        <KeymapProvider>
          <RouteProbe />
          <Routes>
            <Route element={<Inbox />} path="/" />
            <Route element={<p>The ask in its issue</p>} path="/issues/:key/asks/:id" />
          </Routes>
        </KeymapProvider>
      </QueryClientProvider>
    </MemoryRouter>
  );
  return { unmount: view.unmount };
}

test("a click on a short row's owner link opens the ask inside its issue, and the row leaves that address alone", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderRoutedInbox();

  try {
    await screen.findByTestId("inbox-pane");
    // The question's own words are the row's: clicking them selects it, so the link followed
    // below is on a row the column is not already showing.
    await user.click(within(shortRow("ask-b")).getByText("Which format?"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(address()).toBe("/?item=ask-b");

    // The owner link opens the ask inside its issue, and the row holding it does not replace
    // that address with the Inbox's own.
    const owner = within(shortRow("ask-a")).getByRole("link", { name: /CORE-1/ });
    expect(owner).toHaveAttribute("href", "/issues/CORE-1/asks/ask-a");
    await user.click(owner);
    expect(address()).toBe("/issues/CORE-1/asks/ask-a");
    expect(screen.queryByTestId("inbox-list")).not.toBeInTheDocument();
    expect(screen.getByText("The ask in its issue")).toBeTruthy();
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("a short row's checkbox marks the row without selecting it or writing the address", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));

    await user.click(within(shortRow("ask-b")).getByRole("checkbox"));
    await screen.findByText("1 selected");
    expect((within(shortRow("ask-b")).getByRole("checkbox") as HTMLInputElement).checked).toBe(
      true
    );
    // The mark is the checkbox's whole doing: the column is still on the row it was showing.
    expect(selectedIds()).toEqual(["ask-a"]);
    expect(address()).toBe("/?item=ask-a");
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("the reader's own answer takes its row off the list and selects the next one", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?", {
    options: [{ label: "Ship" }, { label: "Hold" }],
  });
  const second = inboxIssue("ask-b", "CORE-2", "Which format?");
  let served = [first, second];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads([first, second]);
  const getIssue = mockIssueReads();
  const answerAsk = spyOn(api, "answerAsk").mockImplementation(async () => {
    served = [second];
    return {
      ...first,
      answer: { at: "2026-09-11T03:00:00Z", selected: ["Ship"], text: "", user: "alice" },
      state: "answered",
    };
  });
  const { unmount } = renderInbox();

  try {
    const pane = await screen.findByTestId("inbox-pane");
    // "Ship" is a Markdown label (`MarkdownBody`), unnamed until the lazy Markdown engine loads.
    await user.click(await within(pane).findByRole("radio", { name: "Ship" }));
    await user.click(within(pane).getByRole("button", { name: "Answer" }));

    await waitFor(() => expect(rowIds()).toEqual(["ask-b"]));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(address()).toBe("/?item=ask-b");
    expect(within(screen.getByTestId("inbox-pane")).getByTestId("ask-ask-b")).toBeTruthy();
    expect(answerAsk).toHaveBeenCalledTimes(1);
  } finally {
    unmount();
    narrow();
    answerAsk.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

// The reader picks an option and presses Answer, and nothing of theirs is typed into the box:
// the draft that would otherwise keep the question in the column is empty, so this reads the
// hold the answer itself takes. The list keeps the row where the reader saw it while the answer
// is out, so the column keeps the card, which shows the refusal. Its row leaves only when the
// read after a successful answer comes back.
test("an answer the server refuses keeps its question in the column, and a retry that lands moves on", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?", {
    options: [{ label: "Ship" }, { label: "Hold" }],
  });
  const second = inboxIssue("ask-b", "CORE-2", "Which format?");
  let served = [first, second];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads([first, second]);
  const getIssue = mockIssueReads();
  const refusal = Promise.withResolvers<never>();
  const answerAsk = spyOn(api, "answerAsk").mockImplementation(() => refusal.promise);
  const { unmount } = renderInbox();

  try {
    const pane = await screen.findByTestId("inbox-pane");
    // "Ship" is a Markdown label (`MarkdownBody`), unnamed until the lazy Markdown engine loads.
    await user.click(await within(pane).findByRole("radio", { name: "Ship" }));
    await user.click(within(pane).getByRole("button", { name: "Answer" }));

    // While the answer is out, the list keeps the row where the reader saw it, and the column
    // keeps the question, the selection on it.
    await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(1));
    await within(pane).findByText("Answering…");
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(address()).toBe("/?item=ask-a");
    expect(within(screen.getByTestId("inbox-pane")).getByTestId("ask-ask-a")).toBeTruthy();
    expect(within(screen.getByTestId("inbox-pane")).getByText("Answering…")).toBeTruthy();

    await act(async () => {
      refusal.reject(
        new ApiError(400, {
          code: "ASK_REVISION_REQUIRED",
          error: "expected_edited_at is required",
        })
      );
      await Promise.resolve();
    });

    // The reason and Retry are in the card that wrote; the row and selection are still there.
    const refused = await waitFor(() =>
      within(screen.getByTestId("inbox-pane")).getByRole("alert")
    );
    expect(refused).toHaveTextContent("Could not save your answer.");
    await waitFor(() => expect(rowIds()).toEqual(["ask-a", "ask-b"]));
    expect(selectedIds()).toEqual(["ask-a"]);
    expect(address()).toBe("/?item=ask-a");

    // The server records the same answer on the card's own Retry: that is when the row leaves
    // and the next visible row in list order is selected.
    answerAsk.mockImplementation(async () => {
      served = [second];
      return {
        ...first,
        answer: { at: "2026-09-11T03:00:00Z", selected: ["Ship"], text: "", user: "alice" },
        state: "answered",
      };
    });
    await user.click(
      within(screen.getByTestId("inbox-pane")).getByRole("button", { name: "Retry" })
    );

    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(rowIds()).toEqual(["ask-b"]);
    expect(address()).toBe("/?item=ask-b");
    expect(within(screen.getByTestId("inbox-pane")).getByTestId("ask-ask-b")).toBeTruthy();
    expect(answerAsk).toHaveBeenCalledTimes(2);
  } finally {
    unmount();
    narrow();
    answerAsk.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("a selected row the server drops leaves the list at once and the next row is selected", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?");
  const second = inboxIssue("ask-b", "CORE-2", "Which format?");
  const third = inboxIssue("ask-c", "CORE-3", "Which order?");
  let served = [first, second, third];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads(served);
  const getIssue = mockIssueReads();
  const { queryClient, unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    // The middle row, so the next row in list order and the first row are not the same answer.
    await user.keyboard("j");
    expect(selectedIds()).toEqual(["ask-b"]);

    // Someone else answers the selected question while the reader is reading it. They have
    // typed nothing into it, so nothing holds it: a withdrawn question with a live answer form
    // invites an answer the server refuses.
    served = [first, third];
    await act(async () => {
      await queryClient.refetchQueries({ queryKey: ["inbox"] });
    });
    expect(rowIds()).toEqual(["ask-a", "ask-c"]);

    // The selection goes where that row was heading - the next row the reader can see, not the
    // first one - the address follows it, and the column shows that row's question.
    expect(selectedIds()).toEqual(["ask-c"]);
    expect(address()).toBe("/?item=ask-c");
    const pane = screen.getByTestId("inbox-pane");
    expect(within(pane).getByTestId("ask-ask-c")).toBeTruthy();
    expect(within(pane).queryByTestId("ask-ask-b")).not.toBeInTheDocument();

    // An empty list shows no row at all, and no column beside it. The address is left as it
    // was: a list holding nothing answers no `?item=`, since it cannot tell a list that is
    // empty from one still loading or failed.
    served = [];
    await act(async () => {
      await queryClient.refetchQueries({ queryKey: ["inbox"] });
    });
    await waitFor(() => expect(rowIds()).toEqual([]));
    expect(selectedIds()).toEqual([]);
    expect(screen.queryByTestId("inbox-pane")).not.toBeInTheDocument();
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

/** The ask's thread read once an agent has retracted it: what the card draws its closed state
 *  from, whatever the Inbox list still says. */
function retracted(row: InboxRow): AskRead {
  return {
    answers: [],
    ask: {
      ...row,
      resolution: {
        actor: { id: "session-1", kind: "session" },
        at: "2026-09-11T03:00:00Z",
        kind: "retracted",
        reason: "A newer question supersedes this one.",
      },
      state: "resolved",
    },
    claimant: null,
    edits: [],
    followers: [],
    replies: [],
    route: null,
    route_status: null,
    route_holder: null,
    route_status_reason: null,
  };
}

test("a question the reader was answering keeps its text in the column, closed, until they move", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?");
  const second = inboxIssue("ask-b", "CORE-2", "Which format?");
  const typed = "Only on a cold start, and only back to the last lease.";
  let served = [first, second];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads([first, second]);
  const getIssue = mockIssueReads();
  const { queryClient, unmount } = renderInbox();

  try {
    const pane = await screen.findByTestId("inbox-pane");
    const draft = within(pane).getByLabelText("Your answer");
    await user.clear(draft);
    await user.click(draft);
    await user.paste(typed);

    // The server withdraws the question the reader is answering: it leaves the list like any
    // other dropped row, and its own read says it is closed.
    served = [second];
    await act(async () => {
      queryClient.setQueryData<AskRead>(["ask-thread", "ask-a"], retracted(first));
      await queryClient.refetchQueries({ queryKey: ["inbox"] });
    });
    expect(rowIds()).toEqual(["ask-b"]);

    // The column keeps the question, shows its closed state in place of the answer form, and
    // keeps what the reader typed where they can read and copy it.
    const kept = within(screen.getByTestId("inbox-pane"));
    expect(kept.getByTestId("ask-resolution-badge").textContent).toBe("Retracted");
    expect(kept.queryByRole("button", { name: "Answer" })).not.toBeInTheDocument();
    expect(document.querySelector("[data-ask-answer]")).toBeNull();
    expect(kept.getByTestId("ask-unsent-answer")).toHaveTextContent(typed);

    // Until the reader selects another row, which shows that row's question and nothing of
    // this one.
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    const after = within(screen.getByTestId("inbox-pane"));
    expect(after.getByTestId("ask-ask-b")).toBeTruthy();
    expect(after.queryByTestId("ask-ask-a")).not.toBeInTheDocument();
    expect(after.queryByTestId("ask-unsent-answer")).not.toBeInTheDocument();

    // The same holds when the row that goes is the last one: an empty list shows no row, and
    // the column is still the reader's text and the question it belongs to.
    const lastTyped = "Two attempts, then the mirror takes over.";
    const lastDraft = after.getByLabelText("Your answer");
    await user.clear(lastDraft);
    await user.click(lastDraft);
    await user.paste(lastTyped);
    served = [];
    await act(async () => {
      queryClient.setQueryData<AskRead>(["ask-thread", "ask-b"], retracted(second));
      await queryClient.refetchQueries({ queryKey: ["inbox"] });
    });
    await waitFor(() => expect(rowIds()).toEqual([]));
    const last = within(screen.getByTestId("inbox-pane"));
    expect(last.getByTestId("ask-resolution-badge").textContent).toBe("Retracted");
    expect(last.getByTestId("ask-unsent-answer")).toHaveTextContent(lastTyped);
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

// The same withdrawal in the shell's main content, as the app shell draws it, and no press of the
// reader's live when it lands. Whoever caused the loss, the card hands the focus to its form's
// nearest focus stop, in the column the column's own focus stop, with no scroll, and the Inbox's
// `j` answers from there.
test("in the reading column, a question withdrawn under the reader's focus hands it to the column's focus stop, and j then selects the next row", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?");
  const second = inboxIssue("ask-b", "CORE-2", "Which format?");
  let served = [first, second];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads([first, second]);
  const getIssue = mockIssueReads();
  const scrolls: WatchedScroll[] = [];
  const stopWatching = watchScrolls((scroll) => scrolls.push(scroll));
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  const view = render(
    <MemoryRouter>
      <QueryClientProvider client={queryClient}>
        <KeymapProvider>
          <main>
            <Inbox />
          </main>
        </KeymapProvider>
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    const pane = await screen.findByTestId("inbox-pane");
    expect(selectedIds()).toEqual(["ask-a"]);
    const draft = within(pane).getByLabelText("Your answer");
    await user.clear(draft);
    await user.click(draft);
    await user.paste("Only on a cold start, and only back to the last lease.");
    await afterFrameAndTasks();
    expect(draft).toHaveFocus();
    // Read only the scrolls after the form has taken the focus.
    scrolls.length = 0;

    // The server withdraws the question the reader is answering: it leaves the list, its own
    // read says it is closed, and the card swaps to its record with the focus in its form.
    served = [second];
    await act(async () => {
      queryClient.setQueryData<AskRead>(["ask-thread", "ask-a"], retracted(first));
      await queryClient.refetchQueries({ queryKey: ["inbox"] });
    });
    expect(rowIds()).toEqual(["ask-b"]);
    const kept = within(screen.getByTestId("inbox-pane"));
    expect(kept.getByTestId("ask-resolution-badge").textContent).toBe("Retracted");
    expect(draft).not.toBeInTheDocument();
    await afterFrameAndTasks();

    expect(screen.getByTestId("inbox-pane-scroller")).toHaveFocus();
    expect(document.activeElement?.closest("[data-inbox-row]") ?? null).toBeNull();
    expect(scrolls).toEqual([]);

    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(within(screen.getByTestId("inbox-pane")).getByTestId("ask-ask-b")).toBeTruthy();
  } finally {
    view.unmount();
    narrow();
    stopWatching();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

// The same withdrawal in the other order the two reads can land in: the question's own read says
// it is closed first, and the reader's `j` comes before the Inbox's read that takes its row away.
// As when that read lands first, the row leaves the list once that read lands.
test("in the reading column, a j taken before the Inbox's read drops a withdrawn question leaves its row to go when that read lands", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?");
  const second = inboxIssue("ask-b", "CORE-2", "Which format?");
  let served = [first, second];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads([first, second]);
  const getIssue = mockIssueReads();
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  const view = render(
    <MemoryRouter>
      <QueryClientProvider client={queryClient}>
        <KeymapProvider>
          <main>
            <Inbox />
          </main>
        </KeymapProvider>
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    const pane = await screen.findByTestId("inbox-pane");
    expect(selectedIds()).toEqual(["ask-a"]);
    const draft = within(pane).getByLabelText("Your answer");
    await user.clear(draft);
    await user.click(draft);
    await user.paste("Only on a cold start, and only back to the last lease.");
    await afterFrameAndTasks();
    expect(draft).toHaveFocus();

    // The question's own read lands first: the card swaps to its closed state and hands the
    // focus to the column's stop, while the Inbox's read still lists the row.
    await act(async () => {
      queryClient.setQueryData<AskRead>(["ask-thread", "ask-a"], retracted(first));
    });
    const kept = within(screen.getByTestId("inbox-pane"));
    expect(kept.getByTestId("ask-resolution-badge").textContent).toBe("Retracted");
    await afterFrameAndTasks();
    expect(screen.getByTestId("inbox-pane-scroller")).toHaveFocus();
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);

    // The reader steps on before the Inbox's read has been asked again.
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(screen.getByTestId("inbox-pane-scroller")).toHaveFocus();
    expect(within(screen.getByTestId("inbox-pane")).getByTestId("ask-ask-b")).toBeTruthy();
    expect(document.activeElement?.closest("[data-inbox-row]") ?? null).toBeNull();

    // The Inbox's read without the row lands: the row goes.
    served = [second];
    await act(async () => {
      await queryClient.refetchQueries({ queryKey: ["inbox"] });
    });
    expect(rowIds()).toEqual(["ask-b"]);
    expect(selectedIds()).toEqual(["ask-b"]);
  } finally {
    view.unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

// A question the server takes off the list while the reader's focus is in its answer box, with
// nothing typed there, so the column keeps nothing of it, in the shell's main content, as the app
// shell draws it. The column goes in the commit that drops the row: React lets go of the column's
// wrapper first and then of the card's form, whose hand-off puts the focus on the column's stop as
// it goes (`AskCard`'s `handOffFocus`). The column drawn next for the next question takes the focus
// on its own stop, so it is not left on the page.
test("in the reading column, a question taken off the list under the focus in its answer box hands the focus to the next question's focus stop", async () => {
  const narrow = widenToReadingPane();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?");
  const second = inboxIssue("ask-b", "CORE-2", "Which format?");
  let served = [first, second];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads([first, second]);
  const getIssue = mockIssueReads();
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  const view = render(
    <MemoryRouter>
      <QueryClientProvider client={queryClient}>
        <KeymapProvider>
          <main>
            <Inbox />
          </main>
        </KeymapProvider>
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    const pane = await screen.findByTestId("inbox-pane");
    expect(selectedIds()).toEqual(["ask-a"]);
    const answer = within(pane).getByLabelText("Your answer");
    act(() => answer.focus());
    await afterFrameAndTasks();
    expect(answer).toHaveFocus();

    // A refetch the reader did not cause takes the question off the list.
    served = [second];
    await act(async () => {
      await queryClient.refetchQueries({ queryKey: ["inbox"] });
    });
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(rowIds()).toEqual(["ask-b"]);
    expect(answer).not.toBeInTheDocument();
    await afterFrameAndTasks();

    expect(within(screen.getByTestId("inbox-pane")).getByTestId("ask-ask-b")).toBeTruthy();
    expect(screen.getByRole("region", { name: "Question body" })).toHaveFocus();
  } finally {
    view.unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

// A control the column's own code takes away under the reader's focus, with no render of the
// Inbox's - a body component's own state - leaves the focus on the page and the Inbox's note of
// the column's focus on the control that went; a control the case puts in the column and takes
// away again stands for it. The reader's `j` from the page moves the selection, and the column
// drawn for the next question takes no focus: no loss of that key took it from the column.
test("in the reading column, j from the page after a control went from the column with no render of the Inbox's leaves the focus on the page", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  const view = render(
    <MemoryRouter>
      <QueryClientProvider client={queryClient}>
        <KeymapProvider>
          <main>
            <Inbox />
          </main>
        </KeymapProvider>
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    await screen.findByTestId("inbox-pane");
    expect(selectedIds()).toEqual(["ask-a"]);
    const control = document.createElement("button");
    control.type = "button";
    control.textContent = "Show more";
    screen.getByTestId("inbox-pane-scroller").append(control);
    act(() => control.focus());
    await afterFrameAndTasks();
    expect(control).toHaveFocus();
    control.remove();
    await afterFrameAndTasks();
    expect(document.activeElement).toBe(document.body);

    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(within(screen.getByTestId("inbox-pane")).getByTestId("ask-ask-b")).toBeTruthy();
    await afterFrameAndTasks();
    expect(document.activeElement).toBe(document.body);
  } finally {
    view.unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

// The reader's Snooze pick in the column's head, in the shell's main content, as the app shell
// draws it. The write lands, the deferred question leaves the list, and the column is drawn again
// for the next one, whose answer is a text box. The column's question went, so the Inbox hands the
// focus to the new column's own focus stop, with no scroll, and not to the next question's
// controls: its answer box there would take the reader's next `j` as text. From the stop `j` and
// `k` step the selection and Enter opens the selected question's answer box, as they do from the
// page.
test("a Snooze pick in the column's head hands the focus to the next question's focus stop, and j, k and Enter answer from there", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    served = served.map((row) => (row.id === id ? { ...row, snoozed_until: until } : row));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const scrolls: WatchedScroll[] = [];
  const stopWatching = watchScrolls((scroll) => scrolls.push(scroll));
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  const view = render(
    <MemoryRouter>
      <QueryClientProvider client={queryClient}>
        <KeymapProvider>
          <main>
            <Inbox />
          </main>
        </KeymapProvider>
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    const pane = await screen.findByTestId("inbox-pane");
    expect(selectedIds()).toEqual(["ask-a"]);
    const snooze = within(pane).getByLabelText("Snooze CORE-1: Which approach?");
    act(() => snooze.focus());
    await afterFrameAndTasks();

    await pickIn(user, () => snooze, "Tomorrow");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(snoozeAsk).toHaveBeenCalledTimes(1);
    expect(rowIds()).toEqual(["ask-b", "ask-c"]);
    expect(within(screen.getByTestId("inbox-pane")).getByLabelText("Your answer")).toBeTruthy();
    await afterFrameAndTasks();

    const scroller = () => screen.getByTestId("inbox-pane-scroller");
    expect(scroller()).toHaveFocus();
    expect(scrolls).toEqual([]);

    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-c"]));

    await user.keyboard("l");
    expect(scroller()).toHaveFocus();
    await user.keyboard("k");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));

    await user.keyboard("l");
    expect(scroller()).toHaveFocus();
    await user.keyboard("{Enter}");
    expect(within(screen.getByTestId("inbox-pane")).getByLabelText("Your answer")).toHaveFocus();
  } finally {
    view.unmount();
    narrow();
    stopWatching();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// From 1280 px up Enter answers from the column's own focus stop too, where main answers it only
// from the reading view's (the architect's ruling of 2026-11-29,
// dispatch://INFRA-3135/comment/afece171-f3cc-439a-8337-c54e7e064cd5). A Snooze in the column
// takes its question away, and the column's hand-off puts the focus on that stop, where main
// let it fall to the page, from which Enter opens the next shown question's answer box: so the
// key is the reader's still (R6). Enter here is the first key after the hand-off.
test("from 1280 px, Enter from the focus stop a Snooze in the column handed the focus to puts the caret in the next question's answer box", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    served = served.map((row) => (row.id === id ? { ...row, snoozed_until: until } : row));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  const view = render(
    <MemoryRouter>
      <QueryClientProvider client={queryClient}>
        <KeymapProvider>
          <main>
            <Inbox />
          </main>
        </KeymapProvider>
      </QueryClientProvider>
    </MemoryRouter>
  );

  try {
    const pane = await screen.findByTestId("inbox-pane");
    expect(selectedIds()).toEqual(["ask-a"]);
    const snooze = within(pane).getByLabelText("Snooze CORE-1: Which approach?");
    act(() => snooze.focus());
    await afterFrameAndTasks();

    await pickIn(user, () => snooze, "Tomorrow");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(snoozeAsk).toHaveBeenCalledTimes(1);
    await afterFrameAndTasks();
    expect(screen.getByTestId("inbox-pane-scroller")).toHaveFocus();

    await user.keyboard("{Enter}");
    expect(within(screen.getByTestId("inbox-pane")).getByLabelText("Your answer")).toHaveFocus();
  } finally {
    view.unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    snoozeAsk.mockRestore();
  }
});

/** Where a question the column holds past its row stood in the list, and where each key goes
 *  from there: the step starts from the place that row held, so `k` never skips the row above
 *  it and `j` never doubles back up the list. A step off either end of the list moves nothing,
 *  exactly as it moves nothing from the row at that end. */
const heldSteps = [
  ["j", "the last row", 2, []],
  ["k", "the last row", 2, ["ask-b"]],
  ["j", "a middle row", 1, ["ask-c"]],
  ["k", "a middle row", 1, ["ask-a"]],
  ["j", "the first row", 0, ["ask-b"]],
  ["k", "the first row", 0, []],
] as const;

test.each(heldSteps)(
  "%s from a question held past %s steps from where that row stood",
  async (key, _place, heldIndex, expected) => {
    const user = userEvent.setup();
    const narrow = widenToReadingPane();
    const rows = [
      inboxIssue("ask-a", "CORE-1", "Which approach?"),
      inboxIssue("ask-b", "CORE-2", "Which format?"),
      inboxIssue("ask-c", "CORE-3", "Which owner?"),
    ];
    const held = rows[heldIndex];
    let served: InboxRow[] = rows;
    const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
    const getAsk = mockAskReads(rows);
    const getIssue = mockIssueReads();
    const { queryClient, unmount } = renderInbox();

    try {
      await screen.findByTestId("inbox-pane");
      for (let above = 0; above < heldIndex; above += 1) {
        await user.keyboard("j");
        await waitFor(() => expect(selectedIds()).toEqual([rows[above + 1].id]));
      }
      await waitFor(() => expect(selectedIds()).toEqual([held.id]));
      // Typed and unsent: the column keeps this question once its row goes.
      const draft = within(screen.getByTestId("inbox-pane")).getByLabelText("Your answer");
      await user.clear(draft);
      await user.click(draft);
      await user.paste("Whichever the mirror already holds.");

      served = rows.filter((row) => row.id !== held.id);
      await act(async () => {
        queryClient.setQueryData<AskRead>(["ask-thread", held.id], retracted(held));
        await queryClient.refetchQueries({ queryKey: ["inbox"] });
      });
      await waitFor(() => expect(rowIds()).toEqual(served.map((row) => row.id)));
      expect(selectedIds()).toEqual([]);

      await user.keyboard(key);
      // Settled first, so a row the step should have left alone has its chance to show up.
      await act(async () => {
        await Promise.resolve();
      });
      expect(selectedIds()).toEqual([...expected]);
    } finally {
      unmount();
      narrow();
      getAsk.mockRestore();
      getInbox.mockRestore();
      getIssue.mockRestore();
    }
  }
);

test("the keys act on the selected row and the pane: Enter, 1-9, x, h and Escape", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?", {
    options: [{ label: "Ship" }, { label: "Hold" }],
  });
  const rows = [first, inboxIssue("ask-b", "CORE-2", "Which format?")];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    const pane = await screen.findByTestId("inbox-pane");

    // `1` picks the first option of the selected question, inside the pane.
    await user.keyboard("1");
    await waitFor(() =>
      expect((within(pane).getByRole("radio", { name: "Ship" }) as HTMLInputElement).checked).toBe(
        true
      )
    );

    // Enter moves the focus to the pane's answer box, and Escape brings it back to the row.
    await user.keyboard("{Enter}");
    const answerBox = pane.querySelector("[data-ask-answer]");
    expect(answerBox).toHaveFocus();
    await user.keyboard("{Escape}");
    expect(shortRow("ask-a")).toHaveFocus();

    // `h` with nothing checked is the pane head's Snooze, which the short row no longer carries.
    await user.keyboard("h");
    expect(document.activeElement?.matches("[data-inbox-snooze]")).toBe(true);
    expect(pane.contains(document.activeElement)).toBe(true);

    // `x` checks the selected row, which is what the bulk bar then counts.
    // `h` left the focus on the pane's Snooze list trigger, where a letter opens the list with it
    // in the list's text box rather than act as a shortcut, so the reader is back on the row
    // before pressing it.
    shortRow("ask-a").focus();
    await user.keyboard("x");
    await screen.findByText("1 selected");
    expect((within(shortRow("ask-a")).getByRole("checkbox") as HTMLInputElement).checked).toBe(
      true
    );
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("the Inbox's range keys", async () => {
  const user = userEvent.setup();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const rangeKeys = (scope: string) =>
    appKeymap
      .describe()
      .filter(
        (entry) =>
          entry.scope === scope &&
          ["select-range", "next-in-range", "previous-in-range", "compose"].includes(entry.id)
      )
      .map((entry) => [entry.id, entry.keys]);
  const page = renderInbox();
  try {
    await screen.findByText("Which owner?");
    const status = document.querySelector('[data-inbox-selection-count][role="status"]');
    expect(status).toBeInTheDocument();
    expect(status).toBeEmptyDOMElement();
    expect(rangeKeys("inbox")).toEqual([
      ["compose", ["n"]],
      ["select-range", ["Shift+X"]],
      ["next-in-range", ["Shift+J"]],
      ["previous-in-range", ["Shift+K"]],
    ]);

    // Below the column's width the keys act on the focused row, and no row holds the focus: each
    // of the three marks nothing, moves no hand and sets no anchor.
    expect(document.activeElement).toBe(document.body);
    await user.keyboard("{Shift>}X{/Shift}{Shift>}J{/Shift}{Shift>}K{/Shift}");
    expect(document.activeElement).toBe(document.body);
    expect(screen.queryByRole("toolbar", { name: "Selected rows" })).not.toBeInTheDocument();
    expect(
      screen.getAllByRole("checkbox").filter((box) => (box as HTMLInputElement).checked)
    ).toEqual([]);
    // With no anchor, a shift-click marks its own row alone.
    await user.keyboard("{Shift>}");
    await user.click(markOf("ask-c"));
    await user.keyboard("{/Shift}");
    await screen.findByText("1 selected");
    expect(markOf("ask-c")).toHaveFocus();
    expect(
      screen
        .getAllByRole("checkbox")
        .filter((box) => (box as HTMLInputElement).checked)
        .map((box) => box.closest("[data-inbox-row]")?.getAttribute("data-inbox-row"))
    ).toEqual(["ask-c"]);

    // With a row in hand, `x` and the three range keys apply, and the palette, which reads the
    // Inbox's scope (it offers `f`), offers none of the four.
    shortRow("ask-a").focus();
    const rangeAndMark = ["select", "select-range", "next-in-range", "previous-in-range"];
    expect(
      appKeymap
        .describe()
        .filter((entry) => entry.scope === "inbox" && rangeAndMark.includes(entry.id))
        .map((entry) => [entry.id, entry.enabled])
    ).toEqual([
      ["select", true],
      ["select-range", true],
      ["next-in-range", true],
      ["previous-in-range", true],
    ]);
    const offered = appKeymap
      .actions()
      .filter((action) => action.scope === "inbox")
      .map((action) => action.id);
    expect(offered).toContain("search");
    expect(offered.filter((id) => rangeAndMark.includes(id))).toEqual([]);
    // `n` is a palette row, as a single key is unless it says otherwise.
    expect(offered).toContain("compose");

    await user.keyboard("{Shift>}X{/Shift}");
    expect(status).toHaveTextContent("3 rows selected");
    expect(screen.getAllByText("3 selected")).toHaveLength(1);
    await user.keyboard("{Shift>}J{/Shift}");
    expect(status).toHaveTextContent("2 rows selected");
    expect(shortRow("ask-b")).toHaveFocus();
    await user.keyboard("{Shift>}K{/Shift}");
    expect(status).toHaveTextContent("3 rows selected");
    expect(shortRow("ask-a")).toHaveFocus();
  } finally {
    page.unmount();
  }

  // The drawer registers the three range keys in its dialog scope.
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  const drawer = render(
    <MemoryRouter>
      <QueryClientProvider client={queryClient}>
        <Inbox filter={{}} keymapScope={DIALOG_SCOPE} onFilterChange={() => {}} pane={false} />
      </QueryClientProvider>
    </MemoryRouter>
  );
  try {
    await screen.findByText("Which owner?");
    expect(rangeKeys(DIALOG_SCOPE)).toEqual([
      ["compose", ["n"]],
      ["select-range", ["Shift+X"]],
      ["next-in-range", ["Shift+J"]],
      ["previous-in-range", ["Shift+K"]],
    ]);
    await user.click(markOf("ask-a"));
    await user.keyboard("{Shift>}");
    await user.click(markOf("ask-c"));
    await user.keyboard("{/Shift}");
    expect(screen.getByRole("toolbar", { name: "Selected rows" })).toHaveTextContent("3 selected");
    expect(markOf("ask-c")).toHaveFocus();
  } finally {
    drawer.unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("Shift+X includes a listed row held in its old priority band", async () => {
  const user = userEvent.setup();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?", { priority: 1 });
  const held = inboxIssue("ask-b", "CORE-2", "Which format?", { priority: 2 });
  const rows = [first, held];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const { queryClient, unmount } = renderInbox("/?group=priority");
  try {
    await waitFor(() => expect(rowIds()).toEqual(["ask-a", "ask-b"]));
    await user.click(markOf("ask-a"));
    const row = shortRow("ask-b");
    row.focus();

    getInbox.mockResolvedValue([first, { ...held, priority: 0 }]);
    await act(async () => {
      await queryClient.refetchQueries({ queryKey: ["inbox"] });
    });
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(row).toHaveFocus();
    expect(markOf("ask-b")).not.toBeChecked();

    await user.keyboard("{Shift>}X{/Shift}");
    expect(markOf("ask-a")).toBeChecked();
    expect(markOf("ask-b")).toBeChecked();
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("l reads the column, and Escape returns the focus to the row l was pressed on", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    // Both keys are the Inbox scope's, so `?` lists them in the Inbox section.
    expect(
      appKeymap
        .describe()
        .filter((entry) => entry.id === "read-pane" || entry.id === "search")
        .map((entry) => [entry.scope, entry.id, entry.keys])
    ).toEqual([
      ["inbox", "read-pane", ["l"]],
      ["inbox", "search", ["f"]],
    ]);

    // The focus is on the first row and `j` moves the selection off it without moving the
    // focus, so the row `l` is pressed on is not the row the column is showing.
    shortRow("ask-a").focus();
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(shortRow("ask-a")).toHaveFocus();

    const scroller = () => screen.getByTestId("inbox-pane-scroller");
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();

    // Escape is the way back to the row the reader came from, not to the selected one.
    await user.keyboard("{Escape}");
    expect(shortRow("ask-a")).toHaveFocus();
    expect(selectedIds()).toEqual(["ask-b"]);

    // A step taken from inside the column leaves it first, so the focus lands on the selected
    // row rather than on a node the step may unmount - and the record `l` made goes with it,
    // leaving Escape the plain list key it is from a row.
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();
    await user.keyboard("k");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));
    expect(shortRow("ask-b")).toHaveFocus();
    await user.keyboard("{Escape}");
    expect(document.body).toHaveFocus();
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("the search box and a row each take the focus out of the column and drop the record", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    const scroller = () => screen.getByTestId("inbox-pane-scroller");
    const box = screen.getByRole("searchbox", { name: "Search asks" });

    // The column is showing ask-b while the focus is on ask-a, so the row `l` records is not
    // the row the column is showing.
    shortRow("ask-a").focus();
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();

    // The search box takes the focus, where `f` hands it: one of the ways out of the column
    // that no binding cleared. The reader then enters the column again the way a click does -
    // the scroller itself, with no `l` to record a row - so Escape owes them the row the column
    // is showing, not the row they pressed `l` on before they ever left.
    box.focus();
    expect(box).toHaveFocus();
    scroller().focus();
    await user.keyboard("{Escape}");
    expect(shortRow("ask-b")).toHaveFocus();

    // A row taking the focus is the other way out, pointer or Tab: the same rule drops the
    // record there, so a column re-entered by click returns to the row it is showing.
    shortRow("ask-a").focus();
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();
    shortRow("ask-a").focus();
    scroller().focus();
    await user.keyboard("{Escape}");
    expect(shortRow("ask-b")).toHaveFocus();
    expect(selectedIds()).toEqual(["ask-b"]);
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("a window or tab blur keeps the record: the reader has not left the column", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    const scroller = () => screen.getByTestId("inbox-pane-scroller");

    // The column is showing ask-b while the focus is on ask-a, so the row `l` records is not
    // the row the column is showing and the two ways back are told apart.
    shortRow("ask-a").focus();
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();

    // The window or the tab loses the focus: the blur names no target, and nothing inside the
    // document moved, so the scroller still holds the focus. The reader is still in the column,
    // and back on the tab Escape owes them the row they came from, not the selected one.
    // user-event has no blur: the report under test names no target, which its focus API cannot send.
    fireEvent.blur(scroller(), { relatedTarget: null });
    expect(scroller()).toHaveFocus();
    await user.keyboard("{Escape}");
    expect(shortRow("ask-a")).toHaveFocus();
    expect(selectedIds()).toEqual(["ask-b"]);
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("a focus that leaves the column for the body alone drops the record", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    const scroller = () => screen.getByTestId("inbox-pane-scroller");

    // The column is showing ask-b while the focus is on ask-a, so the row `l` records is not
    // the row the column is showing and the two ways back are told apart.
    shortRow("ask-a").focus();
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();

    // A `blur()` of the control holding the focus is the route this stands for, as is a click on
    // the page outside its focusable `main`: the scroller loses the focus to `document.body`,
    // nothing takes it, and so no `focusin` reports the move. The wrapper's `onBlur` - naming no
    // target, with the body holding the focus - is the only report that the reader has left. The
    // keep above is this same event with the focus still in the column, which is why both halves
    // of that null are read.
    act(() => scroller().blur());
    expect(document.body).toHaveFocus();

    // So a column re-entered the way a click takes the reader returns to the question it is
    // showing, not to the row they pressed `l` on before they clicked away.
    scroller().focus();
    await user.keyboard("{Escape}");
    expect(shortRow("ask-b")).toHaveFocus();
    expect(selectedIds()).toEqual(["ask-b"]);
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

// This row and the two below drive the one unmount inside the column the Inbox can reach from
// the keyboard: the head's `Assign to me`, which goes once its write lands, leaving the focus it
// held on `document.body` with no blur and no `focusin` behind it. The cleared filter is what
// keeps the column on that question through the assignment - under a `?assignee=` the viewer
// holds, the row would leave the list and the column with it, which is `holdPane`'s drop and not
// the focus rule under test.
//
// What they prove is the rule for a focused node React removes, which is what the keep rests on.
// They do not prove a browser's own ordering through this control: it disables itself while its
// write is out, and Chromium blurs a control it disables where happy-dom does not, so on a real
// page the wrapper's `onBlur` reaches the record first and drops it before the unmount, and
// Escape then goes to the row of the question the column shows (measured in the test phase).
test("an unmount inside the column keeps the record: the focus falls to the body and comes back in", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    // A row the server resolved nobody for, so the column's head draws "Assign to me": the
    // control whose unmount this row is about.
    issueAsk(
      {
        id: "ask-b",
        issue: { assignee: null, key: "CORE-2", title: "Nobody's issue" },
        issue_key: "CORE-2",
        question: "Which format?",
      },
      null
    ),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const save = Promise.withResolvers<Issue>();
  const patchIssue = answerIssuePatches().mockImplementation(() => save.promise);
  const { unmount } = renderInbox("/?assignee=everyone");

  try {
    await screen.findByTestId("inbox-pane");
    const scroller = () => screen.getByTestId("inbox-pane-scroller");

    // The column shows ask-b while the focus is on ask-a, so the row `l` records is not the row
    // the column is showing.
    shortRow("ask-a").focus();
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();

    // The reader takes the question's issue from the column's own head, with the focus on the
    // control that writes.
    const assign = await within(screen.getByTestId("inbox-pane")).findByRole("button", {
      name: "Assign CORE-2 to me",
    });
    assign.focus();
    expect(assign).toHaveFocus();
    await user.click(assign);
    served = served.map((row) =>
      row.id === "ask-b"
        ? {
            ...row,
            issue: { assignee: "alice", key: "CORE-2", title: "Nobody's issue" },
            waiting_on_person: "alice",
          }
        : row
    );
    await act(async () => {
      save.resolve(narrowIssueOf(rows[1] as InboxRow, "alice"));
      await save.promise;
    });

    // The issue is theirs, so the control goes - an unmount inside the column, which leaves the
    // focus on the body: React fires no blur for a focused node it removes, and the body is
    // focused by nothing, so neither drop of the focus rule has anything to read.
    await waitFor(() =>
      expect(
        within(screen.getByTestId("inbox-pane")).queryByRole("button", {
          name: "Assign CORE-2 to me",
        })
      ).not.toBeInTheDocument()
    );
    expect(selectedIds()).toEqual(["ask-b"]);
    expect(document.body).toHaveFocus();

    // The reader never left the question in front of them, so the record is still theirs: the
    // focus landing back inside the column is no exit, and Escape is still their way back to the
    // row they pressed `l` on.
    scroller().focus();
    await user.keyboard("{Escape}");
    expect(shortRow("ask-a")).toHaveFocus();
    expect(selectedIds()).toEqual(["ask-b"]);
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    patchIssue.mockRestore();
  }
});

test("a focus landing outside the column drops the record an unmount inside it left standing", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    issueAsk(
      {
        id: "ask-b",
        issue: { assignee: null, key: "CORE-2", title: "Nobody's issue" },
        issue_key: "CORE-2",
        question: "Which format?",
      },
      null
    ),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const save = Promise.withResolvers<Issue>();
  const patchIssue = answerIssuePatches().mockImplementation(() => save.promise);
  const { unmount } = renderInbox("/?assignee=everyone");

  try {
    await screen.findByTestId("inbox-pane");
    const scroller = () => screen.getByTestId("inbox-pane-scroller");

    // The same column and the same record as the row above, left standing by the same unmount
    // inside it, with the focus on the body.
    shortRow("ask-a").focus();
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    await user.keyboard("l");
    const assign = await within(screen.getByTestId("inbox-pane")).findByRole("button", {
      name: "Assign CORE-2 to me",
    });
    assign.focus();
    await user.click(assign);
    served = served.map((row) =>
      row.id === "ask-b"
        ? {
            ...row,
            issue: { assignee: "alice", key: "CORE-2", title: "Nobody's issue" },
            waiting_on_person: "alice",
          }
        : row
    );
    await act(async () => {
      save.resolve(narrowIssueOf(rows[1] as InboxRow, "alice"));
      await save.promise;
    });
    await waitFor(() =>
      expect(
        within(screen.getByTestId("inbox-pane")).queryByRole("button", {
          name: "Assign CORE-2 to me",
        })
      ).not.toBeInTheDocument()
    );
    expect(document.body).toHaveFocus();

    // Now the reader leaves: `f` hands the focus to the search box. The column loses no focus it
    // was holding, so no blur of its wrapper fires - the focus landing outside it is the whole
    // report, and the document's rule is what reads it.
    await user.keyboard("f");
    expect(screen.getByRole("searchbox", { name: "Search asks" })).toHaveFocus();

    // Back in the column the way a click takes them: Escape owes them the question in front of
    // them, not the row they pressed `l` on before they ever went near the head.
    scroller().focus();
    await user.keyboard("{Escape}");
    expect(shortRow("ask-b")).toHaveFocus();
    expect(selectedIds()).toEqual(["ask-b"]);
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    patchIssue.mockRestore();
  }
});

// The third route through that same unmount, and the one that tells the record's writer apart
// from a writer gated on where the focus is: from the body the unmount leaves the focus on, `l`
// is the keyboard's way back to the document (Enter is the other, into the answer box, and
// writes nothing), and the press finds a record already standing. It must leave that record
// alone, exactly as the click back in two rows above does, or the two ways back into a column
// the reader never left would owe them different rows.
test("l back into a column an unmount dropped the focus out of leaves the record standing", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    issueAsk(
      {
        id: "ask-b",
        issue: { assignee: null, key: "CORE-2", title: "Nobody's issue" },
        issue_key: "CORE-2",
        question: "Which format?",
      },
      null
    ),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const save = Promise.withResolvers<Issue>();
  const patchIssue = answerIssuePatches().mockImplementation(() => save.promise);
  const { unmount } = renderInbox("/?assignee=everyone");

  try {
    await screen.findByTestId("inbox-pane");
    const scroller = () => screen.getByTestId("inbox-pane-scroller");

    // The same column and the same record as the two rows above: ask-a is the row `l` is
    // pressed on, ask-b the question the column shows.
    shortRow("ask-a").focus();
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    await user.keyboard("l");
    const assign = await within(screen.getByTestId("inbox-pane")).findByRole("button", {
      name: "Assign CORE-2 to me",
    });
    assign.focus();
    await user.click(assign);
    served = served.map((row) =>
      row.id === "ask-b"
        ? {
            ...row,
            issue: { assignee: "alice", key: "CORE-2", title: "Nobody's issue" },
            waiting_on_person: "alice",
          }
        : row
    );
    await act(async () => {
      save.resolve(narrowIssueOf(rows[1] as InboxRow, "alice"));
      await save.promise;
    });
    await waitFor(() =>
      expect(
        within(screen.getByTestId("inbox-pane")).queryByRole("button", {
          name: "Assign CORE-2 to me",
        })
      ).not.toBeInTheDocument()
    );
    expect(document.body).toHaveFocus();

    // The reader reaches for `l` to get back to the document they were reading. The record they
    // made on the way in stands, so this press writes nothing: it only hands the scroller the
    // focus the unmount took.
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();

    // So Escape owes them the row they pressed `l` on first, not the row of the question the
    // column is showing - which is what a press writing the selected row over the record here
    // would give them, and what the click back in two rows above does not.
    await user.keyboard("{Escape}");
    expect(shortRow("ask-a")).toHaveFocus();
    expect(selectedIds()).toEqual(["ask-b"]);
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    patchIssue.mockRestore();
  }
});

test("a second l from inside the column leaves the record on the row the reader came from", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    const scroller = () => screen.getByTestId("inbox-pane-scroller");

    shortRow("ask-a").focus();
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();

    // Pressed again from inside the column - a reader scrolling with the arrows and reaching
    // for the key again - `l` only focuses the scroller it is already on. The row it recorded
    // the first time stands: it is the row the reader came from, and writing the selected row
    // over it would send Escape to a row they never pressed the key on.
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();
    await user.keyboard("{Escape}");
    expect(shortRow("ask-a")).toHaveFocus();
    expect(selectedIds()).toEqual(["ask-b"]);
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("a step out of a column held open over a hidden row drops the record, where no blur fires", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { queryClient, unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));
    // Typed and unsent, so the column keeps ask-a once the server withdraws its row: a column
    // with no selected row beside it, which is where a step hands the focus to nothing.
    const draft = within(screen.getByTestId("inbox-pane")).getByLabelText("Your answer");
    await user.clear(draft);
    await user.click(draft);
    await user.paste("Whichever the mirror already holds.");
    served = rows.filter((row) => row.id !== "ask-a");
    await act(async () => {
      queryClient.setQueryData<AskRead>(["ask-thread", "ask-a"], retracted(rows[0]));
      await queryClient.refetchQueries({ queryKey: ["inbox"] });
    });
    await waitFor(() => expect(rowIds()).toEqual(["ask-b", "ask-c"]));
    expect(selectedIds()).toEqual([]);

    const scroller = () => screen.getByTestId("inbox-pane-scroller");
    shortRow("ask-c").focus();
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();

    // `j` steps the selection from the place the hidden row held, and has no selected row to
    // hand the focus back to: the scroller keeps it, so no blur fires and the step itself is
    // the only thing that can drop the record. The reader has stepped off the question they
    // pressed `l` on, so Escape owes them the row the column is showing now.
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(scroller()).toHaveFocus();
    await user.keyboard("{Escape}");
    expect(shortRow("ask-b")).toHaveFocus();
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("a step that moves nothing in a column held open over a hidden row keeps the record", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { queryClient, unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));
    // The same column as the test above: ask-a's unsent answer keeps its question here once the
    // server withdraws its row, and the question stood above every row the list has left.
    const draft = within(screen.getByTestId("inbox-pane")).getByLabelText("Your answer");
    await user.clear(draft);
    await user.click(draft);
    await user.paste("Whichever the mirror already holds.");
    served = rows.filter((row) => row.id !== "ask-a");
    await act(async () => {
      queryClient.setQueryData<AskRead>(["ask-thread", "ask-a"], retracted(rows[0]));
      await queryClient.refetchQueries({ queryKey: ["inbox"] });
    });
    await waitFor(() => expect(rowIds()).toEqual(["ask-b", "ask-c"]));
    expect(selectedIds()).toEqual([]);

    const scroller = () => screen.getByTestId("inbox-pane-scroller");
    shortRow("ask-c").focus();
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();

    // `k` has no row to step to - the question the column keeps stood above both rows left - and
    // no selected row to hand the focus back to, so the selection and the focus both stay
    // exactly where they were. The reader has gone nowhere: they are still on the question they
    // pressed `l` on, and the row the key recorded is the only way out the column has.
    await user.keyboard("k");
    expect(selectedIds()).toEqual([]);
    expect(scroller()).toHaveFocus();
    await user.keyboard("{Escape}");
    expect(shortRow("ask-c")).toHaveFocus();
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("an answer given from the column drops the record: Escape lands on the question it shows now", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const second = inboxIssue("ask-b", "CORE-2", "Which format?", {
    options: [{ label: "Ship" }, { label: "Hold" }],
  });
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    second,
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const answerAsk = spyOn(api, "answerAsk").mockImplementation(async () => {
    served = rows.filter((row) => row.id !== "ask-b");
    return {
      ...second,
      answer: { at: "2026-09-11T03:00:00Z", selected: ["Ship"], text: "", user: "alice" },
      state: "answered",
    };
  });
  const { unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    const scroller = () => screen.getByTestId("inbox-pane-scroller");

    // The column shows ask-b while the focus is on ask-a, so the row `l` records is neither the
    // question being answered nor a row the answer takes off the list.
    shortRow("ask-a").focus();
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();

    // The reader answers the question in front of them from inside the column. Their clicks move
    // no focus, so no blur fires: what ends the record is the column showing another question.
    const pane = screen.getByTestId("inbox-pane");
    // "Ship" is a Markdown label (`MarkdownBody`), unnamed until the lazy Markdown engine loads.
    await user.click(await within(pane).findByRole("radio", { name: "Ship" }));
    await user.click(within(pane).getByRole("button", { name: "Answer" }));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-c"]));
    expect(rowIds()).toEqual(["ask-a", "ask-c"]);

    // Escape owes the reader the question the column is showing now, not the row they pressed
    // `l` on while it was showing the question they have since answered.
    scroller().focus();
    await user.keyboard("{Escape}");
    expect(shortRow("ask-c")).toHaveFocus();
  } finally {
    unmount();
    narrow();
    answerAsk.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("a snooze under h drops the record: Escape lands on the question the column moved to", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    served = served.map((row) => (row.id === id ? { ...row, snoozed_until: until } : row));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    const scroller = () => screen.getByTestId("inbox-pane-scroller");

    // The column shows ask-b while the focus is on ask-a, so the row `l` records is not the
    // question being deferred.
    shortRow("ask-a").focus();
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();

    // `h` hands the focus to the column's own Snooze, which is a move inside the column and
    // keeps the record. Its list stands outside the column, so the focus its text box takes as
    // the list opens drops the record, as the deferral would: the row folds into Later for a
    // commit with nothing shown at all, where the column goes and `holdPane` drops first, and the
    // question the column is handed next is the change the layout effect reads. This row pins
    // where Escape goes, which all of them agree on; it does not tell them apart.
    await user.keyboard("h");
    const snooze = document.activeElement;
    expect(snooze?.matches("[data-inbox-snooze]")).toBe(true);
    await pickIn(user, () => snooze as HTMLElement, "Tomorrow");

    // The deferred question folds into Later and the column takes the next one.
    await waitFor(() => expect(selectedIds()).toEqual(["ask-c"]));
    expect(rowIds()).toEqual(["ask-a", "ask-c"]);

    // Escape owes the reader the question in front of them, not the row they pressed `l` on
    // while the column was showing the one they deferred.
    scroller().focus();
    await user.keyboard("{Escape}");
    expect(shortRow("ask-c")).toHaveFocus();
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    snoozeAsk.mockRestore();
  }
});

test("a question the server withdraws drops the record: Escape lands on the one that replaced it", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { queryClient, unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    const scroller = () => screen.getByTestId("inbox-pane-scroller");

    // The column shows ask-b while the focus is on ask-a, so the row `l` records is a row the
    // withdrawal leaves exactly where it was.
    shortRow("ask-a").focus();
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();

    // The server takes the selected question away while the reader is reading it: nothing of
    // theirs is typed or sent, so the column hands the selection on rather than keeping it. As
    // with the snooze above, both drops cover this row: the withdrawn row leaves the list for a
    // commit with nothing shown, where the column goes and `holdPane` drops the record, and the
    // question the column takes next is the change the layout effect reads after it.
    served = rows.filter((row) => row.id !== "ask-b");
    await act(async () => {
      queryClient.setQueryData<AskRead>(["ask-thread", "ask-b"], retracted(rows[1] as InboxRow));
      await queryClient.refetchQueries({ queryKey: ["inbox"] });
    });
    await waitFor(() => expect(rowIds()).toEqual(["ask-a", "ask-c"]));
    expect(selectedIds()).toEqual(["ask-c"]);

    // Escape owes the reader the question that took its place, not the row they pressed `l` on
    // while the withdrawn one was in front of them.
    scroller().focus();
    await user.keyboard("{Escape}");
    expect(shortRow("ask-c")).toHaveFocus();
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("the column going when the Inbox narrows drops the record, where nothing else can, and the row it showed is read in place of the list", async () => {
  const user = userEvent.setup();
  const width = movableReadingPaneWidth(1440);
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    const scroller = () => screen.getByTestId("inbox-pane-scroller");

    // The column shows ask-b while the focus is on ask-a, so the row `l` records is not the row
    // the column is showing.
    shortRow("ask-a").focus();
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(address()).toBe("/?item=ask-b");
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();

    // Below the column's width the row the column showed is read in place of the list. The
    // selection stands - the address still names it - so no question changed and the layout
    // effect drops nothing; the scroller goes with the column, taking the focus to the body with
    // no blur and no `focusin` behind it, so neither focus drop reads anything either. The
    // column wrapper's own unmount is the only report there is, which makes this `holdPane`'s
    // row alone.
    act(() => width.setWidth(1279));
    const view = await screen.findByTestId("inbox-reading-view");
    expect(within(view).getByTestId("ask-ask-b")).toBeTruthy();
    expect(screen.getByTestId("inbox-list").closest("[hidden]")).not.toBeNull();
    expect(address()).toBe("/?item=ask-b");
    expect(document.body).toHaveFocus();

    // Widened again, the column comes back on the same question with nothing recorded: Escape
    // owes the reader the question in front of them, never the row they pressed `l` on in the
    // column that has since gone.
    act(() => width.setWidth(1440));
    await screen.findByTestId("inbox-pane");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    scroller().focus();
    await user.keyboard("{Escape}");
    expect(shortRow("ask-b")).toHaveFocus();
  } finally {
    unmount();
    width.restore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("the focus moving inside the column keeps the record: Escape still returns to the l row", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    const scroller = () => screen.getByTestId("inbox-pane-scroller");

    // The column shows ask-b while the focus is on ask-a, so the two ways back are told apart.
    shortRow("ask-a").focus();
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();

    // `h` moves the focus to the column's own Snooze: the scroller's blur names a target inside
    // the wrapper, the reader has not left the column, and the question it shows has not
    // changed - so the record stands and Escape is still their way back to the row they came
    // from. This is the keep branch of the blur rule, the drop above it being the one the
    // search box and a row take.
    await user.keyboard("h");
    const snooze = document.activeElement;
    expect(snooze?.matches("[data-inbox-snooze]")).toBe(true);
    expect(screen.getByTestId("inbox-pane").contains(snooze)).toBe(true);
    await user.keyboard("{Escape}");
    expect(shortRow("ask-a")).toHaveFocus();
    expect(selectedIds()).toEqual(["ask-b"]);
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("a k taken from inside the column drops the record: Escape lands on the question it stepped to", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    const scroller = () => screen.getByTestId("inbox-pane-scroller");

    // Two steps with the focus on ask-a put the column on ask-c, so the row `l` records is two
    // rows away from the one the step below lands on.
    shortRow("ask-a").focus();
    await user.keyboard("j");
    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-c"]));
    await user.keyboard("l");
    expect(scroller()).toHaveFocus();

    // The ordinary step out of the column: it hands the focus to the selected row first and
    // then steps the selection, so the reader stands on a row in the list with the column one
    // question further up.
    await user.keyboard("k");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(shortRow("ask-c")).toHaveFocus();

    // Back in the column the way a click takes the reader, with no `l` to record a row: Escape
    // owes them the question the column is showing, the record the step ended naming a question
    // they have walked off.
    scroller().focus();
    await user.keyboard("{Escape}");
    expect(shortRow("ask-b")).toHaveFocus();
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("Enter pressed inside the column belongs to the control holding it, and still leaves the list for the answer box", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?", {
      options: [{ label: "Ship" }, { label: "Hold" }],
    }),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    const pane = await screen.findByTestId("inbox-pane");
    // A control inside the card, holding the focus the card gave it: Enter is that control's,
    // and the Inbox's own binding - which would move the focus to the answer box and swallow
    // the key with `preventDefault` - stands down.
    // "Ship" is a Markdown label (`MarkdownBody`), unnamed until the lazy Markdown engine loads.
    const option = await within(pane).findByRole("radio", { name: "Ship" });
    option.focus();
    await user.keyboard("{Enter}");
    expect(option).toHaveFocus();

    // From the list it does its own job: the row hands the focus to the column's answer box.
    shortRow("ask-a").focus();
    await user.keyboard("{Enter}");
    expect(pane.querySelector("[data-ask-answer]")).toHaveFocus();
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("with the column on, Enter is the link's or the button's wherever the reader holds it", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    const pane = await screen.findByTestId("inbox-pane");
    // A link in another row: the owner link, which opens that ask inside its issue. The
    // registry's handler calls `preventDefault` for every binding that fires, so a binding that
    // claimed Enter here would press the link for nothing and pull the focus into the selected
    // question's answer box instead.
    const link = shortRow("ask-b").querySelector<HTMLElement>("[data-inbox-owner]");
    if (link === null) throw new Error("the ask-b row has no owner link");
    link.focus();
    // user-event sends no event whose survival a test can read; only fireEvent returns it.
    expect(fireEvent.keyDown(link, { key: "Enter" })).toBe(true);
    expect(link).toHaveFocus();
    expect(pane.contains(document.activeElement)).toBe(false);

    // A button outside the list, with the column still showing an answerable question.
    const filter = await filterTrigger(user);
    filter.focus();
    // user-event sends no event whose survival a test can read; only fireEvent returns it.
    expect(fireEvent.keyDown(filter, { key: "Enter" })).toBe(true);
    expect(filter).toHaveFocus();

    // And the row's own Enter still carries the reader into the column's answer box.
    shortRow("ask-a").focus();
    await user.keyboard("{Enter}");
    expect(pane.querySelector("[data-ask-answer]")).toHaveFocus();
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

/** The schema a decision block is built with, so a test can construct the node view the real
 *  editor constructs for every `ask` node of the document (`ProofDocument.decisions.test.tsx`
 *  does the same against the same fake editor). */
const askBlockSchema = new Schema({
  nodes: {
    ask: {
      attrs: {
        answer: { default: undefined },
        answered_at: { default: undefined },
        answered_by: { default: undefined },
        blockId: { default: null },
        invalid: { default: undefined },
        multiple: { default: false },
        selected: { default: undefined },
        state: { default: "open" },
        urgency: { default: "med" },
      },
      content: "paragraph+",
      group: "block",
    },
    doc: { content: "block+" },
    paragraph: { content: "inline*", group: "block" },
    text: { group: "inline" },
  },
});

function askBlockNode(blockId: string, question: string): ProseMirrorNode {
  return askBlockSchema.node("ask", { blockId }, [
    askBlockSchema.node("paragraph", undefined, [askBlockSchema.text(question)]),
  ]);
}

const SPEC_DOCUMENT: Artifact = {
  created_at: "2026-09-10T00:00:00Z",
  created_by: { id: "alice", kind: "user" },
  id: "artifact-1",
  issue_key: "CORE-1",
  kind: "doc",
  name: "spec.md",
  primary: true,
  project: "CORE",
  ref_key: "CORE-1/spec",
  session_id: null,
  slug: "spec",
  versions: [],
};

test("the answer keys act on the selected decision block, not the first one in the document", async () => {
  const user = userEvent.setup();
  // Both questions are decision blocks of one document, so the column draws that document and
  // hosts an answerable card for each of them. The selected one is the second card in the DOM.
  const narrow = widenToReadingPane();
  const blockArtifact = { id: "artifact-1", primary: true, slug: "spec" };
  const first = inboxIssue("ask-a", "CORE-1", "Ship behind a flag?", {
    block_artifact: blockArtifact,
    block_id: "block-a",
    options: [{ label: "Ship" }, { label: "Hold" }],
  });
  const second = inboxIssue("ask-b", "CORE-1", "Rename the flag?", {
    block_artifact: blockArtifact,
    block_id: "block-b",
    options: [{ label: "Rename" }, { label: "Keep" }],
  });
  const rows = [first, second];
  const fake = fakeDocumentRuntime({ text: "The live document" });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const getArtifact = spyOn(api, "getArtifact").mockResolvedValue(SPEC_DOCUMENT);
  const getArtifactText = spyOn(api, "getArtifactText").mockResolvedValue({
    markdown: "",
    token: "",
    version: null,
    unsettled: true,
  });
  const getArtifactBlocks = spyOn(api, "getArtifactBlocks").mockResolvedValue([]);
  const listIssueAsks = spyOn(api, "listIssueAsks").mockResolvedValue(
    rows.map((row) => ({ ...row, last_reply: null }))
  );
  const { unmount } = renderInbox("/?item=ask-b", { runtime: fake.runtime });

  try {
    const pane = await screen.findByTestId("inbox-pane");
    expect(selectedIds()).toEqual(["ask-b"]);
    await waitFor(() => expect(fake.connections).toHaveLength(1));
    act(() => fake.sync());
    await waitFor(() => expect(fake.editors).toHaveLength(1));
    const editor = fake.editors[0];
    if (editor === undefined) throw new Error("the column mounted no editor");
    // The fake editor records the node views the document installs; constructing the `ask` one
    // per block is what the real editor does for the document's two open decisions.
    const nodeViews = editor.viewProps.nodeViews as Record<
      string,
      (node: ProseMirrorNode) => { dom: HTMLElement; destroy(): void }
    >;
    const construct = nodeViews.ask;
    if (construct === undefined) throw new Error("the ask node view was not installed");
    act(() => {
      editor.root.append(construct(askBlockNode("block-a", first.question)).dom);
      editor.root.append(construct(askBlockNode("block-b", second.question)).dom);
    });
    const selectedCard = await within(pane).findByTestId("ask-ask-b");
    const firstCard = within(pane).getByTestId("ask-ask-a");

    // `1` is the selected question's first option, not the first block's.
    await user.keyboard("1");
    await waitFor(() =>
      expect(
        (within(selectedCard).getByRole("radio", { name: "Rename" }) as HTMLInputElement).checked
      ).toBe(true)
    );
    expect(
      (within(firstCard).getByRole("radio", { name: "Ship" }) as HTMLInputElement).checked
    ).toBe(false);

    // One Enter puts the caret in the selected card's own answer box, which stands in place -
    // not in the first block's, which stands in place too.
    await user.keyboard("{Enter}");
    const answerBox = selectedCard.querySelector("[data-ask-answer]");
    expect(answerBox).not.toBeNull();
    expect(firstCard.querySelector("[data-ask-answer]")).not.toHaveFocus();
    expect(answerBox).toHaveFocus();
  } finally {
    unmount();
    narrow();
    getArtifact.mockRestore();
    getArtifactBlocks.mockRestore();
    getArtifactText.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    listIssueAsks.mockRestore();
  }
});

/** Draws one decision block in the column's editor, as the real editor draws one for every
 *  `ask` node of the document: the node view stamps its element with the block id, which is
 *  what the column places itself by. */
function drawAskBlock(editor: FakeEditor, blockId: string, question: string): void {
  const nodeViews = editor.viewProps.nodeViews as Record<
    string,
    (node: ProseMirrorNode) => { dom: HTMLElement; destroy(): void }
  >;
  const construct = nodeViews.ask;
  if (construct === undefined) throw new Error("the ask node view was not installed");
  act(() => {
    editor.root.append(construct(askBlockNode(blockId, question)).dom);
  });
}

/** A question written as a decision block of `SPEC_DOCUMENT`. Its block stands before any
 *  heading, so the section the column opens at is the document's start and the placement writes
 *  `scrollTop` itself: happy-dom lays nothing out, so a scroll to a heading would measure a move
 *  of zero and say nothing about where the column went. */
function decisionRow(id: string, blockId: string, question: string): InboxRow {
  return inboxIssue(id, "CORE-1", question, {
    block_artifact: { id: "artifact-1", primary: true, slug: "spec" },
    block_id: blockId,
  });
}

/** Every read the column makes while it draws these rows' questions, and the one restore that
 *  puts them all back. `getArtifact` is handed back too, for the row that makes that read fail
 *  and land again. */
function mockDocumentColumnReads(rows: readonly InboxRow[]) {
  const getArtifact = spyOn(api, "getArtifact").mockResolvedValue(SPEC_DOCUMENT);
  const mocks = [
    spyOn(api, "getInbox").mockResolvedValue([...rows]),
    mockAskReads(rows),
    mockIssueReads(),
    getArtifact,
    spyOn(api, "getArtifactText").mockResolvedValue({
      markdown: "",
      token: "",
      version: null,
      unsettled: true,
    }),
    // The card the column falls back to reads a decision block's own question from its document
    // (`block-question.ts`); here it draws the ask's question.
    spyOn(api, "getArtifactTextWithBlocks").mockRejectedValue(new Error("no document seeded")),
    spyOn(api, "getArtifactBlocks").mockResolvedValue([]),
    spyOn(api, "listIssueAsks").mockResolvedValue(
      rows.map((row) => ({ ...row, last_reply: null }))
    ),
  ];
  return {
    getArtifact,
    restore: () => {
      for (const mock of mocks) {
        mock.mockRestore();
      }
    },
  };
}

test("the first draw of a question's document puts the column at the start of its section", async () => {
  const narrow = widenToReadingPane();
  const ask = decisionRow("ask-a", "block-a", "Ship behind a flag?");
  const rows = [ask];
  const fake = fakeDocumentRuntime({ text: "The live document" });
  const reads = mockDocumentColumnReads(rows);
  const { unmount } = renderInbox("/?item=ask-a", { runtime: fake.runtime });

  try {
    await screen.findByTestId("inbox-pane");
    await waitFor(() => expect(fake.connections).toHaveLength(1));
    act(() => fake.sync());
    await waitFor(() => expect(fake.editors).toHaveLength(1));
    const editor = fake.editors[0];
    if (editor === undefined) throw new Error("the column mounted no editor");
    const scroller = screen.getByTestId("inbox-pane-scroller");
    // The one scroller outlives the row, so it starts wherever the reader last left it.
    scroller.scrollTop = 240;
    drawAskBlock(editor, "block-a", ask.question);
    await waitFor(() => expect(scroller.scrollTop).toBe(0));
  } finally {
    unmount();
    narrow();
    reads.restore();
  }
});

test("a question's document lost and read again leaves the column where the reader left it", async () => {
  // One placement is armed for each row the reader opens, so the document going and coming
  // back - a read that fails and the read after it that lands - arms none. The reader moves the
  // column before the document goes: while the first placement's hold is on, the column is that
  // placement's to write, and a row that left the reader anywhere before it ended would pass
  // whether or not a second placement had been armed. Their wheel in the column lets that hold
  // go at once (`pane-placement.ts`), so from there only a placement armed anew can write it.
  const narrow = widenToReadingPane();
  const ask = decisionRow("ask-a", "block-a", "Ship behind a flag?");
  const rows = [ask];
  const fake = fakeDocumentRuntime({ text: "The live document" });
  const reads = mockDocumentColumnReads(rows);
  const { queryClient, unmount } = renderInbox("/?item=ask-a", { runtime: fake.runtime });

  try {
    await screen.findByTestId("inbox-pane");
    await waitFor(() => expect(fake.connections).toHaveLength(1));
    act(() => fake.sync());
    await waitFor(() => expect(fake.editors).toHaveLength(1));
    const editor = fake.editors[0];
    if (editor === undefined) throw new Error("the column mounted no editor");
    const scroller = screen.getByTestId("inbox-pane-scroller");
    drawAskBlock(editor, "block-a", ask.question);
    await waitFor(() => expect(scroller.scrollTop).toBe(0));
    // The reader's own scroll: a wheel over the document, which ends the first placement, and
    // the offset it leaves (user-event has no wheel).
    fireEvent.wheel(editor.root);
    scroller.scrollTop = 240;

    // The document's read fails, and the column falls back to the question's own card.
    reads.getArtifact.mockRejectedValue(new Error("DOCUMENT_UNLOADABLE"));
    await act(async () => {
      await queryClient.invalidateQueries({ queryKey: ["artifact", "artifact-1"] });
    });
    await waitFor(() => expect(fake.connections[0]?.destroyed).toBe(true));

    // The read after it lands, so the column opens the same document again and draws the block.
    reads.getArtifact.mockResolvedValue(SPEC_DOCUMENT);
    await act(async () => {
      await queryClient.invalidateQueries({ queryKey: ["artifact", "artifact-1"] });
    });
    await waitFor(() => expect(fake.connections).toHaveLength(2));
    act(() => fake.sync());
    // The fake's sync reaches every connection it ever made, the one the lost document left
    // behind among them, so the editor to draw in is the one whose root stands in the column.
    const reopened = await waitFor(() => {
      const live = fake.editors.find((candidate) => scroller.contains(candidate.root));
      if (live === undefined) throw new Error("the column mounted no editor of its own");
      return live;
    });
    drawAskBlock(reopened, "block-a", ask.question);
    await within(screen.getByTestId("inbox-pane")).findByTestId("ask-ask-a");

    expect(scroller.scrollTop).toBe(240);
  } finally {
    unmount();
    narrow();
    reads.restore();
  }
});

test("opening another question arms a placement of its own", async () => {
  // Two decision blocks of one document, so the column keeps the document it has open and only
  // the row the reader opened changes. The reader's wheel in the column ends the first row's
  // placement first (`pane-placement.ts`), so the column the second row writes is written by
  // the second row's own placement.
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const first = decisionRow("ask-a", "block-a", "Ship behind a flag?");
  const second = decisionRow("ask-b", "block-b", "Rename the flag?");
  const rows = [first, second];
  const fake = fakeDocumentRuntime({ text: "The live document" });
  const reads = mockDocumentColumnReads(rows);
  const { unmount } = renderInbox("/?item=ask-a", { runtime: fake.runtime });

  try {
    await screen.findByTestId("inbox-pane");
    expect(selectedIds()).toEqual(["ask-a"]);
    await waitFor(() => expect(fake.connections).toHaveLength(1));
    act(() => fake.sync());
    await waitFor(() => expect(fake.editors).toHaveLength(1));
    const editor = fake.editors[0];
    if (editor === undefined) throw new Error("the column mounted no editor");
    const scroller = screen.getByTestId("inbox-pane-scroller");
    drawAskBlock(editor, "block-a", first.question);
    drawAskBlock(editor, "block-b", second.question);
    await waitFor(() => expect(scroller.scrollTop).toBe(0));
    // The reader's own scroll: a wheel over the document, which ends the first placement, and
    // the offset it leaves (user-event has no wheel).
    fireEvent.wheel(editor.root);
    scroller.scrollTop = 240;

    await user.keyboard("j");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    await waitFor(() => expect(scroller.scrollTop).toBe(0));
  } finally {
    unmount();
    narrow();
    reads.restore();
  }
});

// The same refusal, pressed on the card the reading column draws for a question written as a
// decision block. That card is the document page's own (`ReadingPane` -> `DocumentPane`, in
// `PaneDocument.tsx`, -> `ProofDocument` -> `AskBlockCard`), so no prop of this list reaches
// it: the write it makes is the list's, which it reads from the context the list provides.
// Without it the optimistic `waiting_on_person` drops the row, the column has nothing selected
// to draw, and the refusal comes back to no card at all.
test("a refused hand-on from the column's decision block keeps the row, with the reason on that card", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  // Handed to alice on an issue bob holds, so handing it back to bob takes it out of her list.
  const mine = inboxIssue("ask-mine", "CORE-1", "Ship behind a flag?", {
    asked_of: "alice",
    block_artifact: { id: "artifact-1", primary: true, slug: "spec" },
    block_id: "block-a",
    issue: { assignee: "bob", key: "CORE-1", title: "Bob's issue" },
  });
  const rows = [mine];
  const fake = fakeDocumentRuntime({ text: "The live document" });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const people = mockPeople();
  const getArtifact = spyOn(api, "getArtifact").mockResolvedValue(SPEC_DOCUMENT);
  const getArtifactText = spyOn(api, "getArtifactText").mockResolvedValue({
    markdown: "",
    token: "",
    version: null,
    unsettled: true,
  });
  const getArtifactBlocks = spyOn(api, "getArtifactBlocks").mockResolvedValue([]);
  const listIssueAsks = spyOn(api, "listIssueAsks").mockResolvedValue(
    rows.map((row) => ({ ...row, last_reply: null }))
  );
  const handOn = Promise.withResolvers<InboxRow>();
  const handAskTo = spyOn(api, "handAskTo").mockImplementation(() => handOn.promise);
  const { unmount } = renderInbox("/?item=ask-mine", { runtime: fake.runtime });

  try {
    const pane = await screen.findByTestId("inbox-pane");
    await waitFor(() => expect(fake.connections).toHaveLength(1));
    act(() => fake.sync());
    await waitFor(() => expect(fake.editors).toHaveLength(1));
    const editor = fake.editors[0];
    if (editor === undefined) throw new Error("the column mounted no editor");
    const nodeViews = editor.viewProps.nodeViews as Record<
      string,
      (node: ProseMirrorNode) => { dom: HTMLElement; destroy(): void }
    >;
    const construct = nodeViews.ask;
    if (construct === undefined) throw new Error("the ask node view was not installed");
    act(() => {
      editor.root.append(construct(askBlockNode("block-a", mine.question)).dom);
    });
    const card = await within(pane).findByTestId("ask-ask-mine");

    await handOnFromMenu(user, card, "bob");
    await waitFor(() => expect(handAskTo).toHaveBeenCalledWith("ask-mine", "bob", keyedAttempt));
    // Handed on optimistically, the row waits on somebody else - and the column keeps the card
    // the reader pressed, which is the only surface the server's answer can reach.
    await waitFor(() => expect(within(card).getByText("Handing on…")).toBeTruthy());
    expect(rowIds()).toEqual(["ask-mine"]);

    await act(async () => {
      handOn.reject(
        new ApiError(409, {
          code: "ASK_NOT_OPEN",
          error: "only open asks may be handed to another person",
        })
      );
      await handOn.promise.catch(() => undefined);
    });
    const alert = await within(card).findByRole("alert");
    expect(alert).toHaveTextContent("only open asks may be handed to another person");
    expect(card.isConnected).toBe(true);
    expect(rowIds()).toEqual(["ask-mine"]);
  } finally {
    unmount();
    narrow();
    handAskTo.mockRestore();
    people.mockRestore();
    getArtifact.mockRestore();
    getArtifactBlocks.mockRestore();
    getArtifactText.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    listIssueAsks.mockRestore();
  }
});

// The other side of that hold: a card under the Inbox that speaks for an ask this list draws
// no row for. The card of a Reply row's thread is one - the reader replied in a question that
// waits on somebody else, so her own list holds the thread and hides the ask - and so is every
// ask block of a document open in the column beside the selected one. A hand-on from one of
// those must leave the list as it stands: the hold is for a row the list drew, and nothing here
// is one. Held anyway, the optimistic `waiting_on_person` would draw the hidden question into
// her list while the write is out.
test("a refused hand-on from a Reply-thread card leaves the reader's own list as it was", async () => {
  const user = userEvent.setup();
  // Handed to bob on carol's issue, so alice's own list hides the ask itself; she is in its
  // thread, which is the row she has.
  const theirs = issueAsk({
    asked_of: "bob",
    id: "ask-theirs",
    issue: { assignee: "carol", key: "CORE-2", title: "Carol's issue" },
    issue_key: "CORE-2",
    question: "Which approach?",
  });
  const rows = [theirs];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const people = mockPeople();
  const listMyReplies = spyOn(api, "listMyReplies").mockResolvedValue({
    as_of: "2026-10-12T00:00:00Z",
    limit: 200,
    offset: 0,
    rows: [
      replyRow("ask-theirs", {
        issue: { key: "CORE-2", title: "Carol's issue" },
        kind: "ask",
        ref: "/issues/CORE-2/asks/ask-theirs",
        subject: "Which approach?",
      }),
    ],
    total: 1,
  });
  const handOn = Promise.withResolvers<InboxRow>();
  const handAskTo = spyOn(api, "handAskTo").mockImplementation(() => handOn.promise);
  const { unmount } = renderInbox("/", { pane: false });
  try {
    const row = await waitFor(() => {
      const found = document.querySelector<HTMLElement>('[data-inbox-row="reply:ask-theirs"]');
      if (found === null) throw new Error("the Reply row has not rendered");
      return found;
    });
    await within(row).findByRole("button", { name: "More actions" });
    expect(rowIds()).toEqual(["reply:ask-theirs"]);

    // Handed back to the assignee of its own issue, from the thread card.
    await handOnFromMenu(user, row, "carol");
    await waitFor(() =>
      expect(handAskTo).toHaveBeenCalledWith("ask-theirs", "carol", keyedAttempt)
    );
    await waitFor(() => expect(within(row).getByText("Handing on…")).toBeTruthy());
    expect(rowIds()).toEqual(["reply:ask-theirs"]);

    await act(async () => {
      handOn.reject(
        new ApiError(409, {
          code: "ASK_NOT_OPEN",
          error: "only open asks may be handed to another person",
        })
      );
      await handOn.promise.catch(() => undefined);
    });
    // The refusal is on the card that wrote it, and the question alice never listed is still
    // not in her list.
    const alert = await within(row).findByRole("alert");
    expect(alert).toHaveTextContent("only open asks may be handed to another person");
    expect(rowIds()).toEqual(["reply:ask-theirs"]);
  } finally {
    unmount();
    handAskTo.mockRestore();
    listMyReplies.mockRestore();
    people.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

test("at the column's width with no column on the page, Enter is the focused control's", async () => {
  // The Inbox is wide enough for the reading column and has nothing to select, so no column is
  // mounted: `inbox-pane` is absent, exactly as it is in the commit a snooze of the last
  // selected row leaves behind. The column's keys have nothing to act on there, and the
  // registry's handler calls `preventDefault` for every binding it matches, so a key they claim
  // anyway is a key the control holding the focus never gets - Enter on the assignee filter,
  // on `Answers`, on the `Later` disclosure.
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([]);
  const { unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-list");
    expect(screen.queryByTestId("inbox-pane")).not.toBeInTheDocument();
    const filter = await filterTrigger(user);
    filter.focus();
    // Only fireEvent answers whether the event survived its listeners, which user-event cannot: the button's own Enter is the browser's default action, so a swallowed key never presses it.
    expect(fireEvent.keyDown(filter, { key: "Enter" })).toBe(true);
    expect(filter).toHaveFocus();
  } finally {
    unmount();
    narrow();
    getInbox.mockRestore();
  }
});

test("a bulk snooze of the selected row keeps the list and the picker the reader is holding", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  // Held open, so the renders under test are the ones the pick leaves behind.
  const landing = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    await landing.promise;
    served = served.map((each) => (each.id === id ? { ...each, snoozed_until: until } : each));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    // `x` marks the selected row, `j` moves on, `x` marks that one: the whole list.
    await user.keyboard("x");
    await user.keyboard("j");
    await user.keyboard("x");
    await screen.findByText("2 selected");
    await user.keyboard("h");
    const list = screen.getByTestId("inbox-list");
    const picker = screen.getByLabelText("Snooze selected asks");
    expect(picker).toHaveFocus();

    await pickIn(user, () => picker, "Tomorrow");
    // While the write is out the picker is the same node, and the keyboard is still in the bar
    // it was in.
    expect(screen.getByLabelText("Snooze selected asks")).toBe(picker);
    expect(picker).toHaveFocus();

    await act(async () => {
      landing.resolve();
      await Promise.resolve();
    });
    // Every marked row folds into Later once the write lands, so the selection - the row the
    // column was showing among them - has nothing to fall to and the column goes. The list is the
    // same node: the column left, and the list stayed.
    await waitFor(() => expect(rowIds()).toEqual([]));
    expect(screen.queryByTestId("inbox-pane")).not.toBeInTheDocument();
    expect(screen.getByTestId("inbox-list")).toBe(list);
    await waitFor(() => expect(screen.queryByText("Snoozing 2…")).not.toBeInTheDocument());
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    snoozeAsk.mockRestore();
  }
});

test("a pending bulk Snooze does not advance the reading view when another device dismisses its row", async () => {
  const user = userEvent.setup();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
    inboxIssue("ask-d", "CORE-4", "Which date?"),
  ];
  const remaining = rows.filter(({ id }) => id !== "ask-c");
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const landing = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (_id, { snoozed_until }) => {
    await landing.promise;
    return { snoozed_until };
  });
  const { queryClient, unmount } = renderInbox("/?group=none");
  try {
    await waitFor(() => expect(rowIds()).toEqual(["ask-a", "ask-b", "ask-c", "ask-d"]));
    await user.click(markOf("ask-a"));
    await user.click(markOf("ask-b"));

    await user.click(shortRow("ask-c"));
    const view = await screen.findByTestId("inbox-reading-view");
    expect(within(view).getByTestId("ask-ask-c")).toBeInTheDocument();
    await pickIn(user, () => screen.getByLabelText("Snooze selected asks"), "Tomorrow");
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(2));
    await screen.findByText("Snoozing 2…");

    getInbox.mockResolvedValue(remaining);
    await act(async () => {
      await queryClient.refetchQueries({ queryKey: ["inbox"] });
    });
    expect(screen.queryByTestId("inbox-reading-view")).not.toBeInTheDocument();
    expect(screen.getByText("This item left your Inbox.")).toHaveAttribute("role", "status");
    expect(screen.getByText("Snoozing 2…")).toBeInTheDocument();
  } finally {
    unmount();
    await act(async () => landing.resolve());
    snoozeAsk.mockRestore();
    getIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

// The bar's Snooze at the reading column's width, where the short rows draw no Snooze of their own
// and the column shows a row the reader did not mark: nothing but the bar's own Snooze holds the
// pick's press through its write. The write lands past the pick's own frame and task, as a server
// slower than a frame keeps it, and the bar goes with the rows it snoozed: that going is the pick's
// doing, so the focus goes to the row that moves up into the place of the row marked last, as it
// does in the narrow list. The next row itself takes focus, not its checkbox.
test("a bulk Snooze that lands after its pick's frame, at the reading column's width, hands the focus to the row now at the place of the row marked last, never the body", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
    inboxIssue("ask-d", "CORE-4", "Which date?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const landing = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    await landing.promise;
    served = served.map((each) => (each.id === id ? { ...each, snoozed_until: until } : each));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox("/?group=waiting-on");
  try {
    await screen.findByTestId("inbox-pane");
    // The third row and then the second: the row marked last is neither the list's first nor the
    // last marked in the list's order. The column stays on the first row, which is not marked.
    await user.click(markOf("ask-c"));
    await user.click(markOf("ask-b"));
    await screen.findByText("2 selected");
    expect(selectedIds()).toEqual(["ask-a"]);
    const picker = screen.getByLabelText("Snooze selected asks");
    await pickIn(user, () => picker, "Tomorrow");
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(2));
    expect(picker).toHaveFocus();
    await afterFrameAndTasks();

    await act(async () => {
      landing.resolve();
      await landing.promise;
    });
    await waitFor(() => expect(rowIds()).toEqual(["ask-a", "ask-d"]));
    expect(screen.queryByRole("toolbar", { name: "Selected rows" })).not.toBeInTheDocument();
    await waitFor(() => expect(shortRow("ask-d")).toHaveFocus());
    expect(selectedIds()).toEqual(["ask-d"]);
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    snoozeAsk.mockRestore();
  }
});

/** How tall `layRowsInBox` draws each row and its mark. */
const BOX_ROW_PX = 100;

/** Lays the Inbox's rows down the list's own box, as happy-dom does not, for the list beside the
 *  reading column: the box, `list`, stands from the window's top to `height` and clips what
 *  overflows it, and each row and its mark are `BOX_ROW_PX` tall, in the order the list draws
 *  them, less the box's `scrollTop`. The box's `scrollTop` starts at 0, and its `scrollBy` moves
 *  it. Every other element keeps happy-dom's own box. Answers the box's scroll, and the function
 *  that gives happy-dom its own boxes back. */
function layRowsInBox(
  list: HTMLElement,
  height: number
): { restore: () => void; top: () => number } {
  let top = 0;
  list.style.overflowY = "auto";
  Object.defineProperty(list, "scrollTop", {
    configurable: true,
    get: () => top,
    set: (value: number) => {
      top = value;
    },
  });
  list.scrollBy = ((options: ScrollToOptions) => {
    top += options.top ?? 0;
  }) as typeof list.scrollBy;
  const real = Element.prototype.getBoundingClientRect;
  const rect = spyOn(Element.prototype, "getBoundingClientRect").mockImplementation(function (
    this: Element
  ) {
    if (this === list) return new DOMRect(0, 0, 600, height);
    const row = this.matches('[data-inbox-row], input[type="checkbox"]')
      ? this.closest("[data-inbox-row]")
      : null;
    if (row === null) return real.call(this);
    const index = [...document.querySelectorAll("[data-inbox-row]")].indexOf(row);
    return new DOMRect(0, index * BOX_ROW_PX - top, 600, BOX_ROW_PX);
  });
  return { restore: () => rect.mockRestore(), top: () => top };
}

// The test marks the upper row last and clips it at the bottom of the list. Selecting the
// next row before both marked rows leave must not scroll by their height. Wait for the
// footer to release its space, then scroll only enough to show the target.
test("beside the column the bar's Dismiss with the row marked last cut at the list box's foot gives the row after the marked ones the focus and scrolls the box by that cut alone", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const reads = listThreads(12);
  const settle = Promise.withResolvers<{ dismissed: number }>();
  answerInboxDismisses().mockReturnValue(settle.promise);
  const { unmount } = renderInbox("/?group=none");
  let laidOut: { restore: () => void; top: () => number } | undefined;
  try {
    await screen.findByTestId("inbox-pane");
    await waitFor(() => expect(rowIds()).toHaveLength(12));
    // The box ends 700 px down the window.
    const box = layRowsInBox(screen.getByTestId("inbox-list"), 700);
    laidOut = box;
    const order = rowIds();
    const [upper, lower, after] = order.slice(7, 10) as [string, string, string];
    for (const id of [lower, upper]) await user.click(markOf(id));
    await screen.findByText("2 selected");
    // The box scrolled 70 px: the upper row stands at 630 to 730, cut by 30 px at the box's foot.
    act(() => {
      screen.getByTestId("inbox-list").scrollTop = 70;
    });
    const cut = shortRow(upper).getBoundingClientRect().bottom - 700;
    expect(cut).toBe(30);

    await user.click(screen.getByRole("button", { name: "Dismiss selected threads" }));
    await waitFor(() =>
      expect(rowIds()).toEqual(order.filter((id) => id !== upper && id !== lower))
    );
    const landing = shortRow(after);
    await waitFor(() => expect(landing).toHaveFocus());
    // The foot's pass, the landing's own second look a microtask after it (`landNearest`), and
    // the commits after it have all run: nothing moves the box after this.
    await afterFrameAndTasks();
    expect(landing).toHaveFocus();
    expect(selectedIds()).toEqual([after]);
    expect(box.top()).toBe(70 + cut);
    expect(landing.getBoundingClientRect().bottom).toBe(700);
  } finally {
    await act(async () => {
      settle.resolve({ dismissed: 2 });
    });
    unmount();
    laidOut?.restore();
    narrow();
    reads();
  }
});

// At the reading column's width the list scrolls in its own box, which carries `overflow-anchor:
// none` in its inline style, as the project List's box does: WebKit's own anchoring scrolled that
// box 134 px at 1440 px after the bar's Snooze of two rows above the view, once the anchor's hold
// had ended. The bar's Dismiss holds the box's anchoring off for the commit its row goes in, and
// the release two frames later gives the box back its own value, none, rather than clearing it.
// The column is laid down (`layListColumnDown`), so the focused row stands in the box's view, as
// it does in the browser, and the anchor keeps that row's place rather than the first row in view.
test("at the reading column's width the list box keeps its own overflow-anchor none through the anchor's hold for a bulk Dismiss and its release", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const reads = listThreads(4);
  // Held open, so the list read is the one the press leaves behind.
  const settle = Promise.withResolvers<{ dismissed: number }>();
  answerInboxDismisses().mockReturnValue(settle.promise);
  const laidOut = layListColumnDown();
  const { unmount } = renderInbox("/?group=none");
  // Every write of the list box's inline `overflow-anchor` through `setProperty` or
  // `removeProperty`, in order, by the method's name and the arguments it was called with. React
  // writes the box's own style when it draws the box, before these are watched, so these are the
  // anchor's. They are watched on the box's own style object: happy-dom gives each one its own
  // bound methods, which a spy on the object (`spyOn`) does not replace.
  const writes: unknown[][] = [];
  let unwatch = () => {};
  try {
    await screen.findByTestId("inbox-pane");
    await waitFor(() => expect(rowIds()).toHaveLength(4));
    const list = screen.getByTestId("inbox-list");
    expect(list.style.getPropertyValue("overflow-anchor")).toBe("none");
    const { style } = list;
    const setProperty = style.setProperty.bind(style);
    const removeProperty = style.removeProperty.bind(style);
    style.setProperty = (...args: Parameters<CSSStyleDeclaration["setProperty"]>) => {
      if (args[0] === "overflow-anchor") writes.push(["setProperty", ...args]);
      setProperty(...args);
    };
    style.removeProperty = (property) => {
      if (property === "overflow-anchor") writes.push(["removeProperty", property]);
      return removeProperty(property);
    };
    unwatch = () => {
      style.setProperty = setProperty;
      style.removeProperty = removeProperty;
    };
    const [marked, after] = rowIds().slice(1, 3) as [string, string];
    await user.click(markOf(marked));
    await screen.findByText("1 selected");

    await user.click(screen.getByRole("button", { name: "Dismiss selected threads" }));
    await waitFor(() => expect(rowIds()).not.toContain(marked));
    await waitFor(() => expect(shortRow(after)).toHaveFocus());
    await afterFrameAndTasks();
    await afterFrameAndTasks();
    // The hold turned the box's anchoring off, and the release gave it back the value and the
    // priority the box had.
    expect(writes[0]).toEqual(["setProperty", "overflow-anchor", "none"]);
    expect(writes.at(-1)).toEqual(["setProperty", "overflow-anchor", "none", ""]);
    expect(list.style.getPropertyValue("overflow-anchor")).toBe("none");
  } finally {
    unwatch();
    await act(async () => {
      settle.resolve({ dismissed: 1 });
    });
    unmount();
    laidOut();
    narrow();
    reads();
  }
});

test("a snooze the column's head writes keeps that column on its row, in flight and refused", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const refusal = Promise.withResolvers<never>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(() => refusal.promise);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox("/?group=waiting-on");

  try {
    const pane = await screen.findByTestId("inbox-pane");
    await pickIn(
      user,
      () => within(pane).getByLabelText("Snooze CORE-1: Which approach?"),
      "Tomorrow"
    );
    // The row stays in the band the reader saw it in while its write is out - which is what
    // keeps the column, and the control that wrote, on the page.
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(1));
    expect(headings()).toEqual(["Waiting on you (2)"]);
    expect(selectedIds()).toEqual(["ask-a"]);
    expect(shortRow("ask-a")).toHaveAttribute("data-inbox-section", "human");
    expect(within(screen.getByTestId("inbox-pane")).getByText("Snoozing…")).toBeTruthy();

    await act(async () => {
      refusal.reject(
        new ApiError(400, { code: "SNOOZE_INPUT", error: "snoozed_until must be in the future" })
      );
      await Promise.resolve();
    });

    // The reason and its Retry are in the head that wrote, on the row the reader is still on.
    const head = await waitFor(() => within(screen.getByTestId("inbox-pane")).getByRole("alert"));
    expect(head).toHaveTextContent("snoozed_until must be in the future");
    expect(
      within(screen.getByTestId("inbox-pane")).getByRole("button", { name: "Retry" })
    ).toBeTruthy();
    expect(selectedIds()).toEqual(["ask-a"]);
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// The column's head is its question's own: the head's Snooze shows its own question's write, so
// the question the reader moves to is drawn under a head of its own, never under one still saying
// `Snoozing…` of the question before.
test("the question the reader moves to shows no snooze still saving on the one before", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const landing = Promise.withResolvers<never>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(() => landing.promise);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox("/?group=waiting-on");

  try {
    const pane = await screen.findByTestId("inbox-pane");
    await pickIn(
      user,
      () => within(pane).getByLabelText("Snooze CORE-1: Which approach?"),
      "Tomorrow"
    );
    await waitFor(() =>
      expect(within(screen.getByTestId("inbox-pane")).getByText("Snoozing…")).toBeTruthy()
    );

    await user.click(shortRow("ask-b"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    const head = within(screen.getByTestId("inbox-pane"));
    expect(head.getByLabelText("Snooze CORE-2: Which format?")).toBeTruthy();
    expect(head.queryByText("Snoozing…")).toBeNull();
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// The same of a snooze Dispatch refused: its reason and its Retry are the question's it was
// pressed on, so the question the reader moves to is drawn without them.
test("the question the reader moves to shows no refusal of a snooze on the one before", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const snoozeAsk = answerAskSnoozes().mockRejectedValue(
    new ApiError(400, { code: "SNOOZE_INPUT", error: "snoozed_until must be in the future" })
  );
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox("/?group=waiting-on");

  try {
    const pane = await screen.findByTestId("inbox-pane");
    await pickIn(
      user,
      () => within(pane).getByLabelText("Snooze CORE-1: Which approach?"),
      "Tomorrow"
    );
    await waitFor(() =>
      expect(within(screen.getByTestId("inbox-pane")).getByRole("alert")).toHaveTextContent(
        "snoozed_until must be in the future"
      )
    );

    await user.click(shortRow("ask-b"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    const head = within(screen.getByTestId("inbox-pane"));
    expect(head.getByLabelText("Snooze CORE-2: Which format?")).toBeTruthy();
    expect(head.queryByRole("alert")).toBeNull();
    expect(head.queryByRole("button", { name: "Retry" })).toBeNull();
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// A snooze the column's head writes is the list's write, not the head's: moving the selection
// takes the head away, and the row stays in the band the reader saw it in while the write is out,
// saying so on the row itself. A refusal leaves the row there, with its reason on the row, though
// the column now shows another question.
test("a snooze from the column's head keeps its row in its band after the selection moves, and a refusal shows its reason on that row", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const refusal = Promise.withResolvers<never>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(() => refusal.promise);
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox("/?group=waiting-on");

  try {
    const pane = await screen.findByTestId("inbox-pane");
    await pickIn(
      user,
      () => within(pane).getByLabelText("Snooze CORE-1: Which approach?"),
      "Tomorrow"
    );
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(1));

    await user.click(shortRow("ask-b"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    // Out, the row is where the reader saw it, though the head that wrote has gone.
    expect(headings()).toEqual(["Waiting on you (2)"]);
    expect(shortRow("ask-a")).toHaveAttribute("data-inbox-section", "human");
    expect(within(shortRow("ask-a")).getByText("Snoozing…")).toBeTruthy();

    await act(async () => {
      refusal.reject(
        new ApiError(400, { code: "SNOOZE_INPUT", error: "snoozed_until must be in the future" })
      );
      await refusal.promise.catch(() => undefined);
    });

    await waitFor(() =>
      expect(within(shortRow("ask-a")).getByRole("alert")).toHaveTextContent(
        "snoozed_until must be in the future"
      )
    );
    expect(headings()).toEqual(["Waiting on you (2)"]);
    expect(shortRow("ask-a")).toHaveAttribute("data-inbox-section", "human");
    expect(selectedIds()).toEqual(["ask-b"]);
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// The same snooze landing after the selection moved: the row stays in its band while the write
// is out, and moves into Later, which starts folded, once the write lands.
test("a snooze from the column's head moves its row into Later once it lands after the selection moved, not before", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const landing = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    await landing.promise;
    served = served.map((row) => (row.id === id ? { ...row, snoozed_until: until } : row));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox("/?group=waiting-on");

  try {
    const pane = await screen.findByTestId("inbox-pane");
    await pickIn(
      user,
      () => within(pane).getByLabelText("Snooze CORE-1: Which approach?"),
      "Tomorrow"
    );
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(1));

    await user.click(shortRow("ask-b"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(headings()).toEqual(["Waiting on you (2)"]);
    expect(shortRow("ask-a")).toHaveAttribute("data-inbox-section", "human");

    await act(async () => {
      landing.resolve();
      await landing.promise;
    });

    await waitFor(() => expect(headings()).toEqual(["Waiting on you (1)", "Later (1)"]));
    expect(rowIds()).toEqual(["ask-b"]);
    expect(selectedIds()).toEqual(["ask-b"]);
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// A hand-on the column's card makes is the list's write, not the card's: moving the selection
// takes the card away, and the row stays where the reader saw it while the write is out, though
// the optimistic `waiting_on_person` takes it out of the reader's own list, with `Handing on…`
// on the row itself. A refusal shows its reason on that row, and in the card drawn for it again,
// with its Retry; a Retry that lands after the reader moved on again lets the row go.
test("a hand-on from the column's card keeps its row while it is out after the selection moves, shows a refusal on the row and in the card drawn again, and lets the row go once it lands", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  // Handed to alice on an issue bob holds, so handing it back to bob takes it out of her list.
  const mine = inboxIssue("ask-a", "CORE-1", "Which approach?", {
    asked_of: "alice",
    issue: { assignee: "bob", key: "CORE-1", title: "Bob's issue" },
  });
  const other = inboxIssue("ask-b", "CORE-2", "Which format?");
  const handedBack: InboxRow = { ...mine, asked_of: null, waiting_on_person: "bob" };
  let served: InboxRow[] = [mine, other];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads([mine, other]);
  const getIssue = mockIssueReads();
  const people = mockPeople();
  const refusal = Promise.withResolvers<InboxRow>();
  const landing = Promise.withResolvers<InboxRow>();
  const handAskTo = spyOn(api, "handAskTo")
    .mockImplementationOnce(() => refusal.promise)
    .mockImplementationOnce(() => landing.promise);
  const { unmount } = renderInbox();

  try {
    const pane = await screen.findByTestId("inbox-pane");
    await handOnFromMenu(user, pane, "bob");
    await waitFor(() => expect(handAskTo).toHaveBeenCalledTimes(1));

    await user.click(shortRow("ask-b"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    // Out, the row is where the reader saw it, though the card that wrote has gone.
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(within(shortRow("ask-a")).getByText("Handing on…")).toBeTruthy();

    await act(async () => {
      refusal.reject(
        new ApiError(409, {
          code: "ASK_NOT_OPEN",
          error: "only open asks may be handed to another person",
        })
      );
      await refusal.promise.catch(() => undefined);
    });
    await waitFor(() =>
      expect(within(shortRow("ask-a")).getByRole("alert")).toHaveTextContent(
        "only open asks may be handed to another person"
      )
    );
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(selectedIds()).toEqual(["ask-b"]);

    // The card drawn for the question again shows the refusal, with its Retry.
    await user.click(shortRow("ask-a"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));
    const refused = within(screen.getByTestId("inbox-pane")).getByRole("alert");
    expect(refused).toHaveTextContent("only open asks may be handed to another person");
    await user.click(within(refused).getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(handAskTo).toHaveBeenCalledTimes(2));

    await user.click(shortRow("ask-b"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);

    served = [handedBack, other];
    await act(async () => {
      landing.resolve(handedBack);
      await landing.promise;
    });
    await waitFor(() => expect(rowIds()).toEqual(["ask-b"]));
    expect(handAskTo.mock.calls.map(([askId, askedOf]) => [askId, askedOf])).toEqual([
      ["ask-a", "bob"],
      ["ask-a", "bob"],
    ]);
  } finally {
    unmount();
    narrow();
    handAskTo.mockRestore();
    people.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

// The same for an answer, which takes its row out of the Inbox read the moment it goes: the list
// keeps the row where the reader saw it while the answer is out, saying `Answering…` on it, and a
// refusal puts the row back with its reason on it, and in the card drawn for it again, with its
// Retry. A Retry that lands after the reader moved on again lets the row go.
test("an answer from the column's card keeps its row while it is out after the selection moves, shows a refusal on the row and in the card drawn again, and lets the row go once it lands", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?", {
    options: [{ label: "Ship" }, { label: "Hold" }],
  });
  const second = inboxIssue("ask-b", "CORE-2", "Which format?");
  let served: InboxRow[] = [first, second];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads([first, second]);
  const getIssue = mockIssueReads();
  const refusal = Promise.withResolvers<never>();
  const landing = Promise.withResolvers<void>();
  const answerAsk = spyOn(api, "answerAsk")
    .mockImplementationOnce(() => refusal.promise)
    .mockImplementationOnce(async () => {
      await landing.promise;
      served = [second];
      return {
        ...first,
        answer: { at: "2026-09-11T03:00:00Z", selected: ["Ship"], text: "", user: "alice" },
        state: "answered",
      };
    });
  const { unmount } = renderInbox();

  try {
    const pane = await screen.findByTestId("inbox-pane");
    // "Ship" is a Markdown label (`MarkdownBody`), unnamed until the lazy Markdown engine loads.
    await user.click(await within(pane).findByRole("radio", { name: "Ship" }));
    await user.click(within(pane).getByRole("button", { name: "Answer" }));
    await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(1));

    await user.click(shortRow("ask-b"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    // Out, the row is where the reader saw it, though the answer took it out of the Inbox read
    // and the card that wrote has gone.
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(within(shortRow("ask-a")).getByText("Answering…")).toBeTruthy();

    await act(async () => {
      refusal.reject(new ApiError(400, { error: "Dispatch refused this answer." }));
      await refusal.promise.catch(() => undefined);
    });
    await waitFor(() =>
      expect(within(shortRow("ask-a")).getByRole("alert")).toHaveTextContent(
        "Could not save your answer."
      )
    );
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(selectedIds()).toEqual(["ask-b"]);

    // The card drawn for the question again shows the refusal, with its Retry.
    await user.click(shortRow("ask-a"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));
    const refused = await within(screen.getByTestId("inbox-pane")).findByRole("alert");
    expect(refused).toHaveTextContent("Could not save your answer.");
    await user.click(within(refused).getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(2));

    await user.click(shortRow("ask-b"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);

    await act(async () => {
      landing.resolve();
      await landing.promise;
    });
    await waitFor(() => expect(rowIds()).toEqual(["ask-b"]));
    expect(selectedIds()).toEqual(["ask-b"]);
    expect(answerAsk.mock.calls.map(([askId]) => askId)).toEqual(["ask-a", "ask-a"]);
  } finally {
    unmount();
    narrow();
    answerAsk.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

// The same for a decline. Its dialog is modal, so the reader moves the selection while the
// decline is out by going Back, which the dialog does not stop; the dialog goes with the card.
// The list keeps the row where the reader saw it while the decline is out, saying `Declining…`
// on it, and a refusal puts the row back with its reason on it, and in the card drawn for it
// again, whose menu's Decline to answer opens the dialog on the refused note to send it again.
// One that lands lets the row go.
test("a decline from the column's card keeps its row while it is out after the selection moves, shows a refusal on the row and in the card drawn again, and lets the row go once it lands", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?");
  const second = inboxIssue("ask-b", "CORE-2", "Which format?");
  let served: InboxRow[] = [first, second];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads([first, second]);
  const getIssue = mockIssueReads();
  const refusal = Promise.withResolvers<never>();
  const declineAsk = spyOn(api, "declineAsk")
    .mockImplementationOnce(() => refusal.promise)
    .mockImplementationOnce(async () => {
      served = [second];
      return { ...first, state: "resolved" };
    });
  const { unmount } = renderInbox(["/?item=ask-b", "/?item=ask-a"]);

  try {
    const pane = await screen.findByTestId("inbox-pane");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));
    await user.click(await within(pane).findByRole("button", { name: "More actions" }));
    await user.click(await screen.findByRole("menuitem", { name: "Decline to answer" }));
    const dialog = screen.getByRole("dialog", { name: "Decline to answer" });
    await user.type(within(dialog).getByLabelText("Note (optional)"), "Not mine to say.");
    await user.click(within(dialog).getByRole("button", { name: "Decline to answer" }));
    await waitFor(() => expect(declineAsk).toHaveBeenCalledTimes(1));

    await user.click(screen.getByRole("button", { name: "History back" }));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    // Out, the row is where the reader saw it, though the decline took it out of the Inbox read
    // and the card that wrote has gone.
    expect(screen.queryByRole("dialog")).toBeNull();
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(within(shortRow("ask-a")).getByText("Declining…")).toBeTruthy();

    await act(async () => {
      refusal.reject(new ApiError(409, { code: "ASK_CLOSED", error: "This ask is closed." }));
      await refusal.promise.catch(() => undefined);
    });
    await waitFor(() =>
      expect(within(shortRow("ask-a")).getByRole("alert")).toHaveTextContent("This ask is closed.")
    );
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(selectedIds()).toEqual(["ask-b"]);

    // The card drawn for the question again shows the refusal, and its menu's Decline to answer
    // opens the dialog on the refused decline's note.
    await user.click(shortRow("ask-a"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));
    const card = screen.getByTestId("inbox-pane");
    expect(within(card).getByRole("alert")).toHaveTextContent("This ask is closed.");
    await user.click(within(card).getByRole("button", { name: "More actions" }));
    await user.click(await screen.findByRole("menuitem", { name: "Decline to answer" }));
    const again = screen.getByRole("dialog", { name: "Decline to answer" });
    expect(within(again).getByRole("alert")).toHaveTextContent("This ask is closed.");
    expect(within(again).getByLabelText<HTMLTextAreaElement>("Note (optional)").value).toBe(
      "Not mine to say."
    );
    await user.click(within(again).getByRole("button", { name: "Decline to answer" }));

    await waitFor(() => expect(rowIds()).toEqual(["ask-b"]));
    expect(declineAsk.mock.calls.map(([askId, input]) => [askId, input])).toEqual([
      ["ask-a", { note: "Not mine to say." }],
      ["ask-a", { note: "Not mine to say." }],
    ]);
  } finally {
    unmount();
    narrow();
    declineAsk.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

/** An approval request for `spec.md` at version 4 (`REVIEWED_DOCUMENT`), on issue `key`. */
function approvalRow(id: string, key: string): InboxRow {
  return inboxIssue(id, key, "Approve spec.md (version 4)?", {
    approval: {
      artifact_id: "artifact-1",
      documents: null,
      name: "spec.md",
      requested_version: 4,
      version: 4,
    },
    approval_artifact: { name: "spec.md", primary: true, project: "CORE", slug: "spec" },
    kind: "approval",
  });
}

/** Eight questions, listed under `?group=none` in this order, the approval request `ask-c` third
 *  among them. */
const REVIEWED_ROWS: readonly InboxRow[] = [
  inboxIssue("ask-a", "CORE-1", "First question?"),
  inboxIssue("ask-b", "CORE-2", "Second question?"),
  approvalRow("ask-c", "CORE-3"),
  inboxIssue("ask-d", "CORE-4", "Fourth question?"),
  inboxIssue("ask-e", "CORE-5", "Fifth question?"),
  inboxIssue("ask-f", "CORE-6", "Sixth question?"),
  inboxIssue("ask-g", "CORE-7", "Seventh question?"),
  inboxIssue("ask-h", "CORE-8", "Eighth question?"),
];

/** `spec.md` awaiting review at version 4. */
const REVIEWED_DOCUMENT: Artifact = {
  ...SPEC_DOCUMENT,
  approval: { carries_version: null, latest_version: 4, state: "awaiting" },
  versions: [
    {
      authors: [{ id: "alice", kind: "user" }],
      created_at: "2026-09-10T00:00:00Z",
      named: false,
      number: 4,
      summary: null,
    },
  ],
};

/** Dispatch's record of the reader's change request on `REVIEWED_DOCUMENT`. */
const REVIEW: ArtifactReview = {
  actor: { id: "alice", kind: "user" },
  artifact_id: "artifact-1",
  ask_id: "ask-c",
  carries_version: null,
  content_sha256: null,
  content_sha256_source: null,
  created_at: "2026-09-11T00:00:00Z",
  id: "review-1",
  kind: "person",
  reason: "Needs another pass",
  state: "changes_requested",
  version: 4,
};

/** Every read the column makes while it draws `REVIEWED_ROWS` but the Inbox's own, and the one
 *  restore that puts them back. The version is never answered, so the column draws its skeleton
 *  under the request's question. Both tests use Request changes in the approval chip. */
function mockReviewColumnReads(): () => void {
  const mocks = [
    mockAskReads(REVIEWED_ROWS),
    mockIssueReads(),
    spyOn(api, "getArtifact").mockResolvedValue(REVIEWED_DOCUMENT),
    spyOn(api, "getArtifactVersion").mockReturnValue(new Promise<never>(() => {})),
  ];
  return () => {
    for (const mock of mocks) mock.mockRestore();
  };
}

/** How tall `layListColumnDown` draws the list column's box. */
const LIST_COLUMN_PX = 600;

/** How far the cases below scroll the list column: `ask-c` stands above the row nearest the
 *  column's centre, `ask-f`, at 250 px down the column. */
const LIST_SCROLLED_PX = 250;

/** Lays the Inbox's rows down the list column the reading column stands beside, as happy-dom
 *  does not: the column's box `LIST_COLUMN_PX` tall from the window's top, and each row
 *  `LAID_ROW_PX` tall, stacked in the order the list draws them, less the column's own
 *  `scrollTop`, which the list's anchor reads and moves, and every element in a row, its mark
 *  among them, given that row's box. The anchor's root holds every row, and a point of the column
 *  names the row drawn there (`document.elementFromPoint`), so with no row in the reader's hand
 *  the anchor holds the row nearest the column's centre. Answers the function that gives
 *  happy-dom its own boxes and points back. */
function layListColumnDown(): () => void {
  const real = Element.prototype.getBoundingClientRect;
  const column = () => document.querySelector<HTMLElement>('[data-testid="inbox-list"]');
  const rows = () => [...document.querySelectorAll("[data-inbox-row]")];
  const rect = spyOn(Element.prototype, "getBoundingClientRect").mockImplementation(function (
    this: Element
  ) {
    const scrolled = column()?.scrollTop ?? 0;
    if (this === column()) return new DOMRect(0, 0, 400, LIST_COLUMN_PX);
    if (this.matches('[data-testid="inbox-list"] > *')) {
      return new DOMRect(0, -scrolled, 400, rows().length * LAID_ROW_PX);
    }
    const row = this.closest("[data-inbox-row]");
    const index = row === null ? -1 : rows().indexOf(row);
    if (index === -1) return real.call(this);
    return new DOMRect(0, index * LAID_ROW_PX - scrolled, 400, LAID_ROW_PX);
  });
  const point = spyOn(document, "elementFromPoint").mockImplementation((_x, y) => {
    if (y < 0 || y >= LIST_COLUMN_PX) return null;
    return rows()[Math.floor((y + (column()?.scrollTop ?? 0)) / LAID_ROW_PX)] ?? null;
  });
  return () => {
    rect.mockRestore();
    point.mockRestore();
  };
}

/** The list's own anchor (`ViewportAnchor`), caught as it mounts, so a case reads what that
 *  anchor reads when it measures a commit: whether the Inbox names a row as leaving (`leaving`).
 *  Answers that reading, and the function that puts the anchor's mount back. */
function catchListAnchor(): { named: (id: string) => boolean; restore: () => void } {
  const mount = ViewportAnchor.prototype.componentDidMount;
  let list: ViewportAnchor | undefined;
  const caught = spyOn(ViewportAnchor.prototype, "componentDidMount").mockImplementation(function (
    this: ViewportAnchor
  ) {
    if (this.props.item === "data-inbox-row") list = this;
    mount.call(this);
  });
  return {
    named: (id) => list?.props.leaving?.(id) === true,
    restore: () => caught.mockRestore(),
  };
}

async function sendChangeRequest(user: UserEvent, requestChanges: HTMLElement): Promise<void> {
  await user.click(requestChanges);
  const dialog = within(screen.getByRole("dialog", { name: "Request changes" }));
  await user.click(dialog.getByLabelText("Reason"));
  await user.paste("Needs another pass");
  await user.click(dialog.getByRole("button", { name: "Request changes" }));
}

// Request changes leaves the row in the Inbox until Dispatch records the review and answers the
// request. The next read drops the row. The anchor treats it as leaving from submit to removal
// so the following rows move up without scrolling the list.
test("Request changes from the column's chip marks its row as leaving until removal without scrolling the list", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  let served: readonly InboxRow[] = REVIEWED_ROWS;
  let held: Promise<void> | undefined;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => {
    await held;
    return [...served];
  });
  const reads = mockReviewColumnReads();
  const landing = Promise.withResolvers<ArtifactReview>();
  const createArtifactReview = spyOn(api, "createArtifactReview").mockReturnValue(landing.promise);
  const anchor = catchListAnchor();
  const laidOut = layListColumnDown();
  const moves = watchMoves();
  const { unmount } = renderInbox("/?group=none&item=ask-c");
  try {
    await waitFor(() => expect(rowIds()).toEqual(REVIEWED_ROWS.map((row) => row.id)));
    const pane = await screen.findByTestId("inbox-pane");
    const requestChanges = await within(pane).findByRole("button", { name: "Request changes" });
    const list = screen.getByTestId("inbox-list");
    act(() => {
      list.scrollTop = LIST_SCROLLED_PX;
    });
    const centre = shortRow("ask-f");
    const place = centre.getBoundingClientRect().top;
    expect(anchor.named("ask-c")).toBe(false);

    await sendChangeRequest(user, requestChanges);
    await waitFor(() => expect(createArtifactReview).toHaveBeenCalledTimes(1));
    // Named from the press, while the review is out.
    expect(anchor.named("ask-c")).toBe(true);

    // The review lands, and the selection moves on to the next question. The read the review
    // asks for is held, so the reviewed row is still drawn, and still named.
    const reread = Promise.withResolvers<void>();
    held = reread.promise;
    served = REVIEWED_ROWS.filter((row) => row.id !== "ask-c");
    const readsBefore = getInbox.mock.calls.length;
    await act(async () => {
      landing.resolve(REVIEW);
      await landing.promise;
    });
    await waitFor(() => expect(getInbox.mock.calls.length).toBeGreaterThan(readsBefore));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-d"]));
    expect(rowIds()).toContain("ask-c");
    expect(anchor.named("ask-c")).toBe(true);

    // The read lands without the row: the rows after it move up into its place, the column's
    // scroll stays where the reader left it, and the name has ended with the row.
    await act(async () => {
      reread.resolve();
      await reread.promise;
    });
    await waitFor(() => expect(rowIds()).not.toContain("ask-c"));
    expect(centre.getBoundingClientRect().top).toBe(place - LAID_ROW_PX);
    expect(list.scrollTop).toBe(LIST_SCROLLED_PX);
    expect(anchor.named("ask-c")).toBe(false);
  } finally {
    unmount();
    narrow();
    moves.restore();
    laidOut();
    anchor.restore();
    createArtifactReview.mockRestore();
    reads();
    getInbox.mockRestore();
  }
});

// The same review refused: the name ends at the refusal, and the row, which the review never took
// out of the Inbox's read, stays where the reader saw it, with the column's scroll and the
// selection where they were.
test("when Dispatch refuses Request changes from the column's chip, the row and selection stay in place", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([...REVIEWED_ROWS]);
  const reads = mockReviewColumnReads();
  const refusal = Promise.withResolvers<never>();
  const createArtifactReview = spyOn(api, "createArtifactReview").mockReturnValue(refusal.promise);
  const anchor = catchListAnchor();
  const laidOut = layListColumnDown();
  const moves = watchMoves();
  const { unmount } = renderInbox("/?group=none&item=ask-c");
  try {
    await waitFor(() => expect(rowIds()).toEqual(REVIEWED_ROWS.map((row) => row.id)));
    const pane = await screen.findByTestId("inbox-pane");
    const requestChanges = await within(pane).findByRole("button", { name: "Request changes" });
    const list = screen.getByTestId("inbox-list");
    act(() => {
      list.scrollTop = LIST_SCROLLED_PX;
    });
    const reviewed = shortRow("ask-c");
    const stood = reviewed.getBoundingClientRect().top;
    const centre = shortRow("ask-f");
    const place = centre.getBoundingClientRect().top;

    await sendChangeRequest(user, requestChanges);
    await waitFor(() => expect(createArtifactReview).toHaveBeenCalledTimes(1));
    expect(anchor.named("ask-c")).toBe(true);

    await act(async () => {
      refusal.reject(new ApiError(403, { code: "FORBIDDEN", error: "not a reviewer of CORE-3" }));
      await refusal.promise.catch(() => undefined);
    });
    await waitFor(() => expect(anchor.named("ask-c")).toBe(false));
    expect(rowIds()).toEqual(REVIEWED_ROWS.map((row) => row.id));
    expect(selectedIds()).toEqual(["ask-c"]);
    expect(reviewed.getBoundingClientRect().top).toBe(stood);
    expect(centre.getBoundingClientRect().top).toBe(place);
    expect(list.scrollTop).toBe(LIST_SCROLLED_PX);
  } finally {
    unmount();
    narrow();
    moves.restore();
    laidOut();
    anchor.restore();
    createArtifactReview.mockRestore();
    reads();
    getInbox.mockRestore();
  }
});

// An Assign to me the column's head makes is the Inbox's write, not the head's: moving the
// selection takes the head away, and under the Unassigned filter the row stays where the reader
// saw it while the save is out, though the optimistic assignee takes it out of the filter, with
// `Assigning…` on the row itself. A refusal ends the hold: the rollback puts the row back in the
// filter, with the reason on the row, and in the head drawn for it again, with its Retry. A Retry
// that lands after the reader moved on again lets the row go.
test("an Assign to me from the column's head keeps its row while it is out after the selection moves, shows a refusal on the row and in the head drawn again, and lets the row go once it lands", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const first = issueAsk(
    {
      id: "ask-a",
      issue: { assignee: null, key: "CORE-1", title: "Nobody's issue" },
      issue_key: "CORE-1",
      question: "Which approach?",
    },
    null
  );
  const second = issueAsk(
    {
      id: "ask-b",
      issue: { assignee: null, key: "CORE-2", title: "Nobody's other issue" },
      issue_key: "CORE-2",
      question: "Which format?",
    },
    null
  );
  let served: InboxRow[] = [first, second];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads([first, second]);
  const getIssue = mockIssueReads();
  const refusal = Promise.withResolvers<Issue>();
  const landing = Promise.withResolvers<Issue>();
  const patchIssue = answerIssuePatches()
    .mockImplementationOnce(() => refusal.promise)
    .mockImplementationOnce(() => landing.promise);
  const { unmount } = renderInbox("/?assignee=unassigned");

  try {
    const pane = await screen.findByTestId("inbox-pane");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    await user.click(within(pane).getByRole("button", { name: "Assign CORE-1 to me" }));
    await waitFor(() => expect(patchIssue).toHaveBeenCalledTimes(1));

    await user.click(shortRow("ask-b"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    // Out, the row is where the reader saw it, though its optimistic assignee takes it out of
    // the Unassigned filter and the head that wrote has gone.
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(
      within(shortRow("ask-a")).getByRole("button", { name: "Assign CORE-1 to me" }).textContent
    ).toBe("Assigning…");

    await act(async () => {
      refusal.reject(
        new ApiError(409, { code: "ISSUE_CLOSED", error: "CORE-1 is closed; reopen it first" })
      );
      await refusal.promise.catch(() => undefined);
    });
    await waitFor(() =>
      expect(within(shortRow("ask-a")).getByRole("alert")).toHaveTextContent(
        "CORE-1 is closed; reopen it first"
      )
    );
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(selectedIds()).toEqual(["ask-b"]);

    // The head drawn for the question again shows the refusal, with its Retry.
    await user.click(shortRow("ask-a"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));
    const refused = within(screen.getByTestId("inbox-pane")).getByRole("alert");
    expect(refused).toHaveTextContent("CORE-1 is closed; reopen it first");
    await user.click(within(refused).getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(patchIssue).toHaveBeenCalledTimes(2));

    await user.click(shortRow("ask-b"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(
      within(shortRow("ask-a")).getByRole("button", { name: "Assign CORE-1 to me" }).textContent
    ).toBe("Assigning…");

    served = [
      {
        ...first,
        issue: { assignee: "alice", key: "CORE-1", title: "Nobody's issue" },
        waiting_on_person: "alice",
      },
      second,
    ];
    await act(async () => {
      landing.resolve(narrowIssueOf(first, "alice"));
      await landing.promise;
    });
    await waitFor(() => expect(rowIds()).toEqual(["ask-b"]));
    expect(patchIssue.mock.calls.map(([key, input]) => [key, input])).toEqual([
      ["CORE-1", { assignee: "alice" }],
      ["CORE-1", { assignee: "alice" }],
    ]);
  } finally {
    unmount();
    narrow();
    patchIssue.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

/** The comment Dispatch answers a posted question back or reply with: `body` under `askId`, on
 *  `issueKey`, by alice. */
function postedComment(issueKey: string, askId: string, body: string): Comment {
  return {
    anchor: null,
    ask_id: askId,
    author: { id: "alice", kind: "user" },
    body,
    created_at: "2026-09-11T02:00:00Z",
    edited_at: null,
    id: `${askId}-comment`,
    issue_key: issueKey,
    reply_to: null,
    resolved: false,
    resolved_at: null,
    resolved_by: null,
    suggestion: null,
    turn: "agent",
    ...commentDeliveryFields(),
  };
}

// The same for a question back, sent by Ask back instead: it takes nothing out of the Inbox's
// read, but a read that says the asker holds the turn can drop the row while the write is out.
// The row stays where the reader saw it then, saying `Asking back…` on it, and a refusal shows
// its reason on the row, and in the card drawn for it again, with its Retry. A Retry that lands
// lets the row go where the read places it.
test("a question back from the column's card keeps its row while it is out after the selection moves, shows a refusal on the row and in the card drawn again, and lets the row go once it lands", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const first = inboxIssue("ask-a", "CORE-1", "Which approach?");
  const second = inboxIssue("ask-b", "CORE-2", "Which format?");
  let served: InboxRow[] = [first, second];
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const getAsk = mockAskReads([first, second]);
  const getIssue = mockIssueReads();
  const refusal = Promise.withResolvers<Comment>();
  const landing = Promise.withResolvers<Comment>();
  const createComment = spyOn(api, "createComment")
    .mockImplementationOnce(() => refusal.promise)
    .mockImplementationOnce(() => landing.promise);
  const { queryClient, unmount } = renderInbox();

  try {
    const pane = await screen.findByTestId("inbox-pane");
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));
    await user.click(within(pane).getByLabelText("Your answer"));
    await user.paste("Ship what, exactly?");
    await user.click(within(pane).getByRole("button", { name: "Answer" }));
    await user.click(await within(pane).findByRole("button", { name: "Ask back instead" }));
    await waitFor(() => expect(createComment).toHaveBeenCalledTimes(1));

    await user.click(shortRow("ask-b"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    // Out, the row says so, though the card that wrote has gone.
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(within(shortRow("ask-a")).getByText("Asking back…")).toBeTruthy();

    await act(async () => {
      refusal.reject(new ApiError(400, { error: "Dispatch refused this comment." }));
      await refusal.promise.catch(() => undefined);
    });
    await waitFor(() =>
      expect(within(shortRow("ask-a")).getByRole("alert")).toHaveTextContent(
        "Could not send your clarification."
      )
    );
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(selectedIds()).toEqual(["ask-b"]);

    // The card drawn for the question again shows the refusal, with its Retry.
    await user.click(shortRow("ask-a"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-a"]));
    const refused = await within(screen.getByTestId("inbox-pane")).findByRole("alert");
    expect(refused).toHaveTextContent("Could not send your clarification.");
    await user.click(within(refused).getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(createComment).toHaveBeenCalledTimes(2));

    await user.click(shortRow("ask-b"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    // A read of the Inbox that lists the question no longer - the asker holds its turn - and
    // words the other one afresh, which says the read is drawn: the row stays while the write is
    // out.
    served = [{ ...second, question: "Which format, again?" }];
    await act(async () => {
      await queryClient.invalidateQueries();
    });
    await within(shortRow("ask-b")).findByText("Which format, again?");
    expect(rowIds()).toEqual(["ask-a", "ask-b"]);
    expect(within(shortRow("ask-a")).getByText("Asking back…")).toBeTruthy();

    await act(async () => {
      landing.resolve(postedComment("CORE-1", "ask-a", "Ship what, exactly?"));
      await landing.promise;
    });
    await waitFor(() => expect(rowIds()).toEqual(["ask-b"]));
    expect(createComment.mock.calls.map(([issueKey, input]) => [issueKey, input])).toEqual([
      ["CORE-1", { ask_id: "ask-a", body: "Ship what, exactly?" }],
      ["CORE-1", { ask_id: "ask-a", body: "Ship what, exactly?" }],
    ]);
  } finally {
    unmount();
    narrow();
    createComment.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

// A refused Reply stays with its ask when its column is drawn again. During Retry, that column
// keeps the same held form when a live read removes its list row before the POST responds, up to
// the reply's landing. The landed form stays there, held, until the Inbox's read after it answers,
// and the selection then moves on to another row.
test("a thread Reply keeps its focus and remounted refusal, and its pane keeps the held form when a live read removes its row during Retry", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const open = inboxIssue("ask-b", "CORE-2", "Which format?");
  const settled = issueAsk({
    answer: { at: "2026-09-11T03:00:00Z", selected: [], text: "Ship it.", user: "bob" },
    id: "ask-done",
    issue: { assignee: "bob", key: "CORE-3", title: "Bob's issue" },
    issue_key: "CORE-3",
    question: "Which approach?",
    state: "answered",
  });
  const thread = replyRow("ask-done", {
    issue: { key: "CORE-3", title: "Bob's issue" },
    kind: "ask",
    ref: "/issues/CORE-3/asks/ask-done",
    subject: "Which approach?",
  });
  const threads = (rows: MyReplyRow[]) => ({
    as_of: "2026-10-12T00:00:00Z",
    limit: 200,
    offset: 0,
    rows,
    total: rows.length,
  });
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([open]);
  const getAsk = mockAskReads([open, settled]);
  const getIssue = mockIssueReads();
  const listMyReplies = spyOn(api, "listMyReplies").mockResolvedValue(threads([thread]));
  const refusal = Promise.withResolvers<Comment>();
  const landing = Promise.withResolvers<Comment>();
  const createComment = spyOn(api, "createComment")
    .mockImplementationOnce(() => refusal.promise)
    .mockImplementationOnce(() => landing.promise);
  const { queryClient, unmount } = renderInbox();

  try {
    await screen.findByTestId("inbox-pane");
    await waitFor(() => expect(rowIds()).toContain("reply:ask-done"));
    await user.click(shortRow("reply:ask-done"));
    await waitFor(() => expect(selectedIds()).toEqual(["reply:ask-done"]));
    const pane = screen.getByTestId("inbox-pane");
    await user.click(await within(pane).findByRole("textbox", { name: "Reply" }));
    await user.paste("Thanks, shipping it.");
    const send = within(pane).getByRole("button", { name: "Reply" });
    await user.click(send);
    await waitFor(() => expect(createComment).toHaveBeenCalledTimes(1));
    // Held while it sends, and still the reader's focus.
    await waitFor(() => expect(send.textContent).toBe("Replying…"));
    expect(send).toHaveAttribute("aria-disabled", "true");
    expect(send).not.toBeDisabled();
    expect(send).toHaveFocus();

    await user.click(shortRow("ask-b"));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    // Out, the row says so, though the column that wrote has gone.
    expect(within(shortRow("reply:ask-done")).getByText("Replying…")).toBeTruthy();

    await act(async () => {
      refusal.reject(new ApiError(400, { error: "Dispatch refused this comment." }));
      await refusal.promise.catch(() => undefined);
    });
    await waitFor(() =>
      expect(within(shortRow("reply:ask-done")).getByRole("alert")).toHaveTextContent(
        "Could not post your reply."
      )
    );
    expect(selectedIds()).toEqual(["ask-b"]);

    // The column drawn for the thread again shows the refusal, with its Retry.
    await user.click(shortRow("reply:ask-done"));
    await waitFor(() => expect(selectedIds()).toEqual(["reply:ask-done"]));
    const refused = await within(screen.getByTestId("inbox-pane")).findByRole("alert");
    expect(refused).toHaveTextContent("Could not post your reply.");
    await user.click(within(refused).getByRole("button", { name: "Retry" }));
    await waitFor(() => expect(createComment).toHaveBeenCalledTimes(2));

    const retrySend = await within(screen.getByTestId("inbox-pane")).findByRole<HTMLButtonElement>(
      "button",
      { name: "Replying…" }
    );
    const retryForm = retrySend.closest("form");
    expect(retryForm).not.toBeNull();
    act(() => retrySend.focus());
    // The pane keeps this form, so the live read can remove its list row while the POST waits.
    listMyReplies.mockResolvedValue(threads([replyRow("c-fresh", { subject: "Fresh thread" })]));
    await act(async () => {
      await queryClient.invalidateQueries();
    });
    await waitFor(() => expect(rowIds()).toContain("reply:c-fresh"));
    expect(rowIds()).not.toContain("reply:ask-done");
    expect(screen.getByTestId("inbox-pane")).toContainElement(retryForm);
    expect(
      within(screen.getByTestId("inbox-pane")).getByRole("button", { name: "Replying…" })
    ).toBe(retrySend);
    expect(new URLSearchParams(address().split("?")[1]).get("item")).toBe("reply:ask-done");
    expect(heldNotDisabled(retrySend, "Replying…")).toBe(true);
    expect(retrySend).toHaveFocus();

    // Still the thread's column, with the same held form, up to the reply's landing. The Inbox's
    // read after the landing is held, so the column shows what the landing leaves of the form.
    await afterFrameAndTasks();
    expect(new URLSearchParams(address().split("?")[1]).get("item")).toBe("reply:ask-done");
    expect(screen.getByTestId("inbox-pane")).toContainElement(retryForm);
    expect(
      within(screen.getByTestId("inbox-pane")).getByRole("button", { name: "Replying…" })
    ).toBe(retrySend);
    expect(heldNotDisabled(retrySend, "Replying…")).toBe(true);
    expect(retrySend).toHaveFocus();
    const readBack = Promise.withResolvers<InboxRow[]>();
    getInbox.mockReturnValue(readBack.promise);
    await act(async () => {
      landing.resolve(postedComment("CORE-3", "ask-done", "Thanks, shipping it."));
      await landing.promise;
    });

    // Landed: Reply no longer says "Replying…" and the draft it sent is cleared, but the column
    // keeps the form, held - its box read-only - and with the reader's focus, until that read
    // answers.
    await waitFor(() => expect(retrySend.textContent).toBe("Reply"));
    const column = screen.getByTestId("inbox-pane");
    expect(new URLSearchParams(address().split("?")[1]).get("item")).toBe("reply:ask-done");
    expect(column).toContainElement(retryForm);
    expect(within(column).getByRole("button", { name: "Reply" })).toBe(retrySend);
    const field = within(column).getByRole<HTMLTextAreaElement>("textbox", { name: "Reply" });
    expect(retryForm).toContainElement(field);
    expect(field).toHaveValue("");
    expect(field.readOnly).toBe(true);
    expect(heldNotDisabled(retrySend, "Reply")).toBe(true);
    expect(retrySend).toHaveFocus();

    // The read answers without the thread: the column lets the form go, and the selection moves
    // on to ask-b.
    await act(async () => readBack.resolve([open]));
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(rowIds()).not.toContain("reply:ask-done");
    expect(retryForm).not.toBeInTheDocument();
    expect(createComment.mock.calls.map(([issueKey, input]) => [issueKey, input])).toEqual([
      ["CORE-3", { ask_id: "ask-done", body: "Thanks, shipping it." }],
      ["CORE-3", { ask_id: "ask-done", body: "Thanks, shipping it." }],
    ]);
  } finally {
    unmount();
    narrow();
    createComment.mockRestore();
    listMyReplies.mockRestore();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
  }
});

test("a row the reader defers hands the selection to the next one, and the last leaves no ?item=", async () => {
  const user = userEvent.setup();
  const narrow = widenToReadingPane();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    served = served.map((row) => (row.id === id ? { ...row, snoozed_until: until } : row));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const getIssue = mockIssueReads();
  const { unmount } = renderInbox();

  try {
    const pane = await screen.findByTestId("inbox-pane");
    expect(address()).toBe("/?item=ask-a");
    await pickIn(
      user,
      () => within(pane).getByLabelText("Snooze CORE-1: Which approach?"),
      "Tomorrow"
    );

    // A row the reader defers is a row they have dealt with: the next one takes its place and
    // the address follows, as it does for a row they answer.
    await waitFor(() => expect(selectedIds()).toEqual(["ask-b"]));
    expect(address()).toBe("/?item=ask-b");

    await pickIn(
      user,
      () => within(screen.getByTestId("inbox-pane")).getByLabelText("Snooze CORE-2: Which format?"),
      "Tomorrow"
    );

    // With the last row deferred the address names none at all: a reload reads it, and one
    // naming a deferred row would open the folded band in front of the reader again.
    await waitFor(() => expect(address()).toBe("/"));
    expect(selectedIds()).toEqual([]);
    expect(screen.queryByTestId("inbox-pane")).not.toBeInTheDocument();
    expect(headings()).toEqual(["Later (2)"]);
  } finally {
    unmount();
    narrow();
    getAsk.mockRestore();
    getInbox.mockRestore();
    getIssue.mockRestore();
    snoozeAsk.mockRestore();
  }
});

// The header line holds the page's title, the search box and the link to the answers page, in
// that order, and the control bar holds no search box. The box shows `f`, the key that puts the
// reader in it, inside its own wrapper and as its shortcut, and keeps its `data-control` on the
// field itself.
test("the header line's search box shows its f hint, and f focuses it", async () => {
  const user = userEvent.setup();
  const rows = [inboxIssue("ask-a", "CORE-1", "Ship it?")];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox();
  try {
    await waitFor(() => expect(rowIds()).toEqual(["ask-a"]));
    const box = screen.getByRole("searchbox", { name: "Search asks" });
    expect(box).toHaveAttribute("data-control", "search-box");
    expect(box).toHaveAttribute("placeholder", "Search");
    expect(box).toHaveAttribute("aria-keyshortcuts", "f");
    const wrapper = box.parentElement;
    if (wrapper === null) throw new Error("the search box is drawn in no wrapper");
    const hint = wrapper.querySelector("kbd");
    expect(hint).toHaveTextContent("f");
    expect(hint?.closest('[aria-hidden="true"]')).not.toBeNull();

    const line = box.closest<HTMLElement>("[data-inbox-header-line]");
    if (line === null) throw new Error("the search box is in no header line");
    expectSameElements(
      [...line.children],
      [
        screen.getByRole("heading", { level: 1, name: "Inbox" }),
        wrapper,
        screen.getByRole("link", { name: "Answered by you" }),
      ]
    );
    expect(box.closest('[data-control="control-row"]')).toBeNull();
    expect(document.querySelectorAll('[data-control="search-box"]')).toHaveLength(1);

    // `f` from the page itself, with the focus on nothing.
    box.blur();
    expect(document.body).toHaveFocus();
    await user.keyboard("f");
    expect(box).toHaveFocus();
  } finally {
    unmount();
    getAsk.mockRestore();
    getInbox.mockRestore();
  }
});

/** Narrows happy-dom's window to a phone's 390 px, as `widenToReadingPane` widens it: the page
 *  reads its width through `matchMedia`, which happy-dom answers from its own window. Answers the
 *  function that puts the width back. */
function narrowToPhone(): () => void {
  const window_ = window as unknown as {
    happyDOM: { setViewport(size: { width: number }): void };
    innerWidth: number;
  };
  const was = window_.innerWidth;
  window_.happyDOM.setViewport({ width: 390 });
  return () => window_.happyDOM.setViewport({ width: was });
}

/** The Inbox page on a phone (`narrowToPhone`), its list drawn under its one bar. Answers what
 *  puts the page and the width back. */
async function renderPhoneInbox(): Promise<() => void> {
  const widthWas = narrowToPhone();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?", { urgency: "high" }),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
  ];
  const getInbox = spyOn(api, "getInbox").mockResolvedValue(rows);
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/?group=none");
  await screen.findByText("Which format?");
  await screen.findByRole("button", { name: "Inbox options" });
  return () => {
    unmount();
    widthWas();
    getAsk.mockRestore();
    getInbox.mockRestore();
  };
}

test("New message is the last control in the phone bar and returns focus on close", async () => {
  const user = userEvent.setup();
  const restore = await renderPhoneInbox();
  try {
    const action = screen.getByRole("button", { name: "New message" });
    const bar = action.closest("[data-inbox-phone-bar]");
    expect(bar).not.toBeNull();
    if (!(bar instanceof HTMLElement)) throw new Error("New message is outside the phone bar");
    expect(within(bar).getAllByRole("button").at(-1)).toBe(action);
    expect(action).toHaveAttribute("aria-label", "New message");
    await user.click(action);
    expect(screen.getByRole("dialog", { name: "New message" })).toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Cancel" }));
    expect(screen.queryByRole("dialog", { name: "New message" })).not.toBeInTheDocument();
    await waitFor(() => expect(action).toHaveFocus());

    await user.click(screen.getByRole("button", { name: "Inbox search" }));
    const field = within(bar).getByRole("searchbox");
    await user.type(field, "n");
    expect(field).toHaveValue("n");
    expect(screen.queryByRole("dialog", { name: "New message" })).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Close search" }));
    await user.keyboard("n");
    expect(screen.getByRole("dialog", { name: "New message" })).toBeInTheDocument();
  } finally {
    restore();
  }
});

/** The page's own box around the list and what stands above it: the elements the page draws
 *  in its flow from the top of the page to the list's first row, each by its tag and its marks. */
function flowAboveList(): string[] {
  const first = document.querySelector("[data-inbox-row]");
  if (first === null) throw new Error("the list draws no row");
  const drawn: string[] = [];
  for (const element of document.body.querySelectorAll("*")) {
    if (element === first) break;
    if (first.contains(element) || element.contains(first)) continue;
    const marks = [...element.attributes]
      .filter((mark) => mark.name.startsWith("data-") || mark.name === "role")
      .map((mark) => `[${mark.name}=${mark.value}]`)
      .join("");
    drawn.push(`${element.tagName.toLowerCase()}${marks}`);
  }
  return drawn;
}

// On a phone Inbox options opens the control row's panel (`ControlRow`'s `phone`), which is
// portalled over the page: nothing is drawn in the page's flow above the list's first row that
// was not there before, so no row moves. The panel holds Answered by you, the switch, Filter,
// Mark all read when offered, and View.
test("on a phone, Inbox options opens its panel over the list, and nothing above the first row moves it", async () => {
  const user = userEvent.setup();
  const done = await renderPhoneInbox();
  try {
    const options = screen.getByRole("button", { name: "Inbox options" });
    expect(screen.queryByRole("button", { name: "Filter" })).toBeNull();
    const before = flowAboveList();
    await user.click(options);
    const panel = screen.getByRole("dialog", { name: "Inbox options" });
    expect(options).toHaveAttribute("aria-expanded", "true");
    expect(options).toHaveAttribute("aria-controls", panel.id);
    // Portalled to the body, after the page: no part of the page's flow above the first row.
    expect(panel.parentElement).toBe(document.body);
    expect(
      panel.compareDocumentPosition(shortRow("ask-a")) & Node.DOCUMENT_POSITION_PRECEDING
    ).toBe(Node.DOCUMENT_POSITION_PRECEDING);
    expect(flowAboveList()).toEqual(before);
    expect(within(panel).getByRole("link", { name: "Answered by you" })).toBeTruthy();
    const section = within(panel).getByRole("group", { name: "Inbox section" });
    expect(within(section).getByRole("button", { name: "All" })).toHaveAttribute(
      "aria-pressed",
      "true"
    );
    const blocked = await within(section).findByRole("button", {
      name: /^Blocked on you: 2 items/,
    });
    expect(blocked).toHaveTextContent("Blocked on you 2");
    expect(within(panel).getByRole("button", { name: "Filter" })).toBeTruthy();
    expect(within(panel).getByRole("button", { name: "View" })).toBeTruthy();
  } finally {
    done();
  }
});

// The panel is dismissed as every panel is: Escape closes it and hands the focus back to Inbox
// options, and a press outside it - on the list - closes it too.
test("on a phone, Escape and a press outside close Inbox options' panel, and Escape hands the focus back to Inbox options", async () => {
  const user = userEvent.setup();
  const done = await renderPhoneInbox();
  try {
    const options = screen.getByRole("button", { name: "Inbox options" });
    await user.click(options);
    const panel = screen.getByRole("dialog", { name: "Inbox options" });
    expect(panel.contains(document.activeElement)).toBe(true);
    await user.keyboard("{Escape}");
    expect(screen.queryByRole("dialog", { name: "Inbox options" })).toBeNull();
    expect(options).toHaveAttribute("aria-expanded", "false");
    expect(options).toHaveFocus();

    await user.click(options);
    expect(screen.getByRole("dialog", { name: "Inbox options" })).toBeTruthy();
    await user.click(within(shortRow("ask-a")).getByRole("checkbox"));
    expect(screen.queryByRole("dialog", { name: "Inbox options" })).toBeNull();
    expect(options).toHaveAttribute("aria-expanded", "false");
  } finally {
    done();
  }
});

// Filter, opened from the panel, nests in it as the shared panels nest (`AnchoredPanel`): a press
// in the Filter panel, or in a list opened from it, is no press outside Inbox options' panel, and
// each Escape closes the innermost one alone, the focus going back to the control that opened it.
test("on a phone, Filter opened from Inbox options nests in its panel: a press in it keeps both, and each Escape closes the innermost", async () => {
  const user = userEvent.setup();
  const done = await renderPhoneInbox();
  try {
    const options = screen.getByRole("button", { name: "Inbox options" });
    await user.click(options);
    const filter = within(screen.getByRole("dialog", { name: "Inbox options" })).getByRole(
      "button",
      { name: "Filter" }
    );
    await user.click(filter);
    const fields = screen.getByRole("dialog", { name: "Filter" });
    const type = within(fields).getByRole("button", { name: pickNamed("Filter by type") });
    await user.click(type);
    const list = await screen.findByRole("listbox", { name: "Type options" });
    await user.click(within(list).getAllByRole("option")[0] as HTMLElement);
    expect(options).toHaveTextContent("1");
    expect(options).toHaveAttribute("aria-description", "1 active filter");
    expect(screen.queryByRole("button", { name: "Clear filters" })).not.toBeInTheDocument();
    expect(screen.getByRole("dialog", { name: "Inbox options" })).toBeTruthy();
    expect(screen.getByRole("dialog", { name: "Filter" })).toBeTruthy();

    // The list, then the Filter panel, then Inbox options' panel.
    await user.keyboard("{Escape}");
    expect(screen.queryByRole("listbox", { name: "Type options" })).toBeNull();
    expect(screen.getByRole("dialog", { name: "Filter" })).toBeTruthy();
    act(() =>
      within(screen.getByRole("dialog", { name: "Filter" }))
        .getByRole("button", { name: pickNamed("Filter by type") })
        .focus()
    );
    await user.keyboard("{Escape}");
    expect(screen.queryByRole("dialog", { name: "Filter" })).toBeNull();
    expect(screen.getByRole("dialog", { name: "Inbox options" })).toBeTruthy();
    expect(filter).toHaveFocus();
    await user.keyboard("{Escape}");
    expect(screen.queryByRole("dialog", { name: "Inbox options" })).toBeNull();
    expect(options).toHaveFocus();
  } finally {
    done();
  }
});

// On every surface but a decision block the ask card shows no urgency label - its coloured edge
// keeps the urgency, and a screen reader still reads it - so the phone's reading strip holds none
// either, and the card keeps the urgency in its name.
test("on a phone the reading strip holds no urgency label, and the question's card names its urgency", async () => {
  const user = userEvent.setup();
  const done = await renderPhoneInbox();
  try {
    await user.click(shortRow("ask-a"));
    const view = await screen.findByTestId("inbox-reading-view");
    const strip = view.querySelector<HTMLElement>("[data-inbox-reading-bar]");
    if (strip === null) throw new Error("the opened item is missing its strip");
    expect(within(strip).getByRole("button", { name: "Back to the Inbox list" })).toBeTruthy();
    const card = await within(view).findByTestId("ask-ask-a");
    expect(card).toHaveAttribute("aria-label", "Urgency: High");
    expect(within(strip).queryByText("HIGH")).toBeNull();
  } finally {
    done();
  }
});

test("on a phone Mark all read is an Inbox options action, not another menu", async () => {
  const user = userEvent.setup();
  const widthWas = narrowToPhone();
  const reads = listThreads(1);
  const { unmount } = renderInbox("/?group=none");
  try {
    await waitFor(() => expect(rowIds()).toEqual(["reply:c1"]));
    expect(screen.queryByRole("button", { name: "Mark all read" })).toBeNull();
    await user.click(screen.getByRole("button", { name: "Inbox options" }));
    const options = screen.getByRole("dialog", { name: "Inbox options" });
    expect(within(options).getByRole("button", { name: "Mark all read" })).toBeTruthy();
    expect(within(options).queryByRole("button", { name: "More" })).toBeNull();
  } finally {
    unmount();
    reads();
    widthWas();
  }
});

/** Where the focus rests: the page's body, else what holds it - a row's mark, or the control by
 *  its label, or the row itself - and the row it stands in. */
function focusPlace(): string {
  const focused = document.activeElement;
  if (!(focused instanceof HTMLElement) || focused === document.body) return "the body";
  const row = focused.closest<HTMLElement>("[data-inbox-row]")?.dataset.inboxRow;
  const what = focused.matches("[data-inbox-row]")
    ? "the row"
    : focused.matches('input[type="checkbox"]')
      ? "the mark"
      : (focused.getAttribute("aria-label") ?? focused.tagName);
  return row === undefined ? what : `${what} of ${row}`;
}

/** Four asks in the drawer's cards on a phone (`narrowToPhone`), `ask-b` and `ask-c` marked,
 *  `ask-b` last, and the bar's Snooze picked over them with its write held, so the bar's action
 *  holds each marked card's own Snooze (`SnoozeControl`). `whileOut` is what the reader does then,
 *  handed the upper marked card's held Snooze. The write then lands, and the bar goes with the two
 *  cards. Answers where the focus rests then (`focusPlace`). */
async function snoozeMarkedCardsOnAPhone(
  whileOut: (user: UserEvent, heldSnooze: HTMLElement) => Promise<void>
): Promise<string> {
  const user = userEvent.setup();
  const widthWas = narrowToPhone();
  const rows = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
    inboxIssue("ask-d", "CORE-4", "Which date?"),
  ];
  let served: InboxRow[] = rows;
  const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
  const landing = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (id, { snoozed_until: until }) => {
    await landing.promise;
    served = served.map((each) => (each.id === id ? { ...each, snoozed_until: until } : each));
    return { snoozed_until: until };
  });
  const getAsk = mockAskReads(rows);
  const { unmount } = renderInbox("/?group=waiting-on", { pane: false });
  try {
    await screen.findByText("Which date?");
    await user.click(markOf("ask-c"));
    await user.click(markOf("ask-b"));
    await screen.findByText("2 selected");
    await pickIn(user, () => screen.getByLabelText("Snooze selected asks"), "Tomorrow");
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(2));
    expect(drawnSnooze("ask-b", "CORE-2: Which format?")).toBe("Snooze held");
    await whileOut(user, within(rowOf("ask-b")).getByLabelText("Snooze CORE-2: Which format?"));
    await act(async () => {
      landing.resolve();
      await landing.promise;
    });
    await waitFor(() => expect(rowIds()).toEqual(["ask-a", "ask-d"]));
    expect(screen.queryByRole("toolbar", { name: "Selected rows" })).not.toBeInTheDocument();
    await afterFrameAndTasks();
    await afterFrameAndTasks();
    return focusPlace();
  } finally {
    unmount();
    disarm();
    widthWas();
    getAsk.mockRestore();
    getInbox.mockRestore();
    snoozeAsk.mockRestore();
  }
}

// On a phone the drawer's cards each draw their ask's own Snooze, which the bar's Snooze holds
// while its write is out over that ask (`SnoozeControl`). A double click on a marked card's held
// Snooze, or a click on it and then Enter, presses a control the bar's running action holds in a
// marked row: it takes nothing but the hold, and the bar's pick stays the cause
// (`components/focus-place.ts`'s `holds`, which reads the list the bar stands over for that case
// alone). So once the write lands and the bar goes with the two cards, the focus goes where the
// pick alone puts it: on the card after the two. Were the second press the reader's next act,
// it would end the pick's press, the
// bar's going would be nobody's doing, and the focus would be left on the body.
test("on a phone, a second press on a marked card's held Snooze while the bar's Snooze is out lands where the pick alone lands", async () => {
  const landed: Record<string, string> = {};
  landed["no second press"] = await snoozeMarkedCardsOnAPhone(async () => undefined);
  landed["a double click on the held Snooze"] = await snoozeMarkedCardsOnAPhone((user, held) =>
    user.dblClick(held)
  );
  landed["a click on the held Snooze, then Enter"] = await snoozeMarkedCardsOnAPhone(
    async (user, held) => {
      await user.click(held);
      await user.keyboard("{Enter}");
    }
  );
  expect(landed).toEqual({
    "a click on the held Snooze, then Enter": "the row of ask-d",
    "a double click on the held Snooze": "the row of ask-d",
    "no second press": "the row of ask-d",
  });
});

// The same Snooze of the bar's out over two marked cards, and the reader presses another row's
// own Dismiss, a thread's, which the bar's action does not hold: that is the reader's next act,
// and it ends the bar's press, as any press of theirs outside the bar and the controls its action
// holds in a marked row does.
test("on a phone, another row's own Dismiss pressed while the bar's Snooze is out ends the bar's press", async () => {
  const user = userEvent.setup();
  const widthWas = narrowToPhone();
  const asks = [
    inboxIssue("ask-a", "CORE-1", "Which approach?"),
    inboxIssue("ask-b", "CORE-2", "Which format?"),
    inboxIssue("ask-c", "CORE-3", "Which owner?"),
  ];
  const reads = listThreads(1, asks);
  const landing = Promise.withResolvers<void>();
  const snoozeAsk = answerAskSnoozes().mockImplementation(async (_id, { snoozed_until: until }) => {
    await landing.promise;
    return { snoozed_until: until };
  });
  const dismissed = Promise.withResolvers<{ dismissed: number }>();
  answerInboxDismisses().mockReturnValue(dismissed.promise);
  const { unmount } = renderInbox("/?group=none", { pane: false });
  try {
    await waitFor(() => expect(rowIds()).toHaveLength(4));
    await user.click(markOf("ask-c"));
    await user.click(markOf("ask-b"));
    await screen.findByText("2 selected");
    const bar = screen.getByRole("toolbar", { name: "Selected rows" });
    await pickIn(user, () => screen.getByLabelText("Snooze selected asks"), "Tomorrow");
    await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(2));
    const whileOut = pressMadeIn(bar);
    const thread = rowIds().find((id) => !id.startsWith("ask-")) ?? "";
    const dismiss = document.querySelector<HTMLElement>(`[data-inbox-dismiss="${thread}"]`);
    if (dismiss === null) throw new Error(`${thread} Dismiss missing`);
    await user.click(dismiss);
    expect({ afterTheDismiss: pressMadeIn(bar), whileOut }).toEqual({
      afterTheDismiss: false,
      whileOut: true,
    });
  } finally {
    await act(async () => {
      landing.resolve();
      dismissed.resolve({ dismissed: 1 });
    });
    unmount();
    disarm();
    widthWas();
    reads();
    snoozeAsk.mockRestore();
  }
});

// With the selection bar drawn and focus on the bar's `tabindex="-1"` line after a pointer press
// on empty space, the Inbox's keys (`j`, `k`, the bar's `h` and `Escape`, and global `?`) answer
// as they do with focus on the page's body or the bar's root.
describe("selection bar line pointer focus and Inbox keymap", () => {
  test("j, k, h, ? and Escape answer with focus on the Inbox selection bar's line after a pointer press", async () => {
    const user = userEvent.setup();
    const asks = [
      inboxIssue("ask-a", "CORE-1", "Which approach?"),
      inboxIssue("ask-b", "CORE-2", "Which format?"),
      inboxIssue("ask-c", "CORE-3", "Which owner?"),
    ];
    const getInbox = spyOn(api, "getInbox").mockResolvedValue(asks);
    const getAsk = mockAskReads(asks);
    let helpOpened = 0;
    const unregisterHelp = appKeymap.register("global", [
      {
        // It only counts its presses, so it moves no one's focus.
        effect: "moves nothing",
        id: "help",
        keys: "?",
        label: "Keyboard shortcuts",
        run: () => (helpOpened += 1),
      },
    ]);
    const { unmount } = renderInbox("/?group=none");
    try {
      await waitFor(() => expect(rowIds()).toEqual(["ask-a", "ask-b", "ask-c"]));
      await user.click(markOf("ask-b"));
      await screen.findByText("1 selected");
      const bar = screen.getByRole("toolbar", { name: "Selected rows" });
      const line = within(bar).getByRole("button", { name: "Clear selection" }).parentElement;
      if (line === null) throw new Error("the selection bar draws no line around its actions");
      expect(line.getAttribute("tabindex")).toBe("-1");
      const focusLineByPointer = () => {
        act(() => {
          line.dispatchEvent(new PointerEvent("pointerdown", { bubbles: true }));
          line.focus();
          line.dispatchEvent(new PointerEvent("pointerup", { bubbles: true }));
          line.click();
        });
        expect(document.activeElement === line).toBe(true);
      };

      focusLineByPointer();
      await user.keyboard("j");
      expect(shortRow("ask-a")).toHaveFocus();

      focusLineByPointer();
      await user.keyboard("k");
      expect(shortRow("ask-c")).toHaveFocus();

      focusLineByPointer();
      await user.keyboard("h");
      expect(screen.getByLabelText("Snooze selected asks")).toHaveFocus();

      focusLineByPointer();
      await user.keyboard("?");
      expect(helpOpened).toBe(1);

      focusLineByPointer();
      await user.keyboard("{Escape}");
      await waitFor(() =>
        expect(screen.queryByRole("toolbar", { name: "Selected rows" })).not.toBeInTheDocument()
      );
      await waitFor(() => expect(markOf("ask-b")).toHaveFocus());
    } finally {
      unregisterHelp();
      unmount();
      disarm();
      getAsk.mockRestore();
      getInbox.mockRestore();
    }
  });
});

/** Makes the test's document drop the focus from a control taken out of the page as Chromium and
 *  WebKit do, with a `blur` and a `focusout` on it as it goes. happy-dom, as Firefox does, sends
 *  neither. Answers what gives happy-dom its own removal back. */
function blurOnRemoval(): () => void {
  const remove = Node.prototype.removeChild;
  const removal = spyOn(Node.prototype, "removeChild").mockImplementation(function <T extends Node>(
    this: Node,
    child: T
  ): T {
    const focused = document.activeElement;
    if (focused instanceof HTMLElement && child.contains(focused)) focused.blur();
    return remove.call(this, child) as T;
  });
  return () => removal.mockRestore();
}

/** A key pressed with Meta as macOS sends one, ⌘C say: Meta's keydown and the key's, on `target`,
 *  and no keyup, which Chromium and WebKit do not send for a key released while Meta is held. */
function metaKeyDown(target: Element, key: string, code: string): void {
  act(() => {
    target.dispatchEvent(
      new KeyboardEvent("keydown", { bubbles: true, code: "MetaLeft", key: "Meta", metaKey: true })
    );
    target.dispatchEvent(new KeyboardEvent("keydown", { bubbles: true, code, key, metaKey: true }));
  });
}

/** What a pointer press focuses, at the spot it goes down on or the nearest element around that
 *  spot that matches: an element given a `tabindex`, or one an engine focuses of itself, a link, a
 *  disclosure's summary, a form control that is not disabled or an editable element. */
const PRESS_FOCUSABLE = [
  "[tabindex]",
  "a[href]",
  "details > summary:first-of-type",
  ...["button", "input", "select", "textarea"].map((tag) => `${tag}:not(:disabled)`),
  '[contenteditable]:not([contenteditable="false"])',
].join(", ");

/** A pointer's press going down on `target` as an engine sends it: its `pointerdown` and the focus
 *  it moves, onto `focus`, or off what holds it onto the body where `focus` is null. */
function pressDown(target: Element, focus: HTMLElement | null): void {
  act(() => {
    target.dispatchEvent(new PointerEvent("pointerdown", { bubbles: true }));
    const focused = document.activeElement;
    if (focus !== null) focus.focus();
    else if (focused instanceof HTMLElement) focused.blur();
  });
}

/** A pointer press on `target` as an engine sends one a hand holds for 100 ms: its press going
 *  down, moving the focus onto `focus` or, where that is null, onto the body (`pressDown`); then
 *  its `pointerup` and its `click`, or its `pointercancel` and no click. */
async function pressFor100ms(
  target: Element,
  focus: HTMLElement | null,
  end: "pointercancel" | "pointerup"
): Promise<void> {
  pressDown(target, focus);
  await act(() => Bun.sleep(100));
  act(() => {
    target.dispatchEvent(new PointerEvent(end, { bubbles: true }));
    if (end === "pointerup" && target instanceof HTMLElement) target.click();
  });
}

/** Resolves after a task, once a `setTimeout(…, 0)` queued before it has run. */
function afterTask(): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  setTimeout(resolve, 0);
  return promise;
}

/** The id of the Inbox row that holds the focus, else null. */
function focusedInboxRow(): string | null {
  return document.activeElement?.closest<HTMLElement>("[data-inbox-row]")?.dataset.inboxRow ?? null;
}

/** The rows' own root inside the Inbox's list, which the motion hold hears the pointer on
 *  (`useMotionHold`). */
function rowsRoot(): Element {
  const root = screen.getByTestId("inbox-list").firstElementChild;
  if (root === null) throw new Error("the list has no rows' root");
  return root;
}

/** The pointer travelling over the Inbox's list, as its motion hold hears it (`useMotionHold`): a
 *  move over the list of its rows, on no row. The hold keeps the read the list drew meanwhile. */
function travel(): void {
  const items = screen.getByTestId("inbox-list").querySelector("ul");
  if (items === null) throw new Error("the list draws no rows");
  fireEvent.pointerMove(items);
}

/** The pointer leaving that list, so its motion hold adopts the read it was holding back. */
function rest(): void {
  fireEvent.pointerLeave(rowsRoot());
}

/** Four rows of the Inbox's list by their place, as a case of the bar's hand-off reads them: the
 *  two a bar press is over, the upper marked last, the row above them and the row after them,
 *  which stands at their place once they have gone. */
interface PressedRows {
  readonly before: string;
  readonly last: string;
  readonly next: string;
  readonly other: string;
}

/** The bar's press held over `PressedRows` (`owedDismiss`, `heldSnooze`). */
interface HeldPress extends PressedRows {
  /** Lets the press take its two rows away, and waits until the list no longer draws them. A
   *  second call does nothing more. */
  readonly letGo: () => Promise<void>;
}

/** The bar's Dismiss held while its landing is owed (`owedDismiss`), with the page's moves. */
interface OwedPress extends HeldPress {
  /** Every focus the page asks for, from before the press (`watchMoves`). */
  readonly focused: readonly FocusMove[];
  /** What the page has scrolled into view since the bar's press, each by its row or its name
   *  (`focusedInboxRowOf`). */
  readonly scrolled: () => readonly string[];
}

/** What the reader does while the bar's press is held. */
type InboxReader = (user: UserEvent, held: HeldPress) => Promise<void>;

/** The two widths at which the Inbox draws its list: below 1280 px with no row open, each row a
 *  card, and from 1280 px with the reading column beside it, each row a short one. */
const LIST_WIDTHS = [
  ["the Inbox list", false],
  ["the Inbox list beside the reading column", true],
] as const;

// The selection bar's hand-off over the Inbox's list, one rule at a time, each act of the
// reader's sent as an engine sends it (`useLastMarkedPlace`'s doc states each rule), at both
// widths the list is drawn at. The rows are laid down the window 100 px each from its top, and
// the two the bar's press is over are the third and the fourth, the third marked last.
for (const [host, column] of LIST_WIDTHS) {
  describe(`the selection bar's hand-off over ${host}, by each rule and each kind of the reader's act`, () => {
    /** What each case puts back as it ends, last first. */
    const restores: (() => unknown)[] = [];
    afterEach(async () => {
      for (const restore of restores.splice(0).reverse()) await restore();
      disarm();
    });

    /** Twelve threads, the window scrolled `scrollY` down the rows, and the bar's Dismiss pressed
     *  over the third and the fourth with the press's own apply held on the reads it cancels
     *  (`useInboxDismiss`): the bar goes, and both rows stay drawn, named leaving, until `letGo`
     *  lets the apply take them away. The bar's hand-off parks the focus meanwhile and owes its
     *  landing; the case reads where it parked it. */
    async function owedDismiss(user: UserEvent, scrollY = 0): Promise<OwedPress> {
      if (column) restores.push(widenToReadingPane());
      restores.push(listThreads(12));
      const settle = Promise.withResolvers<{ dismissed: number }>();
      answerInboxDismisses().mockReturnValue(settle.promise);
      restores.push(() =>
        act(async () => {
          settle.resolve({ dismissed: 2 });
        })
      );
      restores.push(layRowsDown(scrollY));
      const moves = watchMoves();
      restores.push(moves.restore);
      const { queryClient, unmount } = renderInbox("/?group=none");
      restores.push(unmount);
      await waitFor(() => expect(rowIds()).toHaveLength(12));
      if (column) {
        // Beside the reading column the list keeps the row the column shows in sight as the
        // column picks it (`pane-selection.ts`, through readers-place.ts's `placeInView`), which
        // reads this rig's boxes and moves its window up to that row. The case starts with the
        // reader scrolled `scrollY` down the rows, as they scroll on from that pick.
        await waitFor(() => expect(document.querySelector("[data-inbox-selected]")).not.toBeNull());
        act(() => window.scrollBy(0, scrollY - window.scrollY));
      }
      const [before = "", last = "", other = "", next = ""] = rowIds().slice(1, 5);
      await user.click(markOf(other));
      await user.click(markOf(last));
      await screen.findByText("2 selected");
      const apply = Promise.withResolvers<void>();
      const cancel = spyOn(queryClient, "cancelQueries").mockReturnValue(apply.promise);
      restores.push(() => cancel.mockRestore());
      const scrolledBefore = moves.scrolled.length;
      await user.click(screen.getByRole("button", { name: "Dismiss selected threads" }));
      expect(screen.queryByRole("toolbar", { name: "Selected rows" })).toBeNull();
      await waitFor(() => expect(document.activeElement).not.toBe(document.body));
      let released = false;
      const letGo = async () => {
        if (released) return;
        released = true;
        cancel.mockRestore();
        await act(async () => {
          apply.resolve();
          await apply.promise;
        });
        await waitFor(() => expect(rowIds()).not.toContain(last));
      };
      const scrolled = () => moves.scrolled.slice(scrolledBefore).map(focusedInboxRowOf);
      return { before, focused: moves.focused, last, letGo, next, other, scrolled };
    }

    /** Twelve asks, and the bar's Snooze picked over the third and the fourth with its write held
     *  until `letGo`: the bar stays up, saying it is snoozing, and both rows stay drawn, named
     *  leaving. The write lands at `letGo`, and the commit that draws its answer takes the two
     *  rows and the bar away together. */
    async function heldSnooze(user: UserEvent): Promise<HeldPress> {
      if (column) restores.push(widenToReadingPane());
      const rows = Array.from({ length: 12 }, (_, index) =>
        inboxIssue(`ask-${index + 1}`, `CORE-${index + 1}`, `Question ${index + 1}?`)
      );
      let served: InboxRow[] = rows;
      const getInbox = spyOn(api, "getInbox").mockImplementation(async () => served);
      const landing = Promise.withResolvers<void>();
      const snoozeAsk = answerAskSnoozes().mockImplementation(
        async (id, { snoozed_until: until }) => {
          await landing.promise;
          served = served.map((each) =>
            each.id === id ? { ...each, snoozed_until: until } : each
          );
          return { snoozed_until: until };
        }
      );
      const getAsk = mockAskReads(rows);
      const getIssue = mockIssueReads();
      restores.push(() => {
        getAsk.mockRestore();
        getInbox.mockRestore();
        getIssue.mockRestore();
        snoozeAsk.mockRestore();
      });
      restores.push(layRowsDown(0));
      const { unmount } = renderInbox("/?group=none");
      restores.push(unmount);
      await waitFor(() => expect(rowIds()).toHaveLength(12));
      const [before = "", last = "", other = "", next = ""] = rowIds().slice(1, 5);
      await user.click(markOf(other));
      await user.click(markOf(last));
      await screen.findByText("2 selected");
      await pickIn(user, () => screen.getByLabelText("Snooze selected asks"), "Tomorrow");
      await waitFor(() => expect(snoozeAsk).toHaveBeenCalledTimes(2));
      await screen.findByText("Snoozing 2…");
      let released = false;
      const letGo = async () => {
        if (released) return;
        released = true;
        await act(async () => {
          landing.resolve();
          await landing.promise;
        });
        await waitFor(() => expect(rowIds()).not.toContain(last));
      };
      return { before, last, letGo, next, other };
    }

    /** Waits until the focus has landed on row `id` itself, and is still there a frame and two
     *  tasks on. */
    async function landsOn(id: string): Promise<void> {
      await waitFor(() => expect(focusPlace()).toBe(`the row of ${id}`));
      await afterFrameAndTasks();
      expect(focusPlace()).toBe(`the row of ${id}`);
    }

    // Owed, parked: the bar goes while the press's rows are still drawn. The focus its going
    // dropped onto the body is parked with no scroll on the mark of the row marked last, where
    // the reader can see part of it, else on the list's own stop.
    test("Owed: the bar gone while its rows are drawn parks the focus on the mark of the row marked last, with no scroll", async () => {
      const user = userEvent.setup();
      const held = await owedDismiss(user);
      const parkedOn = held.focused.at(-1);
      expect(
        parkedOn && `${focusedInboxRowOf(parkedOn.target)} ${JSON.stringify(parkedOn.options)}`
      ).toBe(`${held.last} {"preventScroll":true}`);
      expect(parkedOn?.target === markOf(held.last)).toBe(true);
      const from = held.focused.length;
      await afterFrameAndTasks();
      expect(focusPlace()).toBe(`the mark of ${held.last}`);
      expect(held.focused.length).toBe(from);
      expect(held.scrolled()).toEqual([]);
      expect(window.scrollY).toBe(0);
    });

    test("Owed: with the mark of the row marked last scrolled out of sight, the bar's going parks the focus on the list's own stop, with no scroll", async () => {
      const user = userEvent.setup();
      // Four rows above the window: the third row stands from -200 to -100 px.
      const held = await owedDismiss(user, 4 * LAID_ROW_PX);
      const stop = screen.getByTestId("inbox-list");
      await waitFor(() => expect(stop).toHaveFocus());
      const parkedOn = held.focused.at(-1);
      expect(parkedOn?.target === stop).toBe(true);
      expect(parkedOn?.options).toEqual({ preventScroll: true });
      expect(held.scrolled()).toEqual([]);
      expect(window.scrollY).toBe(4 * LAID_ROW_PX);
    });

    // Landed: once the press's rows have gone and the foot's pass has run, the landing is made
    // once, on the row after the two, with no scroll.
    test("Landed: once the two rows have gone, the focus lands once on the row after them, with no scroll", async () => {
      const user = userEvent.setup();
      const held = await owedDismiss(user);
      const from = held.focused.length;
      await held.letGo();
      await landsOn(held.next);
      expect(
        held.focused
          .slice(from)
          .map((move) => `${focusedInboxRowOf(move.target)} ${JSON.stringify(move.options)}`)
      ).toEqual([`${held.next} {"preventScroll":true}`]);
      expect(held.scrolled()).toEqual([]);
      expect(window.scrollY).toBe(0);
    });

    // Handed on: a move of the page's own, made after the landing was owed, to a control that
    // stays ends the landing unmade: the focus stays where the page put it once the rows go.
    test("Handed on: the page's own move of the focus to the mark of a row that stays, while the landing is owed, ends it unmade", async () => {
      const user = userEvent.setup();
      const held = await owedDismiss(user);
      act(() => markOf(held.before).focus());
      await held.letGo();
      await afterFrameAndTasks();
      expect(focusPlace()).toBe(`the mark of ${held.before}`);
    });

    // The act's end stands: the pointer travels over the list while the bar's Dismiss is out, so
    // the list keeps drawing the two rows (`useMotionHold`). The reader's wheel over the parked
    // mark is read while its row is named leaving, so the landing is owed again with that row.
    // Dispatch refuses the Dismiss, which ends the rows' names and puts them back: the row the
    // wheel left the focus in is still listed with the focus in it, so it did not go, and nothing
    // lands. The landing a refusal with no act before it makes is made on that same mark.
    test("the act's end stands: a wheel over the parked mark of a row a refused Dismiss then keeps lands nothing once no row is named leaving", async () => {
      const user = userEvent.setup();
      if (column) restores.push(widenToReadingPane());
      restores.push(listThreads(12));
      const answer = Promise.withResolvers<{ dismissed: number }>();
      answerInboxDismisses().mockImplementation(() => answer.promise);
      restores.push(layRowsDown(0));
      const moves = watchMoves();
      restores.push(moves.restore);
      const { unmount } = renderInbox("/?group=none");
      restores.push(unmount);
      await waitFor(() => expect(rowIds()).toHaveLength(12));
      const [last = "", other = ""] = rowIds().slice(2, 4);
      await user.click(markOf(other));
      await user.click(markOf(last));
      await screen.findByText("2 selected");
      // The pointer keeps travelling over the list, a move every 100 ms, so the hold never finds
      // it still for the 400 ms that would let it adopt the read it holds back (`useMotionHold`).
      travel();
      const moving = setInterval(travel, 100);
      restores.push(() => clearInterval(moving));
      // Pressed by a key, so the pointer does not leave the list for the bar on its way there.
      act(() => screen.getByRole("button", { name: "Dismiss selected threads" }).focus());
      await user.keyboard("{Enter}");
      await waitFor(() => expect(focusPlace()).toBe(`the mark of ${last}`));
      act(() => {
        markOf(last).dispatchEvent(new WheelEvent("wheel", { bubbles: true }));
      });
      await afterFrameAndTasks();
      const from = moves.focused.length;
      await act(async () => {
        answer.reject(new ApiError(409, { error: "conflict" }));
        await answer.promise.catch(() => undefined);
      });
      await screen.findByText(/^Could not dismiss 2 threads: /);
      clearInterval(moving);
      rest();
      await waitFor(() => expect(rowIds()).toContain(last));
      await afterFrameAndTasks();
      expect(focusPlace()).toBe(`the mark of ${last}`);
      expect(moves.focused.slice(from).map((move) => focusedInboxRowOf(move.target))).toEqual([]);
    });

    // Cancelled: the reader's own act ends what is owed, and is read once the page has answered
    // it. Where it leaves the focus in a row named leaving - the parked mark, or a control of a
    // leaving row a key moved it to - or on the body because the control it was on went with its
    // row, the landing stays owed, and is made at the place of the row marked last.
    const stillOwed: readonly (readonly [string, InboxReader])[] = [
      [
        "Tab from the parked mark onto the next control of a leaving row, a key with its own keyup",
        async (user, held) => {
          await user.keyboard("{Tab}");
          await act(afterTask);
          expect([held.last, held.other]).toContain(focusedInboxRow() ?? "no row");
        },
      ],
      [
        "⌘C on the parked mark, whose keyup never comes",
        async (_user, held) => {
          metaKeyDown(markOf(held.last), "c", "KeyC");
          await act(afterTask);
        },
      ],
      [
        "a press on the parked mark that the engine cancels",
        async (_user, held) => {
          const mark = markOf(held.last);
          await pressFor100ms(mark, mark, "pointercancel");
          await act(afterTask);
        },
      ],
      [
        "a wheel over the parked mark",
        async (_user, held) => {
          act(() => {
            markOf(held.last).dispatchEvent(new WheelEvent("wheel", { bubbles: true }));
          });
          await act(afterTask);
        },
      ],
      [
        "Tab onto the next control of a leaving row, whose rows then go with the engine's focusout before the key's keyup (Chromium, WebKit)",
        async (user, held) => {
          await user.keyboard("{Tab>}");
          restores.push(blurOnRemoval());
          await held.letGo();
          expect(document.activeElement).toBe(document.body);
          await user.keyboard("{/Tab}");
        },
      ],
      [
        "Tab onto the next control of a leaving row, whose rows then go with no focusout before the key's keyup (Firefox)",
        async (user, held) => {
          await user.keyboard("{Tab>}");
          await held.letGo();
          expect(document.activeElement).toBe(document.body);
          await user.keyboard("{/Tab}");
        },
      ],
    ];
    for (const [what, reader] of stillOwed) {
      test(`Cancelled: ${what} leaves the focus in a leaving row, or on the body its control left, so the landing stays owed and is made at the marked rows' place`, async () => {
        const user = userEvent.setup();
        const held = await owedDismiss(user);
        await reader(user, held);
        await held.letGo();
        await landsOn(held.next);
      });
    }

    // The same rule's other side: an act that leaves the focus on the body by the reader's own
    // doing - a press on a blank part of the page - ends what is owed, and so does an act whose
    // wait a window blur ended unread: nothing lands once the rows go.
    const ended: readonly (readonly [string, InboxReader])[] = [
      [
        "a press held 100 ms on a blank part of the page, then its click",
        () => pressFor100ms(document.body, null, "pointerup"),
      ],
      [
        "Tab onto the next control of a leaving row with a window blur before its keyup",
        async (user) => {
          await user.keyboard("{Tab>}");
          act(() => {
            window.dispatchEvent(new Event("blur"));
          });
          await user.keyboard("{/Tab}");
          await act(afterTask);
        },
      ],
    ];
    for (const [what, reader] of ended) {
      test(`Cancelled: ${what} ends what is owed, and nothing lands once the rows go`, async () => {
        const user = userEvent.setup();
        const held = await owedDismiss(user);
        await reader(user, held);
        await held.letGo();
        await afterFrameAndTasks();
        await afterFrameAndTasks();
        expect(focusPlace()).toBe("the body");
      });
    }

    // When the act is read: each act is read once the page has answered it, and nothing lands
    // between the act and that read. Here the press's rows go before the read is due, which drops
    // the focus onto the body from the control the act left it on: nothing lands until the read,
    // and the read, finding that control gone with its row, makes the landing.
    const readLate: readonly (readonly [string, InboxReader, InboxReader])[] = [
      [
        "Tab is read a task after its own keyup",
        (user) => user.keyboard("{Tab>}"),
        (user) => user.keyboard("{/Tab}"),
      ],
      [
        "a press held 100 ms is read a task after its pointerup, and its click",
        async (_user, held) => {
          act(() => {
            markOf(held.last).dispatchEvent(new PointerEvent("pointerdown", { bubbles: true }));
          });
          await act(() => Bun.sleep(100));
        },
        async () => {
          act(() => {
            document.body.dispatchEvent(new PointerEvent("pointerup", { bubbles: true }));
            document.body.click();
          });
        },
      ],
      [
        "a press the engine cancels is read a task after its pointercancel",
        async (_user, held) => {
          act(() => {
            markOf(held.last).dispatchEvent(new PointerEvent("pointerdown", { bubbles: true }));
          });
        },
        async () => {
          act(() => {
            document.body.dispatchEvent(new PointerEvent("pointercancel", { bubbles: true }));
          });
        },
      ],
      [
        "a press whose mark leaves the page with the engine's focusout is heard at its pointerup on the document (Chromium, WebKit)",
        async (_user, held) => {
          act(() => {
            markOf(held.last).dispatchEvent(new PointerEvent("pointerdown", { bubbles: true }));
          });
          restores.push(blurOnRemoval());
        },
        async (_user, held) => {
          act(() => {
            markOf(held.next).dispatchEvent(new PointerEvent("pointerup", { bubbles: true }));
          });
        },
      ],
      [
        "a press whose mark leaves the page with no focusout is heard at its pointerup on the document (Firefox)",
        async (_user, held) => {
          act(() => {
            markOf(held.last).dispatchEvent(new PointerEvent("pointerdown", { bubbles: true }));
          });
        },
        async (_user, held) => {
          act(() => {
            markOf(held.next).dispatchEvent(new PointerEvent("pointerup", { bubbles: true }));
          });
        },
      ],
    ];
    for (const [what, first, answer] of readLate) {
      test(`When the act is read: ${what}, and the rows that go before then land nothing until it`, async () => {
        const user = userEvent.setup();
        const held = await owedDismiss(user);
        await first(user, held);
        await held.letGo();
        await afterFrameAndTasks();
        expect(focusPlace()).toBe("the body");
        await answer(user, held);
        await landsOn(held.next);
      });
    }

    // A key pressed with Meta is read a task after its keydown, since macOS sends no keyup for a
    // key released while Meta is held: ⌘C on the parked mark leaves the focus in the leaving row,
    // so the landing is owed again and made once the rows go.
    test("When the act is read: ⌘C, whose keyup never comes, is read a task after its keydown, and the landing is made once the rows go", async () => {
      const user = userEvent.setup();
      const held = await owedDismiss(user);
      metaKeyDown(markOf(held.last), "c", "KeyC");
      await act(afterTask);
      await held.letGo();
      await landsOn(held.next);
    });

    // A modifier pressed alone is no act: Shift held on the parked mark ends nothing, so the rows
    // that go while it is held are landed at once, before its keyup.
    test("When the act is read: Shift held alone is no act, and the rows that go while it is held are landed at once", async () => {
      const user = userEvent.setup();
      const held = await owedDismiss(user);
      await user.keyboard("{Shift>}");
      await held.letGo();
      await waitFor(() => expect(focusPlace()).toBe(`the row of ${held.next}`));
      await user.keyboard("{/Shift}");
    });

    // A wheel is read one task after it, once the page has answered it: here the focus leaves
    // the parked mark for the body in the wheel's own task, so the read finds it there with the
    // mark still in the page, the reader's own doing, and nothing is owed. A read in the wheel's
    // own dispatch would find the focus in the leaving row and owe the landing again.
    test("When the act is read: a wheel is read a task after it, so a focus moved onto the body in its own task ends what is owed", async () => {
      const user = userEvent.setup();
      const held = await owedDismiss(user);
      const mark = markOf(held.last);
      act(() => {
        mark.dispatchEvent(new WheelEvent("wheel", { bubbles: true }));
        mark.blur();
      });
      await act(afterTask);
      await held.letGo();
      await afterFrameAndTasks();
      await afterFrameAndTasks();
      expect(focusPlace()).toBe("the body");
    });

    // A window blur ends a press's wait unread: the press ended what was owed, and its pointerup
    // after the blur reads nothing, so the rows' going lands nothing.
    test("When the act is read: a window blur between a press's pointerdown and its pointerup ends the wait unread, and nothing lands once the rows go", async () => {
      const user = userEvent.setup();
      const held = await owedDismiss(user);
      const mark = markOf(held.last);
      act(() => {
        mark.dispatchEvent(new PointerEvent("pointerdown", { bubbles: true }));
        window.dispatchEvent(new Event("blur"));
        mark.dispatchEvent(new PointerEvent("pointerup", { bubbles: true }));
      });
      await act(afterTask);
      await held.letGo();
      await afterFrameAndTasks();
      await afterFrameAndTasks();
      expect(focusPlace()).toBe("the body");
    });

    // Remembered: while the bar is up and nothing is owed, a focus in a row named leaving is
    // remembered from the focus events. The bar's Snooze lands, and its answer takes the two
    // rows and the bar away in one commit, the focus with the rows onto the body before the bar's
    // going can read it there: the remembered control has left the page, so the going owes the
    // landing, made at the place of the row marked last.
    const remembered: readonly (readonly [string, InboxReader])[] = [
      [
        "Space on the mark of the row marked last, a key with its own keyup, which unticks it",
        async (user, held) => {
          act(() => markOf(held.last).focus());
          await user.keyboard(" ");
          expect(markOf(held.last)).not.toBeChecked();
        },
      ],
      [
        "⌘C on the mark of the row marked last, whose keyup never comes",
        async (_user, held) => {
          act(() => markOf(held.last).focus());
          metaKeyDown(markOf(held.last), "c", "KeyC");
          await act(afterTask);
        },
      ],
      [
        "a press held 100 ms on the mark of the row marked last, whose click unticks it",
        async (_user, held) => {
          const mark = markOf(held.last);
          await pressFor100ms(mark, mark, "pointerup");
          expect(mark).not.toBeChecked();
        },
      ],
      [
        "a press on the mark of the row marked last that the engine cancels",
        async (_user, held) => {
          const mark = markOf(held.last);
          await pressFor100ms(mark, mark, "pointercancel");
        },
      ],
      [
        "a wheel over the focused mark of the row marked last",
        async (_user, held) => {
          const mark = markOf(held.last);
          act(() => mark.focus());
          act(() => {
            mark.dispatchEvent(new WheelEvent("wheel", { bubbles: true }));
          });
          await act(afterTask);
        },
      ],
      [
        "the focused mark of the row marked last taken out of the page with the engine's focusout (Chromium, WebKit)",
        async (_user, held) => {
          act(() => markOf(held.last).focus());
          restores.push(blurOnRemoval());
        },
      ],
      [
        "the focused mark of the row marked last taken out of the page with no focusout (Firefox)",
        async (_user, held) => {
          act(() => markOf(held.last).focus());
        },
      ],
      [
        "a window blur with the focus on the mark of the row marked last",
        async (_user, held) => {
          act(() => markOf(held.last).focus());
          act(() => {
            window.dispatchEvent(new Event("blur"));
          });
        },
      ],
    ];
    for (const [what, reader] of remembered) {
      test(`Remembered: ${what} while the bar is up is remembered, and the bar's going with that row owes the landing at the marked rows' place`, async () => {
        const user = userEvent.setup();
        const held = await heldSnooze(user);
        await reader(user, held);
        expect(screen.getByRole("toolbar", { name: "Selected rows" })).toBeInTheDocument();
        await held.letGo();
        expect(screen.queryByRole("toolbar", { name: "Selected rows" })).toBeNull();
        await landsOn(held.next);
      });
    }

    // The bar's Snooze is held over two rows. The reader's wheel over the remembered mark of
    // the row marked last scrolls the window past those rows and the row after them. Once the
    // write lands and the two rows go with the bar, the row after them takes the focus and is
    // shown whole by the least scroll, even if no row was in sight.
    test.each([
      ["a row after the place in sight", 6 * LAID_ROW_PX],
      ["no row in sight", 40 * LAID_ROW_PX],
    ] as const)(
      "Remembered: a wheel over the remembered mark of the row marked last that scrolls the window past it, with %s, still lands on the row after the acted rows",
      async (_sight, by) => {
        const user = userEvent.setup();
        const held = await heldSnooze(user);
        const mark = markOf(held.last);
        act(() => mark.focus());
        act(() => {
          mark.dispatchEvent(new WheelEvent("wheel", { bubbles: true }));
          window.scrollBy({ top: by });
        });
        await act(afterTask);
        expect(focusPlace()).toBe(`the mark of ${held.last}`);
        await held.letGo();
        expect(screen.queryByRole("toolbar", { name: "Selected rows" })).toBeNull();
        await landsOn(held.next);
        expect(shortRow(held.next).getBoundingClientRect().top).toBe(0);
      }
    );
  });
}

/** The id of the Inbox row `element` stands in, else its own name, for a focus a case reads. */
function focusedInboxRowOf(element: Element): string {
  return (
    element.closest<HTMLElement>("[data-inbox-row]")?.dataset.inboxRow ??
    element.getAttribute("aria-label") ??
    element.tagName
  );
}

// A press on a control the bar's running action holds in a marked row counts as the bar's, on
// a phone, where the drawer's cards each draw their ask's own Snooze and the bar's Snooze holds
// the marked cards' ones while its write is out (`snoozeMarkedCardsOnAPhone`). Here one press,
// held 100 ms as a hand holds it, on the upper marked card's held Snooze, and the engine leaves
// the focus on the body after it, as WebKit does after a click on a button. The press takes
// nothing but the hold, and the bar's pick stays the cause: once the write lands and the bar goes
// with the two cards, the focus goes where the pick alone puts it, on the card after them.
test("on a phone, a press held 100 ms on a marked card's held Snooze, which leaves the focus on the body, counts as the bar's, and the focus lands where the pick alone lands", async () => {
  expect(
    await snoozeMarkedCardsOnAPhone((_user, held) => pressFor100ms(held, null, "pointerup"))
  ).toBe("the row of ask-d");
});

describe("the approval mark", () => {
  const approved: ApprovalGateLine = {
    approval: { carries_version: null, latest_version: 1, state: "approved", version: 1 },
    artifact_id: "artifact-1",
    step: "spec",
  };
  const ask = issueAsk();
  const thread = replyRow("c1");
  const threadId = `reply:${thread.thread_id}`;
  const rows = [ask.id, threadId];

  function answerGatedRows(approval_gate?: ApprovalGateLine[]) {
    const gate = approval_gate === undefined ? {} : { approval_gate };
    const listedAsk = issueAsk(gate);
    const listedThread = replyRow(thread.thread_id, gate);
    const reads = [
      spyOn(api, "getInbox").mockResolvedValue([listedAsk]),
      spyOn(api, "listMyReplies").mockImplementation(async ({ state }) =>
        threadsAnswer(state === "inbox" ? [listedThread] : [])
      ),
      mockAskReads([ask]),
      mockIssueReads(),
      spyOn(api, "listComments").mockResolvedValue([]),
    ];
    return () => {
      for (const read of reads) read.mockRestore();
    };
  }

  function marksOf(id: string): string[] {
    return [...shortRow(id).querySelectorAll("[data-inbox-approval]")].map(
      (mark) => mark.textContent ?? ""
    );
  }

  test("each of the four row renderers draws one approval mark", async () => {
    const restore = answerGatedRows([approved]);
    const width = movableReadingPaneWidth(1440);
    const marks: string[][][] = [];
    try {
      for (const [px, pane] of [
        [1440, true],
        [1024, false],
        [1440, false],
      ] as const) {
        width.setWidth(px);
        const { unmount } = renderInbox("/", { pane });
        try {
          await waitFor(() => expect(rowIds()).toEqual(expect.arrayContaining(rows)));
          // The page uses AskShortRow and ThreadShortRow; the drawer uses
          // InboxCardRow and ThreadCardRow at either width.
          expect(shortRow(ask.id).querySelector("[data-inbox-row-head]") !== null).toBe(pane);
          expect(shortRow(threadId).querySelector("[data-inbox-thread-card]") !== null).toBe(!pane);
          marks.push(rows.map(marksOf));
        } finally {
          unmount();
        }
      }
      expect(marks).toEqual([
        [["Approved v1"], ["Approved v1"]],
        [["Approved v1"], ["Approved v1"]],
        [["Approved v1"], ["Approved v1"]],
      ]);
    } finally {
      width.restore();
      restore();
    }
  });

  test("a row whose entry carries no gate field draws no mark and no approval attribute", async () => {
    const restore = answerGatedRows();
    const { unmount } = renderInbox("/", { pane: false });
    try {
      await waitFor(() => expect(rowIds()).toEqual(expect.arrayContaining(rows)));
      for (const id of rows) {
        expect(marksOf(id), id).toEqual([]);
        expect(shortRow(id).textContent ?? "", id).not.toMatch(
          /Not requested|Approved v|Awaiting approval|Draft/
        );
      }
    } finally {
      unmount();
      restore();
    }
  });

  test("a step word this build does not know draws the state alone and is counted as the first step not approved", async () => {
    const restore = answerGatedRows([
      {
        approval: {
          carries_version: null,
          latest_version: 1,
          state: "awaiting",
          waiting_on: "human",
        },
        artifact_id: "artifact-9",
        step: "thresholds",
      },
      approved,
    ]);
    const { unmount } = renderInbox("/", { pane: false });
    try {
      await waitFor(() => expect(rowIds()).toEqual(expect.arrayContaining(rows)));
      expect(rows.map(marksOf)).toEqual([["Awaiting approval"], ["Awaiting approval"]]);
    } finally {
      unmount();
      restore();
    }
  });

  test("an issue read with no gate field leaves the issue page's one chip", async () => {
    const spec: Artifact = {
      ...specArtifact,
      approval: {
        carries_version: null,
        latest_version: 1,
        state: "awaiting",
        waiting_on: "human",
      },
    };
    const issue = { ...issueFixture, artifacts: [spec] };
    const projects: Project[] = [
      {
        created_at: "2026-09-09T00:00:00Z",
        gated_steps: ["criteria", "spec"],
        key: issue.project,
        name: "Core",
        open_asks: 0,
        proven_sessions: false,
      },
    ];
    const readProjects = spyOn(api, "listProjects").mockResolvedValue(projects);
    const readSources = spyOn(api, "listProjectArchitectureSources").mockResolvedValue([]);
    const client = new QueryClient({
      defaultOptions: { queries: { retry: false, staleTime: Number.POSITIVE_INFINITY } },
    });
    // The shell already knows the project gates both steps. The older issue read does not.
    client.setQueryData(projectsQuery().queryKey, projects);
    const view = render(
      <MemoryRouter>
        <QueryClientProvider client={client}>
          <MarginProvider>
            <IssueHeader
              documentArtifact={spec}
              isClosed={false}
              issue={issue}
              priorityWrite={idlePriorityWrite}
              state={stateForIssue(undefined, issue.key)}
            />
          </MarginProvider>
        </QueryClientProvider>
      </MemoryRouter>
    );
    try {
      const actions = within(await screen.findByTestId("issue-state-actions"));
      expect(actions.getAllByRole("button", { name: "Awaiting approval" })).toHaveLength(1);
      expect(actions.queryByTestId("issue-approval-steps")).toBeNull();
    } finally {
      view.unmount();
      client.clear();
      readProjects.mockRestore();
      readSources.mockRestore();
    }
  });
});

function threadsAnswer(rows: readonly MyReplyRow[]): MyRepliesResponse {
  return {
    as_of: "2026-10-12T02:00:00Z",
    limit: 0,
    offset: 0,
    rows: [...rows],
    total: rows.length,
  };
}

// happy-dom does not lay out or scroll the list. Model a 600 px box with 50 px rows and the
// list's 12 px gap, without importing any of the window's implementation to set it up.
const DISMISSED_ROW_PX = 50;
const DISMISSED_GAP_PX = 12;
const DISMISSED_STRIDE_PX = DISMISSED_ROW_PX + DISMISSED_GAP_PX;
const DISMISSED_BOX_PX = 600;

function dismissedThreads(count: number, from = 1): MyReplyRow[] {
  return Array.from({ length: count }, (_, index) =>
    replyRow(`d${from + index}`, { unread: false, unread_count: 0 })
  );
}

function dismissedId(n: number): string {
  return `reply:d${n}`;
}

function layDismissedRows(boxTestId: string, pageScroll: boolean): () => void {
  const realRect = Element.prototype.getBoundingClientRect;
  const boxSelector = `[data-testid="${boxTestId}"]`;
  const isBox = (element: Element) => element.getAttribute("data-testid") === boxTestId;
  const listIn = (box: Element) =>
    [...box.querySelectorAll("ul")].find((list) => list.querySelector("[data-inbox-row]") !== null);
  const rect = spyOn(Element.prototype, "getBoundingClientRect").mockImplementation(function (
    this: Element
  ) {
    if (isBox(this)) return new DOMRect(0, 0, 800, DISMISSED_BOX_PX);
    const box = this.closest<HTMLElement>(boxSelector);
    if (box === null) return realRect.call(this);
    const scrollTop = pageScroll ? window.scrollY : box.scrollTop;
    const row = this.closest("[data-inbox-row][data-index]");
    if (row !== null) {
      const top = Number(row.getAttribute("data-index")) * DISMISSED_STRIDE_PX;
      return new DOMRect(0, top - scrollTop, 800, DISMISSED_ROW_PX);
    }
    if (this === listIn(box)) return new DOMRect(0, -scrollTop, 800, 0);
    return realRect.call(this);
  });
  const sizes: Record<string, (element: HTMLElement) => number | undefined> = {
    clientHeight: (element) => (isBox(element) ? DISMISSED_BOX_PX : undefined),
    offsetHeight: (element) =>
      isBox(element)
        ? DISMISSED_BOX_PX
        : element.matches("[data-inbox-row][data-index]")
          ? DISMISSED_ROW_PX
          : undefined,
    offsetWidth: (element) => (isBox(element) ? 800 : undefined),
    scrollHeight: (element) => {
      const box =
        pageScroll && element === document.documentElement
          ? document.querySelector(boxSelector)
          : isBox(element)
            ? element
            : null;
      const list = box === null ? undefined : listIn(box);
      if (!list) return undefined;
      const drawn = list.querySelectorAll("[data-inbox-row][data-index]").length;
      const padding =
        (Number.parseFloat(list.style.paddingTop) || 0) +
        (Number.parseFloat(list.style.paddingBottom) || 0);
      return padding + Math.max(0, drawn * DISMISSED_STRIDE_PX - DISMISSED_GAP_PX);
    },
  };
  const descriptors = Object.entries(sizes).map(([name, measure]) => {
    const descriptor = Object.getOwnPropertyDescriptor(HTMLElement.prototype, name);
    Object.defineProperty(HTMLElement.prototype, name, {
      configurable: true,
      get(this: HTMLElement) {
        return measure(this) ?? descriptor?.get?.call(this) ?? 0;
      },
    });
    return { descriptor, name };
  });
  return () => {
    rect.mockRestore();
    for (const { descriptor, name } of descriptors) {
      if (descriptor) Object.defineProperty(HTMLElement.prototype, name, descriptor);
      else Reflect.deleteProperty(HTMLElement.prototype, name);
    }
  };
}

async function scrollDismissed(scroller: HTMLElement | Window, top: number): Promise<void> {
  act(() => {
    if (scroller instanceof HTMLElement) scroller.scrollTop = top;
    else scroller.scrollTo({ top });
    scroller.dispatchEvent(new Event("scroll"));
  });
  await endWindowScroll();
}

function DismissedDrawer() {
  const box = useRef<HTMLElement>(null);
  return (
    <aside aria-label="Inbox" aria-modal="true" data-testid="inbox-drawer" ref={box} role="dialog">
      <Inbox
        filter={{ show: "dismissed" }}
        keymapScope={DIALOG_SCOPE}
        pane={false}
        scroller={box}
      />
    </aside>
  );
}

function openDismissed(
  pages: () => readonly (readonly MyReplyRow[])[],
  where: "page" | "narrow page" | "phone page" | "drawer" = "page"
) {
  const pageScroll = where === "narrow page" || where === "phone page";
  const restoreViewport = pageScroll
    ? setInboxViewport({ height: DISMISSED_BOX_PX, width: where === "phone page" ? 390 : 1000 })
    : where === "page"
      ? widenToReadingPane()
      : undefined;
  const pageTop = window.scrollY;
  if (pageScroll) window.scrollTo({ top: 0 });
  const boxId = where === "drawer" ? "inbox-drawer" : "inbox-list";
  const restoreLayout = layDismissedRows(boxId, pageScroll);
  const listReplies = spyOn(api, "listMyReplies").mockImplementation(async ({ state, cursor }) => {
    if (state !== "dismissed") return threadsAnswer([]);
    const index = cursor === undefined ? 0 : Number(cursor.replace("page-", ""));
    const held = pages();
    const answer = threadsAnswer(held[index] ?? []);
    return index + 1 < held.length ? { ...answer, next_cursor: `page-${index + 1}` } : answer;
  });
  const reads = [
    spyOn(api, "getInbox").mockResolvedValue([]),
    mockIssueReads(),
    spyOn(api, "listComments").mockResolvedValue([]),
  ];
  const client = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  const view = render(
    <MemoryRouter initialEntries={[where === "drawer" ? "/agents" : "/?show=dismissed"]}>
      <QueryClientProvider client={client}>
        <KeymapProvider>
          <main>{where === "drawer" ? <DismissedDrawer /> : <Inbox />}</main>
        </KeymapProvider>
      </QueryClientProvider>
    </MemoryRouter>
  );
  return {
    box: () => screen.getByTestId(boxId),
    client,
    cursors: () =>
      listReplies.mock.calls.flatMap(([query]) =>
        query?.state === "dismissed" && query.cursor !== undefined ? [query.cursor] : []
      ),
    close: () => {
      view.unmount();
      client.clear();
      listReplies.mockRestore();
      for (const read of reads) read.mockRestore();
      restoreLayout();
      if (pageScroll) window.scrollTo({ top: pageTop });
      restoreViewport?.();
    },
  };
}

describe("the Dismissed window", () => {
  test.each(["page", "narrow page", "phone page"] as const)(
    "%s: Select all redraws an undrawn last mark wholly clear of the bar that stays",
    async (where) => {
      const phone = where === "phone page";
      const view = openDismissed(() => [dismissedThreads(80)], where);
      const user = userEvent.setup();
      try {
        await waitFor(() => expect(rowIds()).toContain(dismissedId(1)));
        const box = view.box();
        const scroller = where === "page" ? box : window;
        const marked = dismissedId(41);
        // Measure each screen passed on the way down, so the redraw lands against measured rows
        // rather than the window's estimates for rows it has never drawn.
        for (const passed of [8, 16, 24, 32]) {
          await scrollDismissed(scroller, passed * DISMISSED_STRIDE_PX);
        }
        await scrollDismissed(scroller, 40 * DISMISSED_STRIDE_PX - 400);
        await user.click(markOf(marked));
        await screen.findByText("1 selected");
        expect(markOf(marked)).toBeChecked();
        const bar = screen.getByRole("toolbar", { name: "Selected rows" });
        // The phone bar extends below the page's header clearance, as a wrapped bar does.
        bar.getBoundingClientRect = () =>
          phone ? new DOMRect(0, 56, 800, 450) : new DOMRect(0, DISMISSED_BOX_PX - 60, 800, 60);
        await scrollDismissed(scroller, 0);
        expect(rowIds()).not.toContain(marked);
        if (phone) {
          await user.click(within(bar).getByRole("button", { name: "More selection actions" }));
        }

        const selectAll = screen.getByRole("button", { name: "Select all" });
        act(() => selectAll.focus());
        await user.keyboard("{Enter}");
        await waitFor(() =>
          expect(
            scroller instanceof HTMLElement ? scroller.scrollTop : scroller.scrollY
          ).toBeGreaterThan(0)
        );
        // happy-dom does not deliver the scroll event for the window's drawing request.
        await scrollDismissed(
          scroller,
          scroller instanceof HTMLElement ? scroller.scrollTop : scroller.scrollY
        );
        await waitFor(() => expect(markOf(marked)).toHaveFocus());
        // Include the landing's microtask and the anchor's next pass in the final reading.
        await afterFrameAndTasks();
        expect(markOf(marked)).toHaveFocus();
        expect(markOf(marked)).toBeChecked();
        expect(within(bar).getByText("Every row selected")).toBeInTheDocument();
        expect(screen.getByRole("toolbar", { name: "Selected rows" })).toBe(bar);
        expect(screen.queryByRole("button", { name: "Select all" })).not.toBeInTheDocument();
        const mark = markOf(marked).getBoundingClientRect();
        expect(mark.top).toBeGreaterThanOrEqual(0);
        if (phone) expect(mark.top).toBeGreaterThanOrEqual(bar.getBoundingClientRect().bottom);
        else expect(mark.bottom).toBeLessThanOrEqual(bar.getBoundingClientRect().top);
      } finally {
        view.close();
      }
    }
  );

  test("a focused row the person scrolls out of the window is no loss: it goes, and the focus moves nowhere and nothing scrolls", async () => {
    const view = openDismissed(() => [dismissedThreads(60)]);
    try {
      await waitFor(() => expect(rowIds()).toContain(dismissedId(5)));
      expect(rowIds().length).toBeLessThan(60);
      const box = view.box();
      act(() => markOf(dismissedId(5)).focus());
      const moves = watchMoves();
      try {
        const top = 40 * DISMISSED_STRIDE_PX;
        await scrollDismissed(box, top);
        await afterFrameAndTasks();
        expect(rowIds()).not.toContain(dismissedId(5));
        expect(document.activeElement).toBe(document.body);
        expect(box.scrollTop).toBe(top);
        expect(moves.focused).toEqual([]);
        expect(moves.scrolled).toEqual([]);
      } finally {
        moves.restore();
      }
    } finally {
      view.close();
    }
  });

  test("in the drawer, a focused row scrolled out of the window leaves the focus on the drawer itself, with no scroll", async () => {
    const view = openDismissed(() => [dismissedThreads(60)], "drawer");
    try {
      await waitFor(() => expect(rowIds()).toContain(dismissedId(5)));
      expect(rowIds().length).toBeLessThan(60);
      const box = view.box();
      act(() => markOf(dismissedId(5)).focus());
      const moves = watchMoves();
      try {
        const top = 40 * DISMISSED_STRIDE_PX;
        await scrollDismissed(box, top);
        await afterFrameAndTasks();
        expect(rowIds()).not.toContain(dismissedId(5));
        expect(document.activeElement).toBe(box);
        expect(box.scrollTop).toBe(top);
        expect(moves.focused).toEqual([{ options: { preventScroll: true }, target: box }]);
        expect(moves.scrolled).toEqual([]);
      } finally {
        moves.restore();
      }
    } finally {
      view.close();
    }
  });

  test.each([
    { delta: 1, key: "j", where: "narrow page" },
    { delta: -1, key: "k", where: "drawer" },
  ] as const)("$where: $key steps from a windowed-out row", async ({ delta, key, where }) => {
    const view = openDismissed(() => [dismissedThreads(80)], where);
    const user = userEvent.setup();
    try {
      await waitFor(() => expect(rowIds()).toContain(dismissedId(1)));
      expect(selectedIds()).toEqual([]);
      const box = view.box();
      const scroller = where === "drawer" ? box : window;
      const origin = dismissedId(25);
      const target = dismissedId(25 + delta);
      await scrollDismissed(scroller, 22 * DISMISSED_STRIDE_PX);
      const mark = markOf(origin);
      act(() => mark.focus());
      expect(mark).toHaveFocus();

      const away = 68 * DISMISSED_STRIDE_PX;
      await scrollDismissed(scroller, away);
      expect(rowIds()).not.toContain(origin);
      expect(rowIds()).not.toContain(target);
      expect(document.activeElement).toBe(where === "drawer" ? box : document.body);
      expect(scroller instanceof HTMLElement ? scroller.scrollTop : scroller.scrollY).toBe(away);

      await user.keyboard(key);
      const requested = scroller instanceof HTMLElement ? scroller.scrollTop : scroller.scrollY;
      expect(requested).toBeLessThan(away);
      // happy-dom does not deliver the scroll event for the key's scroll request.
      await scrollDismissed(scroller, requested);
      expect(shortRow(target)).toHaveFocus();
      expect(selectedIds()).toEqual([]);
    } finally {
      view.close();
    }
  });

  test.each([
    "another control takes focus and blurs",
    "the origin leaves the loaded rows and returns",
    "the focused control blurs before scrolling",
  ] as const)("Dismissed roving starts at the first row when %s", async (change) => {
    const loaded = dismissedThreads(80);
    let held = loaded;
    const view = openDismissed(() => [held], "narrow page");
    const user = userEvent.setup();
    try {
      await waitFor(() => expect(rowIds()).toContain(dismissedId(1)));
      await scrollDismissed(window, 22 * DISMISSED_STRIDE_PX);
      const mark = markOf(dismissedId(25));
      act(() => mark.focus());
      expect(mark).toHaveFocus();
      if (change === "the focused control blurs before scrolling") {
        await act(async () => mark.blur());
        expect(document.activeElement).toBe(document.body);
      }

      const away = 68 * DISMISSED_STRIDE_PX;
      await scrollDismissed(window, away);
      expect(rowIds()).not.toContain(dismissedId(25));
      expect(document.activeElement).toBe(document.body);
      if (change === "another control takes focus and blurs") {
        await user.keyboard("f");
        const search = screen.getByRole("searchbox", { name: "Search asks" });
        expect(search).toHaveFocus();
        act(() => search.blur());
      } else if (change === "the origin leaves the loaded rows and returns") {
        const queryKey = dismissedThreadsQuery().queryKey;
        const list = view.box();
        held = loaded.filter((thread) => thread.thread_id !== "d25");
        await act(() => view.client.refetchQueries({ queryKey }));
        await waitFor(() =>
          expect(list.querySelector("[data-inbox-row]")).toHaveAttribute("aria-setsize", "79")
        );
        held = loaded;
        await act(() => view.client.refetchQueries({ queryKey }));
        await waitFor(() =>
          expect(list.querySelector("[data-inbox-row]")).toHaveAttribute("aria-setsize", "80")
        );
        expect(rowIds()).not.toContain(dismissedId(25));
      }
      expect(document.activeElement).toBe(document.body);

      await user.keyboard("j");
      await scrollDismissed(window, window.scrollY);
      expect(shortRow(dismissedId(1))).toHaveFocus();
    } finally {
      view.close();
    }
  });

  test("a row scrolled out of the window is drawn again when the person scrolls back", async () => {
    const view = openDismissed(() => [dismissedThreads(60)]);
    try {
      await waitFor(() => expect(rowIds()).toContain(dismissedId(5)));
      const first = rowIds();
      const box = view.box();
      await scrollDismissed(box, 40 * DISMISSED_STRIDE_PX);
      expect(rowIds()).not.toContain(dismissedId(5));
      await scrollDismissed(box, 0);
      expect(rowIds()).toEqual(first);
    } finally {
      view.close();
    }
  });

  test("a row another tab restores stays drawn in its place while it stays the row under the hand, the focus inside it and nothing scrolled, and once it is not the view draws it no more", async () => {
    let held = dismissedThreads(30);
    const view = openDismissed(() => [held]);
    const user = userEvent.setup();
    try {
      const id = dismissedId(3);
      await waitFor(() => expect(rowIds()).toContain(id));
      const before = rowIds();
      const mark = markOf(id);
      act(() => mark.focus());

      held = held.filter((thread) => thread.thread_id !== "d3");
      await act(() => view.client.refetchQueries({ queryKey: dismissedThreadsQuery().queryKey }));
      await afterFrameAndTasks();
      expect(rowIds()).toEqual(before);
      expect(document.activeElement).toBe(mark);
      expect(view.box().scrollTop).toBe(0);

      const next = markOf(dismissedId(4));
      for (let pressed = 0; pressed < 20 && document.activeElement !== next; pressed += 1) {
        await user.tab();
        if (document.activeElement !== next) expect(rowIds()).toContain(id);
      }
      expect(document.activeElement).toBe(next);
      await waitFor(() => expect(rowIds()).not.toContain(id));
      expect(rowIds()).toEqual(
        held.slice(0, rowIds().length).map((row) => `reply:${row.thread_id}`)
      );
    } finally {
      view.close();
    }
  });

  test("`j` from the row in hand at the window's end draws the next row and brings it into view", async () => {
    const view = openDismissed(() => [dismissedThreads(40)]);
    const user = userEvent.setup();
    try {
      await waitFor(() => expect(rowIds()).toContain(dismissedId(1)));
      await endWindowScroll();
      const drawn = rowIds();
      expect(drawn.length).toBeLessThan(40);
      const end = drawn.at(-1) ?? "";
      const after = dismissedId(Number(end.slice("reply:d".length)) + 1);
      await user.click(shortRow(end));
      await waitFor(() => expect(selectedIds()).toEqual([end]));
      expect(rowIds()).not.toContain(after);

      await user.keyboard("j");
      const box = view.box();
      await waitFor(() => expect(box.scrollTop).toBeGreaterThan(0));
      // Report the scroll like a browser; happy-dom does not send the event itself.
      act(() => box.dispatchEvent(new Event("scroll")));
      await endWindowScroll();
      await waitFor(() => expect(selectedIds()).toEqual([after]));
      const row = shortRow(after).getBoundingClientRect();
      expect(row.top).toBeGreaterThanOrEqual(0);
      expect(row.bottom).toBeLessThanOrEqual(DISMISSED_BOX_PX);
    } finally {
      view.close();
    }
  });

  test.each([
    "focus moves to search",
    "the target leaves",
    "the origin leaves the window",
  ] as const)("an undrawn drawer step when %s", async (change) => {
    const loaded = dismissedThreads(60);
    let held = loaded;
    const view = openDismissed(() => [held], "drawer");
    const user = userEvent.setup();
    try {
      await waitFor(() => expect(rowIds()).toContain(dismissedId(1)));
      await endWindowScroll();
      const drawn = rowIds();
      const originId = drawn.at(-1) ?? "";
      const target = dismissedId(drawn.length + 1);
      const origin = shortRow(originId);
      const box = view.box();
      const queryKey = dismissedThreadsQuery().queryKey;
      expect(rowIds()).not.toContain(target);
      act(() => origin.focus());
      await user.keyboard("j");
      const assigned = box.scrollTop;
      // happy-dom does not deliver the scroll event until this test sends it.
      expect(assigned).toBeGreaterThan(0);
      expect(rowIds()).not.toContain(target);
      expect(origin).toHaveFocus();

      const search = screen.getByRole("searchbox", { name: "Search asks" });
      if (change === "focus moves to search") {
        act(() => search.focus());
        expect(search).toHaveFocus();
      } else if (change === "the target leaves") {
        held = loaded.filter((item) => `reply:${item.thread_id}` !== target);
        await act(() => view.client.refetchQueries({ queryKey }));
        await waitFor(() => expect(origin).toHaveAttribute("aria-setsize", "59"));
        held = loaded;
        await act(() => view.client.refetchQueries({ queryKey }));
        await waitFor(() => expect(origin).toHaveAttribute("aria-setsize", "60"));
      } else {
        // A live read moves the focused row down, outside the window but still loaded.
        const moved = loaded[drawn.length - 1];
        if (moved === undefined) throw new Error("the origin must be in the loaded rows");
        held = [...loaded.filter((item) => item !== moved), moved];
        await act(() => view.client.refetchQueries({ queryKey }));
        await waitFor(() => expect(rowIds()).not.toContain(originId));
      }

      await scrollDismissed(box, assigned);
      if (change === "the origin leaves the window") {
        expect(shortRow(target)).toHaveAttribute("aria-setsize", "60");
        expect(shortRow(target)).toHaveFocus();
      } else {
        expect(rowIds()).toContain(target);
        expect(shortRow(target)).not.toHaveFocus();
        expect(change === "focus moves to search" ? search : origin).toHaveFocus();
      }
    } finally {
      view.close();
    }
  });

  test("a scroll that brings the window to the end of the loaded rows reads the next page once, with the first page's cursor", async () => {
    const view = openDismissed(() => [dismissedThreads(40), dismissedThreads(40, 41)]);
    try {
      await waitFor(() => expect(rowIds()).toContain(dismissedId(1)));
      await endWindowScroll();
      expect(view.cursors()).toEqual([]);
      const box = view.box();
      const loadedEnd = 40 * DISMISSED_STRIDE_PX - DISMISSED_GAP_PX;
      await scrollDismissed(box, loadedEnd - DISMISSED_BOX_PX);
      await afterFrameAndTasks();
      expect(view.cursors()).toEqual(["page-1"]);
      await scrollDismissed(box, loadedEnd);
      await waitFor(() => expect(rowIds()).toContain(dismissedId(50)));
      expect(view.cursors()).toEqual(["page-1"]);
    } finally {
      view.close();
    }
  });

  // The selection bar's hand-off reads every row the Dismissed view holds, the rows its window has
  // not drawn included, as its selection covers them (`MarkedList`'s `order`), and the window draws
  // the row marked last where it has not (`drawRow`). So the focus lands on that row's mark, out of
  // sight or not, where a hand-off that read only the drawn rows would land on another row's mark.
  test("Clear selection, with the row marked last scrolled out of the window, has the window draw that row and lands the focus on its mark", async () => {
    const view = openDismissed(() => [dismissedThreads(60)]);
    const user = userEvent.setup();
    try {
      const marked = dismissedId(5);
      await waitFor(() => expect(rowIds()).toContain(marked));
      await user.click(markOf(marked));
      await screen.findByText("1 selected");
      const box = view.box();
      const away = 40 * DISMISSED_STRIDE_PX;
      await scrollDismissed(box, away);
      expect(rowIds()).not.toContain(marked);

      await user.click(screen.getByRole("button", { name: "Clear selection" }));
      // The landing waits for the foot's own pass, then asks the window to draw the row.
      await waitFor(() => expect(box.scrollTop).toBeLessThan(away));
      // happy-dom does not deliver the scroll event for the window's scroll request.
      await scrollDismissed(box, box.scrollTop);
      await waitFor(() => expect(markOf(marked)).toHaveFocus());
      const mark = markOf(marked).getBoundingClientRect();
      expect(mark.top).toBeGreaterThanOrEqual(0);
      expect(mark.bottom).toBeLessThanOrEqual(DISMISSED_BOX_PX);
    } finally {
      view.close();
    }
  });

  // A Move to Inbox names its row until the list no longer holds it, drawn or not. Pointer motion
  // holds the old read after Dispatch takes the row. The selection may already name the next row,
  // but neither it nor the bar may draw or scroll to that destination before the acted row goes.
  // Once the pointer rests, the bar draws the named destination and focuses the row, not its mark.
  // An unticked last mark does not replace the action's destination.
  test("Move to Inbox with an unticked last mark waits for its undrawn row to leave the motion-held list before drawing and focusing the row after it", async () => {
    let held = dismissedThreads(60);
    const view = openDismissed(() => [held]);
    const answer = Promise.withResolvers<{ dismissed: number }>();
    const moved = answerInboxDismisses().mockImplementation(async (body) => {
      const taken = await answer.promise;
      const named = new Set(body.threads);
      held = held.filter((thread) => !named.has(`reply:${thread.thread_id}`));
      return taken;
    });
    const user = userEvent.setup();
    try {
      const marked = dismissedId(5);
      const destination = dismissedId(6);
      const lastUnticked = dismissedId(3);
      await waitFor(() => expect(rowIds()).toContain(marked));
      await user.click(markOf(marked));
      await user.click(markOf(lastUnticked));
      await screen.findByText("2 selected");
      await user.click(markOf(lastUnticked));
      await screen.findByText("1 selected");
      const box = view.box();
      const away = 40 * DISMISSED_STRIDE_PX;
      await scrollDismissed(box, away);
      expect(rowIds()).not.toContain(marked);
      expect(rowIds()).not.toContain(destination);
      const loaded = () => document.querySelector("[data-inbox-row]")?.getAttribute("aria-setsize");
      expect(loaded()).toBe("60");

      travel();
      // A move every 50 ms, well inside the motion hold's settle time however long a render
      // between two of them takes: the earlier timer runs first once that render ends.
      const travelling = setInterval(travel, 50);
      try {
        const move = screen.getByRole("button", { name: "Move to Inbox selected threads" });
        act(() => move.focus());
        await user.keyboard("{Enter}");
        await waitFor(() => expect(moved).toHaveBeenCalledTimes(1));
        expect(moved.mock.calls[0]?.[0]).toEqual({ restore: true, threads: [marked] });
        const stop = screen.getByTestId("inbox-list");
        await waitFor(() => expect(stop).toHaveFocus());
        await act(async () => {
          answer.resolve({ dismissed: 1 });
          await answer.promise;
        });
        await afterFrameAndTasks();
        await afterFrameAndTasks();
        // Dispatch took the move, and the read the hold keeps still holds the row.
        expect(loaded()).toBe("60");
        expect(stop).toHaveFocus();
        expect(box.scrollTop).toBe(away);
        expect(rowIds()).not.toContain(destination);
      } finally {
        clearInterval(travelling);
      }

      rest();
      await waitFor(() => expect(loaded()).toBe("59"));
      await waitFor(() => expect(box.scrollTop).toBeLessThan(away));
      // happy-dom does not deliver the scroll event for the bar's drawing request.
      await scrollDismissed(box, box.scrollTop);
      const landing = shortRow(destination);
      await waitFor(() => expect(landing).toHaveFocus());
      expect(selectedIds()).toEqual([destination]);
      expect(markOf(destination)).not.toHaveFocus();
      expect(rowIds()).not.toContain(marked);
      const shown = landing.getBoundingClientRect();
      expect(shown.top).toBeGreaterThanOrEqual(0);
      expect(shown.bottom).toBeLessThanOrEqual(DISMISSED_BOX_PX);
    } finally {
      view.close();
    }
  });

  // Beside the list, the reader's Move to Inbox of the Dismissed view's last row from the reading
  // column's head takes the row and the column away and leaves no row and no column stop. The loss
  // is the reader's, so the focus goes to the list's own stop (`focusEmptyList`), never to the
  // body.
  test("Move to Inbox of the last row from the reading column's head puts the focus on the list's own stop", async () => {
    const view = openDismissed(() => [dismissedThreads(1)]);
    const answer = Promise.withResolvers<{ dismissed: number }>();
    answerInboxDismisses().mockReturnValue(answer.promise);
    const user = userEvent.setup();
    try {
      const only = dismissedId(1);
      await waitFor(() => expect(rowIds()).toEqual([only]));
      await user.click(shortRow(only));
      await waitFor(() => expect(selectedIds()).toEqual([only]));
      const pane = within(await screen.findByTestId("inbox-pane"));
      await user.click(pane.getByRole("button", { name: /^Move to Inbox: / }));
      await waitFor(() => expect(rowIds()).toEqual([]));
      await afterFrameAndTasks();
      expect(screen.queryByTestId("inbox-pane")).toBeNull();
      expect(document.activeElement).toBe(screen.getByTestId("inbox-list"));
    } finally {
      await act(async () => {
        answer.resolve({ dismissed: 1 });
      });
      view.close();
    }
  });
});
