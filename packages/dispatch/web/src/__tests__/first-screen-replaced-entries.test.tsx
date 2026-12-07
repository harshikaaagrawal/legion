import { beforeAll, expect, jest, type Mock, spyOn, test } from "bun:test";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, render, screen, waitFor, within } from "@testing-library/react";
import type { ReactNode } from "react";
import { BrowserRouter, type NavigateFunction, useNavigate } from "react-router-dom";

import { ApiError, api } from "../api/client";
import { liveSocketFor } from "../api/live-socket";
import type { Agent, Comment, IssueDetails, MessageRead, MyReplyThreadRow } from "../api/types";
import { AuthGate } from "../app";
import { DocumentRuntime } from "../features/doc/runtime";
import { comment, issue, specArtifact } from "../features/margin/margin-fixture";
import { replyRow } from "../features/threads/replies-fixture";
import { LIVE_FRONT, LIVE_TURN_CONTENT } from "../lib/browser-timing-live";
import {
  FIRST_SCREEN_TARGETS,
  identifyBrowserUser,
  observeBrowserTimings,
} from "../lib/browser-timings";
import type * as rum from "../lib/rum";
import { TIMING_MARK } from "../lib/timing-contract";
import { fakeDocumentRuntime } from "./document-runtime";
import { realClock } from "./fake-clock";
import { elementPaint, elementTimingObserver, spyOnRum } from "./first-screen-timing";
import { type GraphNode, graphNode } from "./graph-fixture";
import { answerIssuePageReads } from "./issue-page-reads";
import { installFakeLiveSockets } from "./live-socket-harness";
import { messageCorrectionFields } from "./message-fixture";
import { answerAgentStates } from "./send-answers";
// The live view's page, the issue page and the margin are lazy parts of the shell. They load with
// the file, so no row waits for their first compile or sees it land outside `act`.
import "../features/agent-view/AgentConversationPage";
import "../features/issue-page/IssuePage";
import "../features/margin/Margin";
import { warmMarkdownRenderer } from "../features/refs/markdown-engine";

// A page's first screen is timed from the start of the navigation that opened it. Some entries
// replace their own address before their page draws, and a replaced address is still the same
// navigation for the person:
//
// - The Agent workspace address (`/agents/workspace`) replaces itself with the live view's in a
//   layout effect, before or after the app starts the workspace's visit. In the two rows that
//   open `/agents/workspace` no right pane is stored, so the workspace knows its session in its
//   first commit and replaces the address before the app starts the workspace's visit.
// - An issue item's link replaces itself once the item is read: an anchored comment's link with
//   its document's address, a short id's link with the whole id, and the link of an item under
//   another issue's key with the owner issue's address (`features/issue/useItemLanding.ts`).
// - `/replies` replaces itself with the Inbox's Reply rows.
//
// The page each one lands on is timed from the load or the press that opened the entry, and sends
// one first-screen mark. Only a replace hands the start on, and a new press wins over it. Back, and
// a push that no press made, take nothing from the page they leave.

beforeAll(async () => {
  await warmMarkdownRenderer();
});

const LOGIN = "alice";
const SESSION = "01a0e090-4848-7473-acc5-fc96e6a646d3";
const LIVE_PATH = `/agents/${SESSION}/live`;
const OPEN_KEY = `dispatch.agents.open:${LOGIN}`;
const LAST_LIVE_KEY = `dispatch.agents.last-live:${LOGIN}`;

/** The issue that owns `ownedComment`, which a link under CORE-1's key names. */
const owner: IssueDetails = {
  ...issue,
  artifacts: [{ ...specArtifact, id: "artifact-2", issue_key: "CORE-2", ref_key: "CORE-2/spec" }],
  key: "CORE-2",
  number: 2,
  primary_artifact_id: "artifact-2",
  title: "Own the comment",
};

/** The whole id of `wholeComment`, and the short form a link can write it in. */
const WHOLE_ID = "4c9f3e12-1111-4222-8333-444444444444";
const SHORT_ID = "4c9f3e12";
/** A comment of CORE-1 with no anchor: its link lands on its Conversation turn. */
const wholeComment: Comment = { ...comment, anchor: null, id: WHOLE_ID };

/** A comment of CORE-2 with no anchor. */
const ownedComment: Comment = { ...comment, anchor: null, id: "comment-2", issue_key: "CORE-2" };

const agent: Agent = {
  capabilities: ["aside", "btw", "steer"],
  dir: "/workspaces/legion",
  host: "planner-host",
  last_activity: null,
  last_seen: Date.now(),
  machine_id: "planner-host",
  open_asks: 0,
  roles: [],
  session_id: SESSION,
  state: "running",
  title: "Planner",
};

/** A second session the workspace can hold open beside `agent`. */
const reviewer: Agent = {
  ...agent,
  session_id: "01a0e090-5959-7473-acc5-fc96e6a646d4",
  title: "Reviewer",
};

const conversation: MessageRead[] = [
  {
    message: {
      ...messageCorrectionFields(),
      author: { id: LOGIN, kind: "user" },
      body: "Where is the dashboard?",
      broadcast_id: null,
      created_at: "2026-09-27T21:16:15Z",
      deliveries: [],
      id: "m1",
      in_reply_to: null,
      issue_key: null,
      reply_block: null,
      target: `session:${SESSION}`,
    },
    replies: [
      {
        ...messageCorrectionFields(),
        author: { id: SESSION, kind: "session" },
        body: "Done: it is at /dash.",
        broadcast_id: null,
        created_at: "2026-09-27T21:20:28Z",
        deliveries: [],
        id: "r1",
        in_reply_to: "m1",
        issue_key: null,
        reply_block: null,
        target: `session:${SESSION}`,
      },
    ],
  },
];

/** What the server holds for a row beyond the shell's own reads. */
interface Held {
  /** The sessions Dispatch lists and the workspace holds open, in order: `agent` alone unless a
   *  row names more. */
  readonly agents?: readonly Agent[];
  /** The comments `GET /api/v1/comments/{id}` answers. */
  readonly comments?: readonly Comment[];
  /** The node `GET /api/v1/references` answers for a reference that writes an id short. */
  readonly resolved?: { readonly reference: string; readonly node: GraphNode };
  /** The person's unread Reply rows (`GET /api/v1/me/replies`). */
  readonly replies?: readonly MyReplyThreadRow[];
}

interface TimedShell {
  readonly mark: Mock<typeof rum.rumMark>;
  readonly startView: Mock<typeof rum.startRumView>;
  /** Delivers Chromium's Element Timing entry for `element`, painted at `renderTime`. */
  readonly paint: (element: Element, renderTime: number) => void;
  /** A push of `to` through the router's own navigate: a navigation that no press made. */
  readonly navigate: (to: string) => void;
}

/** Hands the row the router's navigate, as a page's own code calls it. */
function RouterHandle({ hand }: { hand: (navigate: NavigateFunction) => void }): ReactNode {
  hand(useNavigate());
  return null;
}

/**
 * Runs `body` against the real shell under `BrowserRouter`, loaded at `at` in this tab, with the
 * sessions of `held.agents` (else `agent`) open in the workspace, the issues `issue` and `owner`,
 * what else `held` names, and RUM tracking on. Each row starts a page with
 * `observeBrowserTimings`, at `at` and with its real window listeners, as `main.tsx` does before
 * the first render: the page's first visit is the row's first visit, in whatever order rows run.
 * Every timer is on the fake clock, so the first-screen watcher's 15 s limit counts no real time.
 */
async function onTimedShell(
  at: string,
  body: (shell: TimedShell) => Promise<void>,
  held: Held = {}
) {
  const originalURL = location.href;
  const elementTiming = elementTimingObserver();
  const matchMedia = window.matchMedia;
  const liveViewsReport = window.__dispatchLiveViews;
  const sockets = installFakeLiveSockets();
  const spies: { mockRestore: () => void }[] = [];
  const listeners: Parameters<typeof window.addEventListener>[] = [];
  let queryClient: QueryClient | undefined;

  jest.useFakeTimers();
  try {
    // The first answer of this page load: the load is still the first visit.
    const rumSpies = spyOnRum("navigation");
    const { mark, startView } = rumSpies;
    spies.push(
      rumSpies,
      spyOn(api, "whoAmI").mockResolvedValue({ event_head: "0", kind: "user", login: LOGIN }),
      spyOn(api, "getCredentialPending").mockResolvedValue(null),
      spyOn(api, "getInbox").mockResolvedValue([]),
      spyOn(api, "getMyAgentState").mockResolvedValue({}),
      spyOn(api, "getMyState").mockResolvedValue({}),
      spyOn(api, "listAgentMessages").mockResolvedValue(conversation),
      spyOn(api, "listAgents").mockResolvedValue([...(held.agents ?? [agent])]),
      spyOn(api, "listIssues").mockResolvedValue([]),
      spyOn(api, "listMyReplies").mockImplementation(async (query) => ({
        as_of: "2026-10-12T00:00:00Z",
        limit: query.limit ?? 0,
        offset: 0,
        rows: [...(held.replies ?? [])],
        total: held.replies?.length ?? 0,
      })),
      spyOn(api, "listProjects").mockResolvedValue([]),
      // The front live view marks the session's reply read.
      answerAgentStates().mockImplementation(async (_session, input) => ({
        read_through: input.read_through ?? undefined,
        unread_replies: 0,
      })),
      // An issue page's own reads: the issue, and its Conversation's lists, each empty.
      spyOn(api, "getIssue").mockImplementation(async (key) => {
        const found = [issue, owner].find((each) => each.key === key);
        if (found === undefined) throw new Error(`no row holds the issue ${key}`);
        return found;
      }),
      spyOn(api, "getIssueEvents").mockResolvedValue([]),
      spyOn(api, "getIssueSubscribers").mockResolvedValue([]),
      spyOn(api, "listComments").mockResolvedValue([]),
      spyOn(api, "listHandoffs").mockResolvedValue([]),
      spyOn(api, "listIssueAsks").mockResolvedValue([]),
      spyOn(api, "listIssueAskThreads").mockResolvedValue([]),
      spyOn(api, "listIssueMessages").mockResolvedValue([]),
      spyOn(api, "getComment").mockImplementation(async (id) => {
        const found = held.comments?.find((each) => each.id === id);
        if (found === undefined) {
          throw new ApiError(404, { code: "COMMENT_NOT_FOUND", error: `no comment ${id}` });
        }
        return { comment: found, replies: [] };
      })
    );
    const { resolved } = held;
    answerIssuePageReads(
      (id) => [issue, owner].flatMap((each) => each.artifacts ?? []).find((each) => each.id === id),
      (reference) => (reference === resolved?.reference ? resolved.node : undefined)
    );
    // A desktop window: no media query of the shell matches, so the sidebar is the rail.
    window.matchMedia = ((query: string) =>
      ({
        addEventListener: () => {},
        addListener: () => {},
        dispatchEvent: () => true,
        matches: false,
        media: query,
        onchange: null,
        removeEventListener: () => {},
        removeListener: () => {},
      }) as MediaQueryList) as typeof window.matchMedia;
    elementTiming.install();
    window.sessionStorage.setItem(
      OPEN_KEY,
      JSON.stringify((held.agents ?? [agent]).map((each) => each.session_id))
    );
    history.replaceState(null, "", at);

    const addListener = window.addEventListener.bind(window);
    const listen = spyOn(window, "addEventListener").mockImplementation(
      (...args: Parameters<typeof window.addEventListener>) => {
        listeners.push(args);
        addListener(...args);
      }
    );
    try {
      observeBrowserTimings();
    } finally {
      listen.mockRestore();
    }

    queryClient = new QueryClient({
      defaultOptions: { queries: { gcTime: 0, retry: false, staleTime: Number.POSITIVE_INFINITY } },
    });
    let navigate: NavigateFunction | undefined;
    // The shell gives a document no runtime of its own; this one connects to nothing.
    const documents = fakeDocumentRuntime();
    render(
      <QueryClientProvider client={queryClient}>
        <DocumentRuntime.Provider value={documents.runtime}>
          <BrowserRouter>
            <AuthGate />
            <RouterHandle
              hand={(next) => {
                navigate = next;
              }}
            />
          </BrowserRouter>
        </DocumentRuntime.Provider>
      </QueryClientProvider>
    );

    await body({
      mark,
      navigate: (to) => {
        if (navigate === undefined) throw new Error("the router has not drawn");
        void navigate(to);
      },
      paint: (element, renderTime) => {
        // The entry arrives after its paint.
        const now = spyOn(performance, "now").mockReturnValue(renderTime + 10);
        try {
          elementTiming.emit([elementPaint(element, renderTime)]);
        } finally {
          now.mockRestore();
        }
      },
      startView,
    });
  } finally {
    cleanup();
    if (queryClient !== undefined) liveSocketFor(queryClient).close();
    identifyBrowserUser(undefined);
    for (const args of listeners) window.removeEventListener(...args);
    realClock();
    for (const spy of spies.splice(0)) spy.mockRestore();
    sockets.restore();
    window.matchMedia = matchMedia;
    elementTiming.restore();
    window.sessionStorage.removeItem(OPEN_KEY);
    window.sessionStorage.removeItem(LAST_LIVE_KEY);
    window.__dispatchLiveViews = liveViewsReport;
    history.replaceState(null, "", originalURL);
  }
}

function firstScreenMarks(mark: TimedShell["mark"]) {
  return mark.mock.calls.filter(([name]) => name === TIMING_MARK.firstScreen);
}

/** The first element `selector` finds, once one is drawn. */
async function drawn(selector: string): Promise<Element> {
  return waitFor(() => {
    const element = document.querySelector(selector);
    expect(element).not.toBeNull();
    return element as Element;
  });
}

/** The front live view's drawn turn, once the address is the live view's. */
async function liveContent(): Promise<Element> {
  const content = await drawn(FIRST_SCREEN_TARGETS.live);
  expect(location.pathname).toBe(LIVE_PATH);
  return content;
}

/** The title of `landed`'s issue page, once the address is `address`: the issue page's
 *  first-screen target (`FIRST_SCREEN_TARGETS.issue` in lib/browser-timings.ts). */
async function issueTitle(landed: IssueDetails, address: string): Promise<Element> {
  const title = await waitFor(() => {
    const main = document.getElementById("main-content");
    expect(main).not.toBeNull();
    return within(main as HTMLElement).getByRole("heading", { level: 1, name: landed.title });
  });
  expect(`${location.pathname}${location.search}`).toBe(address);
  return title;
}

/** The time of the Inbox's first row: the Inbox's first-screen target. */
function inboxContent(): Promise<Element> {
  return drawn(FIRST_SCREEN_TARGETS.inbox);
}

/** A press of `link` at `pressedAt`, as the window's capture listener records a trusted one. */
async function press(link: Element, pressedAt: number): Promise<void> {
  const event = new MouseEvent("click", { bubbles: true, button: 0, cancelable: true });
  Object.defineProperty(event, "isTrusted", { value: true });
  Object.defineProperty(event, "timeStamp", { value: pressedAt });
  // The page the press opens reads at once: those reads answer inside `act`.
  await act(async () => {
    link.dispatchEvent(event);
  });
}

async function workspaceLink(): Promise<Element> {
  const sidebar = await screen.findByRole("navigation", { name: "Navigation" });
  return within(sidebar).findByRole("link", { name: "Agent workspace" });
}

test("a load of the Agent workspace address times the live view from the load", async () => {
  await onTimedShell("/agents/workspace", async ({ mark, paint, startView }) => {
    const content = await liveContent();
    expect(startView).toHaveBeenLastCalledWith("/agents/:sessionId/live");
    expect(firstScreenMarks(mark)).toEqual([]);

    paint(content, 640);

    expect(firstScreenMarks(mark)).toEqual([
      [TIMING_MARK.firstScreen, { duration_ms: 640 - 0, render_source: "element" }],
    ]);
  });
});

test("a press of the sidebar's Agent workspace link times the live view from the press", async () => {
  await onTimedShell("/", async ({ mark, paint }) => {
    const link = await workspaceLink();
    const pressedAt = 2_000;
    await press(link, pressedAt);
    const content = await liveContent();
    expect(firstScreenMarks(mark)).toEqual([]);

    paint(content, pressedAt + 90);

    expect(firstScreenMarks(mark)).toEqual([
      [TIMING_MARK.firstScreen, { duration_ms: 90, render_source: "element" }],
    ]);
  });
});

// The workspace opens an agent from its column by replacing the address, and the press made that
// navigation: the page it opens is timed from the press, not from the start the replaced live view
// still waits from.
test("a press that replaces the address times the page it opens from the press", async () => {
  await onTimedShell(
    LIVE_PATH,
    async ({ mark, paint }) => {
      // The load's live view waits for its first screen from the load.
      await liveContent();
      const column = within(await screen.findByTestId("open-agents-column"));
      const pressedAt = 3_000;
      await press(await column.findByRole("link", { name: reviewer.title }), pressedAt);
      const content = await drawn(
        `#main-content ${LIVE_FRONT}[data-session-id="${reviewer.session_id}"] ${LIVE_TURN_CONTENT}`
      );
      expect(location.pathname).toBe(`/agents/${reviewer.session_id}/live`);
      expect(firstScreenMarks(mark)).toEqual([]);

      paint(content, pressedAt + 110);

      expect(firstScreenMarks(mark)).toEqual([
        [TIMING_MARK.firstScreen, { duration_ms: 110, render_source: "element" }],
      ]);
    },
    { agents: [agent, reviewer] }
  );
});

test("a load of an anchored comment's link times its document's issue page from the load", async () => {
  await onTimedShell(
    `/issues/CORE-1/comments/${comment.id}`,
    async ({ mark, paint, startView }) => {
      const title = await issueTitle(issue, `/issues/CORE-1/spec?comment=${comment.id}`);
      expect(startView).toHaveBeenLastCalledWith("/issues/:key/*");
      expect(firstScreenMarks(mark)).toEqual([]);

      paint(title, 480);

      expect(firstScreenMarks(mark)).toEqual([
        [
          TIMING_MARK.firstScreen,
          { duration_ms: 480 - 0, issue_key: "CORE-1", render_source: "element" },
        ],
      ]);
    },
    { comments: [comment] }
  );
});

test("a load of a link that writes an item's id short times the item's issue page from the load", async () => {
  await onTimedShell(
    `/issues/CORE-1/comments/${SHORT_ID}`,
    async ({ mark, paint, startView }) => {
      const title = await issueTitle(issue, `/issues/CORE-1/comments/${WHOLE_ID}`);
      expect(startView).toHaveBeenLastCalledWith("/issues/:key/*");
      expect(firstScreenMarks(mark)).toEqual([]);

      paint(title, 520);

      expect(firstScreenMarks(mark)).toEqual([
        [
          TIMING_MARK.firstScreen,
          { duration_ms: 520 - 0, issue_key: "CORE-1", render_source: "element" },
        ],
      ]);
    },
    {
      comments: [wholeComment],
      resolved: {
        node: graphNode({
          id: WHOLE_ID,
          kind: "comment",
          ref: `dispatch://CORE-1/comment/${WHOLE_ID}`,
        }),
        reference: `dispatch://CORE-1/comment/${SHORT_ID}`,
      },
    }
  );
});

test("a load of an item's link under another issue's key times the owner issue's page from the load", async () => {
  await onTimedShell(
    `/issues/CORE-1/comments/${ownedComment.id}`,
    async ({ mark, paint, startView }) => {
      const title = await issueTitle(owner, `/issues/CORE-2/comments/${ownedComment.id}`);
      expect(startView).toHaveBeenLastCalledWith("/issues/:key/*");
      expect(firstScreenMarks(mark)).toEqual([]);

      paint(title, 560);

      expect(firstScreenMarks(mark)).toEqual([
        [
          TIMING_MARK.firstScreen,
          { duration_ms: 560 - 0, issue_key: "CORE-2", render_source: "element" },
        ],
      ]);
    },
    { comments: [ownedComment] }
  );
});

test("a load of the old Replies address times the Inbox's Reply rows from the load", async () => {
  await onTimedShell(
    "/replies",
    async ({ mark, paint, startView }) => {
      const content = await inboxContent();
      expect(`${location.pathname}${location.search}`).toBe("/?type=reply");
      expect(startView).toHaveBeenLastCalledWith("/");
      expect(firstScreenMarks(mark)).toEqual([]);

      paint(content, 300);

      expect(firstScreenMarks(mark)).toEqual([
        [TIMING_MARK.firstScreen, { duration_ms: 300 - 0, render_source: "element" }],
      ]);
    },
    { replies: [replyRow(comment.id)] }
  );
});

// `<Navigate replace>` replaces the address in an effect, and React draws the page it names in a
// later task, so the browser can draw a frame between the two. That frame finds the address
// moved and stops the first-screen watcher of the visit it replaced. The Inbox still takes the
// start that visit waited from.
test("a frame between the Replies address's replace and the Inbox's draw keeps the load's start", async () => {
  const pending = new Map<number, FrameRequestCallback>();
  const requestFrame = globalThis.requestAnimationFrame.bind(globalThis);
  const cancelFrame = globalThis.cancelAnimationFrame.bind(globalThis);
  const request = spyOn(globalThis, "requestAnimationFrame").mockImplementation((callback) => {
    const id = requestFrame((at) => {
      pending.delete(id);
      callback(at);
    });
    pending.set(id, callback);
    return id;
  });
  const cancel = spyOn(globalThis, "cancelAnimationFrame").mockImplementation((id) => {
    pending.delete(id);
    cancelFrame(id);
  });
  let framesBetween = 0;
  const replaceState = history.replaceState.bind(history);
  const replace = spyOn(history, "replaceState").mockImplementation((...args) => {
    const from = location.pathname;
    replaceState(...args);
    if (from !== "/replies" || location.pathname !== "/") return;
    // The frame the browser draws before React's next task.
    for (const [id, callback] of [...pending]) {
      pending.delete(id);
      cancelFrame(id);
      framesBetween += 1;
      callback(performance.now());
    }
  });
  try {
    await onTimedShell(
      "/replies",
      async ({ mark, paint }) => {
        const content = await inboxContent();
        expect(framesBetween).toBeGreaterThan(0);

        paint(content, 300);

        expect(firstScreenMarks(mark)).toEqual([
          [TIMING_MARK.firstScreen, { duration_ms: 300 - 0, render_source: "element" }],
        ]);
      },
      { replies: [replyRow(comment.id)] }
    );
  } finally {
    replace.mockRestore();
    cancel.mockRestore();
    request.mockRestore();
  }
});

test("Back times the page it lands on from its own popstate, not from the page it leaves", async () => {
  await onTimedShell(
    "/",
    async ({ mark, paint }) => {
      // The load's Inbox waits for its first screen.
      await inboxContent();
      // The press opens the live view, whose first screen waits from the press.
      await press(await workspaceLink(), 2_000);
      await liveContent();
      expect(firstScreenMarks(mark)).toEqual([]);

      // The browser stamps Back's popstate with the time of the Back.
      const backAt = 5_000;
      let poppedAt: number | undefined;
      const popped = (event: Event) => {
        poppedAt = event.timeStamp;
      };
      window.addEventListener("popstate", popped);
      const now = spyOn(performance, "now").mockReturnValue(backAt);
      try {
        await act(async () => {
          history.back();
        });
      } finally {
        now.mockRestore();
        window.removeEventListener("popstate", popped);
      }
      expect(poppedAt).toBe(backAt);
      const content = await inboxContent();
      expect(location.pathname).toBe("/");

      paint(content, backAt + 70);

      expect(firstScreenMarks(mark)).toEqual([
        [TIMING_MARK.firstScreen, { duration_ms: 70, render_source: "element" }],
      ]);
    },
    { replies: [replyRow(comment.id)] }
  );
});

test("a push that no press made times nothing, while the page it leaves still waits", async () => {
  await onTimedShell(
    "/",
    async ({ mark, navigate, paint }) => {
      // The load's Inbox waits for its first screen from the load.
      await inboxContent();
      // The live view the push opens reads its session at once: those reads answer inside `act`.
      await act(async () => {
        navigate(LIVE_PATH);
      });
      const content = await liveContent();

      paint(content, 640);

      expect(firstScreenMarks(mark)).toEqual([]);
    },
    { replies: [replyRow(comment.id)] }
  );
});
