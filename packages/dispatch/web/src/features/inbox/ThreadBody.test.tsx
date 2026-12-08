import { afterEach, beforeAll, test as bunTest, expect, spyOn } from "bun:test";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, cleanup, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import type { ReactNode } from "react";
import { MemoryRouter } from "react-router-dom";
import { messageCorrectionFields } from "../../__tests__/message-fixture";
import { ApiError, api } from "../../api/client";
import { agentMessagesQuery, inboxThreadsQuery, issueQuery } from "../../api/queries";
import type {
  Agent,
  Comment,
  IssueDetails,
  Message,
  MessageRead,
  MyReplyRow,
  MyReplyThreadRow,
} from "../../api/types";
import { messageDeliveryFields } from "../agents/delivery-fixture";
import { thePageLeftItThere } from "../doc/readers-place";
import { warmMarkdownRenderer } from "../refs/markdown-engine";
import { KeymapProvider } from "../shell/KeymapProvider";
import { useKeymapScope } from "../shell/keymap";
import { OrderPicker } from "../threads/order-picker-fixture";
import { useSelectionBarKeys } from "../threads/quote-reply";
import { agentRow, plannerAgentRow } from "../threads/replies-fixture";
import { SelectedWordsBar } from "../threads/SelectedWordsBar";
import { AskCard } from "./AskCard";
import { answeredAsk, thread as askRead } from "./ask-card-fixture";
import { renderInbox, rowIds, shortRow } from "./inbox-page-fixture";
import { ThreadBody } from "./ThreadBody";
import { ThreadRowCard } from "./ThreadRowCard";

// The rows draw through the shared renderer, whose Markdown engine loads lazily, and they run in
// random order, so the file loads the engine before its first row, whichever row that is.
beforeAll(async () => {
  await warmMarkdownRenderer();
});

/** Every API mock a test installed, restored after it. */
const restores: { mockRestore: () => void }[] = [];

afterEach(() => {
  for (const mock of restores.splice(0)) {
    mock.mockRestore();
  }
  window.localStorage.clear();
});

/**
 * A row of this file: `bun:test`'s own, but its body ends by unmounting the card inside act
 * (`cleanup`), not in `afterEach`. A card's composer reads its draft's pills once the typing rests
 * (`useDraftPills`' `useSettled`), a real timer of 150 ms from the last key, and Bun gives the event
 * loop a turn between a row's body and its `afterEach`: a timer due then fires with the act
 * environment on and no act scope open, and React reports its setState as an update outside act in
 * `MentionComposer` (run 45797205847, job 139830890038, where a loaded runner ended the body
 * before the timer). The unmount clears the timer before that turn.
 */
const test = (name: string, body: () => Promise<void>): void =>
  bunTest(name, async () => {
    try {
      await body();
    } finally {
      cleanup();
    }
  });

function spy<K extends keyof typeof api>(name: K, value: unknown): void {
  restores.push(spyOn(api, name).mockResolvedValue(value as never));
}

const session: Agent = {
  capabilities: ["steer", "btw"],
  dir: "/work",
  host: "box",
  last_activity: "2026-10-12T00:00:00Z",
  last_seen: Date.now(),
  machine_id: "box",
  open_asks: 0,
  roles: [],
  session_id: "planner",
  state: "live",
  title: "Planner",
};

function message(id: string, body: string, overrides: Partial<Message> = {}): Message {
  return {
    author: { id: "alice", kind: "user" },
    body,
    broadcast_id: null,
    created_at: "2026-10-12T00:00:00Z",
    deliveries: [],
    ...messageCorrectionFields(),
    id,
    in_reply_to: null,
    issue_key: null,
    reply_block: null,
    target: "session:planner",
    ...overrides,
  };
}

function commentRow(overrides: Partial<MyReplyThreadRow> = {}): MyReplyThreadRow {
  return {
    issue: { key: "CORE-1", title: "Fix the thing" },
    kind: "comment",
    read_through: "2026-10-12T00:30:00Z",
    ref: "/issues/CORE-1?comment=comment-1",
    reply: {
      author: { id: "bob", kind: "user" },
      created_at: "2026-10-12T01:00:00Z",
      first_line: "Agreed.",
      id: "comment-2",
      kind: "reply",
    },
    subject: "The retry budget",
    thread_id: "comment-1",
    unread: true,
    unread_count: 1,
    version: 1,
    priority_from: null,
    resolved_priority: null,
    ...overrides,
  };
}

function comment(id: string, body: string, overrides: Partial<Comment> = {}): Comment {
  return {
    anchor: null,
    answers: null,
    artifact_id: null,
    ask_id: null,
    author: { id: "alice", kind: "user" },
    body,
    created_at: "2026-10-12T00:00:00Z",
    deleted_at: null,
    deleted_by: null,
    deliveries: [],
    edited_at: null,
    id,
    issue_key: "CORE-1",
    mentions: [],
    reply_block: null,
    reply_to: null,
    resolved: false,
    resolved_at: null,
    resolved_by: null,
    suggestion: null,
    turn: null,
    ...overrides,
  };
}

function renderCard(thread: MyReplyRow): QueryClient {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  client.setQueryData(["whoami"], { event_head: "0", kind: "user", login: "alice" });
  const tree: ReactNode = (
    <MemoryRouter>
      <QueryClientProvider client={client}>
        <ThreadRowCard thread={thread} />
      </QueryClientProvider>
    </MemoryRouter>
  );
  render(tree);
  return client;
}

/** The reading column a thread is drawn in, and where its first unread message is drawn down
 *  it: happy-dom lays nothing out, computes no overflow and scrolls nothing, so what
 *  `whatScrolls` reads to find the box and the rectangles the placement measures are stated
 *  here (`features/doc/readers-place.ts`). */
const COLUMN_TOP = 40;
const COLUMN_HEIGHT = 600;
const UNREAD_BELOW = 500;

function readingColumn(): HTMLElement {
  let scrolled = 0;
  const column = document.createElement("div");
  column.style.overflowY = "auto";
  Object.defineProperty(column, "clientHeight", { configurable: true, get: () => COLUMN_HEIGHT });
  Object.defineProperty(column, "scrollHeight", { configurable: true, get: () => 4_000 });
  Object.defineProperty(column, "scrollTop", {
    configurable: true,
    get: () => scrolled,
    set: (next: number) => {
      scrolled = next;
    },
  });
  document.body.append(column);
  return column;
}

test("a thread opened at its first unread message is the page's own move", async () => {
  spy("getIssue", { closed_at: null } as unknown as IssueDetails);
  spy("listComments", [
    comment("comment-1", "The retry budget is too small."),
    comment("comment-2", "Agreed.", {
      author: { id: "bob", kind: "user" },
      created_at: "2026-10-12T01:00:00Z",
      reply_to: "comment-1",
    }),
  ]);
  const column = readingColumn();
  const rect = spyOn(Element.prototype, "getBoundingClientRect").mockImplementation(function (
    this: Element
  ) {
    if (this === column) {
      return {
        bottom: COLUMN_TOP + COLUMN_HEIGHT,
        height: COLUMN_HEIGHT,
        top: COLUMN_TOP,
      } as DOMRect;
    }
    // The first unread message is drawn `UNREAD_BELOW` down the column, and so is each wrapper
    // the thread draws around it - one of which is what the placement measures.
    const holdsUnread = this.querySelector("[data-inbox-thread-first-unread]") !== null;
    const top = COLUMN_TOP + (holdsUnread ? UNREAD_BELOW : 0) - column.scrollTop;
    return { bottom: top + 100, height: 100, top } as DOMRect;
  });
  restores.push(rect);
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  client.setQueryData(["whoami"], { event_head: "0", kind: "user", login: "alice" });
  // The reads the Inbox already holds when it opens a thread in the reading pane: the body
  // draws its messages in the commit it mounts in, which is the commit whose effect places the
  // reader at the first unread one.
  client.setQueryData(issueQuery("CORE-1").queryKey, {
    closed_at: null,
  } as unknown as IssueDetails);
  client.setQueryData(
    ["comments", "CORE-1"],
    [
      comment("comment-1", "The retry budget is too small."),
      comment("comment-2", "Agreed.", {
        author: { id: "bob", kind: "user" },
        created_at: "2026-10-12T01:00:00Z",
        reply_to: "comment-1",
      }),
    ]
  );

  try {
    render(
      <MemoryRouter>
        <QueryClientProvider client={client}>
          <ThreadBody openAtFirstUnread thread={commentRow()} />
        </QueryClientProvider>
      </MemoryRouter>,
      { container: column }
    );
    await screen.findByTestId("inbox-thread-comment");

    // The thread opening where the reader left off is the page placing what it draws, written
    // through the one call that records it (`placeInView`, `features/doc/readers-place.ts`): it
    // measures what the browser's own `scrollIntoView({ block: "start" })` would do and then
    // writes it through the recorded call, so a landing correction watching the same column
    // goes on watching (`refocus-when-settled.ts`).
    await waitFor(() => expect(column.scrollTop).toBe(UNREAD_BELOW));
    expect(thePageLeftItThere(column)).toBe(true);

    // The reader scrolls the column themselves, and the correction stops.
    column.scrollTop = 120;
    expect(thePageLeftItThere(column)).toBe(false);
  } finally {
    cleanup();
    column.remove();
  }
});

test("an Agent row's card draws the message, the session's reply and the composer", async () => {
  spy("listAgents", [session]);
  spy("listAgentMessages", [
    {
      message: message("message-1", "Have a look at the build"),
      replies: [
        message("reply-1", "Looked at it.", {
          author: { id: "planner", kind: "session" },
          created_at: "2026-10-12T01:00:00Z",
          in_reply_to: "message-1",
        }),
      ],
    } satisfies MessageRead,
  ]);
  renderCard(plannerAgentRow());

  const body = await screen.findByTestId("inbox-thread-agent");
  // Every message is drawn whole, by the one markdown renderer, which warms asynchronously.
  await waitFor(() => expect(body.textContent).toContain("Have a look at the build"));
  expect(body.textContent).toContain("Looked at it.");
  // The row names the unread reply, so only that message is marked New.
  const turns = [...body.querySelectorAll("[data-inbox-thread-turn]")];
  expect(turns.map((turn) => turn.getAttribute("data-inbox-thread-turn"))).toEqual([
    "message-1",
    "reply-1",
  ]);
  expect(turns[0]?.hasAttribute("data-inbox-thread-unread")).toBe(false);
  expect(turns[1]?.hasAttribute("data-inbox-thread-unread")).toBe(true);
  expect(within(turns[1] as HTMLElement).getByText("New")).toBeTruthy();
  await waitFor(() => expect(body.querySelector("[data-inbox-agent-composer]")).not.toBeNull());
});

function readReplyAcceptedAsTurn(withdrawnAt?: string): void {
  spy("listAgents", [session]);
  spy("listAgentMessages", [
    {
      message: message("message-1", "Have a look at the build"),
      replies: [
        message("reply-1", "Running it now.", {
          created_at: "2026-10-12T01:00:00Z",
          deliveries: [
            {
              ...messageDeliveryFields(),
              accepted_as: "user_turn",
              accepted_at: "2026-10-12T01:00:05Z",
              attempt: 1,
              created_at: "2026-10-12T01:00:01Z",
              delivery: "steer",
              envelope_id: "envelope-1",
              error: null,
              message_id: "reply-1",
              reply_id: null,
              session_id: "planner",
              state: "sent",
              ...(withdrawnAt === undefined ? {} : { withdrawn_at: withdrawnAt }),
            },
          ],
          in_reply_to: "message-1",
        }),
      ],
    } satisfies MessageRead,
  ]);
  renderCard(plannerAgentRow({ unread_reply_ids: [] }));
}

test("a reply the session took as a user turn says so and links the live view", async () => {
  readReplyAcceptedAsTurn();

  const note = await screen.findByTestId("agent-reply-accepted");
  expect(note.textContent).toBe("Taken as a turn of the live conversation.");
  const live = screen.getByRole("link", { name: "Live view" });
  expect(live.getAttribute("href")).toBe("/agents/planner/live");
});

test("a reply a stop withdrew says so in place of the taken-as-a-turn line", async () => {
  readReplyAcceptedAsTurn("2026-10-12T01:00:06Z");
  expect(await screen.findByTestId("agent-reply-withdrawn")).toHaveTextContent(
    "A stop withdrew this message before it ran."
  );
  expect(screen.queryByTestId("agent-reply-accepted")).not.toBeInTheDocument();
  expect(screen.getByRole("link", { name: "Live view" })).toHaveAttribute(
    "href",
    "/agents/planner/live"
  );
});

test("a session the live list no longer holds says so and offers no composer", async () => {
  // The reply is read as soon as the ended note shows, and only a loaded engine has drawn it by
  // then (`MarkdownBody`): the first body of a file takes the asynchronous path.
  await warmMarkdownRenderer();
  spy("listAgents", []);
  spy("listAgentMessages", [
    {
      message: message("message-1", "Have a look at the build"),
      replies: [
        message("reply-1", "Looked at it.", {
          author: { id: "planner", kind: "session" },
          in_reply_to: "message-1",
        }),
      ],
    } satisfies MessageRead,
  ]);
  renderCard(plannerAgentRow());

  const ended = await screen.findByTestId("agent-session-ended");
  expect(ended.textContent).toBe("Not in the live session list — it may have ended.");
  expect(document.querySelector("[data-inbox-agent-composer]")).toBeNull();
  // The thread is still there to read, whatever became of the session.
  expect(screen.getByTestId("inbox-thread-agent").textContent).toContain("Looked at it.");
});

test("a listed session that advertises no delivery mode warns above its composer", async () => {
  spy("listAgents", [{ ...session, capabilities: [] }]);
  spy("listAgentMessages", [
    { message: message("message-1", "Have a look"), replies: [] } satisfies MessageRead,
  ]);
  renderCard(plannerAgentRow({ unread_reply_ids: [] }));

  await screen.findByTestId("inbox-thread-agent");
  await waitFor(() => expect(screen.getByText("Takes no messages")).toBeTruthy());
  expect(screen.getByTestId("agent-takes-no-messages").textContent).toContain(
    "records a failed attempt"
  );
});

// A list that holds only capabilities that are no delivery mode takes no message either, and the
// warning says that is why, not that the plugin cannot reach the conversation.
test("a listed session whose capabilities hold no delivery mode warns the same way", async () => {
  spy("listAgents", [{ ...session, capabilities: ["future-capability"] }]);
  spy("listAgentMessages", [
    { message: message("message-1", "Have a look"), replies: [] } satisfies MessageRead,
  ]);
  renderCard(plannerAgentRow({ unread_reply_ids: [] }));

  await screen.findByTestId("inbox-thread-agent");
  await waitFor(() => expect(screen.getByText("Takes no messages")).toBeTruthy());
  expect(screen.getByTestId("agent-takes-no-messages").textContent).toBe(
    "This session advertises no delivery mode, so a message sent here records a failed attempt. None of the capabilities it lists is a delivery mode this Dispatch knows."
  );
});

test("a comment thread's card draws the quote it is anchored to and the thread whole", async () => {
  // The thread is read in the commit that mounts its card, which only a loaded engine draws
  // (`MarkdownBody`): the first body of a file takes the asynchronous path.
  await warmMarkdownRenderer();
  spy("getIssue", { closed_at: null } as unknown as IssueDetails);
  spy("listComments", [
    comment("comment-1", "The retry budget is too small."),
    comment("comment-2", "Agreed.", {
      author: { id: "bob", kind: "user" },
      created_at: "2026-10-12T01:00:00Z",
      reply_to: "comment-1",
    }),
  ]);
  renderCard(
    commentRow({
      anchor: {
        artifact_id: "artifact-1",
        block_id: "b-1",
        mark_id: "mark-1",
        orphaned: false,
        quote: "three attempts",
        version: 2,
      },
    })
  );

  const body = await screen.findByTestId("inbox-thread-comment");
  expect(body.querySelector("[data-inbox-thread-quote]")?.textContent).toBe("three attempts");
  expect(body.textContent).toContain("The retry budget is too small.");
  expect(body.textContent).toContain("Agreed.");
  // Written after the row's read mark, so only the reply is new.
  const turns = [...body.querySelectorAll("[data-inbox-thread-turn]")];
  expect(turns[0]?.hasAttribute("data-inbox-thread-unread")).toBe(false);
  expect(turns[1]?.hasAttribute("data-inbox-thread-unread")).toBe(true);
});

/** What each turn of `body`'s thread reads in its head: the author, what the thread is on, and
 *  the time, on one line. */
function turnHeads(body: HTMLElement): string[] {
  return [...body.querySelectorAll("[data-inbox-thread-turn]")].map(
    (turn) => turn.querySelector("p > span")?.textContent ?? ""
  );
}

// A session's title can start with another issue's key, so each turn names the issue its thread
// is on, as a link named by the issue's key and then its title, which shows its title on hover.
test("a comment thread on an issue heads each turn with the author, on, the issue's key and the time", async () => {
  spy("getIssue", { closed_at: null } as unknown as IssueDetails);
  spy("listComments", [
    comment("comment-1", "The retry budget is too small."),
    comment("comment-2", "Agreed.", {
      author: { id: "bob", kind: "user" },
      created_at: "2026-10-12T01:00:00Z",
      reply_to: "comment-1",
    }),
  ]);
  renderCard(commentRow());

  const body = await screen.findByTestId("inbox-thread-comment");
  await waitFor(() => expect(turnHeads(body)).toHaveLength(2));
  expect(turnHeads(body)).toEqual([
    expect.stringMatching(/^alice on CORE-1 · \S/),
    expect.stringMatching(/^bob on CORE-1 · \S/),
  ]);
  for (const turn of body.querySelectorAll<HTMLElement>("[data-inbox-thread-turn]")) {
    const key = within(turn).getByRole("link", { name: "CORE-1 Fix the thing" });
    expect([key.textContent, key.getAttribute("href"), key.getAttribute("title")]).toEqual([
      "CORE-1",
      "/issues/CORE-1",
      "Fix the thing",
    ]);
  }
});

test("a comment thread on a project document heads each turn with the document's name", async () => {
  spy("listArtifactComments", [
    comment("comment-1", "The replay window is too short.", {
      artifact_id: "artifact-1",
      issue_key: null,
    }),
    comment("comment-2", "Agreed.", {
      artifact_id: "artifact-1",
      author: { id: "bob", kind: "user" },
      created_at: "2026-10-12T01:00:00Z",
      issue_key: null,
      reply_to: "comment-1",
    }),
  ]);
  renderCard(
    commentRow({
      anchor: {
        artifact_id: "artifact-1",
        block_id: "b-1",
        mark_id: "mark-1",
        orphaned: false,
        quote: "replay window",
        version: 1,
      },
      document: { name: "Mirror runbook", project: "CORE", slug: "mirror-runbook" },
      issue: undefined,
      ref: "/projects/CORE/documents/mirror-runbook?comment=comment-1",
    })
  );

  const body = await screen.findByTestId("inbox-thread-comment");
  await waitFor(() => expect(turnHeads(body)).toHaveLength(2));
  expect(turnHeads(body)).toEqual([
    expect.stringMatching(/^alice on Mirror runbook · \S/),
    expect.stringMatching(/^bob on Mirror runbook · \S/),
  ]);
  for (const turn of body.querySelectorAll<HTMLElement>("[data-inbox-thread-turn]")) {
    expect(within(turn).getByRole("link", { name: "Mirror runbook" }).getAttribute("href")).toBe(
      "/projects/CORE/documents/mirror-runbook"
    );
  }
});

test("an Agent thread heads each turn with the author and the time, and names nothing it is on", async () => {
  spy("listAgents", [session]);
  spy("listAgentMessages", [
    {
      message: message("message-1", "Have a look at the build"),
      replies: [
        message("reply-1", "Looked at it.", {
          author: { id: "planner", kind: "session" },
          created_at: "2026-10-12T01:00:00Z",
          in_reply_to: "message-1",
        }),
      ],
    } satisfies MessageRead,
  ]);
  renderCard(plannerAgentRow());

  const body = await screen.findByTestId("inbox-thread-agent");
  await waitFor(() => expect(turnHeads(body)).toHaveLength(2));
  expect(turnHeads(body)).toEqual([
    expect.stringMatching(/^alice · \S/),
    expect.stringMatching(/^Planner · \S/),
  ]);
});

/** The answered ask on CORE-1 an Inbox thread is on, with bob's reply in its thread. */
function askWithReply() {
  const ask = answeredAsk({ issue_key: "CORE-1" });
  const reply = comment("reply-1", "Shipping it tonight.", {
    ask_id: ask.id,
    author: { id: "bob", kind: "user" },
    created_at: "2026-10-12T01:00:00Z",
  });
  return { ask, read: { ...askRead(ask), replies: [reply] } };
}

/** The head of the one reply `container`'s ask thread draws: its last line, under the body. */
async function replyHead(container: HTMLElement): Promise<HTMLElement> {
  return await waitFor(() => {
    const head = container.querySelector<HTMLElement>("[data-reply] > p:last-child");
    if (head === null) throw new Error("the thread drew no reply");
    return head;
  });
}

test("an ask's reply in an Inbox thread heads its line with the author, on, the issue's key and the time", async () => {
  const { ask, read } = askWithReply();
  spy("getAsk", read);
  spy("getIssueSubscribers", []);
  renderCard(commentRow({ kind: "ask", ref: `/issues/CORE-1?ask=${ask.id}`, thread_id: ask.id }));

  const head = await replyHead(await screen.findByTestId("inbox-thread-ask"));
  expect(head.textContent).toMatch(/^bob on CORE-1 · \S/);
  const key = within(head).getByRole("link", { name: "CORE-1 Fix the thing" });
  expect([key.textContent, key.getAttribute("href"), key.getAttribute("title")]).toEqual([
    "CORE-1",
    "/issues/CORE-1",
    "Fix the thing",
  ]);
});

// Only the Inbox's thread body says what the thread is on: the issue page, the margin and every
// other surface draw the same card with the reply's head as it was.
test("the same ask card drawn without what its thread is on names no issue in its reply's head", async () => {
  const { ask, read } = askWithReply();
  spy("getIssueSubscribers", []);
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  client.setQueryData(["whoami"], { event_head: "0", kind: "user", login: "alice" });
  const view = render(
    <MemoryRouter>
      <QueryClientProvider client={client}>
        <AskCard ask={ask} initialThread={read} thread="inline" variant="full" />
      </QueryClientProvider>
    </MemoryRouter>
  );

  const head = await replyHead(view.container);
  expect(head.textContent).toMatch(/^bob · \S/);
  expect(within(head).queryAllByRole("link", { name: "CORE-1 Fix the thing" })).toHaveLength(0);
});

// Only a message on an issue takes an edit or a delete (409 NOT_AN_ISSUE_MESSAGE), so the thread
// is an issue's message conversation: an Agent thread's messages are on no issue.
test("an inbox thread marks an edited message and reads a deleted one as deleted", async () => {
  spy("getIssue", { closed_at: null } as unknown as IssueDetails);
  const onIssue = { issue_key: "CORE-1", target: null };
  spy("listIssueMessages", [
    {
      message: message("message-1", "Have a look at the build", {
        ...onIssue,
        edited_at: "2026-10-12T00:30:00Z",
      }),
      replies: [
        message("reply-1", "", {
          ...onIssue,
          author: { id: "bob", kind: "user" },
          created_at: "2026-10-12T01:00:00Z",
          deleted_at: "2026-10-12T01:05:00Z",
          deleted_by: { id: "bob", kind: "user" },
          in_reply_to: "message-1",
        }),
      ],
    } satisfies MessageRead,
  ]);
  renderCard(
    commentRow({ kind: "message", ref: "/issues/CORE-1?message=message-1", thread_id: "message-1" })
  );

  const body = await screen.findByTestId("inbox-thread-message");
  await waitFor(() => expect(body.textContent).toContain("Have a look at the build"));
  const turns = [...body.querySelectorAll("[data-inbox-thread-turn]")];
  expect(turns[0]?.textContent).toContain("edited");
  await waitFor(() => expect(turns[1]?.textContent).toContain("Deleted by"));
});

// A thread box in the Inbox stands for its thread: its reply is the box's own address, which
// nothing ends, so it draws no Cancel reply. Pressed, that control would do nothing and leave the
// draft in the field (MentionComposer's `standing`).
test("an Inbox thread box, comment or Agent, draws no Cancel reply", async () => {
  spy("getIssue", { closed_at: null } as unknown as IssueDetails);
  spy("listComments", [comment("comment-1", "The retry budget is too small.")]);
  renderCard(commentRow());
  const thread = await screen.findByTestId("inbox-thread-comment");
  await waitFor(() =>
    expect(within(thread).queryAllByRole("form", { name: "Comment composer" }).length).toBe(1)
  );
  expect(within(thread).queryAllByRole("button", { name: "Cancel reply" }).length).toBe(0);
  cleanup();

  spy("listAgents", [session]);
  spy("listAgentMessages", [
    {
      message: message("message-1", "Have a look at the build"),
      replies: [],
    } satisfies MessageRead,
  ]);
  renderCard(plannerAgentRow());
  const agent = await screen.findByTestId("inbox-thread-agent");
  await waitFor(() => expect(agent.querySelector("[data-inbox-agent-composer]")).not.toBeNull());
  expect(within(agent).queryAllByRole("button", { name: "Cancel reply" }).length).toBe(0);
});

// A root its author deleted takes no reply (409 POST_DELETED), so the Inbox thread draws no box
// under it, as the margin's card draws no reply composer there, and offers no Send. A reply the
// reader typed in the box before the delete is not lost: it is drawn as the reader's own words,
// saying the comment was deleted and giving no word of it, with Discard my draft, which drops it.
test("a comment thread whose root is deleted draws no box, and keeps the reply typed there", async () => {
  const user = userEvent.setup();
  spy("getIssue", { closed_at: null } as unknown as IssueDetails);
  const listComments = spyOn(api, "listComments").mockResolvedValue([
    comment("comment-1", "The retry budget is too small."),
  ]);
  restores.push(listComments);
  const client = renderCard(commentRow());
  const thread = await screen.findByTestId("inbox-thread-comment");
  const typed = "Raise it to five.";
  await user.click(await within(thread).findByRole("textbox", { name: "Reply" }));
  await user.paste(typed);

  listComments.mockResolvedValue([
    comment("comment-1", "", {
      deleted_at: "2026-10-12T02:00:00Z",
      deleted_by: { id: "alice", kind: "user" },
    }),
  ]);
  await act(() => client.invalidateQueries({ queryKey: ["comments", "CORE-1"] }));
  await waitFor(() => expect(thread.textContent).toContain("Deleted by alice"));
  const deleted = {
    box: within(thread).queryByRole("form", { name: "Comment composer" }) !== null,
    lines: within(thread)
      .queryAllByRole("status")
      .map((status) => status.textContent ?? "")
      .filter((text) => text.includes(typed)),
    send: within(thread).queryByRole("button", { name: "Send" }) !== null,
  };
  const discard = within(thread).queryByRole("button", { name: "Discard my draft" });
  if (discard !== null) await user.click(discard);
  expect({ deleted, discarded: thread.textContent?.includes(typed) }).toEqual({
    deleted: {
      box: false,
      lines: [
        `The comment by alice that your reply answered was deleted, so it takes no reply. Your reply is kept here:${typed}`,
      ],
      send: false,
    },
    discarded: false,
  });
});

/** A card for each of `threads`, as the Inbox lists them below 1280 px; the setter draws the list
 *  again with the threads it is handed, over the same client. */
function renderCards(threads: readonly MyReplyRow[]): (threads: readonly MyReplyRow[]) => void {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  client.setQueryData(["whoami"], { event_head: "0", kind: "user", login: "alice" });
  const tree = (rows: readonly MyReplyRow[]): ReactNode => (
    <MemoryRouter>
      <QueryClientProvider client={client}>
        {rows.map((row) => (
          <ThreadRowCard key={row.thread_id} thread={row} />
        ))}
      </QueryClientProvider>
    </MemoryRouter>
  );
  const view = render(tree(threads));
  return (next) => view.rerender(tree(next));
}

/** The card drawing thread `id`. */
function cardOf(id: string): HTMLElement {
  const found = document
    .querySelector(`[data-inbox-thread="${id}"]`)
    ?.closest<HTMLElement>("[data-inbox-thread-card]");
  if (found === null || found === undefined) throw new Error(`no card for ${id}`);
  return found;
}

// Two cards can be two threads of one session, each with a reply box of its own. A reply Dispatch
// refused in one is that thread's: a card for the other thread mounts with none of it - no draft,
// no refusal, no pending turn, no Retry that would send it as a reply there - and the refused
// card's Retry replies under its own thread's newest message.
test("an Agent card shows nothing of a reply refused in another card of its session", async () => {
  spy("listAgents", [session]);
  spy(
    "listAgentMessages",
    ["1", "2"].map(
      (n) =>
        ({
          message: message(`message-${n}`, `Question ${n}`),
          replies: [
            message(`reply-${n}`, `Answer ${n}`, {
              author: { id: "planner", kind: "session" },
              created_at: "2026-10-12T01:00:00Z",
              in_reply_to: `message-${n}`,
            }),
          ],
        }) satisfies MessageRead
    )
  );
  const createAgentMessage = spyOn(api, "createAgentMessage")
    .mockRejectedValueOnce(
      new ApiError(400, { code: "MESSAGE_INPUT", error: "Dispatch refused the message" })
    )
    .mockResolvedValue({} as never);
  restores.push(createAgentMessage);
  const first = plannerAgentRow();
  const second = agentRow("message-2", {
    ...first,
    reply: { ...first.reply, id: "reply-2" },
    thread_id: "message-2",
    unread_reply_ids: ["reply-2"],
  });
  const show = renderCards([first]);
  const user = userEvent.setup();

  await waitFor(() => expect(cardOf("message-1").querySelector("textarea")).not.toBeNull());
  const refusedCard = within(cardOf("message-1"));
  await user.click(refusedCard.getByRole("textbox", { name: "Comment" }));
  await user.paste("Reply meant for the first");
  await user.click(refusedCard.getByRole("button", { name: "Send" }));
  await refusedCard.findByText("Couldn't send — Dispatch refused the message");

  show([first, second]);
  const other = within(cardOf("message-2"));
  expect(other.getByRole<HTMLTextAreaElement>("textbox", { name: "Comment" }).value).toBe("");
  expect(other.queryByRole("alert")).toBeNull();
  expect(other.queryByTestId("agent-send-held")).toBeNull();

  await user.click(refusedCard.getByRole("button", { name: "Retry" }));
  await waitFor(() => expect(createAgentMessage).toHaveBeenCalledTimes(2));
  expect(
    createAgentMessage.mock.calls.map(([sessionId, input]) => [sessionId, input.in_reply_to])
  ).toEqual([
    ["planner", "reply-1"],
    ["planner", "reply-1"],
  ]);
});

test("an Agent reply waits through early removal on a phone and refreshes its conversation and Replies once", async () => {
  const phone = window as unknown as {
    happyDOM: { setViewport(size: { width: number }): void };
    innerWidth: number;
  };
  const oldWidth = phone.innerWidth;
  phone.happyDOM.setViewport({ width: 390 });
  const first = plannerAgentRow({ unread: false, unread_count: 0, unread_reply_ids: [] });
  const next = agentRow("message-2", {
    ...first,
    reply: { ...first.reply, created_at: "2026-10-12T00:30:00Z", id: "reply-2" },
    thread_id: "message-2",
  });
  let served = [first, next];
  spy("whoAmI", { event_head: "0", kind: "user", login: "alice" });
  spy("getCredentialPending", { pending: [] });
  spy("listAgents", [session]);
  const listAgentMessages = spyOn(api, "listAgentMessages").mockResolvedValue([
    { message: message("message-1", "Question one"), replies: [] },
    { message: message("message-2", "Question two"), replies: [] },
  ]);
  const getInbox = spyOn(api, "getInbox").mockResolvedValue([]);
  const listMyReplies = spyOn(api, "listMyReplies").mockImplementation(async (input) => ({
    as_of: "2026-10-12T01:00:00Z",
    limit: 200,
    offset: 0,
    rows: input?.state === "inbox" ? served : [],
    total: input?.state === "inbox" ? served.length : 0,
  }));
  const sent = Promise.withResolvers<Message>();
  const createAgentMessage = spyOn(api, "createAgentMessage").mockReturnValue(sent.promise);
  restores.push(getInbox, listAgentMessages, listMyReplies, createAgentMessage);
  const { queryClient, unmount } = renderInbox();
  const invalidate = spyOn(queryClient, "invalidateQueries");
  const user = userEvent.setup();
  try {
    await waitFor(() => expect(rowIds()).toEqual(["agent:message-1", "agent:message-2"]));
    const inboxThreadReads = () =>
      listMyReplies.mock.calls.filter(([input]) => input?.state === "inbox").length;
    expect(inboxThreadReads()).toBe(1);
    await user.click(shortRow("agent:message-1"));
    const view = within(await screen.findByTestId("inbox-reading-view"));
    await user.click(await view.findByRole("textbox", { name: "Comment" }));
    await user.paste("Another thought");
    const send = view.getByRole("button", { name: "Send" });
    await user.click(send);
    await waitFor(() => expect(createAgentMessage).toHaveBeenCalledTimes(1));
    served = [next];
    await act(async () =>
      queryClient.invalidateQueries({ queryKey: inboxThreadsQuery().queryKey })
    );
    await waitFor(() => expect(rowIds()).toEqual(["agent:message-2"]));
    expect(screen.getByTestId("inbox-reading-view")).toHaveAttribute(
      "data-inbox-reading-row",
      "agent:message-1"
    );
    expect(send).toHaveFocus();
    expect(send).toHaveAttribute("aria-disabled", "true");
    expect(screen.queryByText("This item left your Inbox.")).not.toBeInTheDocument();
    await act(async () =>
      sent.resolve(message("own-reply", "Another thought", { in_reply_to: "message-1" }))
    );

    await waitFor(() =>
      expect(screen.getByTestId("inbox-reading-view")).toHaveAttribute(
        "data-inbox-reading-row",
        "agent:message-2"
      )
    );
    expect(screen.queryByText("This item left your Inbox.")).not.toBeInTheDocument();
    expect(rowIds()).toEqual(["agent:message-2"]);
    expect(getInbox).toHaveBeenCalledTimes(1);
    expect(inboxThreadReads()).toBe(3); // Initial read, live read, and the write's own read.
    expect(
      invalidate.mock.calls.filter(
        ([filters]) =>
          JSON.stringify(filters?.queryKey) ===
          JSON.stringify(agentMessagesQuery(session.session_id).queryKey)
      )
    ).toHaveLength(1);
    expect(createAgentMessage).toHaveBeenCalledTimes(1);
  } finally {
    invalidate.mockRestore();
    unmount();
    phone.happyDOM.setViewport({ width: oldWidth });
  }
});

// An Agent card's box replies under its thread's newest message, which no press of the reader's
// moves. A message that comes while the box holds a refused reply moves the box onto it, so the
// refusal has no Retry there, and the box says what it can do: Discard, to write a reply to the
// newer message - never "reply to that message again", which it offers no way to do.
test("an Agent card whose thread moves on under a refused reply says what its box can do", async () => {
  spy("listAgents", [session]);
  const answer = (id: string, body: string, at: string) =>
    message(id, body, {
      author: { id: "planner", kind: "session" },
      created_at: at,
      in_reply_to: "message-1",
    });
  const thread = (replies: Message[]): MessageRead[] => [
    { message: message("message-1", "Have a look at the build"), replies },
  ];
  const first = answer("reply-1", "Looked at it.", "2026-10-12T01:00:00Z");
  const list = spyOn(api, "listAgentMessages").mockResolvedValue(thread([first]));
  restores.push(list);
  const createAgentMessage = spyOn(api, "createAgentMessage").mockRejectedValue(
    new ApiError(400, { code: "MESSAGE_INPUT", error: "Dispatch refused the message" })
  );
  restores.push(createAgentMessage);
  const client = renderCard(plannerAgentRow());
  const user = userEvent.setup();

  await user.click(await screen.findByRole("textbox", { name: "Comment" }));
  await user.paste("Reply to the first answer");
  await user.click(screen.getByRole("button", { name: "Send" }));
  await screen.findByText("Couldn't send — Dispatch refused the message");

  list.mockResolvedValue(
    thread([first, answer("reply-2", "And one more thing.", "2026-10-12T02:00:00Z")])
  );
  await act(() => client.invalidateQueries());
  expect(
    await screen.findByText(
      "This message was written as a reply to an earlier message, and this box now replies to a newer one. Discard it to write a reply here."
    )
  ).toBeTruthy();
  expect(screen.queryByRole("button", { name: "Retry" })).toBeNull();
  expect(screen.getByRole("button", { name: "Discard draft" })).toBeTruthy();
  expect(createAgentMessage).toHaveBeenCalledTimes(1);
});

test("a selection in an Agent card's turns offers Quote reply and q puts it in the composer", async () => {
  spy("listAgents", [session]);
  spy("listAgentMessages", [
    {
      message: message("message-1", "Which checks have you read?"),
      replies: [
        message("reply-1", "Both hold: the mirror keeps **one lease per shard**.", {
          author: { id: "planner", kind: "session" },
          created_at: "2026-10-12T01:00:00Z",
          in_reply_to: "message-1",
        }),
      ],
    } satisfies MessageRead,
  ]);
  const user = userEvent.setup();
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  client.setQueryData(["whoami"], { event_head: "0", kind: "user", login: "alice" });

  function InboxHost(): ReactNode {
    useKeymapScope("inbox");
    useSelectionBarKeys("inbox");
    return (
      <>
        <ThreadRowCard thread={plannerAgentRow()} />
        <SelectedWordsBar />
      </>
    );
  }

  render(
    <MemoryRouter>
      <QueryClientProvider client={client}>
        <KeymapProvider>
          <InboxHost />
        </KeymapProvider>
      </QueryClientProvider>
    </MemoryRouter>
  );

  const composer = await screen.findByRole<HTMLTextAreaElement>("textbox", { name: "Comment" });
  const threadBody = await screen.findByTestId("inbox-thread-agent");
  const replyTurn = threadBody.querySelector(
    '[data-inbox-thread-turn="reply-1"] .dispatch-markdown'
  );
  if (replyTurn === null) throw new Error("reply turn not drawn");
  const range = document.createRange();
  range.selectNodeContents(replyTurn);
  const selection = window.getSelection();
  selection?.removeAllRanges();
  selection?.addRange(range);
  act(() => {
    document.dispatchEvent(new Event("selectionchange"));
  });

  const bar = await screen.findByRole("toolbar", { name: "Selected words" });
  expect(within(bar).getByRole("button", { name: /Quote reply/ })).toBeTruthy();

  await user.keyboard("q");
  await waitFor(() =>
    expect(composer.value).toBe("> Both hold: the mirror keeps **one lease per shard**.\n\n")
  );
  expect(document.activeElement).toBe(composer);
});

// The reading pane's thread opens at its first unread reply under Oldest first. An order picked
// while it is open reorders it where it stands: the pick back to Oldest first does not scroll to
// that reply again.
test("ThreadBody keeps its place for an order given after it opened", async () => {
  const user = userEvent.setup();
  spy("getIssue", { closed_at: null } as unknown as IssueDetails);
  const reply = (id: string, body: string, hour: number) =>
    comment(id, body, {
      author: { id: "bob", kind: "user" },
      created_at: `2026-10-12T0${hour}:00:00Z`,
      reply_to: "comment-1",
    });
  spy("listComments", [
    comment("comment-1", "The retry budget is too small."),
    reply("comment-2", "First reply.", 1),
    reply("comment-3", "Second reply.", 2),
    reply("comment-4", "Third reply.", 3),
    reply("comment-5", "Fourth reply.", 4),
  ]);
  // The thread's open is written through `placeInView` (`features/doc/readers-place.ts`), which
  // measures the column and moves it rather than calling `scrollIntoView`. So the column is laid
  // out with its first unread turn `UNREAD_BELOW` down it, and where the column stands says
  // where the page put the reader.
  const column = readingColumn();
  restores.push(
    spyOn(Element.prototype, "getBoundingClientRect").mockImplementation(function (this: Element) {
      if (this === column) {
        return {
          bottom: COLUMN_TOP + COLUMN_HEIGHT,
          height: COLUMN_HEIGHT,
          top: COLUMN_TOP,
        } as DOMRect;
      }
      const holdsUnread = this.querySelector("[data-inbox-thread-first-unread]") !== null;
      const top = COLUMN_TOP + (holdsUnread ? UNREAD_BELOW : 0) - column.scrollTop;
      return { bottom: top + 100, height: 100, top } as DOMRect;
    })
  );
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  client.setQueryData(["whoami"], { event_head: "0", kind: "user", login: "alice" });
  try {
    render(
      <MemoryRouter>
        <QueryClientProvider client={client}>
          <OrderPicker />
          <ThreadBody
            openAtFirstUnread
            thread={commentRow({
              // Read through the second reply, so the third and the fourth are unread.
              read_through: "2026-10-12T02:30:00Z",
              reply: {
                author: { id: "bob", kind: "user" },
                created_at: "2026-10-12T04:00:00Z",
                first_line: "Fourth reply.",
                id: "comment-5",
                kind: "reply",
              },
              unread_count: 2,
            })}
          />
        </QueryClientProvider>
      </MemoryRouter>,
      { container: column }
    );
    const body = await screen.findByTestId("inbox-thread-comment");
    const turns = () =>
      [...body.querySelectorAll("[data-inbox-thread-turn]")].map((turn) =>
        turn.getAttribute("data-inbox-thread-turn")
      );

    // Oldest first when it opened: the two read replies folded, and the first unread one brought
    // to the column's top.
    await waitFor(() => expect(turns()).toEqual(["comment-1", "comment-4", "comment-5"]));
    await waitFor(() => expect(column.scrollTop).toBe(UNREAD_BELOW));
    expect(
      body.querySelector("[data-inbox-thread-first-unread]")?.getAttribute("data-inbox-thread-turn")
    ).toBe("comment-4");

    // The reader scrolls back up to the thread's root, and then picks an order twice.
    column.scrollTop = 0;
    await user.click(screen.getByRole("button", { name: "Newest first" }));
    expect(turns()).toEqual(["comment-1", "comment-5", "comment-4"]);
    await user.click(screen.getByRole("button", { name: "Oldest first" }));
    expect(turns()).toEqual(["comment-1", "comment-4", "comment-5"]);
    // Both orders came after the thread opened, and neither scrolled it: the column stands where
    // the reader left it.
    expect(column.scrollTop).toBe(0);
  } finally {
    cleanup();
    column.remove();
  }
});
