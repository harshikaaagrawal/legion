/** @stack real every row replays or streams session frames over the live relay */
import { AGENT_STREAM_LIMITS, capAgentStreamText } from "@legion/contracts";

import { AGENT_REGISTRY_POLL_MS } from "../web/src/features/refs/agent-registry";
import {
  agentRow,
  type FakeSession,
  getSentMessages,
  openAgents,
  pollAgentListEvery,
  setListsState,
  setLiveSessions,
  setSessionLastSeen,
  setSessionState,
  setSessionStopped,
} from "./agents";
import {
  createAgentMessage,
  createIssue,
  createProject,
  disconnectLiveSockets,
  listAgentMessages,
  publishAgentStreamFrame,
  rebuildThroughResubscribe,
  replyToMessageDelivery,
  setAgentStreamResponder,
} from "./api";
import { inboxPane, selectRow } from "./inbox-pane";
import { agentRowId, newestDeliveryOf, seedAgentThread } from "./inbox-threads";
import { expectConsecutiveLinksClear, expectUncovered } from "./layout";
import { connect, isLiveSocketUrl, watchLiveSockets } from "./live-socket-watch";
import { FRONT_LIVE_VIEW, frontLiveView } from "./live-views";
import { selectMention } from "./mention";
import { keyboardFollowsFocus, PHONE_KEYBOARD } from "./phone-keyboard";
import { dropPicture, MESSAGE_REFUSED, navigateInApp, pastePicture, refusePosts } from "./sends";
import { expect, type Locator, type Page, type TestInfo, test } from "./test";
import { asUser } from "./users";

/**
 * The live agent conversation view. The harness runs Dispatch with NATS disabled, so the frames
 * here come from the test hook rather than from a session; what the test proves is everything on
 * this side of the relay — replay, live snapshots applied last-writer-wins, a tool call finding
 * its result, and a human's message going out through the existing delivery.
 */

const planner: FakeSession = {
  capabilities: ["aside", "btw", "steer"],
  dir: "/workspaces/planner",
  last_seen: Date.now() - 5_000,
  machine_id: "planner-host",
  roles: [],
  session_id: "01a0e090-4848-7473-acc5-fc96e6a646d3",
  title: "Planner",
};

const TOOL_CALL_ID = "call-1";

/** The session's replay: a human's prompt, and the assistant turn that answered it. */
const replay = {
  frames: [
    {
      kind: "message",
      message: {
        at: 1_000,
        id: "u1000",
        parts: [{ text: "Read the release notes", type: "text" }],
        role: "user",
        streaming: false,
      },
      seq: 1,
      v: 1,
    },
    {
      kind: "message",
      message: {
        at: 2_000,
        id: "a2000",
        parts: [
          { text: "Checking the notes.", type: "text" },
          {
            argsText: '{\n  "path": "CHANGELOG.md"\n}',
            toolCallId: TOOL_CALL_ID,
            toolName: "read",
            type: "tool-call",
          },
        ],
        role: "assistant",
        streaming: false,
      },
      seq: 2,
      v: 1,
    },
    {
      kind: "tool-result",
      result: {
        at: 2_500,
        isError: false,
        output: "## Unreleased\n- the relay",
        toolCallId: TOOL_CALL_ID,
        toolName: "read",
      },
      seq: 3,
      v: 1,
    },
  ],
  session_id: planner.session_id,
  v: 1,
};

function assistantFrame(
  seq: number,
  text: string,
  streaming: boolean,
  model?: string
): Record<string, unknown> {
  return {
    kind: "message",
    message: {
      at: 3_000,
      id: "a3000",
      parts: [{ text, type: "text" }],
      role: "assistant",
      streaming,
      ...(model === undefined ? {} : { model }),
    },
    seq,
    v: 1,
  };
}

/** A turn the session publishes after a long replay's forty: `index` is both its message id and
 *  its place in time, past the replay's last turn, so the thread orders it newest, while `seq`
 *  orders the snapshots of one turn. `assistantFrame` reuses one id and one time, so every call
 *  to it is another snapshot of one turn, dated into the middle of a long replay. */
function liveTurn(
  index: number,
  seq: number,
  text: string,
  streaming: boolean
): Record<string, unknown> {
  return {
    kind: "message",
    message: {
      at: 100_000 + index,
      id: `n${index}`,
      parts: [{ text, type: "text" }],
      role: "assistant",
      streaming,
    },
    seq,
    v: 1,
  };
}

/** A replay long enough that the thread must scroll at any viewport: forty turns of prose. */
function longReplay(sessionID: string): Record<string, unknown> {
  const frames = Array.from({ length: 40 }, (_, index) => ({
    kind: "message",
    message: {
      at: 1_000 + index * 1_000,
      id: `m${index}`,
      parts: [
        {
          text: `Turn ${index}: ${"the relay carries this turn to the viewer. ".repeat(4)}`,
          type: "text",
        },
      ],
      role: index % 2 === 0 ? "user" : "assistant",
      streaming: false,
    },
    seq: index + 1,
    v: 1,
  }));
  return { frames, session_id: sessionID, v: 1 };
}

/** The short `replay`'s turns, re-dated into the middle of `longReplay`'s forty: the same folded
 *  tool call, where a reader scrolled back into a long transcript meets it. The thread orders
 *  turns by their time, so where a frame sits in a replay's list says nothing about where it is
 *  read. */
const FOLD_FRAMES = replay.frames.map((frame, index) =>
  "message" in frame ? { ...frame, message: { ...frame.message, at: 20_400 + index * 100 } } : frame
);

/** The replay a session answers a reconnect with once its newest-first budget no longer reaches
 *  the whole transcript: `longReplay`'s forty turns from `from` on (0 keeps them all, for a
 *  session that needs both a transcript that scrolls and something else it published), with the
 *  older ones gone and `extra` frames behind them. The frames keep their own `at`, so the turns
 *  that survive are read where they always were, and a `seq` is last-writer-wins per message, so
 *  `extra` only orders its own snapshots. */
function rebuiltReplay(
  sessionID: string,
  from: number,
  extra: readonly Record<string, unknown>[] = []
): Record<string, unknown> {
  const { frames } = longReplay(sessionID) as { frames: Record<string, unknown>[] };
  return { frames: [...frames.slice(from), ...extra], session_id: sessionID, v: 1 };
}

interface LiveViewLayout {
  /** The document's scrollable height and the layout viewport's height. */
  documentHeight: number;
  viewportHeight: number;
  /** The visual viewport's top and bottom edges, in the layout viewport's coordinates. */
  visualTop: number;
  visualBottom: number;
  /** The view's header, the row with `← Agents` and the session's name: its own edges. */
  headerTop: number;
  headerBottom: number;
  composerTop: number;
  composerBottom: number;
  /** The row under the message box (R6), which is the view's last element: its own edges. */
  footerTop: number;
  footerBottom: number;
  /** The newest turn's edges, and the thread's own top edge and scroll position. */
  newestTop: number;
  newestBottom: number;
  threadTop: number;
  threadScrollTop: number;
  mainBottom: number;
  mainPaddingBottom: number;
  threadScrollHeight: number;
  threadClientHeight: number;
  /** The live view's own top and bottom edges. Its bottom is the row under the message box, or
   *  the line under that row where a switch or a notice puts one; with a phone's keyboard up,
   *  the view is laid over the visual viewport and its edges are that viewport's. */
  viewTop: number;
  viewBottom: number;
}

function liveViewLayout(page: Page): Promise<LiveViewLayout> {
  return page.evaluate((front) => {
    const view = document.querySelector<HTMLElement>(front);
    if (view === null) throw new Error("no live view in front");
    const byTestId = (testId: string, root: ParentNode = view) => {
      const element = root.querySelector<HTMLElement>(`[data-testid="${testId}"]`);
      if (element === null) throw new Error(`no ${testId}`);
      return element;
    };
    const main = byTestId("main-content", document);
    const thread = byTestId("agent-thread");
    const conversation = byTestId("agent-conversation").getBoundingClientRect();
    const composer = byTestId("agent-composer").getBoundingClientRect();
    const footer = byTestId("agent-composer-footer").getBoundingClientRect();
    const header = byTestId("agent-view-header").getBoundingClientRect();
    const turns = thread.querySelectorAll('[data-testid^="agent-message-"]');
    const newest = turns[turns.length - 1]?.getBoundingClientRect();
    if (newest === undefined) throw new Error("no turns");
    const viewport = window.visualViewport;
    if (viewport === null) throw new Error("no visualViewport");
    return {
      composerBottom: composer.bottom,
      composerTop: composer.top,
      documentHeight: document.documentElement.scrollHeight,
      footerBottom: footer.bottom,
      footerTop: footer.top,
      headerBottom: header.bottom,
      headerTop: header.top,
      mainBottom: main.getBoundingClientRect().bottom,
      mainPaddingBottom: Number.parseFloat(getComputedStyle(main).paddingBottom),
      newestBottom: newest.bottom,
      newestTop: newest.top,
      threadClientHeight: thread.clientHeight,
      threadScrollHeight: thread.scrollHeight,
      threadScrollTop: thread.scrollTop,
      threadTop: thread.getBoundingClientRect().top,
      viewBottom: conversation.bottom,
      viewTop: conversation.top,
      viewportHeight: window.innerHeight,
      visualBottom: viewport.offsetTop + viewport.height,
      visualTop: viewport.offsetTop,
    };
  }, FRONT_LIVE_VIEW);
}

/** The page never scrolls, its header and composer are on screen, and the thread is the one
 *  scroller: scrolled to its start, the first turn shows and the composer has not moved. */
async function expectViewportBound(page: Page): Promise<void> {
  await page.evaluate(() => window.scrollTo(0, 100_000));
  const layout = await liveViewLayout(page);
  expect(layout.documentHeight).toBeLessThanOrEqual(layout.viewportHeight + 1);
  expect(await page.evaluate(() => window.scrollY)).toBe(0);
  // The view's last element is the row under the message box (R6), and it ends one page gutter
  // above the visual viewport's bottom, not merely on screen: a composer overflowing a
  // collapsed thread would still be inside the window. The message box sits whole above it.
  expect(layout.viewBottom).toBe(layout.visualBottom - layout.mainPaddingBottom);
  expect(layout.composerBottom).toBeLessThanOrEqual(layout.footerTop);
  await expect(page.getByRole("link", { name: "← Agents" })).toBeInViewport({ ratio: 1 });
  await expect(frontLiveView(page).getByTestId("agent-composer")).toBeInViewport({ ratio: 1 });
  await expect(frontLiveView(page).getByTestId("agent-composer-footer")).toBeInViewport({
    ratio: 1,
  });
  expect(layout.threadScrollHeight).toBeGreaterThan(layout.threadClientHeight);
  await frontLiveView(page)
    .getByTestId("agent-thread")
    .evaluate((thread) => thread.scrollTo(0, 0));
  await expect(page.getByText("Turn 0:")).toBeInViewport();
  expect((await liveViewLayout(page)).composerBottom).toBe(layout.composerBottom);
}

/** Scrolls the thread the way a reader does, and waits for the scroll event to be delivered
 *  before going on. The thread follows its bottom only once that event has told it the reader is
 *  there, and WebKit delivers scroll events a frame later than Chromium: a keyboard raised before
 *  delivery raced the event and left the newest turn behind in about half of WebKit's runs. */
async function scrollThreadTo(page: Page, top: number | "bottom"): Promise<void> {
  await frontLiveView(page)
    .getByTestId("agent-thread")
    .evaluate(
      (thread, target) =>
        new Promise<void>((resolve) => {
          const to = target === "bottom" ? thread.scrollHeight - thread.clientHeight : target;
          if (Math.abs(thread.scrollTop - to) < 1) {
            resolve();
            return;
          }
          thread.addEventListener("scroll", () => resolve(), { once: true });
          thread.scrollTo(0, to);
        }),
      top
    );
}

/** Whether <main> carries a keyboard cap, and whether that cap is at or below <main>'s own
 *  height. A cap that binds shrinks the element to itself, so this cannot tell "exactly its own
 *  height" from "smaller"; the gutter check beside each call site is what proves it moves
 *  nothing. */
function mainCap(page: Page): Promise<{ capped: boolean; fitsOwnHeight: boolean }> {
  return page.getByTestId("main-content").evaluate((main) => {
    const cap = Number.parseFloat(getComputedStyle(main).maxHeight);
    const capped = !Number.isNaN(cap);
    return {
      capped,
      fitsOwnHeight: capped && Math.abs(cap - main.getBoundingClientRect().height) < 0.5,
    };
  });
}

/** Which turn the reader is looking at, and where it sits on their screen: the topmost turn the
 *  thread shows any part of, by the key it carries, with its top edge relative to the thread's.
 *  This is what "the page left me where I was" means to a reader, and it survives the browser's
 *  own scroll anchoring moving `scrollTop` when something above them grows. */
function topmostTurn(page: Page): Promise<{ id: string; top: number }> {
  return page.evaluate((front) => {
    const thread = document.querySelector<HTMLElement>(`${front} [data-testid="agent-thread"]`);
    if (thread === null) throw new Error("no agent-thread");
    const edge = thread.getBoundingClientRect().top;
    for (const turn of thread.querySelectorAll<HTMLElement>("[data-message-id]")) {
      const box = turn.getBoundingClientRect();
      if (box.bottom > edge && box.top < edge + thread.clientHeight) {
        return { id: turn.getAttribute("data-message-id") ?? "", top: box.top - edge };
      }
    }
    throw new Error("no turn in view");
  }, FRONT_LIVE_VIEW);
}

/** The newest turn is in view: its bottom edge is inside the thread and above the composer. */
async function expectNewestTurnAboveComposer(page: Page): Promise<void> {
  await expect
    .poll(async () => {
      const layout = await liveViewLayout(page);
      return layout.newestBottom <= layout.composerTop && layout.newestBottom > layout.threadTop;
    })
    .toBe(true);
}

/** What a phone's keyboard leaves of the `iphone` project's 664 px page: about half of it. */
const KEYBOARD_LEAVES = 664 - PHONE_KEYBOARD;

/** iOS Safari's keyboard comes up as the composer takes focus. In the same task as its resize
 *  event (a deferred write would leave a frame with the composer behind the keyboard), `<main>`
 *  is capped at the visual viewport's bottom edge and the live view is laid over the visual
 *  viewport, edge to edge: its header at the top of what the person sees and its composer just
 *  above the keyboard. */
async function raiseKeyboard(page: Page, height: number, offsetTop = 0): Promise<void> {
  await keyboardFollowsFocus(page, height, offsetTop);
  const sameTask = await frontLiveView(page)
    .getByTestId("agent-composer")
    .locator("textarea")
    .evaluate((box, front) => {
      const main = document.querySelector<HTMLElement>('[data-testid="main-content"]');
      const view = document.querySelector<HTMLElement>(
        `${front} [data-testid="agent-conversation"]`
      );
      if (main === null || view === null) throw new Error("no main or live view");
      box.focus();
      const viewport = window.visualViewport;
      if (viewport === null) throw new Error("no visualViewport");
      const drawn = view.getBoundingClientRect();
      return {
        expected: viewport.offsetTop + viewport.height - main.getBoundingClientRect().top,
        maxHeight: getComputedStyle(main).maxHeight,
        view: { bottom: drawn.bottom, top: drawn.top },
      };
    }, FRONT_LIVE_VIEW);
  expect(Number.parseFloat(sameTask.maxHeight)).toBeCloseTo(sameTask.expected, 1);
  expect(sameTask.view).toEqual({ bottom: offsetTop + height, top: offsetTop });
  const layout = await liveViewLayout(page);
  expect(layout.visualBottom).toBe(offsetTop + height);
  expect(layout.composerBottom).toBeLessThanOrEqual(layout.visualBottom);
}

/** The composer blurs and the keyboard closes after it, which returns the view to the page, one
 *  page gutter above the bottom of the screen. */
async function lowerKeyboard(page: Page): Promise<void> {
  await frontLiveView(page).getByTestId("agent-composer").locator("textarea").blur();
  await expectKeyboardDown(page);
}

/** With the keyboard down the view is back in the page, and the conversation has the screen: the
 *  view ends one page gutter above the bottom of the screen. */
async function expectKeyboardDown(page: Page): Promise<void> {
  await expect
    .poll(async () => {
      const layout = await liveViewLayout(page);
      return layout.viewportHeight - layout.mainPaddingBottom - layout.viewBottom;
    })
    .toBe(0);
}

/** With the keyboard up the person sees the visual viewport alone. The view's header and its
 *  composer are whole inside it, and so is the newest turn: below the thread's top edge and above
 *  the composer, so no part of it is behind the composer or the keyboard. */
async function expectNewestTurnWholeOnScreen(page: Page): Promise<void> {
  await expect(async () => {
    const layout = await liveViewLayout(page);
    expect(
      layout.headerTop,
      "the header's top edge, against the screen's top"
    ).toBeGreaterThanOrEqual(layout.visualTop);
    expect(
      layout.composerBottom,
      "the composer's bottom edge, against the keyboard's top"
    ).toBeLessThanOrEqual(layout.visualBottom);
    expect(
      layout.newestTop,
      "the newest turn's top edge, against the top of the thread on screen"
    ).toBeGreaterThanOrEqual(Math.max(layout.threadTop, layout.visualTop));
    expect(
      layout.newestBottom,
      "the newest turn's bottom edge, against the composer's top"
    ).toBeLessThanOrEqual(layout.composerTop);
  }).toPass({ timeout: 5_000 });
}

/** Puts in the report what the person sees, the visual viewport cut out of the page, and the
 *  layout measured there, under `name`. */
async function attachScreen(page: Page, testInfo: TestInfo, name: string): Promise<void> {
  const layout = await liveViewLayout(page);
  const path = testInfo.outputPath(`${name}.png`);
  await page.screenshot({
    clip: {
      height: layout.visualBottom - layout.visualTop,
      width: page.viewportSize()?.width ?? 0,
      x: 0,
      y: layout.visualTop,
    },
    path,
  });
  await testInfo.attach(name, { contentType: "image/png", path });
  await testInfo.attach(`${name}.json`, {
    body: JSON.stringify(layout, null, 2),
    contentType: "application/json",
  });
}

/** The newest turn is whole on screen with the keyboard up, which the report shows under `name`,
 *  and the thread scrolls under the person's finger: back to its first turn, which is then on
 *  screen above the composer, and on to the newest turn again. */
async function expectReadableWithKeyboardUp(
  page: Page,
  testInfo: TestInfo,
  name: string
): Promise<void> {
  try {
    await expectNewestTurnWholeOnScreen(page);
  } finally {
    await attachScreen(page, testInfo, name);
  }
  const layout = await liveViewLayout(page);
  expect(layout.threadScrollHeight).toBeGreaterThan(layout.threadClientHeight);
  await scrollThreadTo(page, 0);
  const firstTop = await frontLiveView(page)
    .getByText("Turn 0:")
    .evaluate((turn) => turn.getBoundingClientRect().top);
  const scrolled = await liveViewLayout(page);
  expect(firstTop).toBeGreaterThanOrEqual(Math.max(scrolled.threadTop, scrolled.visualTop));
  expect(firstTop).toBeLessThan(scrolled.composerTop);
  await scrollThreadTo(page, "bottom");
  await expectNewestTurnWholeOnScreen(page);
}

test.beforeEach(async () => {
  await setLiveSessions([planner]);
});

// @pr: Live delivery: the transcript replays, the next turn streams in, and Send reaches the session through the existing delivery.
test("the conversation view replays what the session held, streams its next turn, and sends as Send, the terminal's Enter, through the existing delivery @pr", async ({
  browser,
}) => {
  await publishAgentStreamFrame(planner.session_id, replay, "replay");
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto("/agents");
    // The session has no Dispatch activity, so its row is under `Idle`, and every group is open
    // when the page loads (INFRA-812, R7).
    // The row's live link, which `AgentName` draws beside the row's toggle.
    await agentRow(page, planner.session_id)
      .getByRole("link", { name: "Open live conversation with Planner" })
      .click();
    await expect(page).toHaveURL(new RegExp(`/agents/${planner.session_id}/live$`));

    // What the session replayed: the human's prompt, the reply, and the tool call with its
    // result folded away until asked for.
    await expect(page.getByTestId("agent-message-user")).toContainText("Read the release notes");
    await expect(page.getByTestId("agent-message-assistant")).toContainText("Checking the notes.");
    const tool = page.getByTestId("agent-tool-call");
    await expect(tool).toContainText("read");
    await expect(page.getByTestId("agent-tool-result")).toHaveCount(0);
    await tool.getByRole("button").click();
    await expect(page.getByTestId("agent-tool-result")).toContainText("- the relay");

    // The next turn arrives as snapshots of one message. The host delivers a message's last few
    // updates AFTER its end, so the late streaming snapshot carries the HIGHER sequence number;
    // it must not rewind the settled text or leave the finished turn rendered as still
    // streaming.
    await publishAgentStreamFrame(planner.session_id, assistantFrame(4, "Ther", true));
    await expect(page.getByTestId("agent-message-assistant").last()).toContainText("Ther");
    await publishAgentStreamFrame(planner.session_id, assistantFrame(5, "There are two.", false));
    await expect(page.getByTestId("agent-message-assistant").last()).toContainText(
      "There are two."
    );
    await publishAgentStreamFrame(planner.session_id, assistantFrame(6, "There are", true));
    await expect(page.getByTestId("agent-message-assistant")).toHaveCount(2);
    await expect(page.getByTestId("agent-message-assistant").last()).toContainText(
      "There are two."
    );

    // Talking to the agent is the delivery the Agents page already uses, not a new write path,
    // and its default is Send - Enter at the session's terminal - since the session takes a steer.
    await expect(page.getByRole("combobox", { name: "Delivery mode" })).toHaveValue("steer");
    await page.getByTestId("agent-composer").locator("textarea").fill("try the other branch");
    await expect(page.getByRole("button", { name: "Send" })).toBeEnabled();
    await page.getByRole("button", { name: "Send" }).click();
    await expect
      .poll(async () =>
        (await getSentMessages()).map((sent) => ({
          message: sent.message,
          payload: JSON.parse(String(sent.payload)),
        }))
      )
      .toContainEqual({
        message: "try the other branch",
        payload: expect.objectContaining({ delivery: expect.objectContaining({ mode: "steer" }) }),
      });
  } finally {
    await context.close();
  }
});

// A turn that calls no tool is still a turn in progress: its tool cards would carry their own
// `running…`, and prose has none, so the turn itself carries the mark while it streams
// (INFRA-1026 R3).
test("a turn that only writes prose is marked while it streams, and the mark goes when it ends", async ({
  browser,
}) => {
  await publishAgentStreamFrame(planner.session_id, replay, "replay");
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto(`/agents/${planner.session_id}/live`);
    const assistant = page.getByTestId("agent-message-assistant");
    await expect(assistant.first()).toContainText("Checking the notes.");
    // The replay's turns ended before the reader arrived, so nothing is marked.
    await expect(page.getByTestId("agent-message-running")).toHaveCount(0);

    await publishAgentStreamFrame(planner.session_id, assistantFrame(4, "There are", true));
    await expect(assistant.last()).toContainText("There are");
    await expect(assistant.last().getByTestId("agent-message-running")).toHaveText("writing…");

    await publishAgentStreamFrame(planner.session_id, assistantFrame(5, "There are two.", false));
    await expect(assistant.last()).toContainText("There are two.");
    await expect(page.getByTestId("agent-message-running")).toHaveCount(0);
  } finally {
    await context.close();
  }
});

// A person talks to a session while it works, as at its terminal: a turn still streaming does
// not hold Send, and the message goes out at once, before the turn ends. Taking it does not
// stop the turn, and the thread grows no empty extra turn while it streams on.
test("Send stays pressable while the session is mid-turn: a click sends as Send at once, and the turn streams on with no empty extra turn", async ({
  browser,
}) => {
  await publishAgentStreamFrame(planner.session_id, replay, "replay");
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto(`/agents/${planner.session_id}/live`);
    const assistant = page.getByTestId("agent-message-assistant");
    await expect(assistant.first()).toContainText("Checking the notes.");
    await publishAgentStreamFrame(planner.session_id, assistantFrame(4, "Working", true));
    await expect(assistant.last()).toContainText("Working");

    await expect(page.getByRole("combobox", { name: "Delivery mode" })).toHaveValue("steer");
    const composer = page.getByTestId("agent-composer");
    await composer.locator("textarea").fill("stop after this file");
    const send = composer.getByRole("button", { exact: true, name: "Send" });
    await expect(send).toBeEnabled();
    await send.click();
    // No frame ends the turn before the send lands.
    await expect
      .poll(async () =>
        (await getSentMessages()).map((sent) => ({
          message: sent.message,
          payload: JSON.parse(String(sent.payload)),
        }))
      )
      .toContainEqual({
        message: "stop after this file",
        payload: expect.objectContaining({ delivery: expect.objectContaining({ mode: "steer" }) }),
      });
    await expect(
      page.getByTestId("agent-message-user").filter({ hasText: "stop after this file" })
    ).toBeVisible();

    // The turn streams on: the replay's reply and this one, and no empty turn after the
    // reader's message.
    await publishAgentStreamFrame(planner.session_id, assistantFrame(5, "Working on it", true));
    await expect(assistant.last()).toContainText("Working on it");
    await expect(assistant).toHaveCount(2);
    await publishAgentStreamFrame(
      planner.session_id,
      assistantFrame(6, "Working on it. Done.", false)
    );
    await expect(assistant.last()).toContainText("Working on it. Done.");
  } finally {
    await context.close();
  }
});

// Enter is the keyboard's Send, mid-turn too, and it sends in the mode the person picked.
test("Enter sends mid-turn in the delivery mode the person picked", async ({ browser }) => {
  await publishAgentStreamFrame(planner.session_id, replay, "replay");
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto(`/agents/${planner.session_id}/live`);
    const assistant = page.getByTestId("agent-message-assistant");
    await expect(assistant.first()).toContainText("Checking the notes.");
    await publishAgentStreamFrame(planner.session_id, assistantFrame(4, "Working", true));
    await expect(assistant.last()).toContainText("Working");

    await page.getByRole("combobox", { name: "Delivery mode" }).selectOption("aside");
    const field = page.getByTestId("agent-composer").locator("textarea");
    await field.fill("note the flaky test for later");
    await field.press("Enter");
    // The turn is still streaming: no frame has ended it.
    await expect
      .poll(async () =>
        (await getSentMessages()).map((sent) => ({
          message: sent.message,
          payload: JSON.parse(String(sent.payload)),
        }))
      )
      .toContainEqual({
        message: "note the flaky test for later",
        payload: expect.objectContaining({ delivery: expect.objectContaining({ mode: "aside" }) }),
      });
  } finally {
    await context.close();
  }
});

// An empty box is the one thing that refuses Send mid-turn, and Send says why: on its title and
// as its accessible description at rest, and on a line in the composer once a person has
// pressed it, which a reader with no pointer can see. Neither a click nor Enter sends. With
// text, Send is pressable and the line reads nothing again.
test("mid-turn, an empty box refuses Send, says why on screen once it is pressed, and sends nothing", async ({
  browser,
}) => {
  await publishAgentStreamFrame(planner.session_id, replay, "replay");
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto(`/agents/${planner.session_id}/live`);
    const assistant = page.getByTestId("agent-message-assistant");
    await expect(assistant.first()).toContainText("Checking the notes.");
    await publishAgentStreamFrame(planner.session_id, assistantFrame(4, "Working", true));
    await expect(assistant.last()).toContainText("Working");

    const composer = frontLiveView(page).getByTestId("agent-composer");
    const field = composer.locator("textarea");
    const send = composer.getByRole("button", { exact: true, name: "Send" });
    const hint = composer.getByTestId("agent-composer-hint");
    await expect(send).toBeDisabled();
    await expect(send).toHaveAccessibleDescription("Type a message first.");
    await expect(send).toHaveAttribute("title", "Type a message first.");
    // At rest the line under the box reads nothing: how to send is a rule of the page, which
    // the question mark under the box holds (INFRA-812, R6), and the reason belongs to a press
    // nobody has made yet.
    await expect(hint).toHaveText("");

    const sent = (await getSentMessages()).length;
    await send.click({ force: true });
    // The press was refused, and now the line says why. `toBeVisible` passes for an `sr-only`
    // line, a 1 px box, so its height is the check.
    await expect(hint).toHaveText("Type a message first.");
    expect((await hint.boundingBox())?.height ?? 0).toBeGreaterThan(8);
    await field.press("Enter");
    // Neither the forced click nor Enter may send while the box is empty, and a send that never
    // happens marks nothing to wait on: this window is the check. One would be a POST made in
    // the task of the gesture that made it and recorded by the fake Envoy a server hop later, so
    // 500 ms of real time is many frames past where it would show.
    await page.waitForTimeout(500);
    expect(await getSentMessages()).toHaveLength(sent);

    await field.fill("status?");
    await expect(send).toBeEnabled();
    await expect(send).not.toHaveAttribute("aria-describedby");
    await expect(hint).toHaveText("");
  } finally {
    await context.close();
  }
});

// A session answers a human's direct message through Dispatch, which the relayed stream shows
// only as a tool call. The replies are news the human did not go looking for, so they are
// counted unread in the navigation, and the live view shows them - which is reading them.
test("a session's replies to a direct message are unread until the live view shows them", async ({
  browser,
}) => {
  const asked = await createAgentMessage(planner.session_id, {
    body: "Where is the dashboard?",
    delivery: "aside",
  });
  const session = { id: planner.session_id, kind: "session" as const };
  await replyToMessageDelivery(asked.id, { attempt: 1, body: "Switching to it now." }, session);
  // A follow-up, as `dispatch message` sends it.
  await replyToMessageDelivery(asked.id, { attempt: 1, body: "Done: it is at /dash." }, session, {
    followUp: true,
  });
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto("/agents");
    // A shown badge: a folded row's text is in the page too, hidden.
    await expect(page.getByText("New replies 2").filter({ visible: true }).first()).toBeVisible();

    await page.goto(`/agents/${planner.session_id}/live`);
    await expect(page.getByTestId("agent-thread")).toContainText("Where is the dashboard?");
    const replies = page.getByTestId("agent-dispatch-reply");
    await expect(replies).toHaveCount(2);
    await expect(replies.first()).toContainText("Switching to it now.");
    await expect(replies.last()).toContainText("Done: it is at /dash.");
    await expect(page.getByText(/^New repl/)).toHaveCount(0);
    await page.reload();
    await expect(page.getByTestId("agent-dispatch-reply")).toHaveCount(2);
    await expect(page.getByText(/^New repl/)).toHaveCount(0);
  } finally {
    await context.close();
  }
});

// The unread count is over every direct message the human sent, while the conversation list is a
// window of the fifty that moved last. A reply outside that window is counted, and the mark this
// view writes marks it read, so the live view has to show it or it is read without being seen.
test("the live view shows an unread reply from outside the fifty most active conversations", async ({
  browser,
}) => {
  const session = { id: planner.session_id, kind: "session" as const };
  const asked = await createAgentMessage(planner.session_id, {
    body: "Did the migration land?",
    delivery: "aside",
  });
  await replyToMessageDelivery(
    asked.id,
    { attempt: 1, body: "No - it rolled back, here is why." },
    session
  );
  // Fifty conversations that moved after it, each answered, so the one above is the fifty-first.
  // Nothing reads the order of the fifty, so they go in bursts of ten.
  for (let batch = 0; batch < 50; batch += 10) {
    await Promise.all(
      Array.from({ length: 10 }, async (_, offset) => {
        const index = batch + offset;
        const busier = await createAgentMessage(planner.session_id, {
          body: `Busier question ${index}`,
          delivery: "aside",
        });
        await replyToMessageDelivery(
          busier.id,
          { attempt: 1, body: `Busier answer ${index}` },
          session
        );
      })
    );
  }
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto("/agents");
    await expect(page.getByText("New replies 51").filter({ visible: true }).first()).toBeVisible();

    await navigateInApp(page, `/agents/${planner.session_id}/live`);
    await expect(page.getByTestId("agent-thread")).toContainText("Did the migration land?");
    await expect(page.getByText("No - it rolled back, here is why.")).toBeVisible();
    await expect(page.getByText(/^New repl/)).toHaveCount(0);
  } finally {
    await context.close();
  }
});

// A session that can run typed input lists its slash commands (LEGION-394); the composer completes
// them from a leading `/`, and a pick is the text a terminal would receive, sent through the same
// delivery as any other message.
test("the composer completes the session's slash commands and sends a picked one as typed", async ({
  browser,
}) => {
  // A session of its own: the relay's replay is process-global, and the planner's is the one
  // other rows read.
  const commander: FakeSession = {
    ...planner,
    session_id: "01a0e0c1-0000-7000-8000-0000000c0de5",
    title: "Commander",
  };
  await setLiveSessions([planner, commander]);
  await publishAgentStreamFrame(
    commander.session_id,
    {
      frames: [
        {
          commands: [
            {
              description: "Start a new session",
              name: "new",
              source: "builtin",
              terminalOnly: true,
            },
            { description: "Compact the session's context", name: "compact", source: "builtin" },
            { name: "skill:dispatch", source: "skill" },
          ],
          kind: "commands",
          seq: 1,
          v: 1,
        },
      ],
      session_id: commander.session_id,
      v: 1,
    },
    "replay"
  );
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto(`/agents/${commander.session_id}/live`);
    const input = page.getByTestId("agent-composer").locator("textarea");
    await expect(input).toHaveAttribute("placeholder", /\/ for commands/);

    await input.fill("/");
    const list = page.getByRole("listbox", { name: "Slash commands" });
    // The three modes this session takes lead the list, then its own commands.
    await expect(list.getByRole("option")).toHaveText([
      /^Send\s*delivery mode/,
      /^Aside\s*delivery mode/,
      /^BTW\s*delivery mode/,
      /^\/compact/,
      /^\/skill:dispatch/,
      /^\/new\s*terminal only/,
    ]);
    await input.pressSequentially("comp");
    await expect(list.getByRole("option")).toHaveText([/^\/compact/]);
    await input.press("Enter");
    await expect(input).toHaveValue("/compact ");
    await expect(list).toHaveCount(0);

    await input.press("Enter");
    await expect
      .poll(async () =>
        (await getSentMessages()).map((sent) => ({
          message: sent.message,
          payload: JSON.parse(String(sent.payload)),
        }))
      )
      .toContainEqual({
        message: "/compact",
        payload: expect.objectContaining({ delivery: expect.objectContaining({ mode: "steer" }) }),
      });
  } finally {
    await context.close();
  }
});

// The `/` list is also where the delivery mode is picked, for a reader whose hands are on the
// keyboard: it offers every mode the session takes, and a pick sets the header's "Send as" and
// writes nothing at all into the message, where a command pick writes `/name `.
test("the live view's slash list offers each delivery mode, and a pick sets Send as and writes no text", async ({
  browser,
}) => {
  // A session of its own: the relay's replay is process-global, and the planner's is the one
  // other rows read. This one advertises all three modes and publishes no commands.
  const everyMode: FakeSession = {
    ...planner,
    session_id: "01a0e0c1-0000-7000-8000-00000000d111",
    title: "Every mode",
  };
  await setLiveSessions([planner, everyMode]);
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto(`/agents/${everyMode.session_id}/live`);
    const composer = page.getByTestId("agent-composer");
    const input = composer.locator("textarea");
    const mode = page.getByRole("combobox", { name: "Delivery mode" });
    await expect(mode).toHaveValue("steer");

    await input.fill("/");
    const list = page.getByRole("listbox", { name: "Slash commands" });
    await expect(list.getByRole("option")).toHaveText([
      /^Send\s*delivery mode/,
      /^Aside\s*delivery mode/,
      /^BTW\s*delivery mode/,
    ]);

    // Typed on, the list narrows to the one mode whose name starts with it; picking it sets the
    // header's mode and leaves the box empty, with no `/btw` for the session to read.
    await input.pressSequentially("bt");
    await expect(list.getByRole("option")).toHaveText([/^BTW\s*delivery mode/]);
    await input.press("Enter");
    await expect(input).toHaveValue("");
    await expect(list).toHaveCount(0);
    await expect(mode).toHaveValue("btw");
    await expect(input).toHaveAttribute("placeholder", /delivered as BTW/);

    // Nothing went out: the pick is a choice, not a message.
    expect(await getSentMessages()).toEqual([]);
    // And the box, given words, sends them: the record read empty above is the one this
    // session's sends land in, so its emptiness is the pick's and not a record nothing reaches.
    await input.fill("note the flaky test for later");
    await input.press("Enter");
    await expect
      .poll(async () => (await getSentMessages()).map((sent) => sent.message))
      .toEqual(["note the flaky test for later"]);
  } finally {
    await context.close();
  }
});

// A session that refuses a steer - a Claude Code session does - advertises fewer modes, and the
// list offers only what it takes, as the header's select does.
test("the live view's slash list offers only the modes a session that takes fewer advertises", async ({
  browser,
}) => {
  const asideOnly: FakeSession = {
    ...planner,
    capabilities: ["aside"],
    session_id: "01a0e0c1-0000-7000-8000-00000000d222",
    title: "Aside only",
  };
  await setLiveSessions([planner, asideOnly]);
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto(`/agents/${asideOnly.session_id}/live`);
    const input = page.getByTestId("agent-composer").locator("textarea");
    await input.fill("/");
    const list = page.getByRole("listbox", { name: "Slash commands" });
    await expect(list.getByRole("option")).toHaveText([/^Aside\s*delivery mode/]);
  } finally {
    await context.close();
  }
});

// A picture a person has in hand reaches the session the way it reaches an issue: pasted or
// dropped into the box it is being written in. It uploads to the session's own artifacts and its
// Markdown line joins the draft, after whatever was already typed.
test("a picture pasted into the live view and one dropped on it upload to the session and join the draft", async ({
  browser,
}) => {
  const withFiles: FakeSession = {
    ...planner,
    session_id: "01a0e0c1-0000-7000-8000-00000000d333",
    title: "Files",
  };
  await setLiveSessions([planner, withFiles]);
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto(`/agents/${withFiles.session_id}/live`);
    const composer = page.getByTestId("agent-composer");
    const input = composer.locator("textarea");
    await input.fill("Look at this:");

    // The reference the draft gains names the session as the file's owner: only an upload
    // Dispatch stored under this session answers with `dispatch://agent/<id>/artifact/…@v1`.
    const pasted = `![shot.png](dispatch://agent/${withFiles.session_id}/artifact/shot-png@v1)`;
    await pastePicture(input, "shot.png");
    await expect(input).toHaveValue(`Look at this: ${pasted}`);

    // The drop is taken by the composer itself, which is where a file dragged onto the box
    // lands: the input is assistant-ui's and carries no handler of its own.
    const dropped = `![floor.png](dispatch://agent/${withFiles.session_id}/artifact/floor-png@v1)`;
    await dropPicture(composer, "floor.png");
    await expect(input).toHaveValue(`Look at this: ${pasted} ${dropped}`);
  } finally {
    await context.close();
  }
});

test("a session that has published nothing renders as empty, not as a conversation", async ({
  browser,
}) => {
  // A session of its own: the relay's frames are process-global, so a session another test
  // seeded would carry that test's replay into this one. It answers the relay with no history,
  // which is what a live session that has not spoken yet is.
  const sessionID = "01a0e0c1-0000-7000-8000-00000000beef";
  await setAgentStreamResponder(sessionID, true);
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto(`/agents/${sessionID}/live`);
    await expect(page.getByTestId("agent-conversation")).toBeVisible();
    await expect(page.getByTestId("agent-thread-empty")).toHaveText(
      "Nothing yet. This session's next turn appears here as it happens."
    );
    // What this view keeps of the conversation is no longer printed on the page: it is one of
    // the three rules the question mark under the message box holds (INFRA-812, R6).
    await frontLiveView(page).getByTestId("agent-help").click();
    await expect(frontLiveView(page).getByTestId("agent-help-popover")).toContainText(
      "relayed while this page is open"
    );
  } finally {
    await context.close();
  }
});

// SLOW(>=2s): the relay re-asks for a replay only on the server's own watch tick
// (`agentStreamWatchInterval`, 10 s, `internal/dispatch/api/agent_stream.go`), which no test hook
// shortens, so the recovery below cannot land sooner.
test("a session nobody answers for is told so, and recovers when a responder appears", async ({
  browser,
}) => {
  // Nobody on the session's control subject: a plugin that predates the live view, or a session
  // that is no longer running. The relay cannot tell those apart and does not claim to.
  const sessionID = "01a0e0c1-0000-7000-8000-00000000cafe";
  await setAgentStreamResponder(sessionID, false);

  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto(`/agents/${sessionID}/live`);
    const empty = page.getByTestId("agent-thread-empty");
    await expect(empty).toHaveText(/not answering the live view/);
    await expect(empty).toContainText("no longer running");
    // Delivery never went through the stream, so the composer is live either way.
    await expect(page.getByTestId("agent-composer")).toBeVisible();

    // The session restarts onto a plugin that streams. The relay re-asks on every watch tick
    // (AGENT_STREAM_WATCH_INTERVAL_MS), so this page recovers with no reload and no reconnect.
    await publishAgentStreamFrame(
      sessionID,
      {
        frames: [
          {
            kind: "message",
            message: {
              at: 5_000,
              id: "u5000",
              parts: [{ text: "Back on a newer plugin", type: "text" }],
              role: "user",
              streaming: false,
            },
            seq: 1,
            v: 1,
          },
        ],
        session_id: sessionID,
        v: 1,
      },
      "replay"
    );
    await expect(page.getByText("Back on a newer plugin")).toBeVisible({ timeout: 20_000 });
    await expect(empty).toHaveCount(0);
  } finally {
    await context.close();
  }
});

/** The live view's own text for a session that answers nothing, word for word as a reader meets
 *  it: `NOT_ANSWERING_EMPTY_TEXT` in `web/src/features/agent-view/AgentConversationPage.tsx`. */
const NOT_ANSWERING =
  "This session is not answering the live view: its plugin does not stream its conversation, or the session is no longer running. Nothing appears here until it answers.";

/** The line the live view puts above a transcript that holds turns while the session answers
 *  nothing, word for word: `NOT_ANSWERING_NOTICE` in
 *  `web/src/features/agent-view/AgentConversationPage.tsx`. A transcript with no turn says
 *  `NOT_ANSWERING` in its empty slot instead. */
const NOT_ANSWERING_ABOVE_TURNS =
  "This session is not answering the live view: its plugin does not stream its conversation, or the session is no longer running. No new turns arrive until it answers.";

/** What the live view says, in the empty transcript or above its turns alike, of a session the
 *  registry holds as unresponsive, word for word: alone while the relay still hears it, or after
 *  the relay's text where it does not. `MISSED_HEARTBEATS_TEXT` in
 *  `web/src/features/agent-view/AgentConversationPage.tsx`. */
const MISSED_HEARTBEATS =
  "This session has missed its heartbeats, so the live session list marks it unresponsive. It has not ended.";

/** What the live view says, in the empty transcript or above its turns alike, of a session the
 *  registry no longer holds, word for word: alone while the relay still hears it, or after the
 *  relay's text where it does not. `LEFT_LIST_TEXT` in
 *  `web/src/features/agent-view/AgentConversationPage.tsx`. */
const LEFT_LIST = "The live session list no longer holds this session.";

/** What this page said about Claude Code until INFRA-1026, in the empty transcript ("Claude Code
 *  sessions don't" stream) and beside the composer (a session "takes messages only when it was
 *  started with its Envoy channel"). A Claude Code session streams its conversation and takes a
 *  person's message now, so no sentence of this view may send its reader after a client or a
 *  channel flag. Naming each phrase is what keeps the absence check from being vacuous. */
const CLIENT_EXCUSES = [/Claude Code/i, /Envoy channel/i, /--channels/];

/** The one sentence the Claude Code plugin publishes in a `reasoning` part where Claude Code sent
 *  a thinking block with no text: `CLAUDE_THINKING_HIDDEN` in
 *  `packages/claude-envoy/src/agent-stream-claude.ts`. Spelled out here rather than imported, as
 *  every frame in this suite is spelled as the wire carries it, so the row holds the text a
 *  reader gets; whoever edits one of the two must edit the other. */
const CLAUDE_THINKING_HIDDEN_TEXT =
  "Claude Code hides what the model thought here: it sends the thinking text only when the terminal session turns on the showThinkingSummaries setting.";

// The reader of a session that answers nothing is told what is true of the session - its plugin
// does not stream its conversation, or it has ended - and nothing about which client it runs.
// Before INFRA-1026 the same view named Claude Code twice and sent its reader after an Envoy
// channel, which is now neither true nor anything they can act on.
test("a session that answers nothing is told what is true of the session, and the view names no client", async ({
  browser,
}) => {
  // A session in the registry that advertises no delivery mode and answers no replay: both of
  // the view's client sentences are then on screen at once - the empty transcript's and
  // `agent-takes-no-messages`'s - so the absence check has both to fail against.
  const silent: FakeSession = {
    ...planner,
    capabilities: [],
    session_id: "01a0e0c1-0000-7000-8000-000000001026",
    title: "Quiet",
  };
  await setLiveSessions([planner, silent]);
  await setAgentStreamResponder(silent.session_id, false);

  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto(`/agents/${silent.session_id}/live`);
    await expect(page.getByTestId("agent-thread-empty")).toHaveText(NOT_ANSWERING);
    await expect(page.getByTestId("agent-takes-no-messages")).toBeVisible();

    // The view's own visible text, not the document's: the shell's navigation, the Agents list
    // behind it and the page title are no reading of this session.
    const shown = await page.getByTestId("agent-conversation").innerText();
    expect(shown).toContain(NOT_ANSWERING);
    for (const excuse of CLIENT_EXCUSES) {
      expect(shown).not.toMatch(excuse);
    }
  } finally {
    await context.close();
  }
});

/** What the header's presence says, in the title a reader points at it to read: `STATUS` in
 *  `web/src/features/agent-view/AgentConversationPage.tsx`. A presence of the connection is titled
 *  as one; a session the live session list no longer holds is titled by that fact instead. */
const CONNECTION_LIVE = "Connection to the session's conversation: Live";
const CONNECTION_NOT_ANSWERING = "Connection to the session's conversation: Not answering";
const CONNECTION_RECONNECTING = "Connection to the session's conversation: Reconnecting";
const NOT_LISTED = "The live session list no longer holds this session";

/** The header's presence, in the view the reader is looking at: its word on the connection, or
 *  on a session the list no longer holds. A session the list holds as unresponsive has none. */
function connection(page: Page): Locator {
  return frontLiveView(page).getByTitle(
    /^(Connection to the session's conversation: |The live session list no longer holds this session$)/
  );
}

/** The agent list's cadence on the pages of the row below (`pollAgentListEvery`): a change of
 *  the registry reaches an open live view on the shell's next poll of the list, and at the shell's
 *  own 15 s (`AGENT_REGISTRY_POLL_MS`, `web/src/features/refs/agent-registry.ts`) the row's eight
 *  changes waited out about two minutes of polls. The row waits for the poll in real time rather
 *  than jumping the page's clock to it as other rows do: eight jumps of the clock would leave the
 *  live socket more than 45 s without a frame unless one arrives between them, which is past the
 *  page's silence limit (`LIVE_SOCKET_SILENT_MS`, read by `replaceIfSilent` in
 *  `web/src/api/live-socket.ts`), so the page would replace the socket, and the new one sends
 *  again the subscribe the row asserts is sent once. */
const ROW_POLL_MS = 1_000;

/** How long an assertion waits for a change to reach the view: the shell's own cadence, so a
 *  loaded runner has many of the row's short polls to land in. It is an upper bound only: an
 *  assertion passes on the first poll that brings the change. A listener that is down refuses the
 *  poll's read with no wait named, so the page's two retries of it come half a second apart and
 *  the view says it is unreachable within this too. */
const REGISTRY_POLL_TIMEOUT = AGENT_REGISTRY_POLL_MS;

/** The `Retry-After` the row's refilling list carries (`setListsState`): the view says the list
 *  is refilling only once the page's two retries of the poll's refused read are out, and each
 *  waits that long and up to as much again (`queryRetryDelay`, `web/src/api/query-client.ts`). */
const ROW_REFILLING_RETRY_AFTER_SECONDS = 1;

/** A list that starts refilling reaches an open live view later than another change, by the two
 *  retries' waits. */
const REGISTRY_REFILLING_TIMEOUT =
  REGISTRY_POLL_TIMEOUT + 2 * 2 * ROW_REFILLING_RETRY_AFTER_SECONDS * 1_000;

/** A session of a row's own, listed beside the planner. `last_seen` is taken when the row seeds,
 *  never at this module's scope, which a worker evaluates once and every later spec of that worker
 *  ages. */
function listedSession(
  sessionID: string,
  title: string,
  capabilities = planner.capabilities
): FakeSession {
  return { ...planner, capabilities, last_seen: Date.now() - 5_000, session_id: sessionID, title };
}

// R2 (INFRA-4325). A session that does not answer the live view says so in the header and in one
// line: above the messages Dispatch keeps when the transcript holds any, and in the empty
// transcript's place when it holds none. Either of two sources says a session is silent, and
// each says it in its own words. The relay hears nobody on the session's control subject: the
// header reads Not answering and the line names the relay's causes. The registry's list holds the
// session as unresponsive, which the header's note names in place of a word on the connection,
// or no longer holds it, which the header names in place of Live; either way the line says what
// the list says and no more, and a turn the session still streams changes neither. Where both
// say so, the header keeps the relay's Not answering, beside the note where the list holds the
// session as unresponsive, and the line names each, the relay's reason first. A lost socket is
// the view's own connection: the header says it is reconnecting, and the relay's line stays. The
// registry's word moves the view on its next poll, both ways, over the subscription the page
// already holds: the page asks the session for nothing again. A read of the list that fails, the
// list refilling or the listener down, is no word of the registry's: the header says why it has
// no list to read, and the last list's word stands beside that, in the header and in the line.
// SLOW(>=2s): three live views, a reconnect the page draws its own wait for, and eight changes of
// the registry each waited on through the agent list's poll (`ROW_POLL_MS`), one of them a
// refilling list the page retries twice for before it says so.
test("a silent session says so in the header and in a line above its messages, in the relay's words or the registry's", async ({
  browser,
}) => {
  // Eight changes of the registry, each given `REGISTRY_POLL_TIMEOUT` and the refilling one
  // `REGISTRY_REFILLING_TIMEOUT` at most, beside three page loads and a reconnect.
  test.setTimeout(180_000);
  const stored = listedSession("01a0e0c1-0000-7000-8000-0000000043a1", "Stored");
  const empty = listedSession("01a0e0c1-0000-7000-8000-0000000043a2", "Empty");
  const answering = listedSession("01a0e0c1-0000-7000-8000-0000000043a3", "Answering");
  await setLiveSessions([planner, stored, empty, answering]);
  // A message Dispatch keeps for the first, which the session answered through Dispatch: its view
  // holds turns while the session streams none.
  const asked = await createAgentMessage(stored.session_id, {
    body: "Did the backfill finish?",
    delivery: "aside",
  });
  await replyToMessageDelivery(
    asked.id,
    { attempt: 1, body: "Yes, at noon." },
    { id: stored.session_id, kind: "session" }
  );
  await setAgentStreamResponder(stored.session_id, false);
  await setAgentStreamResponder(empty.session_id, false);
  await publishAgentStreamFrame(
    answering.session_id,
    {
      frames: [assistantFrame(1, "Reading the backfill log.", false)],
      session_id: answering.session_id,
      v: 1,
    },
    "replay"
  );

  const context = await asUser(browser, "alice");
  await pollAgentListEvery(context, ROW_POLL_MS);
  const page = await context.newPage();
  const sockets = watchLiveSockets(page);
  const view = frontLiveView(page);
  // Every live socket reaches Dispatch; while `holdReconnect` is set, the one the page opens next
  // waits until the row releases it, so the page stays reconnecting for as long as the row looks.
  let holdReconnect = false;
  let reconnectHeld = false;
  const reconnectReleased = Promise.withResolvers<void>();
  await page.routeWebSocket(isLiveSocketUrl, async (route) => {
    if (holdReconnect) {
      reconnectHeld = true;
      await reconnectReleased.promise;
    }
    connect(route);
  });
  try {
    // The relay hears nobody for the first two. Over the messages Dispatch keeps, the line says
    // why nothing else arrives; with none, the empty transcript says it.
    await page.goto(`/agents/${stored.session_id}/live`);
    await expect(view.getByTestId("agent-dispatch-reply")).toContainText("Yes, at noon.");
    await expect(view.getByText(NOT_ANSWERING_ABOVE_TURNS)).toBeVisible();
    await expect(connection(page)).toHaveAttribute("title", CONNECTION_NOT_ANSWERING);

    // The socket is lost (1012, as a restart closes it) and its reopen held: the header says the
    // view is reconnecting, and the relay's word that the session is silent stays above its
    // turns, since a lost socket says nothing of the session.
    holdReconnect = true;
    await disconnectLiveSockets();
    await expect.poll(() => reconnectHeld).toBe(true);
    await expect(connection(page)).toHaveAttribute("title", CONNECTION_RECONNECTING);
    await expect(view.getByTestId("agent-silence-line")).toHaveText(NOT_ANSWERING_ABOVE_TURNS);
    await expect(view.getByTestId("agent-dispatch-reply")).toContainText("Yes, at noon.");
    holdReconnect = false;
    reconnectReleased.resolve();
    await expect(connection(page)).toHaveAttribute("title", CONNECTION_NOT_ANSWERING);
    await expect(view.getByTestId("agent-silence-line")).toHaveText(NOT_ANSWERING_ABOVE_TURNS);

    // The registry marks it unresponsive as well. The header keeps the relay's Not answering beside
    // the list's note, and the line names each source in its own words, the relay's reason first:
    // it is the one that says nothing streams.
    await setSessionState(stored.session_id, "unresponsive");
    const unresponsive = view.getByTestId("agent-unresponsive");
    await expect(unresponsive).toHaveText(/^Unresponsive/, { timeout: REGISTRY_POLL_TIMEOUT });
    await expect(connection(page)).toHaveAttribute("title", CONNECTION_NOT_ANSWERING);
    await expect(view.getByTestId("agent-silence-line")).toHaveText(
      `${NOT_ANSWERING_ABOVE_TURNS} ${MISSED_HEARTBEATS}`
    );

    // It stops, so the list no longer holds it: the note goes, the header still reads the relay's
    // Not answering rather than the list's not-listed presence, and the line names the relay's
    // reason and then what the list shows.
    await setSessionStopped(stored.session_id, true);
    await expect(unresponsive).toHaveCount(0, { timeout: REGISTRY_POLL_TIMEOUT });
    await expect(connection(page)).toHaveAttribute("title", CONNECTION_NOT_ANSWERING);
    await expect(view.getByTestId("agent-silence-line")).toHaveText(
      `${NOT_ANSWERING_ABOVE_TURNS} ${LEFT_LIST}`
    );

    await page.goto(`/agents/${empty.session_id}/live`);
    await expect(view.getByTestId("agent-thread-empty")).toHaveText(NOT_ANSWERING);
    await expect(connection(page)).toHaveAttribute("title", CONNECTION_NOT_ANSWERING);

    // The third answers, and the page subscribes to its conversation once.
    await page.goto(`/agents/${answering.session_id}/live`);
    await expect(view.getByTestId("agent-message-assistant")).toContainText(
      "Reading the backfill log."
    );
    await expect(connection(page)).toHaveAttribute("title", CONNECTION_LIVE);
    await expect(view.getByText(/not answering the live view/)).toHaveCount(0);
    const subscribed = () =>
      sockets.sent.filter(
        (frame) =>
          frame.type === "subscribe" &&
          frame.view.kind === "agent" &&
          frame.view.session_id === answering.session_id
      ).length;
    await expect.poll(subscribed).toBe(1);

    // The registry holds it as unresponsive, its last heartbeat six minutes old, though the relay
    // still has its replay: the header names that state, with when the session was last seen, in
    // place of a word on the connection, and the line says what the list says rather than the
    // relay's causes. The list carries the heartbeat as epoch milliseconds, which the note writes
    // with `toISOString`, so its `datetime` is that heartbeat's own spelling.
    const lastSeen = Date.now() - 6 * 60_000;
    await setSessionLastSeen(answering.session_id, lastSeen);
    await setSessionState(answering.session_id, "unresponsive");
    await expect(unresponsive).toHaveText(/^Unresponsive · seen \d+ minutes ago$/, {
      timeout: REGISTRY_POLL_TIMEOUT,
    });
    await expect(unresponsive.locator("time")).toHaveAttribute(
      "datetime",
      new Date(lastSeen).toISOString()
    );
    await expect(connection(page)).toHaveCount(0);
    await expect(view.getByTestId("agent-silence-line")).toHaveText(MISSED_HEARTBEATS);
    expect(subscribed()).toBe(1);

    // It still streams: a new turn, with an id and a time of its own, so it is a second message
    // rather than another snapshot of the replay's. It shows, and nothing else moves: no frame
    // ends the registry's word.
    await publishAgentStreamFrame(
      answering.session_id,
      liveTurn(1, 2, "Still reading the backfill log.", false)
    );
    await expect(view.getByTestId("agent-message-assistant")).toHaveCount(2);
    await expect(view.getByTestId("agent-message-assistant").last()).toContainText(
      "Still reading the backfill log."
    );
    await expect(unresponsive).toHaveText(/^Unresponsive/);
    await expect(connection(page)).toHaveCount(0);
    await expect(view.getByTestId("agent-silence-line")).toHaveText(MISSED_HEARTBEATS);
    await expect(view.getByText(NOT_ANSWERING_ABOVE_TURNS)).toHaveCount(0);
    expect(subscribed()).toBe(1);

    // The list starts refilling. The header says so, and the list's last word stands beside it:
    // the session is still unresponsive, the header still reads no Live beside its note, and the
    // line still says what the list says.
    await setListsState("refilling", { retryAfterSeconds: ROW_REFILLING_RETRY_AFTER_SECONDS });
    await expect(view.getByTestId("agent-list-refilling")).toBeVisible({
      timeout: REGISTRY_REFILLING_TIMEOUT,
    });
    await expect(unresponsive).toHaveText(/^Unresponsive/);
    await expect(connection(page)).toHaveCount(0);
    await expect(view.getByTestId("agent-silence-line")).toHaveText(MISSED_HEARTBEATS);
    expect(subscribed()).toBe(1);
    await setListsState("ok");
    await expect(view.getByTestId("agent-list-refilling")).toHaveCount(0, {
      timeout: REGISTRY_POLL_TIMEOUT,
    });

    // Its heartbeats are back, the newest one now.
    await setSessionLastSeen(answering.session_id, Date.now());
    await setSessionState(answering.session_id, "live");
    await expect(connection(page)).toHaveAttribute("title", CONNECTION_LIVE, {
      timeout: REGISTRY_POLL_TIMEOUT,
    });
    await expect(view.getByTestId("agent-silence-line")).toHaveCount(0);
    await expect(unresponsive).toHaveCount(0);
    expect(subscribed()).toBe(1);

    // It stops. A stopped session holds no registry entry, so the list the view reads no longer
    // holds it, however long the relay keeps its replay: the header says so, and the line says
    // what the list says.
    await setSessionStopped(answering.session_id, true);
    await expect(connection(page)).toHaveAttribute("title", NOT_LISTED, {
      timeout: REGISTRY_POLL_TIMEOUT,
    });
    await expect(view.getByTestId("agent-silence-line")).toHaveText(LEFT_LIST);
    expect(subscribed()).toBe(1);

    // The listener goes down. The header says the list is unreachable, and the list's last word
    // stands beside it: the session is still not in the list, in the header and in the line.
    await setListsState("down");
    await expect(view.getByTestId("agent-list-unreachable")).toBeVisible({
      timeout: REGISTRY_POLL_TIMEOUT,
    });
    await expect(connection(page)).toHaveAttribute("title", NOT_LISTED);
    await expect(view.getByTestId("agent-silence-line")).toHaveText(LEFT_LIST);
    expect(subscribed()).toBe(1);
    await setListsState("ok");
  } finally {
    await context.close();
  }
});

/** What the live view and the Inbox say of a listed session whose capabilities hold no delivery
 *  mode, before they say why: `noDeliveryLine` in `web/src/features/conversation/delivery.ts`. */
const NO_DELIVERY_MODE =
  "This session advertises no delivery mode, so a message sent here records a failed attempt.";

/** The newest attempt Dispatch recorded for the message of a session's conversation that reads
 *  `body`, as its state and its error; undefined until that message is stored. */
async function attemptOf(
  sessionID: string,
  body: string
): Promise<{ error: string | null; state: string } | undefined> {
  const sent = (await listAgentMessages(sessionID))
    .flatMap((read) => [read.message, ...(read.replies ?? [])])
    .find((message) => message.body === body);
  const attempt = newestDeliveryOf(sent === undefined ? [] : [sent]);
  return attempt === undefined ? undefined : { error: attempt.error, state: attempt.state };
}

// R3 (INFRA-4325). Whether a session takes messages is whether its capabilities hold a delivery
// mode, not whether it lists any: a list of only a capability this Dispatch knows no mode for - a
// newer plugin's - takes none, as an empty list does. Every surface that offers to send such a
// session something says so: its live view, its thread in the Inbox, its card on the Agents page
// and a mention of it in an issue's composer, each with the reason, which differs between the two
// lists. A message sent to either records a failed attempt, and the live view's warning stays,
// since it is the page's and not the send's. A session that lists its modes is warned of nowhere.
// SLOW(>=2s): two sessions each read on four pages - the live view with a send, the Inbox, the
// Agents page and an issue's conversation - and a third session's live view.
test("a session whose capabilities hold no delivery mode is warned of in its live view, the Inbox, the Agents page and a mention, and a send to it fails", async ({
  browser,
}) => {
  const unknown = listedSession("01a0e0c1-0000-7000-8000-0000000043b1", "Newer plugin", [
    "future-capability",
  ]);
  const none = listedSession("01a0e0c1-0000-7000-8000-0000000043b2", "Unreachable", []);
  const taking = listedSession("01a0e0c1-0000-7000-8000-0000000043b3", "Fluent");
  await setLiveSessions([planner, unknown, none, taking]);
  await createProject({ key: "CORE", name: "Core" });

  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  const view = frontLiveView(page);
  try {
    for (const [session, reason] of [
      [unknown, "None of the capabilities it lists is a delivery mode this Dispatch knows."],
      [none, "A session advertises none while its plugin cannot reach its conversation."],
    ] as const) {
      // An exchange the reader had with the session: Dispatch recorded its attempt as failed, the
      // session advertising no Aside, and the session answered it all the same.
      const thread = await seedAgentThread({
        body: `What is the status, ${session.title}?`,
        delivery: "aside",
        replies: [`${session.title}: all green.`],
        session,
      });
      const issue = await createIssue({ project: "CORE", title: `Mentions of ${session.title}` });

      // Its live view warns, and a message sent from it records a failed attempt.
      await page.goto(`/agents/${session.session_id}/live`);
      const warning = view.getByTestId("agent-takes-no-messages");
      await expect(warning).toHaveText(`${NO_DELIVERY_MODE} ${reason}`);
      const composer = view.getByTestId("agent-composer");
      const body = `Are you there, ${session.title}?`;
      await composer.locator("textarea").fill(body);
      await composer.getByRole("button", { exact: true, name: "Send" }).click();
      await expect
        .poll(() => attemptOf(session.session_id, body))
        .toEqual({ error: expect.stringContaining("does not advertise aside"), state: "failed" });
      await expect(warning).toHaveText(`${NO_DELIVERY_MODE} ${reason}`);

      // Its thread in the Inbox.
      await page.goto("/");
      await selectRow(page, agentRowId(thread));
      const pane = inboxPane(page);
      await expect(pane.getByText("Takes no messages", { exact: true })).toBeVisible();
      await expect(pane.getByTestId("agent-takes-no-messages")).toHaveText(
        `${NO_DELIVERY_MODE} ${reason}`
      );

      // Its card on the Agents page, which names no capability that is not a mode.
      await openAgents(page);
      const card = agentRow(page, session.session_id);
      const toggle = card.locator("[data-agent-toggle]");
      await expect(toggle).toHaveAttribute("aria-expanded", "false");
      await toggle.click();
      await expect(card.getByText("Takes no messages", { exact: true })).toBeVisible();
      await expect(card).not.toContainText("future-capability");

      // A mention of it in an issue's composer.
      await page.goto(`/issues/${issue.key}/conversation`);
      await selectMention(page, "/aside @", session.title);
      await expect(
        page.getByText(
          `${session.title} advertises no delivery mode, so sending it records a failed attempt. ${reason}`,
          { exact: true }
        )
      ).toBeVisible();
    }

    // A session that lists its modes: once the list holds it, its view warns of nothing.
    await page.goto(`/agents/${taking.session_id}/live`);
    await expect(view.getByTestId("agent-footer-machine")).toBeVisible();
    await expect(view.getByText(/advertises no delivery mode/)).toHaveCount(0);
  } finally {
    await context.close();
  }
});

// Claude Code sends a thinking block with no text unless the terminal session turned on its
// thinking summaries, and the plugin publishes one fixed sentence in a `reasoning` part in its
// place. The reader meets it where the turn's thinking goes, above the answer, so a step that
// thought reads as one rather than as a gap nobody can explain.
test("a turn whose thinking Claude Code hid reads as the turn's thinking, beside its answer", async ({
  browser,
}) => {
  const thinker: FakeSession = {
    ...planner,
    session_id: "01a0e0c1-0000-7000-8000-000000001027",
    title: "Thinker",
  };
  await setLiveSessions([planner, thinker]);
  await publishAgentStreamFrame(
    thinker.session_id,
    {
      frames: [
        {
          kind: "message",
          message: {
            at: 4_000,
            id: "a4000",
            parts: [
              { text: CLAUDE_THINKING_HIDDEN_TEXT, type: "reasoning" },
              { text: "The release notes name two changes.", type: "text" },
            ],
            role: "assistant",
            streaming: false,
          },
          seq: 1,
          v: 1,
        },
      ],
      session_id: thinker.session_id,
      v: 1,
    },
    "replay"
  );

  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto(`/agents/${thinker.session_id}/live`);
    const turn = page.getByTestId("agent-message-assistant");
    await expect(turn.getByTestId("agent-reasoning")).toHaveText(CLAUDE_THINKING_HIDDEN_TEXT);
    await expect(turn).toContainText("The release notes name two changes.");
  } finally {
    await context.close();
  }
});

test("on a phone the live view never scrolls the page, keeps its header and composer on screen, and follows the keyboard @phone @phone-only", async ({
  browser,
}) => {
  const phone: FakeSession = { ...planner, session_id: "01a0e0c1-0000-7000-8000-0000000390a4" };
  await setLiveSessions([planner, phone]);
  await publishAgentStreamFrame(phone.session_id, longReplay(phone.session_id), "replay");
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.setViewportSize({ height: 844, width: 390 });
    await page.goto(`/agents/${phone.session_id}/live`);
    await expect(page.getByText("Turn 39:")).toBeVisible();
    await expectViewportBound(page);

    // Chromium on Android, told `interactive-widget=resizes-content`, opens the keyboard by
    // shrinking the layout viewport, which already fits the shell above it. With the composer
    // unfocused <main> carries no cap and the view stays in the page. Focused, the cap equals
    // <main>'s own height, so it moves nothing, and the view lies over the screen above the
    // keyboard, edge to edge, with the composer whole inside it.
    const composerInput = page.getByTestId("agent-composer").locator("textarea");
    await page.setViewportSize({ height: 500, width: 390 });
    expect(await mainCap(page)).toEqual({ capped: false, fitsOwnHeight: false });
    await expectViewportBound(page);
    await composerInput.focus();
    await expect.poll(() => mainCap(page)).toEqual({ capped: true, fitsOwnHeight: true });
    await expect
      .poll(async () => {
        const layout = await liveViewLayout(page);
        return { bottom: layout.viewBottom, top: layout.viewTop };
      })
      .toEqual({ bottom: 500, top: 0 });
    expect((await liveViewLayout(page)).composerBottom).toBeLessThanOrEqual(500);
    expect(await page.evaluate(() => window.scrollY)).toBe(0);
    await composerInput.blur();
    await page.setViewportSize({ height: 844, width: 390 });

    // iOS Safari opens it by shrinking only the visual viewport. A reader at the newest turn
    // raises the keyboard: the view lies over the visual viewport, its composer just above the
    // keyboard, and the newest turn stays in view above the composer.
    await scrollThreadTo(page, "bottom");
    await raiseKeyboard(page, 500);
    await expect(page.getByRole("link", { name: "← Agents" })).toBeInViewport({ ratio: 1 });
    await expectNewestTurnAboveComposer(page);

    // Closing it takes the composer back to the bottom of the screen, still under the newest turn.
    await lowerKeyboard(page);
    await expectNewestTurnAboveComposer(page);

    // A reader scrolled back into the history keeps their place through a raise and a lower.
    await scrollThreadTo(page, 1_200);
    const reading = (await liveViewLayout(page)).threadScrollTop;
    expect(reading).toBe(1_200);
    await raiseKeyboard(page, 500);
    expect((await liveViewLayout(page)).threadScrollTop).toBe(reading);
    await lowerKeyboard(page);
    expect((await liveViewLayout(page)).threadScrollTop).toBe(reading);

    // Safari also pans the visual viewport down the page to bring a low input into view: the cap
    // and the view follow the visual viewport in page coordinates, offsetTop included.
    await raiseKeyboard(page, 500, 120);
    await lowerKeyboard(page);
  } finally {
    await context.close();
  }
});

// With the keyboard up, the shell's header, the page's gutters and the row under the message box
// leave the thread no height of its own, and Safari's pan puts the view's header above the
// screen: the view lies over the visual viewport instead. Each keyboard here comes up from a tap
// on the box, as a person raises it, at the project's own 390 x 664 page.
test("on a phone the live view keeps the newest turn whole above the composer and the keyboard, and its thread scrolls while the keyboard is up @phone @phone-only", async ({
  browser,
}, testInfo) => {
  const phone: FakeSession = { ...planner, session_id: "01a0e0c1-0000-7000-8000-0000000b0a01" };
  await setLiveSessions([planner, phone]);
  await publishAgentStreamFrame(phone.session_id, longReplay(phone.session_id), "replay");
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto(`/agents/${phone.session_id}/live`);
    await expect(page.getByText("Turn 39:")).toBeVisible();
    const box = frontLiveView(page).getByTestId("agent-composer").locator("textarea");

    // Chromium on Android, told `interactive-widget=resizes-content`, shrinks the layout viewport.
    const screen = page.viewportSize();
    if (screen === null) throw new Error("the page has no viewport size");
    await scrollThreadTo(page, "bottom");
    await box.tap();
    await page.setViewportSize({ height: KEYBOARD_LEAVES, width: screen.width });
    await expectReadableWithKeyboardUp(page, testInfo, "android-keyboard");
    // The phone turns sideways and back with the keyboard up: the view lies over the screen
    // above the keyboard again. The turn back waits until the page has seen the sideways width.
    await page.evaluate(() => {
      const root = document.documentElement;
      root.dataset.resizedTo = "";
      window.addEventListener("resize", () => {
        root.dataset.resizedTo = `${root.dataset.resizedTo ?? ""} ${window.innerWidth}`;
      });
    });
    await page.setViewportSize({ height: 200, width: screen.height });
    await expect
      .poll(() =>
        page.evaluate(() => (document.documentElement.dataset.resizedTo ?? "").trim().split(" "))
      )
      .toContain(String(screen.height));
    await page.setViewportSize({ height: KEYBOARD_LEAVES, width: screen.width });
    await expect
      .poll(async () => {
        const layout = await liveViewLayout(page);
        return { bottom: layout.viewBottom, top: layout.viewTop };
      })
      .toEqual({ bottom: KEYBOARD_LEAVES, top: 0 });
    await box.blur();
    await page.setViewportSize(screen);
    await expectKeyboardDown(page);

    // iOS Safari shrinks only the visual viewport, and pans it down the page to show a low box:
    // here as far as it goes, so the visual viewport ends at the page's bottom edge.
    for (const { name, offsetTop } of [
      { name: "ios-keyboard", offsetTop: 0 },
      { name: "ios-keyboard-panned", offsetTop: screen.height - KEYBOARD_LEAVES },
    ]) {
      await keyboardFollowsFocus(page, KEYBOARD_LEAVES, offsetTop);
      await scrollThreadTo(page, "bottom");
      await box.tap();
      await expectReadableWithKeyboardUp(page, testInfo, name);
      await lowerKeyboard(page);
    }
  } finally {
    await context.close();
  }
});

/** What the person writes with the keyboard up, and the same after they bring the keyboard back
 *  with the caret after "Deploy" and type " now". */
const DRAFT = "Deploy once the tests pass";
const DRAFT_GONE_ON = "Deploy now once the tests pass";

// The keyboard covers half a phone's screen. The person puts it away to read the conversation
// without losing what they are writing, brings it back to go on writing, uses the view's other
// controls with one tap, and sends with one tap.
test("on a phone the live view puts the keyboard away and brings it back with the draft and the caret, and one tap on Send sends @phone @phone-only", async ({
  browser,
}, testInfo) => {
  const phone: FakeSession = { ...planner, session_id: "01a0e0c1-0000-7000-8000-0000000b0a03" };
  await setLiveSessions([planner, phone]);
  await publishAgentStreamFrame(phone.session_id, longReplay(phone.session_id), "replay");
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto(`/agents/${phone.session_id}/live`);
    await expect(page.getByText("Turn 39:")).toBeVisible();
    await keyboardFollowsFocus(page, KEYBOARD_LEAVES);
    const box = frontLiveView(page).getByTestId("agent-composer").locator("textarea");
    await box.tap();
    await box.fill(DRAFT);
    const keyboardUp = await liveViewLayout(page);

    // The control beside Send puts the keyboard away with the caret after "Deploy". The box loses
    // its focus, which is what closes a phone's keyboard, and holds the draft. The conversation
    // has the screen again: the view ends one gutter above the screen's bottom, the row under the
    // message box is back, and the thread is taller than with the keyboard up.
    await box.evaluate((input: HTMLTextAreaElement) => input.setSelectionRange(6, 6));
    const hide = frontLiveView(page).getByRole("button", { name: "Hide keyboard" });
    await expect(hide).toBeVisible();
    await hide.tap();
    await expect(box).not.toBeFocused();
    await expect(box).toHaveValue(DRAFT);
    await expectKeyboardDown(page);
    await expect(frontLiveView(page).getByTestId("agent-composer-footer")).toBeVisible();
    expect((await liveViewLayout(page)).threadClientHeight).toBeGreaterThan(
      keyboardUp.threadClientHeight
    );
    await attachScreen(page, testInfo, "keyboard-put-away");

    // The same control brings it back: the box has the focus and the draft, and the caret is
    // where it was, so what the person types next goes there.
    await frontLiveView(page).getByRole("button", { name: "Show keyboard" }).tap();
    await expect(box).toBeFocused();
    await expect(box).toHaveValue(DRAFT);
    expect(
      await box.evaluate((input: HTMLTextAreaElement) => [input.selectionStart, input.selectionEnd])
    ).toEqual([6, 6]);
    await page.keyboard.type(" now");
    await expect(box).toHaveValue(DRAFT_GONE_ON);
    try {
      await expectNewestTurnWholeOnScreen(page);
    } finally {
      await attachScreen(page, testInfo, "keyboard-back");
    }

    // A tap on the conversation puts it away too, and a tap on the box brings it back.
    await frontLiveView(page).getByText("Turn 39:").tap();
    await expect(box).not.toBeFocused();
    await expect(box).toHaveValue(DRAFT_GONE_ON);
    await expectKeyboardDown(page);
    await box.tap();
    await expect(box).toBeFocused();
    await expect(box).toHaveValue(DRAFT_GONE_ON);
    await expectNewestTurnWholeOnScreen(page);

    // With the keyboard up and the reader scrolled back, one tap on Jump to latest takes the
    // thread to its live end.
    await scrollThreadTo(page, 0);
    await frontLiveView(page).getByTestId("jump-to-latest").tap();
    await expect
      .poll(async () => {
        const layout = await liveViewLayout(page);
        return layout.threadScrollHeight - layout.threadScrollTop - layout.threadClientHeight;
      })
      .toBeLessThanOrEqual(1);

    // With the keyboard up, one tap on Send sends the message.
    await box.tap();
    await expect(box).toBeFocused();
    await frontLiveView(page).getByRole("button", { name: "Send" }).tap();
    await expect
      .poll(async () => (await getSentMessages()).map((sent) => sent.message))
      .toContain(DRAFT_GONE_ON);
    await expect(box).toHaveValue("");
  } finally {
    await context.close();
  }
});

// A session's reported model, capped at AGENT_STREAM_LIMITS.modelChars before it ever leaves the
// session's own publisher (packages/pi-shared/src/agent-stream.ts), is still an unbroken
// identifier with no spaces: on a 390 px phone it does not fit the header pill or the turn's own
// label, and without an ellipsis it forced the whole page to scroll sideways rather than wrapping.
test("a capped model name ends in an ellipsis on a phone, in the header and on the turn, and never forces the page to scroll sideways @phone @phone-only", async ({
  browser,
}) => {
  const longModel = capAgentStreamText(
    `anthropic/${"x".repeat(300)}`,
    AGENT_STREAM_LIMITS.modelChars
  );
  await publishAgentStreamFrame(
    planner.session_id,
    {
      frames: [assistantFrame(1, "Switching models.", false, longModel)],
      session_id: planner.session_id,
      v: 1,
    },
    "replay"
  );
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.setViewportSize({ height: 844, width: 390 });
    await page.goto(`/agents/${planner.session_id}/live`);
    const pill = page.getByTestId("agent-session-model");
    const label = page.getByTestId("agent-message-model");
    await expect(pill).toBeVisible();
    await expect(label).toBeVisible();
    // The pill is a flex container, so its `title` sits on the inner TruncatedText span
    // (AGENTS.md's rule for a flex host); the turn label is a plain block, so it carries
    // `title` itself, the same way GitHubLink.tsx's block host does.
    await expect(pill.locator("span")).toHaveAttribute("title", longModel);
    await expect(label).toHaveAttribute("title", longModel);
    const pillBox = await pill.boundingBox();
    const labelBox = await label.boundingBox();
    expect(pillBox?.width).toBeLessThanOrEqual(390);
    expect(labelBox?.width).toBeLessThanOrEqual(390);
    const widths = await page.evaluate(() => ({
      clientWidth: document.documentElement.clientWidth,
      scrollWidth: document.documentElement.scrollWidth,
    }));
    expect(widths.scrollWidth).toBe(widths.clientWidth);
  } finally {
    await context.close();
  }
});

// A turn's reasoning is 12px italic text on 16px lines. Two reasoning links on consecutive lines:
// the lower one's padded box has to start at or below the upper one's own text, or a tap on the
// upper line can open the lower link.
test("on a phone the live view keeps a reasoning link's padded box off the line above @phone @phone-only", async ({
  browser,
}) => {
  const reasoning: FakeSession = {
    ...planner,
    session_id: "01a0e0c1-0000-7000-8000-0000000304a1",
  };
  await setLiveSessions([planner, reasoning]);
  await publishAgentStreamFrame(
    reasoning.session_id,
    {
      frames: [
        {
          kind: "message",
          message: {
            at: 1_000,
            id: "a1000",
            parts: [
              {
                text: "[Upper reasoning](https://example.invalid/upper)\n[Lower reasoning](https://example.invalid/lower)",
                type: "reasoning",
              },
              { text: "Both links are in the reasoning.", type: "text" },
            ],
            role: "assistant",
            streaming: false,
          },
          seq: 1,
          v: 1,
        },
      ],
      session_id: reasoning.session_id,
      v: 1,
    },
    "replay"
  );
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.setViewportSize({ height: 844, width: 390 });
    await page.goto(`/agents/${reasoning.session_id}/live`);
    const body = page.getByTestId("agent-reasoning");
    // The first paint can be the plain-text fallback, which has no links: wait for the link.
    await expect(body.getByRole("link", { name: "Lower reasoning" })).toBeVisible();
    await expectConsecutiveLinksClear(body, "Upper reasoning", "Lower reasoning", {
      fontSize: 12,
      lineHeight: 16,
    });
  } finally {
    await context.close();
  }
});

test("at desktop width the live view fills the main column beside the navigation and the thread is its scroller", async ({
  browser,
}) => {
  const desktop: FakeSession = { ...planner, session_id: "01a0e0c1-0000-7000-8000-000000001280" };
  await setLiveSessions([planner, desktop]);
  await publishAgentStreamFrame(desktop.session_id, longReplay(desktop.session_id), "replay");
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.setViewportSize({ height: 800, width: 1280 });
    await page.goto(`/agents/${desktop.session_id}/live`);
    await expect(page.getByText("Turn 39:")).toBeVisible();
    await expect(page.getByRole("complementary", { name: "Navigation" })).toBeVisible();
    await expectViewportBound(page);
    const layout = await liveViewLayout(page);
    // The view ends at the main column's gutter: the row under the message box, or the line a
    // switch or a notice puts under that row, with the message box whole above the row.
    expect(layout.viewBottom).toBe(layout.mainBottom - layout.mainPaddingBottom);
    expect(layout.composerBottom).toBeLessThanOrEqual(layout.footerTop);
    expect(layout.mainBottom).toBe(layout.viewportHeight);
  } finally {
    await context.close();
  }
});

test("a document-scrolling route is never capped for the keyboard, at mount or after focus and resize @phone @phone-only", async ({
  browser,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({
    project: "CORE",
    spec: "Scrolls the document.",
    title: "Doc route",
  });
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  // Inspect the properties, not the layout: a stray cap or custom property on <main> here has no
  // layout signature on a document-scrolling page, only a style recalc on every keyboard frame.
  const mainKeyboardStyle = () =>
    page.getByTestId("main-content").evaluate((main) => ({
      computedMaxHeight: getComputedStyle(main).maxHeight,
      customProperties: Array.from(main.style).filter((name) => name.startsWith("--")),
      inlineMaxHeight: main.style.maxHeight,
    }));
  const uncapped = { computedMaxHeight: "none", customProperties: [], inlineMaxHeight: "" };
  try {
    await page.setViewportSize({ height: 844, width: 390 });
    // The keyboard is already up when the route mounts.
    await page.addInitScript(() => {
      const viewport = window.visualViewport;
      if (viewport !== null) {
        Object.defineProperty(viewport, "height", { configurable: true, get: () => 500 });
      }
    });
    await page.goto(`/issues/${issue.key}/conversation`);
    const composer = page.getByTestId("main-content").locator("textarea").first();
    await expect(composer).toBeVisible();
    expect(await mainKeyboardStyle()).toEqual(uncapped);

    await composer.focus();
    await page.evaluate(() => window.visualViewport?.dispatchEvent(new Event("resize")));
    expect(await mainKeyboardStyle()).toEqual(uncapped);
  } finally {
    await context.close();
  }
});

// A reader who goes back into a live session's transcript is reading it, and a turn that arrives
// while they are back there is news to come back to, not a reason to take the page away from
// them. The control is how they come back, and what it counts is what they have not seen.
// SLOW(>=2s): a forty-turn replay rebuilt into the live view, then eight live frames and a
// message, with the thread's scroll measured after each.
test("a reader scrolled back into a live session's transcript keeps their place, and Jump to latest carries what arrived @phone", async ({
  browser,
}) => {
  const reading: FakeSession = { ...planner, session_id: "01a0e0c1-0000-7000-8000-00000000a001" };
  await setLiveSessions([planner, reading]);
  await publishAgentStreamFrame(
    reading.session_id,
    rebuiltReplay(reading.session_id, 0, FOLD_FRAMES),
    "replay"
  );
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  const jump = page.getByTestId("jump-to-latest");
  try {
    await page.goto(`/agents/${reading.session_id}/live`);
    await expect(page.getByText("Turn 39:")).toBeVisible();

    // Back in the history with nothing to catch up on: the way back is offered, and it counts
    // nothing, because nothing has arrived since the reader left the live end.
    await scrollThreadTo(page, 1_200);
    await expect(jump).toHaveText("Jump to latest");

    // A turn arrives. The reader is left on the line they were reading, and the control carries
    // the one turn they have not seen.
    await publishAgentStreamFrame(reading.session_id, liveTurn(1, 100, "The first answer.", false));
    await expect(jump).toHaveText("Jump to latest · 1 new");
    expect((await liveViewLayout(page)).threadScrollTop).toBe(1_200);

    // A turn written in front of them is one turn however many snapshots carry it, and it moves
    // them no more than a finished one does.
    await publishAgentStreamFrame(reading.session_id, liveTurn(2, 101, "Look", true));
    await publishAgentStreamFrame(reading.session_id, liveTurn(2, 102, "Looking at the", true));
    await publishAgentStreamFrame(
      reading.session_id,
      liveTurn(2, 103, "Looking at the notes.", false)
    );
    await expect(jump).toHaveText("Jump to latest · 2 new");
    expect((await liveViewLayout(page)).threadScrollTop).toBe(1_200);

    // What the count is of is the transcript, not the stream: a message somebody else sends the
    // session through Dispatch is one more thing the reader has not seen, and it moves them no
    // more than the session's own turn does.
    await createAgentMessage(reading.session_id, {
      body: "Someone else asks about the notes",
      delivery: "aside",
    });
    await expect(jump).toHaveText("Jump to latest · 3 new");
    expect((await liveViewLayout(page)).threadScrollTop).toBe(1_200);

    // Going back while a turn is being written holds too: the snapshots that follow grow that
    // turn under the reader rather than pulling them down to it.
    await scrollThreadTo(page, "bottom");
    await expect(jump).toHaveCount(0);
    await publishAgentStreamFrame(reading.session_id, liveTurn(3, 104, "Starting a turn.", true));
    await expect(page.getByText("Starting a turn.")).toBeVisible();
    await scrollThreadTo(page, 900);
    await publishAgentStreamFrame(
      reading.session_id,
      liveTurn(3, 105, "Starting a turn that grows", true)
    );
    await publishAgentStreamFrame(
      reading.session_id,
      liveTurn(3, 106, "Starting a turn that grows on.", true)
    );
    await expect(page.getByText("Starting a turn that grows on.")).toBeVisible();
    expect((await liveViewLayout(page)).threadScrollTop).toBe(900);

    // A fold the reader opens is something they asked for, not news: it grows under the turn it
    // belongs to, and that turn stays where it is on their screen. The reader is put at the top
    // of it first, because a fold opened in the middle of the screen pushes what is above it out
    // of view by its own height whoever scrolls - the browser's own anchoring - and that is the
    // text shifting under a reader the spec leaves alone.
    const tool = page.getByTestId("agent-tool-call");
    await tool.evaluate((element) => element.scrollIntoView({ block: "start" }));
    const before = await topmostTurn(page);
    await tool.getByRole("button").click();
    await expect(page.getByTestId("agent-tool-result")).toContainText("- the relay");
    expect(await topmostTurn(page)).toEqual(before);

    // The way back: one press puts the newest turn in front of them, takes the count with it,
    // and leaves the view following the session again.
    await jump.click();
    await expectNewestTurnAboveComposer(page);
    await expect(jump).toHaveCount(0);
    await publishAgentStreamFrame(
      reading.session_id,
      liveTurn(4, 107, "And the one after.", false)
    );
    await expect(page.getByText("And the one after.")).toBeVisible();
    await expectNewestTurnAboveComposer(page);

    // Scrolling to the live end by hand is the same answer as the control: nothing left to catch
    // up on, and the next turn arrives in view.
    await scrollThreadTo(page, 1_200);
    await publishAgentStreamFrame(
      reading.session_id,
      liveTurn(5, 108, "While they read back.", false)
    );
    await expect(jump).toHaveText("Jump to latest · 1 new");
    await scrollThreadTo(page, "bottom");
    await expect(jump).toHaveCount(0);
    await publishAgentStreamFrame(
      reading.session_id,
      liveTurn(6, 109, "The turn after that.", false)
    );
    await expect(page.getByText("The turn after that.")).toBeVisible();
    await expectNewestTurnAboveComposer(page);
  } finally {
    await context.close();
  }
});

// Writing to the session is joining the end of its conversation: a reader who sends from back in
// the history arrives at the live end with their own message in view. A send the server refuses
// is no arrival at all - it leaves them on the line they were reading, where the refusal is.
test("sending a message from the live view while scrolled back takes the reader to the live end, and a refused send leaves them where they are", async ({
  browser,
}) => {
  const sender: FakeSession = { ...planner, session_id: "01a0e0c1-0000-7000-8000-00000000a002" };
  await setLiveSessions([planner, sender]);
  await publishAgentStreamFrame(sender.session_id, longReplay(sender.session_id), "replay");
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto(`/agents/${sender.session_id}/live`);
    await expect(page.getByText("Turn 39:")).toBeVisible();
    await scrollThreadTo(page, 1_200);

    // Sending is arriving: the reader's own message is at the live end, in view, and there is
    // nothing left behind them to catch up on.
    const input = page.getByTestId("agent-composer").locator("textarea");
    await input.fill("try the other branch");
    await page.getByRole("button", { name: "Send" }).click();
    // The transcript's own turn, not the held line above it, which shows while the send is out.
    await expect(
      page.getByTestId("agent-thread").getByText("try the other branch", { exact: true })
    ).toBeVisible();
    await expect(page.getByTestId("agent-send-held")).toHaveCount(0);
    await expectNewestTurnAboveComposer(page);
    await expect(page.getByTestId("jump-to-latest")).toHaveCount(0);

    // The session never took this one: the reader keeps their line, and the refusal is on screen
    // for them to read where they are.
    await scrollThreadTo(page, 1_200);
    const refuse = await refusePosts(
      page,
      `**/api/v1/agents/${sender.session_id}/messages`,
      MESSAGE_REFUSED
    );
    await input.fill("and this one is refused");
    await page.getByRole("button", { name: "Send" }).click();
    refuse();
    await expect(page.getByTestId("agent-send-error")).toBeVisible();
    // A refused message is not lost: it is held on screen, named as the reader's, with Retry, to
    // send again.
    const held = page.getByTestId("agent-send-held");
    await expect(held).toContainText("Your message");
    await expect(held.locator(".dispatch-markdown")).toHaveText("and this one is refused");
    expect((await liveViewLayout(page)).threadScrollTop).toBe(1_200);
  } finally {
    await context.close();
  }
});

// Arriving at a session is arriving at its newest text, however the reader got there: a first
// open, a switch to another session, and a reload all land at the live end with nothing to catch
// up on - a count carried over from the session before would be about turns nobody missed.
test("opening a session, switching to another, and reloading each land the reader at the newest text with no count", async ({
  browser,
}) => {
  const first: FakeSession = {
    ...planner,
    session_id: "01a0e0c1-0000-7000-8000-00000000a003",
    title: "First",
  };
  const second: FakeSession = {
    ...planner,
    session_id: "01a0e0c1-0000-7000-8000-00000000a004",
    title: "Second",
  };
  await setLiveSessions([planner, first, second]);
  await publishAgentStreamFrame(
    first.session_id,
    rebuiltReplay(first.session_id, 0, [liveTurn(1, 41, "The first session's last word.", false)]),
    "replay"
  );
  await publishAgentStreamFrame(
    second.session_id,
    rebuiltReplay(second.session_id, 0, [
      liveTurn(2, 41, "The second session's last word.", false),
    ]),
    "replay"
  );
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  // This row leaves one view for another, so two are mounted at once and each has a pill of its
  // own: what the reader is looking at is the one in front (D5).
  const jump = frontLiveView(page).getByTestId("jump-to-latest");
  try {
    await page.goto(`/agents/${first.session_id}/live`);
    await expect(page.getByText("The first session's last word.")).toBeInViewport();
    await expectNewestTurnAboveComposer(page);
    await expect(jump).toHaveCount(0);

    // The reader goes back into the first session's history and opens another: what they arrive
    // at is the second session's own newest text.
    await scrollThreadTo(page, 1_200);
    await navigateInApp(page, `/agents/${second.session_id}/live`);
    await expect(page.getByText("The second session's last word.")).toBeInViewport();
    await expectNewestTurnAboveComposer(page);
    await expect(jump).toHaveCount(0);

    // A reload is an arrival too.
    await scrollThreadTo(page, 1_200);
    await page.reload();
    await expect(page.getByText("The second session's last word.")).toBeInViewport();
    await expectNewestTurnAboveComposer(page);
    await expect(jump).toHaveCount(0);
  } finally {
    await context.close();
  }
});

// The control is something the page puts over the transcript, not a row inside it: on a phone,
// where the composer is a finger's width below the thread's foot, it covers none of the composer,
// and it takes nothing from how far the transcript scrolls.
test("on a phone the live view's Jump to latest covers none of the composer and changes how far the transcript scrolls not at all", async ({
  browser,
}) => {
  const phone: FakeSession = { ...planner, session_id: "01a0e0c1-0000-7000-8000-00000000a005" };
  await setLiveSessions([planner, phone]);
  await publishAgentStreamFrame(phone.session_id, longReplay(phone.session_id), "replay");
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  const jump = page.getByTestId("jump-to-latest");
  try {
    await page.setViewportSize({ height: 844, width: 390 });
    await page.goto(`/agents/${phone.session_id}/live`);
    await expect(page.getByText("Turn 39:")).toBeVisible();
    for (const viewport of [
      { height: 844, width: 390 },
      { height: 800, width: 1280 },
    ]) {
      await page.setViewportSize(viewport);
      await scrollThreadTo(page, "bottom");
      await expect(jump).toHaveCount(0);
      const reach = (await liveViewLayout(page)).threadScrollHeight;

      await scrollThreadTo(page, 1_200);
      await expect(jump).toBeVisible();
      await expectUncovered(jump, page.getByTestId("agent-composer"));
      expect((await liveViewLayout(page)).threadScrollHeight).toBe(reach);
      await expectViewportBound(page);
    }
  } finally {
    await context.close();
  }
});

// Two ways the control must stay out of the reader's way: a transcript that fits on screen has no
// live end to be away from and needs none, and where there is one it lies clear of the command
// list the composer opens over it, so the row a reader presses is the row that is picked.
test("a transcript shorter than the viewport shows no Jump to latest, and the control never swallows the composer's slash commands", async ({
  browser,
}) => {
  const commander: FakeSession = {
    ...planner,
    session_id: "01a0e0c1-0000-7000-8000-00000000a006",
    title: "Commander",
  };
  await setLiveSessions([planner, commander]);
  await publishAgentStreamFrame(planner.session_id, replay, "replay");
  await publishAgentStreamFrame(
    commander.session_id,
    rebuiltReplay(commander.session_id, 0, [
      {
        commands: [
          { description: "Compact the session's context", name: "compact", source: "builtin" },
        ],
        kind: "commands",
        seq: 41,
        v: 1,
      },
    ]),
    "replay"
  );
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  const jump = page.getByTestId("jump-to-latest");
  try {
    // A conversation that fits on screen is all of it: there is no live end to be away from.
    await page.goto(`/agents/${planner.session_id}/live`);
    await expect(page.getByTestId("agent-message-assistant")).toContainText("Checking the notes.");
    await publishAgentStreamFrame(planner.session_id, assistantFrame(4, "There are two.", false));
    await expect(page.getByText("There are two.")).toBeVisible();
    await expect(jump).toHaveCount(0);

    // The command list opens over the control, and the press lands on the row under the finger:
    // Playwright refuses the click if anything covers it.
    await page.goto(`/agents/${commander.session_id}/live`);
    await expect(page.getByText("Turn 39:")).toBeVisible();
    await scrollThreadTo(page, 1_200);
    await expect(jump).toBeVisible();
    const input = page.getByTestId("agent-composer").locator("textarea");
    await input.fill("/");
    const list = page.getByRole("listbox", { name: "Slash commands" });
    await list.getByRole("option", { name: /^\/compact/ }).click();
    await expect(input).toHaveValue("/compact ");
  } finally {
    await context.close();
  }
});

// A reconnect may bring a replay that no longer includes the oldest turns. The view keeps those
// turns and leaves the reader on the same turn and pixel as new turns arrive.
test("a rebuilt transcript keeps a scrolled-back reader on the turn they were reading", async ({
  browser,
}) => {
  const kept: FakeSession = { ...planner, session_id: "01a0e0c1-0000-7000-8000-00000000a007" };
  await setLiveSessions([planner, kept]);
  await publishAgentStreamFrame(kept.session_id, longReplay(kept.session_id), "replay");
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  const jump = page.getByTestId("jump-to-latest");
  try {
    await page.goto(`/agents/${kept.session_id}/live`);
    await expect(page.getByText("Turn 39:")).toBeVisible();

    // The reader goes back to Turn 12 and reads from there. The control appearing is the hook
    // having taken the scroll: from here it is their place that is remembered, not the offset.
    await page
      .getByText("Turn 12:")
      .evaluate((element) => element.scrollIntoView({ block: "start" }));
    await expect(jump).toHaveText("Jump to latest");
    const before = await topmostTurn(page);
    const reach = (await liveViewLayout(page)).threadScrollHeight;

    // The connection drops and the reconnect is answered with a shorter history: the session's
    // budget no longer reaches Turn 0 through Turn 7, and two turns it wrote while this viewer
    // was away are behind the forty.
    await rebuildThroughResubscribe(
      kept.session_id,
      rebuiltReplay(kept.session_id, 8, [
        liveTurn(1, 41, "Written while they were away.", false),
        liveTurn(2, 42, "And the one after it.", false),
      ])
    );
    await expect(page.getByText("Written while they were away.")).toBeVisible();

    await expect(page.getByText("Turn 7:")).toBeVisible();
    expect((await liveViewLayout(page)).threadScrollHeight).toBeGreaterThan(reach);

    // The reader stays where they were. Only the two new turns count as unread.
    const after = await topmostTurn(page);
    expect(after.id).toBe(before.id);
    expect(Math.abs(after.top - before.top)).toBeLessThanOrEqual(1);
    await expect(jump).toHaveText("Jump to latest · 2 new");
  } finally {
    await context.close();
  }
});

// Even when the latest replay does not include the reader's own turn, the mounted view keeps it.
test("a smaller replay keeps the reader's turn when the session no longer replays it", async ({
  browser,
}) => {
  const dropped: FakeSession = { ...planner, session_id: "01a0e0c1-0000-7000-8000-00000000a008" };
  await setLiveSessions([planner, dropped]);
  await publishAgentStreamFrame(dropped.session_id, longReplay(dropped.session_id), "replay");
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  try {
    await page.goto(`/agents/${dropped.session_id}/live`);
    await expect(page.getByText("Turn 39:")).toBeVisible();
    await page
      .getByText("Turn 12:")
      .evaluate((element) => element.scrollIntoView({ block: "start" }));
    await expect(page.getByTestId("jump-to-latest")).toHaveText("Jump to latest");
    const before = await topmostTurn(page);

    await rebuildThroughResubscribe(
      dropped.session_id,
      rebuiltReplay(dropped.session_id, 20, [liveTurn(1, 41, "New after the drop.", false)])
    );
    await expect(page.getByText("New after the drop.")).toBeVisible();
    await expect(page.getByText("Turn 12:")).toBeVisible();
    const after = await topmostTurn(page);
    expect(after.id).toBe(before.id);
    expect(Math.abs(after.top - before.top)).toBeLessThanOrEqual(1);
    await expect(page.getByTestId("jump-to-latest")).toHaveText("Jump to latest · 1 new");
  } finally {
    await context.close();
  }
});

// A reader at the live end follows new turns that arrive in a replay. After that, the reader
// must still be able to scroll back without the view pulling them to the end.
test("a rebuilt transcript leaves a reader who was at the live end at the live end, and still sees their next scroll back", async ({
  browser,
}) => {
  const held: FakeSession = { ...planner, session_id: "01a0e0c1-0000-7000-8000-00000000a009" };
  await setLiveSessions([planner, held]);
  await publishAgentStreamFrame(held.session_id, longReplay(held.session_id), "replay");
  const context = await asUser(browser, "alice");
  const page = await context.newPage();
  const jump = page.getByTestId("jump-to-latest");
  try {
    await page.goto(`/agents/${held.session_id}/live`);
    await expect(page.getByText("Turn 39:")).toBeVisible();
    await expectNewestTurnAboveComposer(page);
    await expect(jump).toHaveCount(0);

    await rebuildThroughResubscribe(
      held.session_id,
      rebuiltReplay(held.session_id, 8, [
        liveTurn(1, 41, "Written while they were away.", false),
        liveTurn(2, 42, "And the one after it.", false),
      ])
    );
    await expect(page.getByText("And the one after it.")).toBeVisible();

    await expect(page.getByText("Turn 7:")).toBeVisible();
    await expectNewestTurnAboveComposer(page);
    await expect(jump).toHaveCount(0);

    // Still following: the next turn the session writes arrives in view, with nothing to catch
    // up on.
    await publishAgentStreamFrame(held.session_id, liveTurn(3, 43, "And then this one.", false));
    await expect(page.getByText("And then this one.")).toBeVisible();
    await expectNewestTurnAboveComposer(page);
    await expect(jump).toHaveCount(0);

    // The reader goes back through the history after all that, and it is read as what it is:
    // the way back is offered, and they are at the position they scrolled to.
    await scrollThreadTo(page, 1_000);
    await expect(jump).toHaveText("Jump to latest");
    expect((await liveViewLayout(page)).threadScrollTop).toBe(1_000);
  } finally {
    await context.close();
  }
});
