/** @stack real
 * The Inbox page on a phone (`PhoneInboxBar`, `PhoneReadingView`): how much of the screen the
 * list and an opened item give to their words, what holds still, and how the page's one bar and
 * an item's one strip reach every control by touch and by key. Each row runs at a phone's whole
 * screen in `iphone` and `webkit-iphone`, not at desktop width (`@phone-only`).
 */
import { CONTROL } from "../web/src/components/control-names";
import {
  createAsk,
  createIssue,
  createProject,
  requestApproval,
  resolveAsk,
  withOpenedAsk,
} from "./api";
import { control } from "./filters";
import { hidePhoneOptions, inboxSearchBox, openFilterFields } from "./inbox-filter";
import {
  backToList,
  headControls,
  inboxRow,
  paneScroller,
  readingView,
  selectRow,
} from "./inbox-pane";
import { replyRowId, seedCommentThread, THREAD_SESSION } from "./inbox-threads";
import { drawnIds } from "./inbox-view";
import { modKey } from "./keyboard-palette";
import { keyboardFollowsFocus, PHONE_KEYBOARD } from "./phone-keyboard";
import { type BrowserContext, expect, type Locator, type Page, type TestInfo, test } from "./test";
import { assertPageFits } from "./unclipped";
import { asUser } from "./users";

const session = {
  actor: {
    kind: "session" as const,
    id: "e2e-session",
    origin: { session_title: "e2e-session-title", tmux: "dispatch:1.2" },
  },
  as: "agent" as const,
};

/** A phone's whole screen, as a person holds one: `iphone`'s own page is the 664 px a browser's
 *  bars leave of it. */
const PHONE_SCREEN = { height: 844, width: 390 };
/** How far down the screen the first row's content or an opened question's card body may start.
 *  The body starts with the first line, above the question's words. */
const CONTENT_STARTS_BY = 56;
/** The most of a phone's screen the Inbox may hold still, top and foot together: one strip of one
 *  control's height. */
const FROZEN_AT_MOST = 44;
/** The opened item's one scroller, which moves its words and its box (`PANE_SCROLLER_SELECTOR`). */
const ITEM_SCROLLER = '[data-testid="inbox-pane-scroller"]';
/** The Inbox's one read, which the shell's count and the page share. */
const INBOX_READ = /\/api\/v1\/inbox(\?|$)/;

/** Where an element's edges are on the screen. */
function edges(locator: Locator): Promise<{ bottom: number; top: number }> {
  return locator.evaluate((element) => {
    const box = element.getBoundingClientRect();
    return { bottom: box.bottom, top: box.top };
  });
}

/** Where an opened question's content starts: the top of its card's body. */
async function bodyTop(card: Locator): Promise<number> {
  return (await edges(card.locator("[data-ask-body]").first())).top;
}

/**
 * Two numbers of the screen as the reader sees it, read in one pass:
 *
 * - `wordsTop`: where the first thing `locator` draws starts, the top of its highest line of
 *   words or its highest picture rather than its box's edge, so a row's padding is not its
 *   content.
 * - `heldStill`: how much of the screen, from its top to `visible`, holds still while the reader
 *   scrolls: each drawn element that is fixed or sticky, and each one that is neither in
 *   `scroller`, the box that moves the content, nor round it, as a bar over that box is. With no
 *   `scroller` the page itself scrolls, and only fixed and sticky elements hold still.
 *
 * Neither counts what a reader cannot see: a transparent or hidden element, or a box Tailwind's
 * `sr-only` cuts to nothing with `clip` or `clip-path` (as `layout-measure.ts` reads it), such as
 * the shell's Skip to content, a 44 px touch target until it is focused.
 */
function screenNumbers(
  locator: Locator,
  scroller: string | null,
  visible: number
): Promise<{ heldStill: number; wordsTop: number }> {
  return locator.evaluate(
    (root, { scrollerSelector, height }) => {
      const unseen = (element: Element | null): boolean => {
        for (let at = element; at !== null; at = at.parentElement) {
          const style = getComputedStyle(at);
          if (style.visibility !== "visible" || style.opacity === "0") return true;
          if (style.clip === "rect(0px, 0px, 0px, 0px)" || style.clipPath === "inset(50%)") {
            return true;
          }
        }
        return false;
      };

      let wordsTop = Number.POSITIVE_INFINITY;
      const walker = document.createTreeWalker(
        root,
        NodeFilter.SHOW_ELEMENT | NodeFilter.SHOW_TEXT
      );
      for (let node = walker.nextNode(); node !== null; node = walker.nextNode()) {
        let box: DOMRect;
        if (node instanceof Text) {
          if (node.data.trim() === "" || unseen(node.parentElement)) continue;
          const range = document.createRange();
          range.selectNodeContents(node);
          box = range.getBoundingClientRect();
        } else if (
          node instanceof SVGSVGElement ||
          node instanceof HTMLImageElement ||
          node instanceof HTMLInputElement
        ) {
          if (unseen(node)) continue;
          box = node.getBoundingClientRect();
        } else {
          continue;
        }
        if (box.width > 0 && box.height > 0) wordsTop = Math.min(wordsTop, box.top);
      }

      const moving = scrollerSelector === null ? null : document.querySelector(scrollerSelector);
      const spans: [number, number][] = [];
      for (const element of document.body.querySelectorAll("*")) {
        const box = element.getBoundingClientRect();
        const top = Math.max(0, box.top);
        const bottom = Math.min(height, box.bottom);
        if (bottom <= top || box.width === 0) continue;
        const { position } = getComputedStyle(element);
        const stuck = position === "fixed" || position === "sticky";
        const outside = moving !== null && !element.contains(moving) && !moving.contains(element);
        if ((stuck || outside) && !unseen(element)) spans.push([top, bottom]);
      }
      spans.sort((one, other) => one[0] - other[0]);
      let heldStill = 0;
      let end = 0;
      for (const [top, bottom] of spans) {
        if (bottom <= end) continue;
        heldStill += bottom - Math.max(top, end);
        end = bottom;
      }
      return { heldStill, wordsTop };
    },
    { height: visible, scrollerSelector: scroller }
  );
}

/** Writes a row's measured numbers into its results and its log, also when a limit fails, so a
 *  failure says by how much. */
async function recordNumbers(testInfo: TestInfo, numbers: Record<string, number>): Promise<void> {
  const body = JSON.stringify(numbers);
  console.log(`phone numbers: ${testInfo.title}: ${body}`);
  await testInfo.attach("phone-numbers", { body, contentType: "application/json" });
}

/** A new page of `user`'s at a phone's whole screen. */
async function phonePage(user: BrowserContext): Promise<Page> {
  const page = await user.newPage();
  await page.setViewportSize(PHONE_SCREEN);
  return page;
}

/** The opened item's More, in its strip. */
function moreControl(page: Page): Locator {
  return readingView(page)
    .locator("[data-inbox-reading-bar]")
    .getByRole("button", { exact: true, name: "More" });
}

/** A phone's page on the Inbox at `path`, once its list draws `rows` rows. */
async function openPhoneInbox(user: BrowserContext, path = "/", rows = 3): Promise<Page> {
  const page = await phonePage(user);
  await page.goto(path);
  await expect(page.locator("[data-inbox-row]")).toHaveCount(rows);
  return page;
}

/** Two questions and a reply on a phone's screen: a short one, an urgent one long enough to
 *  scroll, and a comment thread. */
async function seedPhoneInbox(): Promise<{
  longFirstLine: string;
  longId: string;
  shortId: string;
  shortQuestion: string;
  thread: string;
}> {
  await createProject({ key: "CORE", name: "Core" });
  const lease = await createIssue({ project: "CORE", title: "Lease handover" });
  const shortQuestion = "Ship the lease handover before the freeze, or hold it for the audit?";
  const short = await createAsk(lease.key, { question: shortQuestion }, session);
  const replay = await createIssue({ project: "CORE", title: "Replay budget" });
  const longFirstLine = "How far back does a replay go, and what does it read first?";
  const notes = Array.from(
    { length: 12 },
    (_, index) =>
      `Note ${index + 1}: the replay reads the ledger, then the mirror, and each keeps a clock of its own that drifts.`
  );
  const long = await createAsk(
    replay.key,
    { question: [longFirstLine, ...notes].join("\n\n"), urgency: "high" },
    session
  );
  const thread = replyRowId(
    await seedCommentThread(
      replay.key,
      "Which window suits the replay?",
      "Two hours from tonight, after the freeze lifts."
    )
  );
  return { longFirstLine, longId: long.id, shortId: short.id, shortQuestion, thread };
}

// The phone's list: its first row's content starts within 56 px of the screen's top, nothing
// holds still, and one bar of 44 px holds the page's name, Inbox search and Inbox options. Search
// opens its box in that bar and gives the focus back to its control as it closes, and the options
// open Filter, Mark all read and View under it; neither shows until it is pressed. A question's
// row names who asked and shows the question; a thread's row names who replied. The numbers are
// read first, before any check of the design.
// SLOW(>=2s): two questions and a thread seeded, then the bar's two controls opened and closed.
test("on a phone the Inbox lists its first row within 56 px of the top, under one bar of 44 px that holds Search and Options @phone @phone-only", async ({
  browser,
}, testInfo) => {
  const seed = await seedPhoneInbox();
  const alice = await asUser(browser, "alice");
  const numbers: Record<string, number> = {};
  try {
    const page = await openPhoneInbox(alice);
    const rows = page.locator("[data-inbox-row]");
    await page.screenshot({ path: testInfo.outputPath("phone-inbox-list.png") });
    const list = await screenNumbers(rows.first(), null, PHONE_SCREEN.height);
    numbers.firstRowContentTop = list.wordsTop;
    numbers.heldStill = list.heldStill;
    expect.soft(numbers.firstRowContentTop).toBeLessThanOrEqual(CONTENT_STARTS_BY);
    expect.soft(numbers.heldStill).toBeLessThanOrEqual(FROZEN_AT_MOST);

    const bar = page.locator("[data-inbox-phone-bar]");
    await expect(bar).toBeVisible();
    await expect(page.locator("header:visible")).toHaveCount(1);
    const barEdges = await edges(bar);
    numbers.barHeight = barEdges.bottom - barEdges.top;
    expect(numbers.barHeight).toBeLessThanOrEqual(FROZEN_AT_MOST);
    await expect(inboxSearchBox(page)).toHaveCount(0);
    for (const name of ["Filter", "Mark all read", "View"]) {
      await expect(page.getByRole("button", { exact: true, name })).toBeHidden();
    }

    const askRow = inboxRow(page, seed.shortId);
    await expect(askRow).toContainText("e2e-session-title");
    await expect(askRow.locator("[data-inbox-row-text]")).toContainText(seed.shortQuestion);
    await expect(inboxRow(page, seed.thread).locator("[data-inbox-row-text]")).toContainText(
      `${THREAD_SESSION.session_id.slice(0, 8)}`
    );
    await assertPageFits(page);

    // Inbox search opens its box in the bar, which stays one line, and closes it again, the
    // focus back on Inbox search.
    const search = bar.getByRole("button", { exact: true, name: "Inbox search" });
    await search.click();
    await expect(inboxSearchBox(page)).toBeFocused();
    const searching = await edges(bar);
    expect(searching.bottom - searching.top).toBeLessThanOrEqual(FROZEN_AT_MOST);
    await bar.getByRole("button", { exact: true, name: "Close search" }).click();
    await expect(inboxSearchBox(page)).toHaveCount(0);
    await expect(search).toBeFocused();

    // Inbox options holds the bar's fields and controls under it.
    const options = bar.getByRole("button", { exact: true, name: "Inbox options" });
    await options.click();
    for (const name of ["Filter", "View"]) {
      await expect(page.getByRole("button", { exact: true, name })).toBeVisible();
    }
    await expect(page.getByRole("link", { exact: true, name: "Answered by you" })).toBeVisible();
    await options.click();
    await expect(page.getByRole("button", { exact: true, name: "Filter" })).toBeHidden();
  } finally {
    await recordNumbers(testInfo, numbers);
    await alice.close();
  }
});

// The phone's opened item: the card's body starts within 56 px of the screen's top, an urgent
// question's too, and at most one strip of 44 px holds still, top and foot together. The strip
// slides away as the item scrolls down, so nothing holds still then, and comes back as it scrolls
// up. The arrows step through the rows in the list's order, and More holds the item's controls.
// The numbers are read first, before any check of the design.
// SLOW(>=2s): two questions and a thread seeded, then three opened items, two scrolls and the
// arrows through all three.
test("on a phone an opened item's card body starts within 56 px of the top, under one strip of 44 px that slides away on scroll @phone @phone-only", async ({
  browser,
}, testInfo) => {
  const seed = await seedPhoneInbox();
  const alice = await asUser(browser, "alice");
  const numbers: Record<string, number> = {};
  try {
    const page = await openPhoneInbox(alice);
    const view = readingView(page);

    await selectRow(page, seed.shortId);
    const shortCard = view.getByTestId(`ask-${seed.shortId}`);
    const shortWords = shortCard.getByText(seed.shortQuestion);
    await expect(shortWords).toBeVisible();
    await page.screenshot({ path: testInfo.outputPath("phone-inbox-question.png") });
    const opened = await screenNumbers(shortWords, ITEM_SCROLLER, PHONE_SCREEN.height);
    numbers.questionTop = opened.wordsTop;
    numbers.heldStill = opened.heldStill;
    numbers.questionBodyTop = await bodyTop(shortCard);
    expect.soft(numbers.questionBodyTop).toBeLessThanOrEqual(CONTENT_STARTS_BY);
    expect.soft(numbers.heldStill).toBeLessThanOrEqual(FROZEN_AT_MOST);
    await expect(page.getByRole("heading", { exact: true, level: 1, name: "Inbox" })).toHaveCount(
      0
    );
    await expect(view.getByRole("checkbox", { name: /^Select / })).toHaveCount(0);
    await assertPageFits(page);

    // An urgent question's body starts as high. Its urgency is its card's coloured edge and the
    // card's name, and no word in the strip.
    await selectRow(page, seed.longId);
    const longCard = view.getByTestId(`ask-${seed.longId}`);
    const longWords = longCard.getByText(seed.longFirstLine);
    await expect(longWords).toBeVisible();
    await page.screenshot({ path: testInfo.outputPath("phone-inbox-urgent-question.png") });
    numbers.urgentQuestionTop = (
      await screenNumbers(longWords, ITEM_SCROLLER, PHONE_SCREEN.height)
    ).wordsTop;
    numbers.urgentQuestionBodyTop = await bodyTop(longCard);
    expect.soft(numbers.urgentQuestionBodyTop).toBeLessThanOrEqual(CONTENT_STARTS_BY);
    const strip = view.locator("[data-inbox-reading-bar]");
    await expect(strip).toBeVisible();
    await expect(strip).not.toContainText("HIGH");
    await expect(view.getByTestId(`ask-${seed.longId}`)).toHaveAccessibleName("Urgency: High");
    const stripEdges = await edges(strip);
    numbers.stripHeight = stripEdges.bottom - stripEdges.top;
    expect(numbers.stripHeight).toBeLessThanOrEqual(FROZEN_AT_MOST);

    // Down, the strip slides away and nothing of the screen holds still; up, it comes back.
    await paneScroller(page).evaluate((scroller) => scroller.scrollBy(0, 400));
    await expect(strip).toHaveAttribute("data-inbox-strip-hidden", "");
    await expect.poll(async () => (await edges(strip)).bottom).toBeLessThanOrEqual(0);
    numbers.heldStillScrolledDown = (
      await screenNumbers(view, ITEM_SCROLLER, PHONE_SCREEN.height)
    ).heldStill;
    expect(numbers.heldStillScrolledDown).toBe(0);
    await page.screenshot({ path: testInfo.outputPath("phone-inbox-scrolled-down.png") });
    await paneScroller(page).evaluate((scroller) => scroller.scrollBy(0, -120));
    await expect(strip).not.toHaveAttribute("data-inbox-strip-hidden", "");
    await expect.poll(async () => (await edges(strip)).top).toBe(0);

    // The arrows step through the rows in the order the list draws them, each in place.
    const order = await drawnIds(page);
    const next = strip.getByRole("button", { exact: true, name: "Next item" });
    const previous = strip.getByRole("button", { exact: true, name: "Previous item" });
    for (const id of order.slice(order.indexOf(seed.longId) + 1)) {
      await next.click();
      await expect(view).toHaveAttribute("data-inbox-reading-row", id);
    }
    await expect(next).toBeDisabled();
    for (const id of order.slice(0, -1).reverse()) {
      await previous.click();
      await expect(view).toHaveAttribute("data-inbox-reading-row", id);
    }
    await expect(previous).toBeDisabled();

    // A thread's controls are under More, over the item.
    await selectRow(page, seed.thread);
    await page.screenshot({ path: testInfo.outputPath("phone-inbox-thread.png") });
    const controls = await headControls(page);
    await expect(controls.locator(`[data-inbox-dismiss="${seed.thread}"]`)).toBeVisible();
    await page.screenshot({ path: testInfo.outputPath("phone-inbox-thread-more.png") });
  } finally {
    await recordNumbers(testInfo, numbers);
    await alice.close();
  }
});

// The phone's opened item with the keyboard up: at most one strip of 44 px holds still, the
// card's body starts within 56 px of the top, and the question and answer box stay above the
// keyboard. The numbers are read before the limits are checked.
// SLOW(>=2s): two questions and a thread seeded, then one item opened and typed in.
test("on a phone with the keyboard up an opened item holds at most 44 px still and keeps its question and box above the keyboard @phone @phone-only", async ({
  browser,
}, testInfo) => {
  const seed = await seedPhoneInbox();
  const alice = await asUser(browser, "alice");
  const numbers: Record<string, number> = {};
  try {
    const page = await openPhoneInbox(alice);
    await selectRow(page, seed.shortId);
    const card = readingView(page).getByTestId(`ask-${seed.shortId}`);
    const box = card.getByRole("textbox", { name: "Your answer" });
    await expect(box).toBeVisible();

    const above = PHONE_SCREEN.height - PHONE_KEYBOARD;
    await keyboardFollowsFocus(page, above);
    await box.click();
    await box.pressSequentially("Hold it for the audit.");
    await expect.poll(async () => (await edges(box)).bottom).toBeLessThanOrEqual(above);
    await page.screenshot({
      clip: { height: above, width: PHONE_SCREEN.width, x: 0, y: 0 },
      path: testInfo.outputPath("phone-inbox-keyboard.png"),
    });
    const words = card.getByText(seed.shortQuestion);
    const typing = await screenNumbers(words, ITEM_SCROLLER, above);
    numbers.visibleHeight = above;
    numbers.heldStill = typing.heldStill;
    numbers.questionTop = typing.wordsTop;
    numbers.questionBodyTop = await bodyTop(card);
    numbers.questionBottom = (await edges(words)).bottom;
    numbers.boxBottom = (await edges(box)).bottom;
    expect.soft(numbers.heldStill).toBeLessThanOrEqual(FROZEN_AT_MOST);
    expect.soft(numbers.questionTop).toBeGreaterThanOrEqual(numbers.heldStill);
    expect.soft(numbers.questionBodyTop).toBeLessThanOrEqual(CONTENT_STARTS_BY);
    expect.soft(numbers.questionBottom).toBeLessThanOrEqual(above);
    expect.soft(numbers.boxBottom).toBeLessThanOrEqual(above);
  } finally {
    await recordNumbers(testInfo, numbers);
    await alice.close();
  }
});

// The shell draws no bar of its own over the phone's Inbox, whose own bar holds the control that
// opens the navigation. While the Inbox's read is out, and once it has failed, that bar is not
// drawn, so the shell keeps its own: the navigation is one tap away whatever the Inbox's state.
test("on a phone the navigation is one tap away while the Inbox loads and after its read fails @phone @phone-only", async ({
  browser,
}) => {
  const alice = await asUser(browser, "alice");
  try {
    const page = await phonePage(alice);
    const failing = Promise.withResolvers<void>();
    await page.route(INBOX_READ, async (route) => {
      await failing.promise;
      await route.fulfill({
        body: JSON.stringify({ code: "INTERNAL", error: "The Inbox is down." }),
        contentType: "application/json",
        status: 500,
      });
    });
    await page.goto("/");
    const navigation = page.getByRole("button", { name: /^(Menu|Open navigation)$/ });
    await expect(page.getByLabel("Loading your inbox")).toBeVisible();
    await expect(navigation).toBeVisible();

    failing.resolve();
    await expect(page.getByText("Could not load your inbox.")).toBeVisible();
    await expect(navigation).toBeVisible();
    await navigation.click();
    await expect(page.getByRole("dialog", { name: "Navigation" })).toBeVisible();
  } finally {
    await alice.close();
  }
});

// An address-narrowed list counts the filters on Inbox options while it is closed. The chips
// stand in Filter, not under the bar. Removing them there leaves the search text alone.
test("on a phone a narrowed Inbox counts its filters on Inbox options and lists the chips in Filter @phone @phone-only", async ({
  browser,
}) => {
  const seed = await seedPhoneInbox();
  const alice = await asUser(browser, "alice");
  try {
    const page = await openPhoneInbox(
      alice,
      `/?agent=${session.actor.id}&assignee=everyone&type=question&q=replay`,
      1
    );
    const rows = page.locator("[data-inbox-row]");
    await expect(inboxRow(page, seed.longId)).toBeVisible();
    const options = page.getByRole("button", { exact: true, name: "Inbox options" });
    await expect(options).toHaveAttribute("aria-expanded", "false");
    await expect(options).toHaveAccessibleDescription("3 active filters");
    await expect(control(page, CONTROL.chip)).toHaveCount(0);
    const clear = page.getByRole("button", { exact: true, name: "Clear filters" });
    await expect(clear).toHaveCount(0);
    const panel = await openFilterFields(page);
    const chips = panel.getByRole("button", { name: /^Remove .* filter$/ });
    await expect(chips).toHaveCount(3);
    await expect(clear).toHaveCount(0);

    // The agent's chip stands with the other two. Remove it last: its own press also clears Type.
    for (const name of [
      "Remove Type: Question filter",
      "Remove Assignee: everyone filter",
      /^Remove Asks from .* filter$/,
    ]) {
      const chip = panel.getByRole("button", { exact: true, name });
      await expect(chip).toBeVisible();
      await chip.click();
      await expect(chip).toHaveCount(0);
    }
    await page.keyboard.press("Escape");
    await expect(panel).toHaveCount(0);
    await hidePhoneOptions(page);
    await expect(options).toHaveAccessibleDescription("");
    await expect(control(page, CONTROL.chip)).toHaveCount(0);
    await expect(rows).toHaveCount(2);
    await expect(inboxRow(page, seed.thread)).toBeVisible();
    await expect(inboxSearchBox(page)).toHaveValue("replay");
    const address = new URL(page.url()).searchParams;
    expect([...address.keys()]).toEqual(["q"]);
    expect(address.get("q")).toBe("replay");
  } finally {
    await alice.close();
  }
});

// A search the address brings opens the bar's box. Emptying it keeps the box, with the focus in
// it, so a phone's keyboard stays up and the next keys are typed rather than read as the Inbox's
// own keys; only Close search shuts it.
test("on a phone emptying a search the address brought keeps the search box open with the focus in it @phone @phone-only", async ({
  browser,
}) => {
  await seedPhoneInbox();
  const alice = await asUser(browser, "alice");
  try {
    const page = await openPhoneInbox(alice, "/?q=lease", 1);
    const box = inboxSearchBox(page);
    await expect(box).toHaveValue("lease");
    await box.click();
    await box.fill("");
    await expect(page.locator("[data-inbox-row]")).toHaveCount(3);
    await expect(box).toBeFocused();
    await page.keyboard.type("replay");
    await expect(box).toHaveValue("replay");

    await page
      .locator("[data-inbox-phone-bar]")
      .getByRole("button", { exact: true, name: "Close search" })
      .click();
    await expect(box).toHaveCount(0);
  } finally {
    await alice.close();
  }
});

// The strip comes before the item, so the focus and a screen reader reach Back, the arrows and
// More first: Shift+Tab from the item's scroller, where opening a row leaves the focus, lands on
// More. With the strip slid away, the focus brings it back, and opening More keeps it there while
// the focus moves into the panel under it.
// SLOW(>=2s): two questions and a thread seeded, then one item scrolled and walked by key.
test("on a phone an opened item's strip comes first in the focus order and stays while More is open @phone @phone-only", async ({
  browser,
}) => {
  const seed = await seedPhoneInbox();
  const alice = await asUser(browser, "alice");
  try {
    const page = await openPhoneInbox(alice);
    await selectRow(page, seed.longId);
    const view = readingView(page);
    const strip = view.locator("[data-inbox-reading-bar]");
    const more = strip.getByRole("button", { exact: true, name: "More" });
    await expect(paneScroller(page)).toBeFocused();
    await page.keyboard.press("Shift+Tab");
    await expect(more).toBeFocused();

    // Slid away under a scroll, the strip comes back for the focus and stays while More is open.
    await paneScroller(page).evaluate((scroller) => scroller.scrollBy(0, 400));
    await expect(strip).toHaveAttribute("data-inbox-strip-hidden", "");
    await more.focus();
    await page.keyboard.press("Enter");
    await expect(more).toHaveAttribute("aria-expanded", "true");
    await expect(strip).not.toHaveAttribute("data-inbox-strip-hidden", "");
    await page.keyboard.press("Tab");
    await expect(view.locator("[data-inbox-more-menu]")).toBeVisible();
    await expect.poll(async () => (await edges(strip)).top).toBe(0);
  } finally {
    await alice.close();
  }
});

// The Inbox's keys reach what they name on a phone: `f` opens the bar's search with the focus in
// it, and `h`, from a question's row or from its opened item, opens More at the question's
// Snooze, on the screen.
// SLOW(>=2s): two questions and a thread seeded, then the keys from the list and the item.
test("on a phone f opens the search and h opens More at the question's Snooze @phone @phone-only", async ({
  browser,
}) => {
  const seed = await seedPhoneInbox();
  const alice = await asUser(browser, "alice");
  try {
    const page = await openPhoneInbox(alice);
    await page.locator("body").focus();
    await page.keyboard.press("f");
    await expect(inboxSearchBox(page)).toBeFocused();
    await page.keyboard.press("Escape");
    await expect(inboxSearchBox(page)).not.toBeFocused();

    const view = readingView(page);
    const snooze = view.locator("[data-inbox-snooze]");
    // From the question's row: its item opens at its Snooze.
    await inboxRow(page, seed.shortId).focus();
    await page.keyboard.press("h");
    await expect(view).toHaveAttribute("data-inbox-reading-row", seed.shortId);
    await expect(snooze).toBeFocused();
    await expect(snooze).toBeVisible();

    // From the opened item: the same Snooze, with More shut before the key.
    await backToList(page);
    await selectRow(page, seed.longId);
    await expect(paneScroller(page)).toBeFocused();
    await expect(view.locator("[data-inbox-more-menu]")).toBeHidden();
    await page.keyboard.press("h");
    await expect(snooze).toBeFocused();
    await expect(snooze).toBeVisible();
  } finally {
    await alice.close();
  }
});

// More takes Escape wherever the focus is, so with More open the search bar `$mod+k` opened under
// it lost its first Escape to More, and stayed open. The bar opening from outside More closes More
// first, and a Snooze's list in More with it, as it closes every shared panel: the bar's Escape
// then closes the bar alone, and the focus goes back to More, not to the body.
// SLOW(>=2s): a question seeded, then its More opened twice under the bar's key.
test("on a phone the search bar's key over an open More closes More first, and a Snooze's list in it, and the bar's Escape closes the bar alone with the focus on More @phone @phone-only", async ({
  browser,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Lease handover" });
  const ask = await createAsk(issue.key, { question: "Ship the handover?" }, session);
  const alice = await asUser(browser, "alice");
  try {
    const page = await openPhoneInbox(alice, "/", 1);
    await selectRow(page, ask.id);
    const more = moreControl(page);
    const snooze = readingView(page).locator("[data-inbox-snooze]");
    const list = page.getByRole("listbox", { name: /^Snooze .* options$/ });
    const bar = page.getByRole("dialog", { name: "Search" });
    const mod = await modKey(page);
    for (const from of ["More", "a Snooze's list in More"] as const) {
      await more.click();
      await expect(more).toHaveAttribute("aria-expanded", "true");
      if (from === "More") {
        await snooze.focus();
      } else {
        await snooze.click();
        await expect(list).toBeVisible();
      }
      await page.keyboard.press(`${mod}+k`);
      await expect(bar).toBeVisible();
      await expect(
        more,
        `from ${from}: the bar opened and left More open under it`
      ).toHaveAttribute("aria-expanded", "false");
      await expect(list).toHaveCount(0);

      await page.keyboard.press("Escape");
      await expect(bar, `from ${from}: the bar's Escape left the bar open`).toHaveCount(0);
      await expect(more).toHaveAttribute("aria-expanded", "false");
      await expect(more, `from ${from}: the bar's Escape left the focus off More`).toBeFocused();
    }
  } finally {
    await alice.close();
  }
});

// Request changes is drawn inside More, and its Escape reached More first, which hid with the
// dialog in it and left the dialog open. While a dialog drawn in More stands open, Escape is the
// dialog's: it closes the dialog alone, More stays open, and the focus goes back to Request
// changes.
// SLOW(>=2s): a document's approval requested, then its item's Request changes opened in More.
test("on a phone Escape in Request changes opened from More closes the dialog alone, and More stays open with the focus on Request changes @phone @phone-only", async ({
  browser,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", spec: "The plan.", title: "Design gate" });
  const requested = withOpenedAsk(await requestApproval(issue.primary_artifact_id, {}, session));
  const alice = await asUser(browser, "alice");
  try {
    const page = await openPhoneInbox(alice, "/", 1);
    await selectRow(page, requested.ask.id);
    const head = await headControls(page);
    const more = moreControl(page);
    const request = head.getByRole("button", { exact: true, name: "Request changes" });
    await request.click();
    const dialog = page.getByRole("dialog", { name: "Request changes" });
    await expect(dialog.getByLabel("Reason")).toBeFocused();

    await page.keyboard.press("Escape");
    await expect(dialog, "Escape in Request changes left the dialog open").toHaveCount(0);
    await expect(more, "Escape in Request changes closed More").toHaveAttribute(
      "aria-expanded",
      "true"
    );
    await expect(readingView(page).locator("[data-inbox-more-menu]")).toBeVisible();
    await expect(request, "the dialog's Escape left the focus off Request changes").toBeFocused();
  } finally {
    await alice.close();
  }
});

// Request changes and the approval chip, among More's controls, open their dialogs inside More.
// Safari focuses no button a pointer presses, so the focus stayed on More as a dialog opened, and
// the dialog's Escape gave it back to More rather than to the control that opened it. Each control
// takes the focus as it opens its dialog. The row presses each as Safari does, its mousedown taking
// no focus.
// SLOW(>=2s): a document's approval requested, then two dialogs opened from More and closed.
test("on a phone the approval chip and Request changes, pressed in More as Safari presses them, get the focus back from their dialogs' Escape @phone @phone-only", async ({
  browser,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", spec: "The plan.", title: "Design gate" });
  const requested = withOpenedAsk(await requestApproval(issue.primary_artifact_id, {}, session));
  const alice = await asUser(browser, "alice");
  try {
    const page = await openPhoneInbox(alice, "/", 1);
    await selectRow(page, requested.ask.id);
    const head = await headControls(page);
    // The chip first: its Escape leaves the focus on the chip, where Request changes' own press
    // must still move it.
    const openers = [
      [head.getByRole("button", { name: /^Awaiting approval/ }), "Reviews"],
      [head.getByRole("button", { exact: true, name: "Request changes" }), "Request changes"],
    ] as const;
    for (const [opener, name] of openers) {
      await opener.evaluate((button) =>
        button.addEventListener("mousedown", (event) => event.preventDefault())
      );
      await opener.click();
      const dialog = page.getByRole("dialog", { name });
      await expect(dialog).toBeVisible();
      await page.keyboard.press("Escape");
      await expect(dialog).toHaveCount(0);
      await expect(
        opener,
        `${name}'s Escape left the focus off the control that opened it`
      ).toBeFocused();
    }
  } finally {
    await alice.close();
  }
});

// A row held in its opened view past the list - the reader is typing an answer when the server
// takes the question away - stands where it stood: the arrows are enabled exactly where a step
// moves. Held as the last row, it has no next row, and its previous row is the one above it.
// SLOW(>=2s): two questions and a thread seeded, then one answer typed and its question withdrawn.
test("on a phone a question withdrawn while the reader answers it keeps its place: no next item after the last row @phone @phone-only", async ({
  browser,
}) => {
  const seed = await seedPhoneInbox();
  const alice = await asUser(browser, "alice");
  try {
    const page = await openPhoneInbox(alice);
    const order = await drawnIds(page);
    const last = order[order.length - 1] ?? "";
    expect([seed.shortId, seed.longId]).toContain(last);

    await selectRow(page, last);
    const view = readingView(page);
    const card = view.getByTestId(`ask-${last}`);
    await card.locator("[data-ask-answer]").fill("Only on a cold start.");
    await resolveAsk(last, { kind: "retracted", reason: "Answered on another issue." }, session);
    await expect(card.getByTestId("ask-resolution-badge")).toBeVisible();
    await expect(view).toHaveAttribute("data-inbox-reading-row", last);

    const strip = view.locator("[data-inbox-reading-bar]");
    await expect(strip.getByRole("button", { exact: true, name: "Next item" })).toBeDisabled();
    const previous = strip.getByRole("button", { exact: true, name: "Previous item" });
    await expect(previous).toBeEnabled();
    await previous.click();
    await expect(view).toHaveAttribute("data-inbox-reading-row", order[order.length - 2] ?? "");
  } finally {
    await alice.close();
  }
});
