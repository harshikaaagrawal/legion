/** @stack real
 *  These rows need the real server to index ask blocks and decision ties, determine whose turn
 *  it is, render the approval of a stored document version, and read back the answers, Keeps
 *  and anchored Changes the reader sends. The inventory reads the same records on both builds. */

// DOM contract (INFRA-5702): data-ask-body and data-decision-card mark the shared roots.
// AskCard still carries data-ask-card and the ask-<id> test id. The answer field is marked
// data-ask-answer. Only real options carry data-ask-option. The body's type, author and time
// stand on a first line of their own above the question, except that the document frame draws
// the question and type.
// The decision card sits in its existing section or margin placement; its time is a <time>.

import { readFile, writeFile } from "node:fs/promises";
import { DECISION_KIND_WORDS } from "../web/src/features/decision-card/decision-card-words";
import { presetPath } from "../web/src/features/issue-page/issue-address";
import {
  answerAsk,
  createAsk,
  createIssue,
  createProject,
  getAsk,
  getInbox,
  getIssueDecisions,
  listComments,
  listMyAnswers,
  mintAgentToken,
} from "./api";
import { pressMenuItem } from "./ask-card";
import {
  ASK_TODAY,
  type AskTodayDecision,
  type AskTodaySeed,
  awaitDecisions,
  type MainHolds,
  mainHolds,
  READER,
  seedAskToday,
  writeDecision,
} from "./dashboard-seed";
import { countOf, literal, nextFive, waitingOf } from "./dashboard-support";
import { documentEditor, setSheet } from "./editor";
import { openFilterPanel } from "./filters";
import { focusLabel } from "./focus";
import { drawer, peekTrigger } from "./inbox-drawer";
import {
  backToList,
  inboxPane,
  inboxRow,
  paneScroller,
  readingView,
  selectedRow,
  selectRow,
} from "./inbox-pane";
import { inboxAt } from "./inbox-pane-scroll";
import { holdReadMarks, replyRowId } from "./inbox-threads";
import { specBlockRef } from "./issue-layout-seed-text";
import { viewportAt } from "./issue-page";
import { openedRecord, threadsPath } from "./issue-page-threads";
import { isPhone } from "./reading-pane";
import { navigateInApp } from "./sends";
import { expect, type Locator, type Page, test } from "./test";
import { type ApiRequests, expectLoadSettled, watchApiRequests } from "./traffic";

const BODY = "[data-ask-body]";
const CARD = "[data-decision-card]";
const ANSWER = "[data-ask-answer]";
const OPTION = "[data-ask-option]";
const DISCLOSURE = "Add a note or answer in your own words";
const CHANGE = "Measure the update rate before fixing the count.";
const SHAPED_ANSWER = "Can we try the smaller batch first?";
const inventoryFile = process.env.ASK_INVENTORY_FILE;
const recording = process.env.ASK_INVENTORY === "record";
const inventoryMode = recording || inventoryFile !== undefined;

let holds: MainHolds | undefined;
test.use({ signedIn: READER });
test.beforeAll(async () => {
  holds = await mainHolds();
});

async function seed(): Promise<AskTodaySeed> {
  if (holds === undefined) throw new Error("The server probe did not run");
  return seedAskToday(holds);
}

function button(scope: Locator, name: string): Locator {
  return scope.getByRole("button", { exact: true, name });
}

function ask(scope: Page | Locator, id: string): Locator {
  return scope.getByTestId(`ask-${id}`);
}

function turn(page: Page, id: string): Locator {
  return ask(page.locator(`[data-turn="ask:${id}"]`), id);
}

function spec(seed: AskTodaySeed): string {
  return `/issues/${seed.key}/spec`;
}

function conversation(seed: AskTodaySeed): string {
  return `/issues/${seed.key}/conversation`;
}

function margin(page: Page): Locator {
  return page.getByTestId("margin-sheet");
}

function block(page: Page | Locator): Locator {
  return page.locator(`[data-dispatch-ask-block="${ASK_TODAY.blockId}"]`);
}

function answerRow(page: Page, id: string): Locator {
  return page.locator(`[data-answer-row="${id}"]`).filter({
    has: page.getByRole("button", { exact: true, name: "Change answer" }),
  });
}

async function openChangeAnswer(page: Page, id: string): Promise<Locator> {
  await button(answerRow(page, id), "Change answer").click();
  return ask(page.locator(`[data-answer-card="${id}"]`), id);
}

async function wide(page: Page): Promise<void> {
  await page.setViewportSize(viewportAt(1440));
}

async function narrow(page: Page): Promise<void> {
  await page.setViewportSize(viewportAt(1279));
}

interface Surface {
  readonly name: string;
  readonly id: (seed: AskTodaySeed) => string;
  readonly block?: boolean;
  readonly changing?: boolean;
  readonly multiple?: boolean;
  readonly question: string;
  open(page: Page, seed: AskTodaySeed): Promise<Locator>;
}

const SURFACES: readonly Surface[] = [
  {
    id: (seed) => seed.asks.byOption.id,
    name: "Inbox beside the reading pane at 1440 px",
    question: ASK_TODAY.optionQuestion,
    async open(page, seed) {
      await wide(page);
      await page.goto(inboxAt(seed.asks.byOption.id));
      return ask(inboxPane(page), seed.asks.byOption.id);
    },
  },
  {
    id: (seed) => seed.asks.byOption.id,
    name: "Inbox reading view at 1279 px",
    question: ASK_TODAY.optionQuestion,
    async open(page, seed) {
      await narrow(page);
      await page.goto("/");
      // Below 1280 px the list's short row only names the ask: the reading view the row opens in
      // place of the list draws its card (INFRA-5200).
      const row = inboxRow(page, seed.asks.byOption.id);
      await expect(row).toBeVisible();
      await expect(ask(row, seed.asks.byOption.id)).toHaveCount(0);
      await expect(row.locator(BODY)).toHaveCount(0);
      // The row's age, as `selectRow` clicks it. The view then draws in place of the list, under
      // the pointer the click left, and a reference link it draws there - its head's owner link,
      // or a reference in the card's words - starts its hover card, whose prefetch is a read the
      // row's own script caused, not the view. So the pointer moves off right after the click,
      // here rather than in `selectRow`, which rows that read no traffic share. Below 1280 px,
      // (0, 0) is in the left padding of the top bar, which draws no reference link (`app.tsx`)
      // and stays at the top of the window: the open view fills the window and scrolls in a box
      // of its own (`useInboxFillsViewport`), so no scroll puts a link there.
      await row.locator("time").first().click();
      await page.mouse.move(0, 0);
      return ask(readingView(page), seed.asks.byOption.id);
    },
  },
  {
    id: (seed) => seed.asks.byOption.id,
    name: "Inbox drawer",
    question: ASK_TODAY.optionQuestion,
    async open(page, seed) {
      await wide(page);
      await page.goto("/agents");
      await peekTrigger(page).click();
      return ask(drawer(page), seed.asks.byOption.id);
    },
  },
  {
    id: (seed) => seed.records.thread,
    multiple: true,
    name: "ThreadBody",
    question: "Which orders work for the next batch?",
    async open(page, seed) {
      await wide(page);
      await page.goto("/?type=reply");
      await inboxRow(page, replyRowId(seed.records.thread)).locator("time").first().click();
      return ask(inboxPane(page).locator('[data-inbox-thread-body="ask"]'), seed.records.thread);
    },
  },
  {
    id: (seed) => seed.records.anchored,
    name: "reading pane for an anchored ask",
    question: "How should the reader order these items?",
    async open(page, seed) {
      await wide(page);
      await page.goto(inboxAt(seed.records.anchored));
      return ask(inboxPane(page), seed.records.anchored);
    },
  },
  {
    id: (seed) => seed.asks.byOption.id,
    name: "Conversation tab",
    question: ASK_TODAY.optionQuestion,
    async open(page, seed) {
      await wide(page);
      await page.goto(conversation(seed));
      return turn(page, seed.asks.byOption.id);
    },
  },
  {
    changing: true,
    id: (seed) => seed.records.changed,
    name: "Answers page in change mode",
    question: "Which batch should run first?",
    async open(page, seed) {
      await wide(page);
      await page.goto("/answers");
      return openChangeAnswer(page, seed.records.changed);
    },
  },
  {
    block: true,
    id: (seed) => seed.records.block,
    name: "document ask block",
    question: ASK_TODAY.blockQuestion,
    async open(page, seed) {
      await wide(page);
      await page.goto(seed.blockPath);
      return ask(block(documentEditor(page)), seed.records.block);
    },
  },
  {
    id: (seed) => seed.records.anchored,
    name: "comments margin",
    question: "How should the reader order these items?",
    async open(page, seed) {
      await wide(page);
      await page.goto(spec(seed));
      return ask(margin(page), seed.records.anchored);
    },
  },
];

const KIND = /^question$/i;

interface Box {
  readonly height: number;
  readonly width: number;
  readonly x: number;
  readonly y: number;
}

/** The words' box, their first text rectangle (not the box of a paragraph that can span several
 *  lines) and the boxes of the first line's parts, all read in one layout. A row above the ask can
 *  change height between two reads - the Conversation drops the "New" label above its unread turns
 *  once it marks the issue read, which moves every turn below it up the page - so boxes read at
 *  different moments can disagree about where the line is. */
async function readFirstLine(
  words: Locator,
  parts: readonly Locator[]
): Promise<{ first: { bottom: number; right: number; top: number }; parts: Box[]; words: Box }> {
  const nodes = await Promise.all([words, ...parts].map((part) => part.elementHandle()));
  return words.evaluate((_, elements) => {
    const [wordsNode, ...partNodes] = elements;
    const range = document.createRange();
    range.selectNodeContents(wordsNode);
    const line = range.getClientRects()[0] ?? wordsNode.getBoundingClientRect();
    const box = (node: Element): Box => {
      const rect = node.getBoundingClientRect();
      return { height: rect.height, width: rect.width, x: rect.x, y: rect.y };
    };
    return {
      first: { bottom: line.bottom, right: line.right, top: line.top },
      parts: partNodes.map(box),
      words: box(wordsNode),
    };
  }, nodes);
}

/** An open ask's first line: the kind, the asker and the time, in that order, on a line of its
 *  own above the words, from the words' left edge, with the words under it across the row's
 *  whole width. The asker and the time share one line, except when the caller allows a long
 *  name to give up its width and the body is narrower than 32rem. `author` is the asker's
 *  name, or the asker's own element where its words are not known ahead. */
async function expectRow(
  body: Locator,
  question: string,
  author: string | Locator,
  { timeMayMoveUnderName = false }: { timeMayMoveUnderName?: boolean } = {}
): Promise<void> {
  const words = body.getByText(question, { exact: true }).first();
  const kind = body.getByText(KIND).first();
  const asker =
    typeof author === "string" ? body.getByText(author, { exact: true }).first() : author;
  const time = body.locator("time").first();
  // The words' own column, and the row it shares with the line (`CardAskHeader`).
  const column = body.locator("[data-ask-card-words]").first();
  const row = body.locator("[data-ask-card-row]").first();
  for (const part of [words, kind, asker, time]) await expect(part).toBeVisible();
  // One read of one layout: the visibility waits above say each part is drawn, not that the rows
  // above the ask will not move before a later read.
  const {
    first,
    parts,
    words: wordsBox,
  } = await readFirstLine(words, [kind, asker, time, column, row]);
  const [kindBox, authorBox, timeBox, columnBox, rowBox] = parts;
  const boxes = [kindBox, authorBox, timeBox];
  expect(
    Math.abs(columnBox.width - rowBox.width),
    "the words under the first line take the whole row"
  ).toBeLessThanOrEqual(1);
  // Each part ends at or above the top of the words' first line.
  for (const box of boxes) {
    expect(
      box.y + box.height,
      "a part of the first line stands beside or under the words"
    ).toBeLessThanOrEqual(first.top + 1);
  }
  expect(
    Math.abs(kindBox.x - wordsBox.x),
    "the first line does not start at the words' left edge"
  ).toBeLessThanOrEqual(1);
  for (const [index, box] of boxes.entries()) {
    const previous = boxes[index - 1];
    if (previous === undefined) continue;
    const sameLine = box.y < previous.y + previous.height && previous.y < box.y + box.height;
    const inOrder = sameLine
      ? box.x >= previous.x + previous.width - 1
      : box.y >= previous.y + previous.height - 1;
    expect(inOrder, "the first line runs out of order").toBe(true);
  }
  if (timeMayMoveUnderName) {
    // The body's own box decides, as its container rule does (`@container/ask-body`): the content
    // box of the root, against 32rem of the root's type.
    const narrowBody = await body.evaluate((node) => {
      const style = getComputedStyle(node);
      const content =
        node.clientWidth -
        Number.parseFloat(style.paddingLeft) -
        Number.parseFloat(style.paddingRight);
      return content < 32 * Number.parseFloat(getComputedStyle(document.documentElement).fontSize);
    });
    if (narrowBody) return;
  }
  expect(
    timeBox.y < authorBox.y + authorBox.height && authorBox.y < timeBox.y + timeBox.height,
    "the time opens a line of its own"
  ).toBe(true);
}

/** The words of an ask take the body's whole column, the box beside the bullet's gutter, their
 *  left and right edges within 2 px of its own; and the ask body draws no inline
 *  `[data-ask-hand-on]` control (Hand this question to… lives in the split button's menu). */
async function expectWholeColumn(body: Locator, question: string): Promise<void> {
  const words = body.getByText(question, { exact: true }).first();
  await expect(words).toBeVisible();
  // The words are drawn, waited for above, and the column is drawn with them.
  const place = await words.evaluate((node) => {
    const root = node.closest("[data-ask-body]");
    const column = root?.querySelector("[data-ask-bullet]")?.nextElementSibling;
    const hasHandOn = root?.querySelector("[data-ask-hand-on]") != null;
    const own = node.getBoundingClientRect();
    const box = column?.getBoundingClientRect();
    return {
      column: box === undefined ? null : { left: box.left, right: box.right },
      hasHandOn,
      words: { left: own.left, right: own.right },
    };
  });
  if (place.column === null) throw new Error("the ask body draws no column beside its bullet");
  expect(
    Math.abs(place.words.left - place.column.left),
    "the words do not start at the column's left edge"
  ).toBeLessThanOrEqual(2);
  expect(
    Math.abs(place.words.right - place.column.right),
    "the words do not reach the column's right edge"
  ).toBeLessThanOrEqual(2);
  expect(place.hasHandOn, "the ask body draws an inline Asked of control").toBe(false);
}

async function expectOrdered(parts: readonly Locator[]): Promise<void> {
  for (const part of parts) await expect(part).toBeVisible();
  // The parts can have different wrappers on different surfaces. Compare their DOM order.
  const nodes = await Promise.all(parts.map((part) => part.elementHandle()));
  const inOrder = await parts[0]?.evaluate(
    (_, elements) =>
      elements.every((node, index) => {
        const next = elements[index + 1];
        return (
          next === undefined ||
          Boolean(node.compareDocumentPosition(next) & Node.DOCUMENT_POSITION_FOLLOWING)
        );
      }),
    nodes
  );
  expect(inOrder, "the answer parts run in the same order in the body").toBe(true);
}

// SLOW(>=2s): seed the real records and open each of the nine surfaces in turn.
test("each surface draws the ask with the one ask body", async ({ page }) => {
  test.skip(inventoryMode, "The inventory run reads the legacy layout as well");
  test.setTimeout(120_000);
  const data = await seed();
  for (const surface of SURFACES) {
    await test.step(surface.name, async () => {
      const card = await surface.open(page, data);
      await expect(card).toBeVisible();
      if (surface === SURFACES[0]) {
        await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", surface.id(data));
        await expect(inboxRow(page, surface.id(data)).locator(BODY)).toHaveCount(0);
      }
      const body = card.locator(BODY);
      await expect(body, surface.name).toHaveCount(1);
      await expect(card).toHaveAttribute("data-ask-card", surface.id(data));
      if (surface.block) {
        await expect(body).not.toContainText(surface.question);
        await expect(
          block(documentEditor(page)).getByRole("img", { name: ASK_TODAY.picture })
        ).toBeVisible();
      } else {
        await expectRow(body, surface.question, data.plannerName);
      }

      const role = surface.multiple ? "checkbox" : "radio";
      const options = ASK_TODAY.options.map(({ description, label }) =>
        body.getByRole(role, { exact: true, name: `${label} ${description}` })
      );
      for (const option of options) await expect(option).toHaveAttribute("data-ask-option", "");
      await expect(body.locator(OPTION)).toHaveCount(options.length);
      const other = body.getByRole(role, { exact: true, name: "Other" });
      await expect(other).not.toHaveAttribute("data-ask-option");
      await expectOrdered([
        ...(surface.block ? [] : [body.getByText(surface.question, { exact: true }).first()]),
        ...options,
        other,
        body.locator(ANSWER),
        button(body, surface.changing ? "Save answer" : "Answer"),
        // The split button's chevron, whose menu holds Ask back and Decline to answer;
        // a change of a recorded answer is saved or cancelled alone.
        button(body, surface.changing ? "Cancel" : "More actions"),
      ]);

      if (surface.multiple) {
        const thread = card.getByTestId(`thread-${surface.id(data)}`);
        await expect(thread).toContainText(ASK_TODAY.reply);
        await expect(body.getByTestId(`thread-${surface.id(data)}`)).toHaveCount(0);
        const [bodyBox, threadBox] = await Promise.all([body.boundingBox(), thread.boundingBox()]);
        expect(
          bodyBox !== null &&
            threadBox !== null &&
            (threadBox.y + threadBox.height <= bodyBox.y ||
              bodyBox.y + bodyBox.height <= threadBox.y),
          "AskCard's thread must sit wholly above or below its body"
        ).toBe(true);
      }
    });
  }
});

/** A question long enough to wrap at every width, which carol asks through a personal token of
 *  hers: the first line names her and whom she acted for (`askAsCarol`). */
const LONG_QUESTION =
  "Which of the three orders should the next batch take, now that the list changes several times an hour and a reader on a phone sees the newest items first?";
const THREAD_QUESTION = "Which orders work for the next batch?";

/** carol's open ask on the seeded issue, written with a personal token she minted through her
 *  agent's session, so its author is a person acting through a session. It waits on the issue's
 *  assignee, the reader. */
async function askAsCarol(key: string): Promise<string> {
  const token = await mintAgentToken("rollout helper", "carol");
  return (
    await createAsk(
      key,
      { question: LONG_QUESTION },
      { actor: { id: "e2e-carol-helper", kind: "session" }, as: "agent", token }
    )
  ).id;
}

/** One surface R1 names, opened at the project's own width - 1440 px in chromium, a phone's
 *  390 px in iphone - with the ask it shows, its words and its asker. */
interface LineSurface {
  readonly name: string;
  open(
    page: Page,
    seed: AskTodaySeed,
    long: string
  ): Promise<{ asker?: string; card: Locator; question: string }>;
}

/** The asker's own element (`AskHeader.tsx`'s `named`) is the sibling just before the span
 *  that holds the time and its dot. */
function askerBesideTheTime(body: Locator): Locator {
  return body.locator("time").first().locator("xpath=../preceding-sibling::*[1]");
}

const LINE_SURFACES: readonly LineSurface[] = [
  {
    name: "Inbox reading pane, or its reading view on a phone",
    async open(page, _seed, long) {
      if (isPhone(page)) {
        await page.goto("/");
        await selectRow(page, long);
      } else {
        await wide(page);
        await page.goto(inboxAt(long));
      }
      return { card: ask(inboxPane(page), long), question: LONG_QUESTION };
    },
  },
  {
    name: "Inbox drawer",
    async open(page, _seed, long) {
      if (!isPhone(page)) await wide(page);
      await page.goto("/agents");
      await peekTrigger(page).click();
      return { card: ask(drawer(page), long), question: LONG_QUESTION };
    },
  },
  {
    // Dashboard only lists unread replies. Open it before either Inbox thread card can mark
    // the reply read.
    name: "Dashboard's reply-thread item",
    async open(page, seed) {
      if (!isPhone(page)) await wide(page);
      // The margin beside it draws the same ask, whose newest reply a second on screen marks
      // read, which would take the item off the list while the row pages to it.
      await holdReadMarks(page);
      await page.goto(presetPath(seed.key, "dashboard"));
      const waiting = waitingOf(page.locator("#issue-dashboard-panel"));
      const count = countOf(waiting);
      await expect(count).toHaveText(/^\d+$/);
      // The count is drawn, waited for above, and the seed writes nothing more after it.
      const total = Number(await count.innerText());
      for (let drawn = 5; drawn < total; drawn += 5) await nextFive(waiting).click();
      return {
        asker: seed.plannerName,
        card: waiting.getByTestId(`dashboard-item-thread-${seed.records.thread}`),
        question: THREAD_QUESTION,
      };
    },
  },
  {
    name: "the Inbox drawer's reply-thread card",
    async open(page, seed) {
      if (!isPhone(page)) await wide(page);
      await page.goto("/agents");
      await peekTrigger(page).click();
      const row = drawer(page).locator(inboxRow(page, replyRowId(seed.records.thread)));
      return {
        asker: seed.plannerName,
        card: ask(row.locator("[data-inbox-thread-card]"), seed.records.thread),
        question: THREAD_QUESTION,
      };
    },
  },
  {
    name: "the Inbox's reply-thread card",
    async open(page, seed) {
      if (!isPhone(page)) await wide(page);
      await page.goto("/?type=reply");
      await selectRow(page, replyRowId(seed.records.thread));
      return {
        asker: seed.plannerName,
        card: ask(inboxPane(page).locator('[data-inbox-thread-body="ask"]'), seed.records.thread),
        question: THREAD_QUESTION,
      };
    },
  },
  {
    name: "today's Conversation",
    async open(page, seed, long) {
      if (!isPhone(page)) await wide(page);
      await page.goto(conversation(seed));
      return { card: turn(page, long), question: LONG_QUESTION };
    },
  },
  {
    name: "Dashboard",
    async open(page, seed, long) {
      if (!isPhone(page)) await wide(page);
      await page.goto(`/issues/${seed.key}/dashboard`);
      return {
        card: page.getByTestId(`dashboard-item-question-${long}`),
        question: LONG_QUESTION,
      };
    },
  },
  {
    name: "the new page's Dashboard",
    async open(page, seed, long) {
      if (!isPhone(page)) await wide(page);
      await page.goto(`${presetPath(seed.key, "dashboard")}?issue_page=new`);
      return {
        card: page.locator("[data-dashboard]").getByTestId(`dashboard-item-question-${long}`),
        question: LONG_QUESTION,
      };
    },
  },
  {
    // The new page's Threads view, with the ask opened as its record, whose root is the ask body.
    name: "the new page's Threads",
    async open(page, seed, long) {
      if (!isPhone(page)) await wide(page);
      await page.goto(`${threadsPath(seed.key, long)}?issue_page=new`);
      return { card: openedRecord(page), question: LONG_QUESTION };
    },
  },
  {
    name: "comments margin",
    async open(page, seed) {
      if (!isPhone(page)) await wide(page);
      await page.goto(spec(seed));
      await setSheet(page, test.info().project.name, true);
      return {
        asker: seed.plannerName,
        card: ask(margin(page), seed.records.anchored),
        question: "How should the reader order these items?",
      };
    },
  },
];

// SLOW(>=2s): seed the real records and read the first line on each surface R1 names.
test("the first line stands above the question on every surface @phone", async ({ page }) => {
  test.skip(inventoryMode, "The inventory run reads the legacy layout as well");
  const data = await seed();
  const long = await askAsCarol(data.key);
  for (const surface of LINE_SURFACES) {
    await test.step(surface.name, async () => {
      const shown = await surface.open(page, data, long);
      await expect(shown.card).toBeVisible();
      const body = shown.card.locator(BODY);
      await expect(body).toHaveCount(1);
      if (shown.asker === undefined) {
        // carol's ask names her, the person her session acted for, beside the time.
        const asker = askerBesideTheTime(body);
        await expect(asker).toContainText(/carol/i);
        await expectRow(body, shown.question, asker, { timeMayMoveUnderName: true });
      } else {
        await expectRow(body, shown.question, shown.asker);
      }
      await expectWholeColumn(body, shown.question);
    });
  }
});

// SLOW(>=2s): seed the real records and open the Answers page in change mode.
test("the first line of an answered ask stands above it in change mode @phone", async ({
  page,
}) => {
  test.skip(inventoryMode, "The inventory run reads the legacy layout as well");
  const data = await seed();
  if (!isPhone(page)) await wide(page);
  await page.goto("/answers");
  const card = await openChangeAnswer(page, data.records.changed);
  const body = card.locator(BODY);
  await expect(body).toHaveCount(1);
  await expectRow(body, "Which batch should run first?", data.plannerName);
  await expectWholeColumn(body, "Which batch should run first?");
});

// SLOW(>=2s): seed the real records and read the untouched answer field on each surface.
test("the answer box stands in place on every surface", async ({ page }) => {
  test.skip(inventoryMode, "The inventory run reads the legacy layout as well");
  const data = await seed();
  // Begin at Conversation, where the legacy layout hides the field.
  for (const surface of [...SURFACES.slice(5), ...SURFACES.slice(0, 5)]) {
    const card = await surface.open(page, data);
    await expect(card.locator(ANSWER), surface.name).toBeVisible();
    await expect(button(card, DISCLOSURE), surface.name).toHaveCount(0);
  }
});

/** The words of `words` that the page draws wrong, each read by its own text rectangles where it
 *  stands. `broken`: a word the page breaks over two lines, whose rectangles sit on more than one
 *  line; a word that fits its line is one rectangle. `overrun`: a word that runs past the box of
 *  `words` itself on the left or the right, a word longer than the room its line leaves, which the
 *  page neither breaks nor wraps, so it stands over whatever is drawn beside it. */
async function wordFaults(words: Locator): Promise<{ broken: string[]; overrun: string[] }> {
  return words.evaluate((element) => {
    const box = element.getBoundingClientRect();
    const broken: string[] = [];
    const overrun: string[] = [];
    const walker = document.createTreeWalker(element, NodeFilter.SHOW_TEXT);
    for (let node = walker.nextNode(); node !== null; node = walker.nextNode()) {
      for (const match of (node.textContent ?? "").matchAll(/\S+/g)) {
        const range = document.createRange();
        range.setStart(node, match.index);
        range.setEnd(node, match.index + match[0].length);
        const rects = [...range.getClientRects()];
        if (new Set(rects.map((rect) => Math.round(rect.top))).size > 1) broken.push(match[0]);
        if (rects.some((rect) => rect.left < box.left - 1 || rect.right > box.right + 1)) {
          overrun.push(match[0]);
        }
      }
    }
    return { broken, overrun };
  });
}

/** The agent both whole-words rows write as. */
const WHOLE_WORDS_AGENT = {
  actor: { id: "whole-words-tester", kind: "session", origin: { session_title: "Tester" } },
  as: "agent",
} as const;

// The comments margin is a column about 384 px wide at a desktop width, where the first line (the
// kind, an agent's name control and the time) stands above the words. The words must keep room to
// wrap at their spaces there, as they do on a phone, and never break inside a word.
test("in today's comments margin an agent's ask keeps each word of its question whole", async ({
  page,
}) => {
  test.skip(inventoryMode, "The inventory run reads the legacy layout as well");
  const question = "Should the runbook keep its troubleshooting section?";
  await createProject({ key: "WHOLE", name: "Whole words" });
  const issue = await createIssue({
    project: "WHOLE",
    spec: "Restart, reseed, reopen the signed-in URL.",
    title: "Whole words",
  });
  const asked = await createAsk(
    issue.key,
    { anchor: { artifact: "spec", quote: "reseed" }, question },
    WHOLE_WORDS_AGENT
  );
  await wide(page);
  await page.goto(`/issues/${issue.key}/spec`);
  const body = ask(margin(page), asked.id).locator(BODY);
  const words = body.getByText(question, { exact: true }).first();
  await expect(words).toBeVisible();
  expect(
    (await wordFaults(words)).broken,
    "the margin breaks a word of the question over two lines"
  ).toEqual([]);
});

// The same margin draws an agent's decision by the decision card, whose first line's end (the
// kind and the time) stood beside its heading and left the heading some 120 px: too few for a
// word such as "internationalization", which ran past the heading's line under the kind. The
// heading must take the whole line there and keep each word whole, neither broken over two
// lines nor run past its line's end.
test("in today's comments margin an agent's decision keeps each word of its heading whole", async ({
  page,
}) => {
  test.skip(inventoryMode, "The inventory run reads the legacy layout as well");
  if (holds === undefined) throw new Error("The server probe did not run");
  const heading = "Keep the internationalization troubleshooting section in the runbook";
  const why = "Chosen so a reader finds each fix where they look for it.";
  await createProject({ key: "WHOLE", name: "Whole words" });
  const issue = await createIssue({
    project: "WHOLE",
    spec: ":::requirement{#r1}\nThe runbook keeps its troubleshooting section.\n:::\n",
    title: "Whole words",
  });
  const shaped = specBlockRef(issue.key, "r1");
  // The decision written through `writeDecision` in `dashboard-seed.ts`: a `decision` block of
  // the spec that shapes r1.
  await writeDecision(
    issue.key,
    { spec: issue.primary_artifact_id ?? "" },
    holds,
    { heading, id: "d-whole", shaped, words: `${why} Shapes ${shaped}.` },
    WHOLE_WORDS_AGENT
  );
  // The read holds the decision once the document service has indexed its tie: the entry of the
  // `decision` block.
  await awaitDecisions(issue.key, holds, "the seeded decision with its tie", (decisions) =>
    decisions.some((decision) => decision.id === "d-whole")
  );
  await wide(page);
  await page.goto(`/issues/${issue.key}/spec`);
  const card = margin(page).locator(CARD).filter({ hasText: heading }).first();
  const words = card.getByRole("heading", { exact: true, name: heading });
  await expect(words).toBeVisible();
  const faults = await wordFaults(words);
  expect(
    faults.broken,
    "the margin breaks a word of the decision's heading over two lines"
  ).toEqual([]);
  expect(
    faults.overrun,
    "a word of the decision's heading runs past its line, under the kind and the time beside it"
  ).toEqual([]);
});

// SLOW(>=2s): seed an approval and a pictured ask block, then open them in the reading pane.
test("the reading pane keeps its approval view and the block draws the body without its question", async ({
  page,
}) => {
  test.skip(inventoryMode, "The inventory run reads the legacy layout as well");
  const data = await seed();
  await wide(page);
  await page.goto(inboxAt(data.asks.approval.id));
  const pane = inboxPane(page);
  await expect(pane.getByTestId("pane-approval-question")).toBeVisible();
  await expect(
    pane.getByRole("region", { name: `Document version ${data.asks.approval.version}` })
  ).toBeVisible();
  await expect(button(pane.locator("header"), "Approve")).toBeVisible();
  await expect(pane.getByTestId(`ask-${data.asks.approval.id}`)).toHaveCount(0);
  await expect(pane.locator(BODY)).toHaveCount(0);

  for (const id of [data.asks.byOption.id, data.records.anchored, data.records.questionShaped]) {
    await selectRow(page, id);
    await expect(ask(pane, id).locator(BODY)).toBeVisible();
  }
  await selectRow(page, data.records.block);
  const frame = block(pane);
  await expect(frame.getByText(ASK_TODAY.blockQuestion, { exact: true })).toBeVisible();
  await expect(frame.locator("[data-dispatch-ask-pill]")).toHaveText("High");
  const body = ask(frame, data.records.block).locator(BODY);
  await expect(body).toBeVisible();
  await expect(body).not.toContainText(ASK_TODAY.blockQuestion);
  await expect(body.getByText(KIND)).toHaveCount(0);
  // Who asked and when stand in the hosted card's header inside the block's footer (`AskHeader`).
  await expect(body.getByText(data.plannerName, { exact: true }).first()).toBeVisible();
  await expect(body.locator("time").first()).toHaveAttribute("datetime", /.+/);
  // The awaiting pane uses ApprovalChip's Approve; the same request's earlier approval and
  // Show diff are drawn on its card in the drawer, not duplicated under the header chip. The card
  // carries no mark of its kind.
  await page.goto("/agents");
  await peekTrigger(page).click();
  const approval = ask(drawer(page), data.asks.approval.id).locator(BODY);
  await expect(approval.getByText(/^Approved at version /)).toBeVisible();
  await expect(approval.getByText("Approval requested", { exact: true })).toHaveCount(0);
  await expect(button(approval, "Show diff")).toBeVisible();
});

/** Presses 1 to 9, each from `row` itself, and finds `card`'s two real options picked - the
 *  first by 1, the second by every digit after it - and its "Other" row never. */
async function expectRealOptionDigits(page: Page, row: Locator, card: Locator): Promise<void> {
  const options = card.locator(OPTION);
  const other = card.getByRole("radio", { exact: true, name: "Other" });
  await expect(options).toHaveCount(2);
  for (const digit of [1, 2, 3, 4, 5, 6, 7, 8, 9]) {
    await row.focus();
    await page.keyboard.press(String(digit));
    await expect(options.nth(digit === 1 ? 0 : 1)).toBeChecked();
    await expect(other).not.toBeChecked();
  }
}

// SLOW(>=2s): the full issue seed and the live document in the Inbox's reading pane, in the
// reading view a short row opens below 1280 px, and the drawer's cards.
test("in the Inbox 1 to 9 pick only real options and Enter reaches the box", async ({ page }) => {
  test.skip(inventoryMode, "The inventory run reads the legacy layout as well");
  const data = await seed();
  await wide(page);
  await page.goto(inboxAt(data.records.block));
  const row = selectedRow(page);
  await expect(row).toHaveAttribute("data-inbox-row", data.records.block);
  const card = ask(inboxPane(page), data.records.block);
  const field = card.locator(ANSWER);
  await expect(field, "Enter must reach an already visible field").toBeVisible();
  await expectRealOptionDigits(page, row, card);
  await row.focus();
  await page.keyboard.press("Enter");
  await expect(field).toBeFocused();

  // Below 1280 px the same question's short row holds no box: Enter on it opens its reading
  // view, which lands the focus in its scroller, and Enter there reaches the box in the view.
  await narrow(page);
  await page.goto("/?assignee=everyone");
  const short = inboxRow(page, data.records.block);
  await expect(short).toBeVisible();
  await expect(short.locator(ANSWER)).toHaveCount(0);
  await short.focus();
  await expect(short).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(readingView(page)).toHaveAttribute("data-inbox-reading-row", data.records.block);
  const opened = ask(readingView(page), data.records.block).locator(ANSWER);
  await expect(opened, "Enter must reach an already visible field").toBeVisible();
  await expect(paneScroller(page), "the view's scroller holds the focus").toBeFocused();
  await page.keyboard.press("Enter");
  await expect(opened).toBeFocused();

  // The drawer keeps a card in each row, and its keys act on the ask row that holds the focus
  // itself: not the control that opened the drawer, nor a control inside the card.
  await wide(page);
  await page.goto("/agents");
  await peekTrigger(page).click();
  const id = data.asks.byOption.id;
  const drawerRow = drawer(page).locator(`[data-inbox-row="${id}"]`);
  const drawerCard = ask(drawerRow, id);
  const drawerField = drawerCard.locator(ANSWER);
  await expect(drawerField, "Enter must reach an already visible field").toBeVisible();
  await expectRealOptionDigits(page, drawerRow, drawerCard);
  await drawerRow.focus();
  await expect(drawerRow).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(drawerField).toBeFocused();
});

async function showQuestionChoice(card: Locator): Promise<void> {
  await card.locator(ANSWER).fill(SHAPED_ANSWER);
  await button(card, "Answer").click();
}

// SLOW(>=2s): seed and read a question-shaped choice, a decline and two answer versions.
test("a question-shaped answer offers Ask back instead, and a settled ask draws its record", async ({
  page,
}) => {
  test.skip(inventoryMode, "The inventory run reads the legacy layout as well");
  const data = await seed();
  await wide(page);
  await page.goto(conversation(data));
  const open = turn(page, data.records.questionShaped).locator(BODY);
  await expect(open.locator(ANSWER)).toBeVisible();
  await expect(open.locator(`${OPTION}:checked`)).toHaveCount(0);
  await showQuestionChoice(open);
  await expect(open.getByRole("group", { name: "Your answer reads as a question" })).toBeVisible();
  await expect(button(open, "Ask back instead")).toBeVisible();
  await expect(button(open, "Answer with it anyway")).toBeVisible();
  await expect(turn(page, data.records.declined).getByTestId("ask-resolution-badge")).toHaveText(
    "Declined"
  );
  await expect(
    turn(page, data.records.changed).getByText("Show 1 earlier answer", { exact: true })
  ).toBeVisible();
});

// SLOW(>=2s): answer in Conversation, then open the document and Answers on cold loads.
test("an answer from today's Conversation is drawn the same in the block and Change answer opens the body", async ({
  page,
}) => {
  test.skip(inventoryMode, "The inventory run reads the legacy layout as well");
  const data = await seed();
  const id = data.records.block;
  const answer = "Begin with one small batch.";
  const label = ASK_TODAY.options[0].label;
  await wide(page);
  await page.goto(conversation(data));
  const open = turn(page, id);
  await expect(open.locator(ANSWER)).toBeVisible();
  await open.getByRole("radio", { name: /^Newest first/ }).check();
  await open.locator(ANSWER).fill(answer);
  await button(open, "Answer").click();
  await expect
    .poll(async () => (await getAsk(id)).ask)
    .toMatchObject({
      answer: { selected: [label], text: answer, user: READER },
      state: "answered",
    });
  await expect(open).toContainText(`Answered by ${READER}`);
  await expect(open.getByText(answer, { exact: true })).toBeVisible();
  await expect(open.locator('[data-selected="true"]')).toContainText(label);

  await page.goto(data.blockPath);
  const settled = ask(block(documentEditor(page)), id);
  await expect(settled).toContainText(`Answered by ${READER}`);
  await expect(settled.getByText(answer, { exact: true })).toBeVisible();
  await expect(settled.locator('[data-selected="true"]')).toContainText(label);
  await expect(settled.locator(ANSWER)).toHaveCount(0);
  await expect(settled.locator(BODY)).toHaveCount(1);

  await page.goto("/answers");
  const edit = (await openChangeAnswer(page, id)).locator(BODY);
  await expect(edit.locator(ANSWER)).toHaveValue(answer);
  const save = button(edit, "Save answer");
  const cancel = button(edit, "Cancel");
  await expectOrdered([save, cancel]);
  const [a, b] = await Promise.all([save.boundingBox(), cancel.boundingBox()]);
  expect(
    a !== null && b !== null && a.x < b.x && a.y < b.y + b.height && b.y < a.y + a.height
  ).toBe(true);
});

// SLOW(>=2s): Write a real answer, then load its record in Conversation before opening the form.
test("Change answer on a recorded answer puts the focus on the answer form", async ({ page }) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Recorded answer" });
  const record = await createAsk(
    issue.key,
    { question: "When should we ship?" },
    WHOLE_WORDS_AGENT
  );
  await answerAsk(record.id, { expected_edited_at: null, selected: [], text: "After review." });

  await page.goto(`/issues/${issue.key}/conversation`);
  const card = turn(page, record.id);
  await expect(card).toContainText(`Answered by ${READER}`);
  await expect(card).toContainText("After review.");
  const change = button(card, "Change answer");
  await change.focus();
  await expect(change).toBeFocused();
  await page.keyboard.press("Enter");

  const first = card.locator(ANSWER);
  await expect(first).toHaveValue("After review.");
  await expect.poll(() => focusLabel(first, "answer field")).toBe("answer field");
});

function decisionRoots(page: Page, entry: AskTodayDecision, inMargin: boolean): Locator {
  // Name the record by its words in main's region. These wrappers are also used by the
  // inventory, so the selector must not require the new card marker.
  return inMargin
    ? margin(page).getByRole("article", { exact: true, name: `Decision: ${entry.heading}` })
    : page
        .getByRole("region", { exact: true, name: entry.section })
        .locator("li[data-decision]")
        .filter({
          has: page.getByRole("heading", { exact: true, name: entry.heading }),
        });
}

function markedCard(root: Locator): Locator {
  return root.and(root.page().locator(CARD)).or(root.locator(CARD));
}

async function expectUnclippedInCard(words: Locator): Promise<void> {
  const unclipped = await words.evaluate((element, cardSelector) => {
    const range = document.createRange();
    range.selectNodeContents(element);
    const last = [...range.getClientRects()].at(-1);
    if (last === undefined) return false;
    for (let parent: Element | null = element; parent !== null; parent = parent.parentElement) {
      const style = getComputedStyle(parent);
      if (style.webkitLineClamp !== "none" || style.textOverflow === "ellipsis") return false;
      if (
        /hidden|clip/.test(style.overflowY) &&
        last.bottom > parent.getBoundingClientRect().bottom + 1
      ) {
        return false;
      }
      if (parent.matches(cardSelector)) return true;
    }
    return false;
  }, CARD);
  expect(unclipped, "the card clips its decision text").toBe(true);
}
async function expectDecision(
  card: Locator,
  entry: AskTodayDecision,
  data: AskTodaySeed
): Promise<void> {
  const person = entry.case === "person";
  const waiting = entry.case === "first" || entry.case === "second";
  const unsure = entry.case === "second";
  await expect(
    card.getByText(person ? "A person's decision" : "Agent's decision", { exact: true })
  ).toBeVisible();
  const text = card.getByText(new RegExp(literal(entry.text))).last();
  await expect(text).toBeVisible();
  await expectUnclippedInCard(text);
  await expect(card.locator("time").first()).toHaveAttribute("datetime", /.+/);
  await expect(card.getByText("Unsure", { exact: true })).toHaveCount(unsure ? 1 : 0);
  await expect(card.getByText("Waiting for review", { exact: true })).toHaveCount(waiting ? 1 : 0);
  await expect(card.getByText(/^Kept by /)).toHaveCount(entry.case === "kept" ? 1 : 0);
  await expect(card.getByText("Replaced", { exact: true })).toHaveCount(
    entry.case === "replaced" ? 1 : 0
  );
  await expect(card.getByText(/^(?:Author unknown|Changed by |Level:)/)).toHaveCount(0);
  await expect(card.getByText(data.plannerName, { exact: true })).toHaveCount(0);
  await expect(card.getByText("Shaped in the spec:", { exact: true })).toHaveCount(0);
  await expect(card.getByRole("link", { name: /^Block / })).toHaveCount(0);
  for (const line of entry.ties) {
    await expect(
      card
        .locator("[data-decision-statements]")
        .getByRole("link", { name: new RegExp(`^${literal(line)}`) })
    ).toHaveAttribute("href", /#b-/);
  }
  await expect(card.getByText(/^Changed since/)).toHaveCount(unsure ? 1 : 0);
  await expect(card.getByText("out of date", { exact: true })).toHaveCount(unsure ? 1 : 0);
  if (unsure) {
    const last = card.getByText(ASK_TODAY.unsure, { exact: true });
    await expect(last).toBeVisible();
    await expectUnclippedInCard(last);
  }
  await expect(card.getByRole("link", { name: "The ask it answers" })).toHaveCount(person ? 1 : 0);
  for (const action of ["Keep", "Change"])
    await expect(button(card, action)).toHaveCount(waiting ? 1 : 0);
}

// SLOW(>=2s): index five decisions and their ties, then open the tab and the comments margin.
test("today's Decisions tab and the margin draw every decision with the one card", async ({
  page,
}) => {
  test.skip(inventoryMode, "The inventory run reads the legacy layout as well");
  const data = await seed();
  await wide(page);
  await page.goto(`/issues/${data.key}/decisions`);
  const panel = page.locator("#issue-decisions-panel");
  await expect(panel.getByRole("heading", { level: 2 })).toHaveText([
    "Open questions",
    "Waiting for your review",
    "Your decisions",
    "Replaced",
  ]);
  await expect(
    panel
      .getByRole("region", { name: "Open questions" })
      .getByRole("link", { name: ASK_TODAY.blockQuestion, exact: false })
  ).toBeVisible();
  await expect(panel.locator(BODY)).toHaveCount(0);
  // A person's decision is the ask they answered, so beside the five cases the tab draws the
  // seed's two other answered asks as cards of "Your decisions": "Where does a person answer a
  // question on this issue?" and "Which batch should run first?". Seven in all.
  await expect(panel.locator(CARD)).toHaveCount(7);
  for (const entry of data.decisionCases)
    await expectDecision(markedCard(decisionRoots(page, entry, false)), entry, data);
  await page.goto(spec(data));
  for (const entry of data.decisionCases) {
    const roots = decisionRoots(page, entry, true);
    await expect(roots).toHaveCount(entry.case === "replaced" ? 0 : entry.ties.length);
    // The count above has settled on this many roots, so one read of all of them lists them.
    for (const root of await roots.all()) await expectDecision(markedCard(root), entry, data);
  }
});

function changePost(page: Page, key: string) {
  return page.waitForRequest(
    (request) =>
      request.method() === "POST" &&
      new URL(request.url()).pathname === `/api/v1/issues/${key}/comments`
  );
}

async function readKept(seed: AskTodaySeed): Promise<boolean> {
  const read = await getIssueDecisions(seed.key);
  return (read.entries ?? []).some(
    (entry) => entry.document?.block_id === seed.decisions.first.id && entry.kept_by === READER
  );
}

// SLOW(>=2s): two decision writes from the margin and server reads of both effects.
test("Keep and Change in the margin write as DecisionActions writes", async ({ page }) => {
  test.skip(inventoryMode, "The inventory run reads the legacy layout as well");
  const data = await seed();
  await wide(page);
  await page.goto(spec(data));
  const first = margin(page).getByRole("article", {
    name: `Decision: ${data.decisions.first.heading}`,
  });
  await expect(first).toHaveCount(2);
  const keep = button(first.first(), "Keep");
  await expect(keep).toBeVisible();
  await keep.click();
  await expect.poll(() => readKept(data)).toBe(true);
  await expect(button(first, "Keep")).toHaveCount(0);
  await expect(first.getByText(/^Kept by /)).toHaveCount(2);

  const second = margin(page).getByRole("article", {
    name: `Decision: ${data.decisions.second.heading}`,
  });
  await button(second, "Change").click();
  await second.getByRole("textbox", { name: "Your change" }).fill(CHANGE);
  const sent = changePost(page, data.key);
  await button(second, "Send change").click();
  expect((await sent).postDataJSON()).toMatchObject({
    anchor: {
      artifact: data.decisionsDocumentId,
      occurrence: 0,
      quote: expect.stringContaining(data.decisions.second.words),
    },
    body: CHANGE,
  });
  await expect
    .poll(async () =>
      (await listComments(data.key, data.decisionsDocumentId)).find((row) => row.body === CHANGE)
    )
    .toMatchObject({
      anchor: { orphaned: false, quote: expect.stringContaining(data.decisions.second.words) },
      author: { id: READER },
    });
});

/** Keep path and query, including the id or scope of an ask, artifact or list read. */
function getPaths(traffic: ApiRequests): string[] {
  return [
    ...new Set(traffic.requests.filter(({ method }) => method === "GET").map(({ path }) => path)),
  ].sort();
}

/** The `ref`s of each GET /api/v1/reference-targets since the last `reset`, one list per request
 *  and sorted, since a batch names a set. `traffic.requests` keeps every request the page sent,
 *  so the same read sent twice is two lists here, where `getPaths` keeps one path. */
function referenceTargetReads(traffic: ApiRequests): string[][] {
  return traffic.requests.flatMap(({ method, path }) => {
    const sent = new URL(path, "http://ask-body.test");
    return method === "GET" && sent.pathname === "/api/v1/reference-targets"
      ? [sent.searchParams.getAll("ref").sort()]
      : [];
  });
}

/** The statements the seeded decisions shaped, r1 to r4 of the spec (`seededDecisions` in
 *  `dashboard-seed.ts`), each once by the address its ties name, sorted. */
function shapedStatements(data: AskTodaySeed): string[] {
  return ["r1", "r2", "r3", "r4"].map((id) => `dispatch://${data.key}/spec#b-${id}`);
}

// SLOW(>=2s): cold loads of nine surfaces, plus the tab and margin's staged Change reads.
test("each surface sends main's reads and no other", async ({ context }) => {
  test.skip(inventoryMode, "The inventory run reads the legacy layout as well");
  test.setTimeout(120_000);
  const data = await seed();
  for (const surface of SURFACES) {
    const page = await context.newPage();
    try {
      const traffic = watchApiRequests(page);
      const card = await surface.open(page, data);
      await expect(card.locator(BODY), surface.name).toBeVisible();
      await expectLoadSettled(traffic);
      expectReads(traffic, data, surface.name);
    } finally {
      await page.close();
    }
  }
  for (const where of ["decisions", "spec"] as const) {
    const page = await context.newPage();
    try {
      await wide(page);
      const traffic = watchApiRequests(page);
      await page.goto(`/issues/${data.key}/${where}`);
      const scope = where === "spec" ? margin(page) : page.locator("#issue-decisions-panel");
      const card = scope.locator(CARD).filter({ hasText: data.decisions.second.heading });
      await expect(card).toBeVisible();
      await expectLoadSettled(traffic);
      const reads = getPaths(traffic);
      expectReads(traffic, data, where);
      const text = `/api/v1/artifacts/${data.decisionsDocumentId}/text`;
      // The decisions are blocks of the spec, whose text the spec surface reads on its load to
      // draw it, so only the Decisions tab leaves the read to the Change that sends.
      if (where !== "spec") expect(reads).not.toContain(text);
      await button(card, "Change").click();
      // The click leaves the pointer on Change. `fill` then focuses the box by script, and the
      // browser scrolls the page under the pointer to show the box. A reference link that comes to
      // rest under the pointer starts its hover card, and the card's prefetch reads the issue's
      // summary: the row's own script causes that read, not the surface. A person reaches the box
      // with a wheel, a key or the pointer, so the row moves the pointer off the card first. In
      // this wide window, (0, 0) is in the padding of the navigation column, which sticks to the
      // top of the window (the `sticky top-0` column in `app.tsx`), so no scroll puts a link there.
      await page.mouse.move(0, 0);
      await card.getByRole("textbox", { name: "Your change" }).fill(CHANGE);
      await expectLoadSettled(traffic);
      expect(getPaths(traffic)).toEqual(reads);
      traffic.reset();
      const sent = changePost(page, data.key);
      await button(card, "Send change").click();
      await sent;
      expect(getPaths(traffic)).toContain(text);
    } finally {
      await page.close();
    }
  }
});

// SLOW(>=2s): seed the real records, then load today's Decisions tab and its Spec tab, whose
// margin draws the cards beside the document.
test("today's Decisions tab and Spec margin draw every statement's first line from the Decisions read alone", async ({
  context,
}) => {
  test.skip(inventoryMode, "The inventory run reads the legacy layout as well");
  const data = await seed();
  // R21's batch reads the first lines the Decisions read does not carry. The read names each
  // statement a decision shaped by its node's text (`shaped[].to.text`), so a card reads none,
  // and the tab and the margin send no batch of the statements' lines.
  const entries = (await getIssueDecisions(data.key)).entries ?? [];
  const unnamed = entries.flatMap((entry) => (entry.shaped ?? []).filter((link) => !link.to.text));
  expect(
    unnamed,
    "the Decisions read names a statement a decision shaped without its text"
  ).toEqual([]);
  for (const where of ["decisions", "spec"] as const) {
    const page = await context.newPage();
    try {
      await wide(page);
      const traffic = watchApiRequests(page);
      await page.goto(`/issues/${data.key}/${where}`);
      // A card draws a statement by its first line once its words are read, and by the card's
      // word for a statement it shaped before, so each line drawn here is the read's or the batch's.
      for (const entry of data.decisionCases) {
        if (where === "spec" && entry.case === "replaced") continue;
        const statements = decisionRoots(page, entry, where === "spec")
          .first()
          .locator("[data-decision-statements]");
        for (const line of entry.ties) {
          await expect(
            statements.getByRole("link", { name: new RegExp(`^${literal(line)}`) })
          ).toBeVisible();
        }
      }
      await expectLoadSettled(traffic);
      expect(
        referenceTargetReads(traffic),
        `today's ${where} tab read its statements' lines, which the Decisions read names`
      ).toEqual([]);
    } finally {
      await page.close();
    }
  }
});

/** Main's shell reads and the issue, Inbox, Conversation, answer and document reads its surfaces
 *  already use, the one read R21 adds and the two a decision block's card adds (its question
 *  read where its card is drawn outside its block, and the picture it holds). In
 *  particular a document read here must be for the document actually drawn, never another
 *  document on a surface that shows only a decision card. */
function expectReads(traffic: ApiRequests, data: AskTodaySeed, surface: string): void {
  const paths = getPaths(traffic);
  const issue = `/api/v1/issues/${data.key}`;
  const api = "/api/v1";
  const specArtifact = `${api}/artifacts/${data.specArtifactId}`;
  const picture = `${issue}/artifacts/${data.pictureSlug}/versions/1`;
  const askRead = (id: string) => `${api}/asks/${id}`;
  const shell = new Set([
    `${api}/agents`,
    `${api}/credential-requests`,
    `${api}/inbox`,
    `${api}/issues`,
    `${api}/me/agents/state`,
    `${api}/priorities`,
    `${api}/projects`,
    `${issue}/subscribers`,
  ]);
  // These are present even with the Spec tab hidden: today's page keeps its margin mounted.
  const project = data.key.split("-")[0];
  const issuePage = new Set([
    issue,
    `${issue}/asks?state=all`,
    `${issue}/comments`,
    `${api}/me/state`,
    `${api}/projects/${project}/architecture-sources`,
  ]);
  const document = new Set([
    picture,
    specArtifact,
    `${specArtifact}/text`,
    `${specArtifact}/blocks`,
    `${issue}/coverage`,
    `${api}/me/documents/${data.specArtifactId}/read`,
  ]);
  const askReads = new Set(
    [
      ...Object.values(data.records),
      ...Object.values(data.asks).filter((id): id is string => typeof id === "string"),
      data.asks.byOption.id,
      data.asks.approval.id,
    ].map(askRead)
  );
  const replyPaneReads = new Set([
    askRead(data.records.thread),
    issue,
    `${issue}/comments`,
    `${issue}/messages`,
  ]);
  const inbox =
    surface.startsWith("Inbox") || surface.startsWith("reading pane") || surface === "ThreadBody";
  const answers = surface.startsWith("Answers");
  const conversationTab = surface === "Conversation tab";
  const specSurface =
    surface === "document ask block" || surface === "comments margin" || surface === "spec";
  const decisionsTab = surface === "decisions";
  // The person's decision is an answered ask block of the spec (the seed's `person` case), which
  // the Conversation and the reader's Answers draw with its answer. That answer cites the ask it
  // settles and the statement it shaped, so each link reads its target as main's `RefLink` does
  // for any answer that cites them.
  const citedByPersonAnswer = (sent: URL, path: string) =>
    path === askRead(data.asks.answered) ||
    (sent.pathname === `${api}/references` &&
      sent.searchParams.get("to") === specBlockRef(data.key, "r2") &&
      !sent.searchParams.has("kind"));
  const allowed = (path: string) => {
    const sent = new URL(path, "http://ask-body.test");
    if (shell.has(sent.pathname)) return true;
    // A decision block's card drawn outside its block - a row of the drawer, a turn of the
    // Conversation, the Decisions tab - reads the block's question with its writer's marks from
    // the block's document (`useBlockQuestion`), and draws the picture that question holds.
    if (path === `${specArtifact}/text?blocks=true` || path === picture) return true;
    if (sent.pathname === `${api}/me/replies`) {
      return (
        sent.searchParams.get("kind") === "reply,agent" ||
        sent.searchParams.get("issue") === data.key
      );
    }
    if (inbox) {
      if (surface === "ThreadBody") return replyPaneReads.has(path);
      // The reading view draws the one row it opened, as the column beside the list does: the
      // pane's read of that row's own ask, and nothing for the rows it hides with the list.
      if (surface === "Inbox reading view at 1279 px") {
        return path === askRead(data.asks.byOption.id);
      }
      // Every row of the drawer holds its own card.
      if (surface === "Inbox drawer") {
        return replyPaneReads.has(path) || askReads.has(path) || path === picture;
      }
      return false;
    }
    if (answers) {
      return (
        sent.pathname === `${api}/me/answers` ||
        path === askRead(data.records.changed) ||
        citedByPersonAnswer(sent, path)
      );
    }
    if (issuePage.has(path) || (data.holds.treeRead && path === `${issue}/tree`)) return true;
    if (askReads.has(path)) return true;
    if (specSurface && document.has(path)) return true;
    // The person's decision is an ask block of the spec's `## Decisions` part, so the spec reads
    // that ask as it reads each ask block it draws.
    if (specSurface && path === askRead(data.decisions.person)) return true;
    if (specSurface || decisionsTab) {
      if (path === `${issue}/decisions`) return true;
      // R21's one new read, which the count below holds to one batch of every statement.
      if (sent.pathname === `${api}/reference-targets`) return true;
      // A decision's text reads each reference it cites by its own link (`RefLink`), as main's
      // does, and the seed's texts cite the very statements their decisions shaped, so such a
      // read is the request a statement line would send if it read its own words. The card
      // reads none (`withStatementTexts`), but a request cannot say which of the two sent it.
      const target = sent.searchParams.get("to");
      if (
        sent.pathname === `${api}/references` &&
        target !== null &&
        (target.startsWith(`dispatch://${data.key}/spec#b-`) ||
          (specSurface &&
            target === `dispatch://${data.key}/spec` &&
            sent.searchParams.get("kind") === "part_of"))
      ) {
        return true;
      }
    }
    if (conversationTab && citedByPersonAnswer(sent, path)) return true;
    return (
      conversationTab &&
      (path === `${issue}/asks?state=all&thread=1` ||
        [`${issue}/messages`, `${issue}/handoffs`, picture].includes(path) ||
        (sent.pathname === `${issue}/events` && sent.searchParams.get("limit") === "1"))
    );
  };
  expect(
    paths.filter((path) => !allowed(path)),
    `${surface} sent reads absent on main`
  ).toEqual([]);
  // R21: a list of decision cards reads the first lines of the statements its decisions shaped
  // in one batch, so a surface that draws one sends that read at most once on its load, naming
  // them all and never one alone, and a surface that draws no decision card sends none. Every
  // request counts, the same one sent twice as two.
  const batches = referenceTargetReads(traffic);
  expect(
    batches.length,
    `${surface} read statements' first lines more often than one batch for its list of cards`
  ).toBeLessThanOrEqual(specSurface || decisionsTab ? 1 : 0);
  const statements = shapedStatements(data);
  for (const batch of batches) {
    expect(batch, `${surface} read some statements' lines apart from the rest`).toEqual(statements);
  }
  if (surface === "ThreadBody") expect(paths).toContain(askRead(data.records.thread));
  if (answers) expect(paths).toContain(askRead(data.records.changed));
  if (decisionsTab || specSurface) expect(paths).toContain(`${issue}/decisions`);
}

interface Control {
  readonly role: string;
  readonly name: string;
}

interface Reading {
  readonly controls: readonly Control[];
  readonly sharedAskBody: boolean;
  readonly testIds: readonly string[];
  readonly words: readonly string[];
}

interface Inventory {
  readonly records: Readonly<Record<string, Reading>>;
  readonly reads: Readonly<Record<string, readonly string[]>>;
}

const ACTIONABLE =
  /^(?:article|button|checkbox|combobox|dialog|form|group|heading|img|link|listbox|menuitem|option|radio|region|searchbox|switch|textbox)$/;
const UUID = /\b[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}\b/gi;

function normalize(text: string, data: AskTodaySeed): string {
  return text
    .replaceAll(data.key, "<issue>")
    .replace(UUID, "<id>")
    .replace(/\b\d{4}-\d{2}-\d{2}\b/g, "<date>")
    .replace(/\s+/g, " ")
    .trim();
}

async function inspect(root: Locator, data: AskTodaySeed): Promise<Reading> {
  const snapshot = await root.ariaSnapshot();
  const controls = snapshot.split("\n").flatMap((line) => {
    const match = /^\s*- (\w+)(?: "((?:[^"\\]|\\.)*)")?(?:\s|:|$)/.exec(line);
    if (match === null || !ACTIONABLE.test(match[1] ?? "")) return [];
    return [{ name: normalize(match[2] ?? "", data), role: match[1] ?? "" }];
  });
  const drawn = await root.evaluate((element, bodySelector) => {
    // Keep the approval phrase together, including the date and actor in child elements.
    const approval = [...element.querySelectorAll("p")].find((line) =>
      line.textContent?.startsWith("Approved at version ")
    );
    const text: string[] = [];
    const walker = document.createTreeWalker(element, NodeFilter.SHOW_TEXT);
    for (let node = walker.nextNode(); node !== null; node = walker.nextNode()) {
      const owner = node.parentElement;
      if (
        !approval?.contains(owner) &&
        owner !== null &&
        owner.closest("time, [aria-hidden='true'], .sr-only") === null &&
        owner.checkVisibility({ visibilityProperty: true }) &&
        node.textContent?.trim()
      ) {
        text.push(node.textContent);
      }
    }
    if (approval?.textContent) text.push(approval.textContent);
    return {
      ids: [element, ...element.querySelectorAll("[data-testid]")]
        .map((node) => node.getAttribute("data-testid"))
        .filter((id): id is string => id !== null),
      sharedAskBody: element.matches(bodySelector) || element.querySelector(bodySelector) !== null,
      text,
    };
  }, BODY);
  return {
    controls,
    sharedAskBody: drawn.sharedAskBody,
    testIds: drawn.ids.map((id) => normalize(id, data)),
    words: drawn.text.map((line) => normalize(line, data)),
  };
}

/** Read a control after the card has settled, including the legacy note disclosure when present. */
async function inspectAsk(root: Locator, data: AskTodaySeed): Promise<Reading> {
  const first = await inspect(root, data);
  if (first.controls.some(({ name, role }) => role === "button" && name === DISCLOSURE)) {
    await button(root, DISCLOSURE).click();
    await root.locator(ANSWER).waitFor({ state: "visible" });
    const opened = await inspect(root, data);
    return {
      controls: [...first.controls, ...opened.controls],
      sharedAskBody: opened.sharedAskBody,
      testIds: [...new Set([...first.testIds, ...opened.testIds])],
      words: [...new Set([...first.words, ...opened.words])],
    };
  }
  return first;
}

async function collectInventory(page: Page, data: AskTodaySeed): Promise<Inventory> {
  const records: Record<string, Reading> = {};
  const reads: Record<string, string[]> = {};
  const traffic = watchApiRequests(page);
  const seeded = {
    ...data.records,
    agentsTurn: data.asks.agentsTurn,
    answered: data.asks.answered,
    approval: data.asks.approval.id,
    byOption: data.asks.byOption.id,
    handedOn: data.asks.handedOn,
    inWords: data.asks.inWords,
    replied: data.asks.replied,
  };
  const all = Object.entries(seeded);
  const inboxIds = new Set((await getInbox()).map((row) => row.id));
  const open = all.filter(([, id]) => inboxIds.has(id));
  const capture = async (part: string, root: Locator, composer = false) => {
    await root.waitFor({ state: "visible" });
    records[part] = composer ? await inspectAsk(root, data) : await inspect(root, data);
  };
  const measure = async (surface: string) => {
    await page.waitForFunction(() => document.readyState === "complete");
    reads[surface] = getPaths(traffic).map((path) => normalize(path, data));
    traffic.reset();
  };
  /** What the Inbox draws for the row it opened, in the reading column or below its width in the
   *  reading view: an approval's own view of its document's version, and any other ask's card. */
  const captureOpened = async (surface: string, part: string, id: string) => {
    if (part !== "approval") {
      await capture(`${surface}/${part}`, ask(inboxPane(page), id), true);
      return;
    }
    await inboxPane(page)
      .getByRole("region", { name: `Document version ${data.asks.approval.version}` })
      .waitFor({ state: "visible" });
    await capture(`${surface}/approval`, inboxPane(page));
  };

  await wide(page);
  await page.goto(inboxAt(seeded.byOption));
  await selectedRow(page).waitFor({ state: "visible" });
  for (const [part, id] of open) {
    await capture(`Inbox list/${part}`, inboxRow(page, id));
    await inboxRow(page, id).locator("time").first().click();
    await selectedRow(page).and(inboxRow(page, id)).waitFor({ state: "visible" });
    await captureOpened("reading pane", part, id);
  }
  await measure("reading pane");

  await page.goto("/?type=reply");
  await inboxRow(page, replyRowId(seeded.thread)).locator("time").first().click();
  const thread = ask(inboxPane(page).locator('[data-inbox-thread-body="ask"]'), seeded.thread);
  await thread.getByText(ASK_TODAY.reply, { exact: true }).waitFor({ state: "visible" });
  await capture("ThreadBody/thread", thread, true);
  await measure("ThreadBody");

  // Below 1280 px the list's short rows hold no card (INFRA-5200): each row is read, then opened
  // in place of the list, whose reading view draws what the column beside the list draws.
  await narrow(page);
  await page.goto("/?assignee=everyone");
  for (const [part, id] of open) {
    await capture(`Inbox short rows/${part}`, inboxRow(page, id));
    await selectRow(page, id);
    await captureOpened("Inbox reading view", part, id);
    await backToList(page);
  }
  await measure("Inbox reading view");

  await wide(page);
  await page.goto("/agents");
  await peekTrigger(page).click();
  const filter = await openFilterPanel(page, drawer(page));
  await button(filter, "Filter by assignee").click();
  await page.getByRole("button", { name: "Clear assignee" }).click();
  for (const [part, id] of open) {
    await capture(
      `Inbox drawer/${part}`,
      ask(drawer(page).locator(`[data-inbox-row="${id}"]`), id),
      true
    );
  }
  await measure("Inbox drawer");

  await page.goto(conversation(data));
  for (const [part, id] of all) await capture(`Conversation/${part}`, turn(page, id), true);
  const shaped = turn(page, seeded.questionShaped);
  await showQuestionChoice(shaped);
  await button(shaped, "Ask back instead").waitFor({ state: "visible" });
  await capture("Conversation/questionShaped/choice", shaped);
  // Today's card opens Decline to answer from its split button's menu; the
  // legacy build the inventory is also recorded on draws a button of that name.
  const decline = turn(page, seeded.byOption);
  const declineButton = button(decline, "Decline to answer");
  // The card was captured whole above, so its controls are drawn: one read names the build.
  const legacyDecline = (await declineButton.count()) > 0;
  if (legacyDecline) await declineButton.click();
  else await pressMenuItem(decline, "decline");
  const dialog = page.getByRole("dialog", { name: "Decline to answer" });
  await capture("Conversation/byOption/decline", dialog);
  await button(dialog, "Cancel").click();
  await measure("Conversation");

  await page.goto("/answers");
  const answers = (await listMyAnswers()).rows ?? [];
  for (const [part, id] of all) {
    const rows = page.locator(`[data-answer-row="${id}"]`);
    const count = answers.filter((answer) => answer.ask_id === id).length;
    for (let index = 0; index < count; index += 1) {
      await capture(`Answers/${part}/${index + 1}`, rows.nth(index));
    }
  }
  await capture("Answers/changed/edit", await openChangeAnswer(page, seeded.changed), true);
  await measure("Answers");

  await page.goto(data.blockPath);
  const frame = block(documentEditor(page));
  await capture("document/block", frame, true);
  await measure("document");

  await page.goto(spec(data));
  for (const [part, id] of open) await capture(`margin/${part}`, ask(margin(page), id), true);
  for (const entry of data.decisionCases.filter(({ case: part }) => part !== "replaced")) {
    const roots = decisionRoots(page, entry, true);
    for (const [index] of entry.ties.entries()) {
      await capture(`margin/decision/${entry.case}/${index + 1}`, roots.nth(index));
    }
  }
  await measure("margin");

  await navigateInApp(page, `/issues/${data.key}/decisions`);
  for (const entry of data.decisionCases) {
    const root = decisionRoots(page, entry, false);
    await capture(`Decisions/${entry.case}`, root);
    if (entry.section === "Waiting for your review") {
      await button(root, "Change").click();
      const form = root.getByRole("form", { name: `Change ${entry.heading}` });
      await capture(`Decisions/${entry.case}/change`, form);
      await button(form, "Cancel").click();
    }
  }
  await measure("Decisions");
  return { reads, records };
}

const OLD_DECLINE =
  "The question closes with no answer. Dispatch tells the agent that asked to decide without one.";
const NEW_DECLINE =
  "The question closes with no answer, and the agent that asked decides without one";

/** What a legacy inventory reads on an open ask's card that today's card leaves, on purpose, to
 *  its split button's menu, to the picker that menu opens and to the popover the asker's name
 *  opens - none of which the inventory opens - or no longer draws: Decline to
 *  answer and Ask back, the hand-on control and its "Asked of", the Reaches list's region, the
 *  approval request's mark, and the turn line's "Waiting on" "you", which names no turn of the
 *  reader's own now. The Reaches toggle's own name counts its sessions (`/^Reaches \d/`). */
const R7_DROPPED: Readonly<Record<string, true>> = {
  "Approval requested": true,
  "Ask back": true,
  "Asked of": true,
  "Decline to answer": true,
  "Hand this question to": true,
  Recipients: true,
  "Waiting on": true,
  you: true,
};

function compareInventory(before: Inventory, after: Inventory): void {
  const losses: string[] = [];
  for (const [part, old] of Object.entries(before.records)) {
    const now = after.records[part];
    if (now === undefined) {
      losses.push(`${part}: missing record`);
      continue;
    }
    const isDecisionTab = part.startsWith("Decisions/");
    // Main's margin preview held a decision's heading and its text as one string; today's card
    // draws its kind words between the two. That one marker, at that one boundary, is allowed.
    const heading = part.startsWith("margin/decision/")
      ? old.controls.find(({ role }) => role === "heading")?.name
      : undefined;
    const kind = Object.values(DECISION_KIND_WORDS).find((word) => old.words.includes(word));
    const withKind = (words: string) =>
      heading !== undefined && kind !== undefined && words.startsWith(`${heading} `)
        ? `${heading} ${kind}${words.slice(heading.length)}`
        : words;
    const sharedAskBody =
      now.sharedAskBody ||
      (part === "Conversation/byOption/decline" &&
        after.records["Conversation/byOption"]?.sharedAskBody === true);
    // The decline dialog's record keeps its own Decline to answer: only a card leaves those parts out.
    const card = part !== "Conversation/byOption/decline";
    const dropped = (name: string) =>
      name === DISCLOSURE ||
      (card && (Object.hasOwn(R7_DROPPED, name) || /^Reaches \d/.test(name))) ||
      (isDecisionTab &&
        (name === "Shaped in the spec:" || /^Block [^ ]+$/.test(name) || name === "Send"));
    for (const { name, role } of old.controls) {
      if (dropped(name)) continue;
      const newName =
        sharedAskBody && name === "Question-shaped answer"
          ? "Your answer reads as a question"
          : name;
      if (!now.controls.some((control) => control.role === role && control.name === newName)) {
        losses.push(`${part}: ${role} ${JSON.stringify(newName)}`);
      }
    }
    for (const id of old.testIds) {
      if (!now.testIds.includes(id)) losses.push(`${part}: test id ${id}`);
    }
    const text = now.words.join(" ");
    for (const words of old.words) {
      if (dropped(words) || words === "·") continue;
      const revised = sharedAskBody
        ? words === OLD_DECLINE
          ? NEW_DECLINE
          : words
              .replace(/^Text changed\.$/, "Text changed")
              .replace(/^(Approved at version .*)\.$/, "$1")
        : words;
      if (
        revised !== words
          ? !now.words.includes(revised)
          : !text.includes(words) && !text.includes(withKind(words))
      ) {
        losses.push(`${part}: ${JSON.stringify(revised)}`);
      }
    }
  }
  expect(losses, "controls and words lost from today's surfaces").toEqual([]);
}

// SLOW(>=2s): record every surface and its disclosed controls on the real issue seed.
test("the inventory preserves each surface's words and controls", async ({ page }, testInfo) => {
  test.skip(!inventoryMode, "Set ASK_INVENTORY_FILE to record or compare the inventory");
  // Each open ask is opened twice: in the column beside the list, and in the reading view below
  // 1280 px, which the row then leaves for the list again.
  test.setTimeout(240_000);
  if (!inventoryFile) throw new Error("ASK_INVENTORY=record requires ASK_INVENTORY_FILE");
  const data = await seed();
  const inventory = await collectInventory(page, data);
  const json = `${JSON.stringify(inventory, null, 2)}\n`;
  await testInfo.attach("ask inventory", { body: json, contentType: "application/json" });
  if (recording) await writeFile(inventoryFile, json, "utf8");
  else compareInventory(JSON.parse(await readFile(inventoryFile, "utf8")), inventory);
});

// SLOW(>=2s): seed the real records and open today's Conversation once.
test("the first line's shape holds when the Conversation marks the issue read between its reads", async ({
  page,
}) => {
  test.skip(inventoryMode, "The inventory run reads the legacy layout as well");
  const data = await seed();
  const surface = SURFACES.find((one) => one.name === "Conversation tab");
  if (surface === undefined) throw new Error("SURFACES has no Conversation tab");
  // The Conversation marks the issue read a dwell after it draws, and its "New" labels go. Those
  // labels move nothing: each hangs over its card's corner or is as tall as the line it sits in.
  // Any other write that lands between two reads still can move the page, so the row-shape check
  // must read the words and the first line's parts from one layout. This row holds the read mark
  // back, and a trap draws a landing in the middle of the check: it fires on the page's first
  // `document.createRange()` call after the row arms it, hides what the read mark unmounts (a
  // label's wrapper where the label is the wrapper's only child, as on an ask or a thread turn,
  // and else the label alone, as in a message's header line), puts a spacer two lines tall above
  // the list's first turn, so the landing moves the page, and records how many labels it hid and
  // how far the ask body moved. So `readFirstLine` must make its range before it reads any box: a
  // check that reads a box before it makes its range reads that box from one layout and the rest
  // from another. The row does not catch a check that makes its range first and reads a box in a
  // later call, since the trap has fired by then. The held write goes on after 10 s, so a check
  // that waits for the read mark sees it land.
  await page.route("**/api/v1/me/issues/*/state", async (route) => {
    const { promise, resolve } = Promise.withResolvers<void>();
    setTimeout(resolve, 10_000);
    await promise;
    await route.continue().catch(() => undefined);
  });
  await page.addInitScript(() => {
    const create = Document.prototype.createRange;
    Document.prototype.createRange = function createRange(this: Document) {
      const root = this.documentElement;
      if (root.dataset.readMarkLands === "armed") {
        delete root.dataset.readMarkLands;
        const list = this.querySelector<HTMLElement>('[aria-label="Conversation turns"]');
        const probe = this.querySelector<HTMLElement>("[data-read-mark-probe]");
        // Measured against the list, in this one synchronous call, so neither the page's scroll
        // nor a later scroll back (`ViewportAnchor`) hides the move.
        const offset = () =>
          (probe?.getBoundingClientRect().top ?? 0) - (list?.getBoundingClientRect().top ?? 0);
        const before = offset();
        let hidden = 0;
        for (const label of list?.querySelectorAll<HTMLElement>("*") ?? []) {
          if (label.childElementCount > 0 || label.textContent?.trim() !== "New") continue;
          const wrapper = label.parentElement;
          const target = wrapper !== null && wrapper.childElementCount === 1 ? wrapper : label;
          target.style.display = "none";
          hidden += 1;
        }
        // Taller than two of the words' lines, above every turn, so the ask moves whatever the
        // labels do.
        const spacer = this.createElement("li");
        spacer.setAttribute("aria-hidden", "true");
        spacer.style.height = "3rem";
        list?.prepend(spacer);
        root.dataset.readMarkHidden = String(hidden);
        // How far the ask body moved, either way: the spacer moves it down the list.
        root.dataset.readMarkMoved = String(Math.abs(before - offset()));
      }
      return create.call(this);
    };
  });
  const card = await surface.open(page, data);
  await expect(card).toBeVisible();
  const body = card.locator(BODY);
  await expect(body).toHaveCount(1);
  await expect(
    page
      .getByRole("list", { name: "Conversation turns" })
      .getByText("New", { exact: true })
      .first(),
    "the seed's turns are unread when the Conversation opens"
  ).toBeVisible();
  await body.evaluate((element) => element.setAttribute("data-read-mark-probe", ""));
  await page.evaluate(() => {
    document.documentElement.dataset.readMarkLands = "armed";
  });
  await expectRow(body, surface.question, data.plannerName);
  // The trap fired and moved the ask: else the row proves nothing about when the check reads.
  const trap = await page.evaluate(() => ({
    hidden: Number(document.documentElement.dataset.readMarkHidden ?? "0"),
    moved: Number(document.documentElement.dataset.readMarkMoved ?? "0"),
  }));
  // The trap fires once, so this read of the words' first line sees the layout after it.
  const { first } = await readFirstLine(
    body.getByText(surface.question, { exact: true }).first(),
    []
  );
  const lineHeight = first.bottom - first.top;
  expect(trap.hidden, "the trap hid no New label").toBeGreaterThanOrEqual(1);
  expect(trap.moved, "the hidden labels moved the ask by less than its first line").toBeGreaterThan(
    lineHeight
  );
});
