/** @stack real
 *  Every state a header is swept in is one the server derives from the row's own seeded writes -
 *  the agent's turn the reader's reply hands back, the decision blocks' asks indexed out of the
 *  spec, and the ask a closed issue's close resolves - and the margin card's and the decision
 *  block's headers are drawn inside the live document, whose Yjs socket no recording replays. */
import {
  type Browser,
  type BrowserContextOptions,
  expect,
  type Locator,
  type Page,
  test,
} from "@playwright/test";

import { ASK_LINE_WORDS } from "../web/src/features/ask-body/ask-body-words";
import {
  DEFAULT_MARGIN_WIDTH,
  MARGIN_WIDTH_STEP,
  MIN_MARGIN_WIDTH,
} from "../web/src/features/margin/margin-width";
import { relativeTimeLabel } from "../web/src/features/refs/relative-time";
import {
  answerAsk,
  createAsk,
  createComment,
  createIssue,
  createProject,
  declineAsk,
  getAsk,
  mintAgentToken,
  patchIssue,
  resolveAsk,
} from "./api";
import { expectHosted } from "./ask-blocks-rows";
import {
  type Drawn,
  drawnField,
  firstLine,
  holds,
  holdsAt,
  hostWidth,
  NARROWEST,
  readAtHostWidth,
  SWEPT_WIDTHS,
  WIDEST,
} from "./ask-header-reader";
import {
  ANSWERED_BLOCK,
  ASK_BODY_STACKED,
  ASK_BODY_WIDE,
  asker,
  CARD_HEADER,
  containerWidth,
  DEFAULT_FONT,
  planner,
  resetToPlanner,
  seedAnsweredBlock,
} from "./ask-header-rows";
import { expectRootFont, LARGE_FONT, setDefaultFont, XL } from "./default-font";
import { documentEditor, indexedBlockAsk, marginCard, setSheet } from "./editor";
import { askCard, inboxPane, inboxRow, readingView } from "./inbox-pane";
import { COMPACT_VIEWPORT_WIDTH } from "./inbox-threads";
import { marginResizeHandle } from "./issue-page";
import { sql } from "./psql";
import { asUser } from "./users";

/**
 * One ask header, with the same fields, wherever an ask is drawn, and each place
 * keeping its own layout. Each place below draws every state it draws, and each header is swept
 * through its own width, from 216 px to the widest it is drawn at, 4 px at a time, the way a host
 * of that width would draw it: the header reads its own width (`@container`) and nothing else,
 * so a host can only change the header's width. At every step the row asserts seven things of
 * what the page draws:
 *
 * - no drawn part of the header overlaps another;
 * - no drawn part crosses the header's own edge, read from the text's own ranges, clipped where
 *   a box clips it, and never from the box around the text: a time spilling out of a `min-w-0`
 *   box that has shrunk to nothing is drawn outside that box, and the box alone says nothing;
 * - the copy control is on the first line, the line of the row's first part;
 * - every field the header draws there is drawn and visible, a name that truncates keeping at
 *   least 12 px of itself;
 * - the row draws the lines its place's layout draws at that width (`Lines`), so a header
 *   stacked into rows where its place draws one line fails, as a header that never wraps does;
 *   where it draws one line, every part of the row stands on it, each starting above the foot
 *   of every other;
 * - the words of the row's first line - the kind, who asked, the live link's arrow, the time,
 *   the label and the dots between them - stand on one baseline, within a pixel of the first
 *   one's, whatever the height of the boxes beside them;
 * - no line of the row starts or ends on a dot, and no two dots stand side by side with nothing
 *   drawn between them, each line read from what is drawn on it, clipped where a box clips it.
 *
 * Each project sweeps at its own size of control: the desktop's 32 px boxes and the phone's
 * 44 px touch boxes. Every button is a 44 px touch box below `xl` where a pointer is coarse,
 * as on a phone (`web/src/styles.css`). At a 16 px default font `xl` is 1280 px, so the phone
 * sweeps up to 960 px to cover a tablet-width header with the same touch boxes.
 *
 * One row holds the margin card at the widths the margin column draws it at alone, from its own
 * width at a 1280 px window up, for an agent asker with its role control and the widest times a
 * card says in its short form: one line with the label and the copy control on it, and the one
 * exception - the margin card's header is two lines while a reader changes an answer
 * ("Answered"), with the label and the copy control on the first line. Another narrows the
 * margin column with its own handle down to 280 px and widens it again, for a person asker and
 * an agent asker: one line wherever every part fits on it with the asker's name whole, and two,
 * the label and the copy control on the first, where they do not.
 *
 * The sweeps read at that 16 px default. Two rows read again at a reader's own 20 px one, set
 * through Chromium's `Page.setFontSizes` and so run under `chromium` alone, where every `rem` is
 * 20 px and every width a header's layout switches at moves with it: the ask body's 20rem
 * (`ASK_BODY_STACKED`) and 32rem (`ASK_BODY_WIDE`), and the one container size `styles.css`'s
 * `@theme` names (`--container-ask-block-line`), all read from `e2e/ask-header-rows.ts`. They
 * read each header just under and at each of those widths alone rather than every width, on both
 * sides of the touch floor, which switches at `xl` and so moves with the font too - at 1279 px,
 * under the shell's compact width at the 16 px default and so under `xl` at 20 px as well, and at
 * `xl` (`XL_SIDES`) - and hold the same seven assertions there.
 *
 * The rows that read headers at the one width a reader meets each at are
 * `e2e/ask-header-at-width.e2e.ts`'s, and hold the same seven assertions there. What the rows of
 * both files share - the session that asks, the answered block they seed, the widths a layout
 * switches at and what a card's and that block's headers draw - is `e2e/ask-header-rows.ts`'s.
 *
 * Each row's failures name the widths they were read at.
 */

test.beforeEach(resetToPlanner);

/** The widths a layout switches at, at a root whose `rem` is `rem` px, just under each and at
 *  it: the ask body's widths under which who asked and when stand on a line of their own under
 *  the kind where they do not fit beside it whole (`ASK_BODY_STACKED`) and from which its first
 *  line's time says its long form (`ASK_BODY_WIDE`), and the decision block header's container
 *  size. */
function switchWidths(rem: number): number[] {
  return [
    (ASK_BODY_STACKED / DEFAULT_FONT) * rem,
    (ASK_BODY_WIDE / DEFAULT_FONT) * rem,
    containerWidth("ask-block-line", rem),
  ].flatMap((width) => [width - 1, width]);
}

/** What `drawn` draws at a root whose `rem` is `rem` px rather than the browser's own: each band
 *  of its lines starts where its container size does, and a container size is a size in `rem`. */
function atRem(drawn: Drawn, rem: number): Drawn {
  return {
    ...drawn,
    lines: drawn.lines?.map(
      ([from, least, most]) => [(from / DEFAULT_FONT) * rem, least, most] as const
    ),
  };
}

/** The answered and resolved records' own parts (`RecordAskHeader`). */
function recordHeader(options: { anchored: boolean; notched: boolean }): Drawn {
  return {
    fields: {
      asker: "[data-ask-record-row] [data-agent-name]",
      copy: "[data-copy-ref] button",
      label: "[data-ask-state-label]",
      time: "[data-ask-record-row] time",
      ...(options.notched ? { urgency: "[data-ask-urgency-notch]" } : {}),
      ...(options.anchored ? { anchor: ":scope > [data-ask-anchor] > blockquote" } : {}),
    },
    row: "[data-ask-record-row]",
  };
}

/** An open issue holding every state a card and a record draw, each ask anchored in the spec and
 *  asked by the long-titled session: one waiting on the reader, blocking, so its card draws the
 *  urgency notch; one whose turn the reader's question handed back to the session; one the
 *  reader answered, high, so its record draws the notch too; one the reader resolved; one the
 *  session retracted, whose label is the longest word a resolution draws; and one the reader
 *  declined to answer, through the route the card's **Decline to answer** writes to. */
async function seedAsks() {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({
    project: "CORE",
    spec: "## Specification\n\nThe mirror replays the ledger on a cold start, and the budget holds until the window closes. The owner signs the release.\n",
    title: "Header sweep",
  });
  const anchored = (quote: string) => ({ artifact: "spec", quote });
  const yours = await createAsk(
    issue.key,
    {
      anchor: anchored("replays the ledger"),
      question: "Does a cold start replay the ledger?",
      urgency: "blocking",
    },
    asker
  );
  const theirs = await createAsk(
    issue.key,
    { anchor: anchored("cold start"), question: "Which mirror keeps the budget?", urgency: "high" },
    asker
  );
  await createComment(issue.key, { ask_id: theirs.id, body: "Which mirror do you mean?" });
  await expect
    .poll(() => getAsk(theirs.id), { intervals: [50, 50, 100, 200, 500] })
    .toMatchObject({ ask: { waiting_on: "agent" } });
  const answered = await createAsk(
    issue.key,
    { anchor: anchored("the budget holds"), question: "Does the budget hold?", urgency: "high" },
    asker
  );
  await answerAsk(answered.id, { expected_edited_at: null, selected: [], text: "It holds." });
  const resolved = await createAsk(
    issue.key,
    { anchor: anchored("the window closes"), question: "Should the window close?" },
    asker
  );
  await resolveAsk(resolved.id, { kind: "resolved", reason: "Decided elsewhere." });
  const retracted = await createAsk(
    issue.key,
    { anchor: anchored("The mirror"), question: "Is the mirror the ledger?" },
    asker
  );
  await resolveAsk(retracted.id, { kind: "retracted", reason: "Superseded." }, asker);
  const declined = await createAsk(
    issue.key,
    { anchor: anchored("The owner signs"), question: "Who signs the release?" },
    asker
  );
  await declineAsk(declined.id, { note: "Ask the release owner." });
  return { answered, declined, issue, resolved, retracted, theirs, yours };
}

/** Every place a header draws a copy control, seeded for the rows that press it: `seedAsks`'
 *  issue, whose asks the Inbox, the margin and the Conversation draw, and two issues of decision
 *  blocks - an open one, whose `yours` block hosts a card, and a closed one, whose answered block
 *  draws its own header. */
async function seedCopyPlaces() {
  const asks = await seedAsks();
  const open = await createIssue({ project: "CORE", spec: BLOCKS, title: "Open blocks" }, asker);
  await indexedBlockAsk(open.key, "yours");
  const closed = await createIssue(
    { project: "CORE", spec: BLOCKS, title: "Closed blocks" },
    asker
  );
  const closedAnswered = await indexedBlockAsk(closed.key, "answered");
  await answerAsk(closedAnswered.id, {
    expected_edited_at: null,
    selected: ["Ship"],
    text: "Ship it.",
  });
  await patchIssue(closed.key, { status: "done" });
  return { ...asks, closed, open };
}

/** Opens a page as alice with its clock held 59 minutes after the seed, so every time a header
 *  draws reads "59 minutes ago", the widest time it draws in its first day. */
async function alicePage(browser: Browser, options: BrowserContextOptions = {}) {
  const alice = await asUser(browser, "alice", options);
  const page = await alice.newPage();
  await page.clock.setFixedTime(Date.now() + 59 * 60_000);
  return { alice, page };
}

/** The card a record turns into while its answerer changes the answer: the card's header with
 *  the answered state's label, and no turn. */
async function changing(host: Locator): Promise<Locator> {
  await host.getByRole("button", { name: "Change answer" }).click();
  await expect(host.getByRole("button", { name: "Save answer" })).toBeVisible();
  return host.locator("[data-ask-header]").first();
}

// SLOW(>=2s): six asks seeded, then the Inbox and the Answers page each loaded once and three
// headers swept through 187 widths each.
test("the Inbox card's header holds its layout from 216 px to its widest, whoever's turn it is and while an answer changes @phone", async ({
  browser,
}) => {
  const { answered, theirs, yours } = await seedAsks();
  const { alice, page } = await alicePage(browser);
  try {
    await page.goto("/");
    for (const [state, ask] of [
      ["waiting on you", yours],
      ["an agent's turn", theirs],
    ] as const) {
      const card = await askCard(page, ask.id);
      await holds(
        card.locator("[data-ask-header]").first(),
        CARD_HEADER,
        `the Inbox card, ${state}`
      );
    }
    await page.goto("/answers");
    await page
      .locator(`[data-answer-row="${answered.id}"]`)
      .first()
      .getByRole("button", { name: "Change answer" })
      .click();
    const card = page.locator(`[data-answer-card="${answered.id}"]`);
    await expect(card.getByRole("button", { name: "Save answer" })).toBeVisible();
    await holds(
      card.locator("[data-ask-header]").first(),
      CARD_HEADER,
      "the Inbox card, answered, while the answer changes"
    );
  } finally {
    await alice.close();
  }
});

/** A question of several sentences, so its words fill every line the card gives them. */
const LONG_QUESTION =
  "The mirror replays the ledger on every cold start, and the replay takes about forty minutes on the largest shard. The budget holds until the window closes, but a second replay inside the same window would overrun it. Should the mirror skip the replay when the ledger has not changed since its last snapshot, or replay it anyway and move the window?";

/** What an ask card's first line draws at each body width a row reads it at
 *  (`firstLineFailures`): each width where the question's words do not stand under the line
 *  across the row's whole width (`words`), and each width where the bullet's dot is not centred
 *  on the kind's line (`bullet`). */
interface FirstLineReading {
  readonly bullet: readonly string[];
  readonly words: readonly string[];
}

/**
 * Reads, in the page, an ask card's first line (`node`, its `[data-ask-card-row]`) at each body
 * width of `widths`, sizing the ask body as a sweep does (`ask-header-reader.ts`'s `readHeader`)
 * and putting the body's own `style` back afterwards. At each width the line's end - the kind,
 * who asked and when, the label and the copy control - stands above the question's words, its
 * foot at or above their top, within half a pixel, and the words take the row's whole width,
 * within a pixel; and the bullet's dot beside the line is centred on the line of the kind (the
 * text `kind`), within a pixel. The row is the body less the bullet's column beside it.
 */
function firstLineFailures(
  node: Element,
  { kind, widths }: { kind: string; widths: readonly number[] }
): FirstLineReading {
  const row = node as HTMLElement;
  const body = row.closest<HTMLElement>("[data-ask-body]");
  const words = row.querySelector(":scope > [data-ask-card-words]");
  const end = row.querySelector(":scope > [data-ask-card-end]");
  const dot = body?.querySelector("[data-ask-bullet] > i");
  const named = [...(end?.querySelectorAll("span") ?? [])].find(
    (span) => span.childElementCount === 0 && span.textContent === kind
  );
  if (
    !row.matches("[data-ask-card-row]") ||
    body === null ||
    words === null ||
    end === null ||
    dot == null ||
    named === undefined
  ) {
    throw new Error("the card's first line draws no row, body, words, end, bullet or kind");
  }
  const middle = (rect: DOMRect) => (rect.top + rect.bottom) / 2;
  // Run in the page by `evaluate`: the body's own style, kept so the sweep can put it back.
  const style = body.getAttribute("style");
  try {
    const bullet: string[] = [];
    const placed: string[] = [];
    for (const width of widths) {
      body.style.width = `${width}px`;
      body.style.maxWidth = "none";
      body.style.minWidth = "0px";
      body.style.flex = "none";
      const line = row.getBoundingClientRect().width;
      const taken = words.getBoundingClientRect();
      const over = end.getBoundingClientRect().bottom - taken.top;
      if (Math.abs(taken.width - line) > 1) {
        placed.push(
          `${width} px: the words take ${Math.round(taken.width)} px of the ${Math.round(line)} px row`
        );
      }
      if (over > 0.5) {
        placed.push(
          `${width} px: the end's foot stands ${over.toFixed(1)} px under the words' top`
        );
      }
      const off = middle(dot.getBoundingClientRect()) - middle(named.getBoundingClientRect());
      if (Math.abs(off) > 1) {
        bullet.push(`${width} px: the dot's centre stands ${off.toFixed(1)} px from the kind's`);
      }
    }
    return { bullet, words: placed };
  } finally {
    if (style === null) body.removeAttribute("style");
    else body.setAttribute("style", style);
  }
}

/**
 * The Inbox card's header for an agent that acts for a person, at every width a sweep reads it
 * at: under 260 px of body up to 3 lines, and from there 1 to 2, as every card's (`CARD_HEADER`).
 * With the " (for alice)" suffix, the asker's name, the suffix and the live link take a line of
 * their own under the kind, the name wrapping onto a second line before it is cut, and the time
 * takes the line under them. The sweeps measured those 3 lines at 216-220 px of body with the
 * desktop's boxes and at 216-256 px with a phone's.
 */
const OWNED_CARD: Drawn = {
  ...CARD_HEADER,
  lines: [
    [260, 1, 2],
    [0, 1, 3],
  ],
};

/**
 * The Inbox card's first line for a long question, at each width a sweep reads, asked twice: by
 * an agent session whose end is long - the long-titled session's role control (˅), whom it acts
 * for (" (for alice)", its write made through alice's personal token), its live link, the time
 * and the label - and by a person, bob, whose end is short: his name, the time and the label. At
 * every width the line stands above the question's words, the words across the row's whole
 * width, and the bullet's dot is centred on the kind's line. Each card's header holds the
 * sweep's rules at the same widths (`OWNED_CARD`, `PERSON_CARD`).
 */
// SLOW(>=2s): two asks seeded, one through a personal token, the Inbox loaded once, and each
// first line read at 187 widths twice: where the words and the bullet stand, then the sweep's
// rules.
test("an open ask's header line stands above the question, and the question takes the row's whole width, from 216 px to its widest, for a long and a short header end @phone", async ({
  browser,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Long header end" });
  const token = await mintAgentToken("ask-header-sweep", "alice");
  const owned = await createAsk(issue.key, { question: LONG_QUESTION }, { ...asker, token });
  const person = await createAsk(issue.key, { question: LONG_QUESTION }, { login: "bob" });
  const { alice, page } = await alicePage(browser);
  const read = { kind: ASK_LINE_WORDS.kind, widths: SWEPT_WIDTHS };
  // Where a header's question and bullet stand at each width, then the sweep's rules (`holds`,
  // as `what`); `line` names the header's line in the messages.
  const holdsFirstLine = async (header: Locator, drawn: Drawn, line: string, what: string) => {
    const failures = await header.evaluate(firstLineFailures, read);
    expect.soft(failures.words, `the Inbox card's question under ${line}`).toEqual([]);
    expect.soft(failures.bullet, `the Inbox card's bullet beside ${line}`).toEqual([]);
    await holds(header, drawn, what);
  };
  try {
    await page.goto("/");
    const ownedHeader = (await askCard(page, owned.id)).locator("[data-ask-header]").first();
    const asked = ownedHeader.locator("[data-ask-card-asked]");
    await expect(asked.locator("button[aria-expanded]")).toBeVisible();
    await expect(asked).toContainText(`${planner.title} (for alice)`);
    await expect(asked.locator('a[aria-label^="Open live conversation"]')).toBeVisible();
    await holdsFirstLine(
      ownedHeader,
      OWNED_CARD,
      "its long header line",
      "the Inbox card, a long question asked by a long-named agent"
    );

    const personHeader = (await askCard(page, person.id)).locator("[data-ask-header]").first();
    await expect(personHeader.locator("[data-ask-asker-name]")).toHaveText("bob");
    await holdsFirstLine(
      personHeader,
      PERSON_CARD,
      "a person's short header line",
      "the Inbox card, a long question asked by a person"
    );
  } finally {
    await alice.close();
  }
});

// SLOW(>=2s): six asks seeded, the Conversation loaded once, and three headers swept through
// 187 widths each.
test("the compact Inbox card's header holds its layout from 216 px to its widest, whoever's turn it is and while an answer changes @phone", async ({
  browser,
}) => {
  const { answered, issue, theirs, yours } = await seedAsks();
  const { alice, page } = await alicePage(browser);
  try {
    await page.goto(`/issues/${issue.key}/conversation`);
    for (const [state, ask] of [
      ["waiting on you", yours],
      ["an agent's turn", theirs],
    ] as const) {
      await holds(
        page.locator(`[data-turn="ask:${ask.id}"] [data-ask-header]`).first(),
        CARD_HEADER,
        `the compact card, ${state}`
      );
    }
    await holds(
      await changing(page.locator(`[data-turn="ask:${answered.id}"]`)),
      CARD_HEADER,
      "the compact card, answered, while the answer changes"
    );
  } finally {
    await alice.close();
  }
});

// SLOW(>=2s): six asks seeded, the issue page loaded once, and three headers swept through 187
// widths each.
test("the margin card's header holds its layout from 216 px to its widest, whoever's turn it is and while an answer changes @phone", async ({
  browser,
}, testInfo) => {
  const { answered, issue, theirs, yours } = await seedAsks();
  const { alice, page } = await alicePage(browser);
  try {
    await page.goto(`/issues/${issue.key}`);
    await page.getByRole("tab", { name: "Spec" }).click();
    await setSheet(page, testInfo.project.name, true);
    for (const [state, ask] of [
      ["waiting on you", yours],
      ["an agent's turn", theirs],
    ] as const) {
      await holds(
        marginCard(page, ask.id).locator("[data-ask-header]").first(),
        CARD_HEADER,
        `the margin card, ${state}`
      );
    }
    await holds(
      await changing(marginCard(page, answered.id)),
      CARD_HEADER,
      "the margin card, answered, while the answer changes"
    );
  } finally {
    await alice.close();
  }
});

/** A card's header held to one line at every width it is read at: the kind, who asked and when,
 *  the label and the copy control all on the line of the first. */
const ONE_LINE_CARD: Drawn = { ...CARD_HEADER, lines: [[0, 1, 1]] };

/** The ages the margin's long-time row seeds its open asks at, each anchored in its own words:
 *  just now, and backdated to two-digit minutes and hours, one day and the month before, the
 *  widest a time says in its first hour, its first day, its first month and its first year. A
 *  margin card's body is under 32rem, where the time says its short form - "just now", "45m
 *  ago", "23h ago", "1d ago" and "1mo ago" - and at 32rem and wider the long form says "just
 *  now", "45 minutes ago", "23 hours ago", "yesterday" and "last month". */
const AGES = [
  { age: "just now", interval: null, quote: "cold start" },
  { age: "45 minutes ago", interval: "45 minutes", quote: "replays the ledger" },
  { age: "23 hours ago", interval: "23 hours", quote: "the budget holds" },
  { age: "25 hours ago", interval: "25 hours", quote: "the window closes" },
  { age: "40 days ago", interval: "40 days", quote: "The owner signs" },
] as const;

/**
 * The margin card's header from its width at a 1280 px window up, at the 16 px default font, for
 * an agent asker drawn as the card's role control (˅) beside its live link, with each label the
 * margin card's header can draw. Those are two (`askStateLabel` through `CardAskHeader`): "Open"
 * on an open ask, whoever's turn it is, and "Answered" on an answered ask while its answerer
 * changes the answer through the card's own Change answer. A body draws its card, and so this
 * header, only while its ask is open or its answer is being changed (`useAskAnswerForm`'s
 * `completed`), and the server closes no answered ask any other way (`closeAskTx`), so every
 * other label - "Resolved", "Withdrawn", "Retracted", "Declined", "Closed" - is drawn on a
 * record (`AskCompletionCard`) or a decision block's own header and never here.
 *
 * With "Open" the header is one line at every width. The one exception: the margin card's
 * header is two lines while a reader changes an answer ("Answered"), with the label and the copy
 * control on the first line. "Answered" is 66.9 px to "Open"'s 40.1 at a 1280 px window, and the
 * 27 px it takes leave the time no room beside the asker's name, so the time stands under it.
 */
// SLOW(>=2s): six asks seeded, four backdated and one answered, the issue page loaded once at
// 1280 px, and six headers swept from the margin's own width.
test("the margin card's header from its width at a 1280 px window up, for an agent asker with its role control, is one line with its label and copy control on an open ask asked just now, 45 minutes, 23 hours, 25 hours and 40 days ago, and two lines with them on the first while a reader changes an answer", async ({
  browser,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({
    project: "CORE",
    spec: "## Specification\n\nThe mirror replays the ledger on a cold start, and the budget holds until the window closes. The owner signs the release.\n",
    title: "Margin header",
  });
  const asks = [];
  for (const { age, interval, quote } of AGES) {
    const { id } = await createAsk(
      issue.key,
      { anchor: { artifact: "spec", quote }, question: `Who decides ${quote}?` },
      asker
    );
    if (interval !== null) {
      await sql(`update asks set created_at = now() - interval '${interval}' where id = '${id}'`);
    }
    const { ask } = await getAsk(id);
    asks.push({ age, ask });
  }
  // Answered by alice, the reader, so the card offers her Change answer.
  const answered = await createAsk(
    issue.key,
    { anchor: { artifact: "spec", quote: "The mirror" }, question: "Which mirror?" },
    asker
  );
  await answerAsk(answered.id, { expected_edited_at: null, selected: [], text: "The left one." });
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    // The page's clock is held where the backdating left it, so each time says its age exactly.
    const now = Date.now();
    await page.clock.setFixedTime(now);
    await page.setViewportSize({ height: 900, width: 1280 });
    await page.goto(`/issues/${issue.key}`);
    await page.getByRole("tab", { name: "Spec" }).click();
    await expectRootFont(page, DEFAULT_FONT);
    /** What every header this row reads draws whatever its label, and the width of its body. */
    const drawn = async (header: Locator, createdAt: string, what: string): Promise<number> => {
      // The asker is the session, drawn as the card's role control (˅) beside its live link.
      await expect(header.locator("[data-ask-card-asked] button[aria-expanded]")).toBeVisible();
      await expect(
        header.locator('[data-ask-card-asked] a[aria-label^="Open live conversation"]')
      ).toBeVisible();
      // Under 32rem of body the time says its short form; its instant is the ask's. Each is a
      // check of its own, so a layout that says the long form still reports its sweep.
      const time = header.locator("[data-ask-card-asked] time");
      await expect.soft(time).toHaveAttribute("datetime", createdAt);
      await expect
        .soft(time)
        .toHaveText(relativeTimeLabel(new Date(createdAt), now, "short") ?? "", {
          useInnerText: true,
        });
      // The margin's body stands between the width under which who asked and when take a line
      // of their own (`ASK_BODY_STACKED`) and the width from which the time says its long form
      // (`ASK_BODY_WIDE`): the one-line side of the first.
      const own = await hostWidth(header, CARD_HEADER);
      expect(own, `${what}: the margin card's body is under 32rem`).toBeLessThan(ASK_BODY_WIDE);
      expect(own, `${what}: the margin card's body is 20rem or wider`).toBeGreaterThanOrEqual(
        ASK_BODY_STACKED
      );
      return Math.floor(own);
    };

    for (const { age, ask } of asks) {
      const header = marginCard(page, ask.id).locator("[data-ask-header]").first();
      await expect(header.locator("[data-ask-state-label]")).toHaveText("Open");
      const own = await drawn(header, ask.created_at, `asked ${age}`);
      await holds(header, ONE_LINE_CARD, `the margin card asked ${age}, from its ${own} px`, own);
    }

    const header = await changing(marginCard(page, answered.id));
    await expect(header.locator("[data-ask-state-label]")).toHaveText("Answered");
    const what = "the margin card while its answer changes";
    const own = await drawn(header, answered.created_at, what);
    // At the card's own width: two lines. The first holds the kind, the asker's name, the label
    // and the copy control - the kind is the row's first part, whose line the reader holds the
    // copy control to, so an empty list of failures says the control is there - and the second
    // holds the time, under the name. The kind stands centred on both lines, and the reader
    // counts lines a part spans as one, so the lines are read from what each field draws.
    const reading = await readAtHostWidth(header, CARD_HEADER);
    expect(reading.failures, `${what}, at its ${own} px`).toEqual([]);
    expect(reading.lines, `${what}: the lines it draws`).toBeLessThanOrEqual(2);
    const span = (name: string) => {
      const drawnSpan = reading.fields[name]?.span;
      if (drawnSpan == null) throw new Error(`${what}: the header draws no ${name}`);
      return drawnSpan;
    };
    const shares = (a: string, b: string) =>
      Math.min(span(a).bottom, span(b).bottom) - Math.max(span(a).top, span(b).top) > 1;
    expect(shares("label", "copy"), `${what}: the label is on the copy control's line`).toBe(true);
    expect(shares("asker", "copy"), `${what}: the asker's name is on the first line`).toBe(true);
    expect(span("time").top, `${what}: the time is under the asker's name`).toBeGreaterThanOrEqual(
      span("asker").bottom - 1
    );
    // From there up, two lines at most, the copy control on the first (`CARD_LINES`).
    await holds(header, CARD_HEADER, `${what}, from its ${own} px`, own);
  } finally {
    await alice.close();
  }
});

/** The widest column the narrowed margin's row widens the margin to with its handle: past the
 *  column whose ask body is 32rem (`ASK_BODY_WIDE`), from which the line's time says its long
 *  form, at a 1280 px window. */
const WIDENED_MARGIN = 616;

/** The gap the label and the copy control keep from what they follow on the first line, in px:
 *  the `ml-1` of the room they are drawn over (`CardAskHeader`). */
const LABEL_GAP = 4;

/** The margin columns at which the narrowed margin's row reads the agent's long name wrapped
 *  inside its role control: where who asked takes its own line under the kind. */
const WRAPPED_NAME_COLUMNS: readonly number[] = [360, 280];

/** Where each line of `header`'s asker name starts, from the left, in px: the text's own boxes,
 *  one start for each line they stand on. */
async function nameLineStarts(header: Locator): Promise<number[]> {
  return header.locator("[data-ask-asker-name]").evaluate((name) => {
    const range = document.createRange();
    range.selectNodeContents(name);
    const starts = new Map<number, number>();
    for (const rect of range.getClientRects()) {
      if (rect.width === 0 || rect.height === 0) continue;
      const line = Math.round(rect.top + rect.height / 2);
      const at =
        [...starts.keys()].find((middle) => Math.abs(middle - line) < rect.height / 2) ?? line;
      starts.set(at, Math.min(starts.get(at) ?? rect.left, rect.left));
    }
    return [...starts.values()];
  });
}

/**
 * The margin card's header as the reader sets the margin column's width with its own "Resize
 * margin" handle - ArrowRight narrows it a step (`MARGIN_WIDTH_STEP`, 24 px) down to
 * `MIN_MARGIN_WIDTH`'s 280 px, ArrowLeft widens it - from its default 384 px down to 280 px and
 * from there up past the column whose body is 32rem, at a 1280 px window and the 16 px default
 * font, for a person asker (alice, asked 45 minutes ago) and an agent asker drawn as the card's
 * role control (˅) beside its live link (asked 23 hours ago). The app keeps the width a reader
 * sets as a preference, so each width is one the margin column draws the card at.
 *
 * At each step the header holds every check of the sweep at the width the column draws it at,
 * and then its lines. From 20rem of body (`ASK_BODY_STACKED`) it is one line, the asker's name
 * giving up width first. Under 20rem it is one line where every part fits on it with the asker's
 * name whole, and two where they do not: the label and the copy control on the first, with the
 * kind, and who asked and when on the second, from the header's left edge. The name is whole
 * there wherever who asked and when fit that line whole; where even the whole line is too
 * narrow for them - the long-titled session's name beside its role control, its live link and
 * the time - the name gives up width with its tooltip holding it whole, as it does on a phone.
 *
 * Whether every part fits is decided as the layout decides it, from what the parts take. At the
 * default column the header is one line: the span from the kind's left edge to the time's right
 * edge, with the part of the asker's name the line cut added back, and the label with the copy
 * control and the 4 px they keep from what they follow (`LABEL_GAP`), is the width the whole
 * line takes with the name whole, its gaps included, and every part fits a line at least that
 * wide - the line's end, which is the body less the bullet's column beside it. Where the label
 * stands - after the time, or at the line's end - does not move that width. Within a pixel of it
 * either count is taken, as the two measures round apart. Who asked and when fit the second line
 * whole where the span they draw at the default column, with the cut part of the name added
 * back, is no wider than it.
 */
// SLOW(>=2s): two asks seeded and backdated, the issue page loaded once at 1280 px, and two
// headers read at each of twenty widths of the margin column.
test("the margin card's header, as the reader narrows its column to 280 px and widens it again, is one line wherever every part fits on it with the asker's name whole and two lines with the label and the copy control on the first where they do not, for a person and an agent asker", async ({
  browser,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({
    project: "CORE",
    spec: "## Specification\n\nThe mirror replays the ledger on a cold start, and the budget holds until the window closes.\n",
    title: "Narrowed margin",
  });
  const agent = await createAsk(
    issue.key,
    { anchor: { artifact: "spec", quote: "replays the ledger" }, question: "Who replays it?" },
    asker
  );
  await sql(`update asks set created_at = now() - interval '23 hours' where id = '${agent.id}'`);
  const person = await createAsk(issue.key, {
    anchor: { artifact: "spec", quote: "the budget holds" },
    question: "Which budget?",
  });
  await sql(`update asks set created_at = now() - interval '45 minutes' where id = '${person.id}'`);
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.clock.setFixedTime(Date.now());
    await page.setViewportSize({ height: 900, width: 1280 });
    await page.goto(`/issues/${issue.key}`);
    await page.getByRole("tab", { name: "Spec" }).click();
    await expectRootFont(page, DEFAULT_FONT);
    const handle = marginResizeHandle(page);
    await expect(handle).toHaveAttribute("aria-valuenow", String(DEFAULT_MARGIN_WIDTH));
    const personHeader = marginCard(page, person.id).locator("[data-ask-header]").first();
    const agentHeader = marginCard(page, agent.id).locator("[data-ask-header]").first();
    await expect(personHeader.locator("[data-ask-asker-name]")).toHaveText("alice");
    await expect(agentHeader.locator("[data-ask-card-asked] button[aria-expanded]")).toBeVisible();
    await expect(
      agentHeader.locator('[data-ask-card-asked] a[aria-label^="Open live conversation"]')
    ).toBeVisible();
    // Each header's fields, and the label with the copy control as one span: the end's last part.
    const fields = { ...CARD_HEADER.fields, "label and copy": "[data-ask-card-end] > :last-child" };
    const headers = [
      // A person's name is no session's, and so draws no live link beside it.
      {
        drawn: {
          ...CARD_HEADER,
          fields: Object.fromEntries(
            Object.entries(fields).filter(([name]) => name !== "live link")
          ),
        },
        header: personHeader,
        who: "a person",
      },
      { drawn: { ...CARD_HEADER, fields }, header: agentHeader, who: "an agent" },
    ] as const;

    // The width each header's whole line takes with its asker's name whole, and the width who
    // asked and when take with it whole, read at the default column, where the body is 20rem or
    // wider and the header one line. The checks of how it draws are soft, so a layout that fails
    // one still reports how it draws the narrower columns; the body's width is what the measure
    // rests on, and stops the row.
    const measured: ((typeof headers)[number] & { needs: { asked: number; line: number } })[] = [];
    for (const entry of headers) {
      const { drawn, header, who } = entry;
      // The page drew this header at the default column before the waits above returned.
      const reading = await readAtHostWidth(header, drawn);
      const what = `the margin card asked by ${who}, at its default ${DEFAULT_MARGIN_WIDTH} px column`;
      expect.soft(reading.failures, what).toEqual([]);
      expect.soft(reading.lines, `${what}: the lines it draws`).toBe(1);
      expect(reading.width, `${what}: its body is 20rem or wider`).toBeGreaterThanOrEqual(
        ASK_BODY_STACKED
      );
      const name = drawnField(reading, "asker");
      const asked = drawnField(reading, "asked").span;
      const labelAndCopy = drawnField(reading, "label and copy").span;
      if (reading.row === null) throw new Error(`${what}: the header draws no line's end`);
      const cut = name.whole - name.drawn;
      measured.push({
        ...entry,
        needs: {
          asked: asked.right - asked.left + cut,
          line:
            drawnField(reading, "time").span.right -
            reading.row.left +
            cut +
            LABEL_GAP +
            labelAndCopy.right -
            labelAndCopy.left,
        },
      });
    }

    // Down to the narrowest column one step at a time, then up past the widest the row reads.
    const columns: { column: number; key: "ArrowLeft" | "ArrowRight" }[] = [];
    for (let column = DEFAULT_MARGIN_WIDTH; column > MIN_MARGIN_WIDTH; ) {
      column = Math.max(column - MARGIN_WIDTH_STEP, MIN_MARGIN_WIDTH);
      columns.push({ column, key: "ArrowRight" });
    }
    for (let column = MIN_MARGIN_WIDTH; column < WIDENED_MARGIN; ) {
      column += MARGIN_WIDTH_STEP;
      columns.push({ column, key: "ArrowLeft" });
    }
    for (const { column, key } of columns) {
      await handle.press(key);
      await expect(handle).toHaveAttribute("aria-valuenow", String(column));
      for (const { drawn, header, needs, who } of measured) {
        // The column's width is drawn in the render that set the handle's value awaited above.
        const reading = await readAtHostWidth(header, drawn);
        const body = reading.width;
        const what = `the margin card asked by ${who}, at a ${column} px column, ${body} px of body`;
        expect.soft(reading.failures, what).toEqual([]);
        if (reading.row === null) throw new Error(`${what}: the header draws no line's end`);
        // At these columns the agent's long name wraps inside its role control, and each of its
        // lines starts where its first does, as every other text of the header starts at the
        // start of its line.
        if (who === "an agent" && WRAPPED_NAME_COLUMNS.includes(column)) {
          const starts = await nameLineStarts(header);
          expect
            .soft(starts.length, `${what}: the lines the asker's name takes`)
            .toBeGreaterThan(1);
          expect
            .soft(
              Math.max(...starts) - Math.min(...starts),
              `${what}: each line of the asker's name starts where its first does`
            )
            .toBeLessThanOrEqual(1);
        }
        // The line's own width: the body's, less the bullet's column beside it.
        const room = reading.row.right - reading.row.left;
        // Within a pixel of the whole line's width either count is the layout's to take.
        if (body < ASK_BODY_STACKED && Math.abs(needs.line - room) <= 1) continue;
        const fits = body >= ASK_BODY_STACKED || needs.line <= room;
        expect
          .soft(
            reading.lines,
            `${what}: the lines it draws on its ${Math.round(room)} px, where its whole line takes ${Math.round(needs.line)} px`
          )
          .toBe(fits ? 1 : 2);
        const label = drawnField(reading, "label");
        const copy = drawnField(reading, "copy");
        expect
          .soft(
            label.lines.includes(0) && copy.lines.includes(0),
            `${what}: the label and the copy control are on the first line`
          )
          .toBe(true);
        if (fits) continue;
        // Two lines: who asked and when start the second at the header's left edge, the name
        // whole on it wherever who asked and when fit that line whole. Where even the whole
        // line is too narrow for them, the name gives up width, its tooltip holding it whole, as
        // it does on a phone (`ask-header-at-width.e2e.ts`).
        const asked = drawnField(reading, "asked");
        const name = drawnField(reading, "asker");
        expect.soft(firstLine(asked), `${what}: who asked and when start the second line`).toBe(1);
        expect
          .soft(
            Math.abs(asked.span.left - reading.row.left),
            `${what}: who asked and when start at the header's left edge`
          )
          .toBeLessThanOrEqual(1);
        if (needs.asked > room) continue;
        expect
          .soft(name.drawn, `${what}: the asker's name is drawn whole`)
          .toBeGreaterThanOrEqual(name.whole - 0.5);
      }
    }
  } finally {
    await alice.close();
  }
});

/**
 * The margin card's header while its copy control says "Copied", the 1.5 s after a reader copies
 * the ask's reference, at the default column and at the narrowest the reader can set, at a
 * 1280 px window and the 16 px default font, for a person asker and an agent asker drawn as the
 * card's role control. "Copied" is the copy control's own status: it costs the header no line
 * and moves no part off the kind's line. While it shows, the header holds every check of the
 * sweep at the width the column draws it at - the copy control on the line of the kind, no line
 * starting or ending on a dot - draws as many lines as it drew before the press, and keeps the
 * label and the copy control on its first line.
 */
// SLOW(>=2s): two asks seeded and backdated, the issue page loaded once at 1280 px, and two
// headers read before and after a copy at two widths of the margin column.
test("the margin card's header while its copy control says Copied keeps its lines, and the label and the copy control on the kind's line, at the default and the narrowest column, for a person and an agent asker", async ({
  browser,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({
    project: "CORE",
    spec: "## Specification\n\nThe mirror replays the ledger on a cold start, and the budget holds until the window closes.\n",
    title: "Copied margin",
  });
  const agent = await createAsk(
    issue.key,
    { anchor: { artifact: "spec", quote: "replays the ledger" }, question: "Who replays it?" },
    asker
  );
  await sql(`update asks set created_at = now() - interval '23 hours' where id = '${agent.id}'`);
  const person = await createAsk(issue.key, {
    anchor: { artifact: "spec", quote: "the budget holds" },
    question: "Which budget?",
  });
  await sql(`update asks set created_at = now() - interval '45 minutes' where id = '${person.id}'`);
  const alice = await asUser(browser, "alice", {
    permissions: ["clipboard-read", "clipboard-write"],
  });
  try {
    const page = await alice.newPage();
    await page.clock.setFixedTime(Date.now());
    await page.setViewportSize({ height: 900, width: 1280 });
    await page.goto(`/issues/${issue.key}`);
    await page.getByRole("tab", { name: "Spec" }).click();
    await expectRootFont(page, DEFAULT_FONT);
    const handle = marginResizeHandle(page);
    await expect(handle).toHaveAttribute("aria-valuenow", String(DEFAULT_MARGIN_WIDTH));
    const personHeader = marginCard(page, person.id).locator("[data-ask-header]").first();
    const agentHeader = marginCard(page, agent.id).locator("[data-ask-header]").first();
    await expect(personHeader.locator("[data-ask-asker-name]")).toHaveText("alice");
    await expect(agentHeader.locator("[data-ask-card-asked] button[aria-expanded]")).toBeVisible();
    const headers = [
      {
        drawn: {
          ...CARD_HEADER,
          fields: Object.fromEntries(
            Object.entries(CARD_HEADER.fields).filter(([name]) => name !== "live link")
          ),
        },
        header: personHeader,
        who: "a person",
      },
      { drawn: CARD_HEADER, header: agentHeader, who: "an agent" },
    ] as const;

    for (const column of [DEFAULT_MARGIN_WIDTH, MIN_MARGIN_WIDTH]) {
      // A key press is a discrete event, which React commits before the event returns, so the
      // value read after each press is the one it set.
      while (Number(await handle.getAttribute("aria-valuenow")) > column) {
        await handle.press("ArrowRight");
      }
      await expect(handle).toHaveAttribute("aria-valuenow", String(column));
      for (const { drawn, header, who } of headers) {
        const what = `the margin card asked by ${who}, at a ${column} px column`;
        const before = await readAtHostWidth(header, drawn);
        expect.soft(before.failures, `${what}, before the copy`).toEqual([]);
        await header.locator("[data-copy-ref] button").click();
        const copied = header.locator('[data-copy-status="copied"]');
        await expect(copied).toBeVisible();
        // Read in the 1.5 s the status shows: one reading at the column's own width.
        const after = await readAtHostWidth(header, drawn);
        await expect(copied).toBeVisible();
        expect.soft(after.failures, `${what}, while it says Copied`).toEqual([]);
        expect
          .soft(after.lines, `${what}: the lines it draws while it says Copied`)
          .toBe(before.lines);
        const label = drawnField(after, "label");
        const copy = drawnField(after, "copy");
        expect
          .soft(
            label.lines.includes(0) && copy.lines.includes(0),
            `${what}: the label and the copy control are on the first line while it says Copied`
          )
          .toBe(true);
        await expect(copied).toHaveCount(0);
      }
    }
  } finally {
    await alice.close();
  }
});

/** The card a decision block hosts under its own header, whose end nothing leads: the block's
 *  frame draws the kind, so who asked is the end's first part, beside the label and the copy
 *  control at every width, and never takes a line of its own (`CardAskHeader`). Its time moves
 *  under the asker's name where the name's floor leaves it no room: under about 224 px of body
 *  with the desktop's boxes and 244 px with a phone's, as its sweeps measured. */
const BLOCK_CARD: Drawn = { ...CARD_HEADER, lines: [[0, 1, 2]] };

/** A decision block's own header where a card under it draws the provenance: the urgency and
 *  `Decision`, on one line at every width. */
const CARDED_BLOCK: Drawn = {
  fields: { decision: "strong", urgency: "[data-dispatch-ask-pill]" },
  lines: [[0, 1, 1]],
  row: "header",
};

const BLOCKS =
  'Intro.\n\n:::ask{#yours urgency="blocking" multiple="false" state="open"}\nWhich way?\n\n- Left\n- Right\n:::\n\n:::ask{#theirs urgency="high" multiple="false" state="open"}\nWhich mirror?\n\n- Left\n- Right\n:::\n\n:::ask{#answered urgency="high" multiple="false" state="open"}\nShip it?\n\n- Ship\n- Hold\n:::\n\n:::ask{#declined urgency="high" multiple="false" state="open"}\nWho signs?\n\n- Owner\n- Planner\n:::\n';

// SLOW(>=2s): two issues of decision blocks seeded and indexed, each issue page loaded once, and
// eleven headers swept through 187 widths each.
test("a decision block's headers hold their layout from 216 px to their widest, open, answered, declined and resolved, and on a closed issue @phone", async ({
  browser,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const open = await createIssue({ project: "CORE", spec: BLOCKS, title: "Open blocks" }, asker);
  const theirs = await indexedBlockAsk(open.key, "theirs");
  await createComment(open.key, { ask_id: theirs.id, body: "Which mirror do you mean?" });
  const answered = await indexedBlockAsk(open.key, "answered");
  await answerAsk(answered.id, { expected_edited_at: null, selected: ["Ship"], text: "Ship it." });
  const declined = await indexedBlockAsk(open.key, "declined");
  await declineAsk(declined.id, { note: "Ask the release owner." });
  // A closed issue's answered block draws its own header; its resolved block, whose close
  // resolved its ask, draws the resolution's record under a carded header.
  const closed = await createIssue(
    { project: "CORE", spec: BLOCKS, title: "Closed blocks" },
    asker
  );
  const closedAnswered = await indexedBlockAsk(closed.key, "answered");
  await answerAsk(closedAnswered.id, {
    expected_edited_at: null,
    selected: ["Ship"],
    text: "Ship it.",
  });
  await indexedBlockAsk(closed.key, "yours");
  await patchIssue(closed.key, { status: "done" });
  const { alice, page } = await alicePage(browser);
  try {
    await page.goto(`/issues/${open.key}`);
    for (const [id, state, hosted] of [
      ["yours", "waiting on you", "card"],
      ["theirs", "an agent's turn", "card"],
      ["answered", "answered", "record"],
      ["declined", "declined", "record"],
    ] as const) {
      const block = documentEditor(page).locator(`[data-dispatch-ask-block="${id}"]`);
      await expectHosted(block);
      await holds(
        block.locator("header[data-ask-header]"),
        CARDED_BLOCK,
        `the block's header, ${state}`
      );
      await holds(
        block.locator("article [data-ask-header]").first(),
        hosted === "card" ? BLOCK_CARD : recordHeader({ anchored: false, notched: false }),
        `the block's ${hosted}, ${state}`
      );
    }

    await page.goto(`/issues/${closed.key}`);
    const answeredBlock = documentEditor(page).locator('[data-dispatch-ask-block="answered"]');
    await expect(answeredBlock.locator("[data-dispatch-ask-answered]")).toBeVisible();
    await holds(
      answeredBlock.locator("header[data-ask-header]"),
      ANSWERED_BLOCK,
      "a closed issue's answered block"
    );
    const resolvedBlock = documentEditor(page).locator('[data-dispatch-ask-block="yours"]');
    await expect(resolvedBlock.getByTestId("ask-resolution-badge")).toBeVisible();
    await holds(
      resolvedBlock.locator("header[data-ask-header]"),
      CARDED_BLOCK,
      "a closed issue's resolved block's header"
    );
    await holds(
      resolvedBlock.locator("article [data-ask-header]").first(),
      recordHeader({ anchored: false, notched: false }),
      "a closed issue's resolved block's record"
    );
  } finally {
    await alice.close();
  }
});

// SLOW(>=2s): six asks seeded, the Conversation loaded once, and four records swept through 187
// widths each.
test("the answered, resolved, retracted and declined records' headers hold their layout from 216 px to their widest @phone", async ({
  browser,
}) => {
  const { answered, declined, issue, resolved, retracted } = await seedAsks();
  const { alice, page } = await alicePage(browser);
  try {
    await page.goto(`/issues/${issue.key}/conversation`);
    for (const [state, ask, notched, label] of [
      ["answered", answered, true, "Answered"],
      ["resolved", resolved, false, "Resolved"],
      ["retracted", retracted, false, "Retracted"],
      ["declined", declined, false, "Declined"],
    ] as const) {
      const turn = page.locator(`[data-turn="ask:${ask.id}"]`);
      await expect(turn.locator("[data-ask-state-label]")).toHaveText(label);
      await holds(
        turn.locator("[data-ask-header]").first(),
        recordHeader({ anchored: true, notched }),
        `the ${state} record`
      );
    }
  } finally {
    await alice.close();
  }
});

/** Makes both of the page's copy paths refuse - the Clipboard API and `execCommand("copy")`
 *  (`web/src/lib/clipboard.ts`) - so that a press of a copy control reports a failure, whose
 *  words print the whole reference for the reader to select. */
async function failCopies(page: Page): Promise<void> {
  await page.addInitScript(() => {
    Object.defineProperty(navigator, "clipboard", {
      configurable: true,
      value: { writeText: () => Promise.reject(new Error("refused")) },
    });
    document.execCommand = () => false;
  });
}

/** The failed copy's words, `CopyButton`'s status in its failed state. */
const FAILED_COPY = '[data-copy-status="failed"]';

/** Presses `header`'s copy control on a page whose copies fail (`failCopies`), and holds it at
 *  the narrowest and the widest width a sweep reads: the failure's words stand on a line of
 *  their own under the copy control's line, inside the header and over no part of it
 *  (`Drawn.alone`, and the reader's own checks); the label and the copy control stand where they
 *  stood before the press; and the reference in the words is the header's own, as text a reader
 *  selects. */
async function holdsFailedCopy(header: Locator, drawn: Drawn, what: string): Promise<void> {
  const widths = [NARROWEST, WIDEST] as const;
  const before = await holdsAt(header, drawn, widths, `${what}, before its copy`);
  await header.locator("[data-copy-ref] button").first().click();
  const words = header.locator(FAILED_COPY);
  await expect(words).toContainText("Copy failed");
  const after = await holdsAt(
    header,
    { ...drawn, alone: FAILED_COPY },
    widths,
    `${what}, its copy failed`
  );
  // Where each stands in the header, from its top left corner: the press scrolls the header
  // into view, which moves the page under it.
  for (const [index, width] of widths.entries()) {
    const ahead = before[index];
    const behind = after[index];
    for (const name of ["label", "copy"]) {
      const was = ahead?.fields[name]?.span;
      const is = behind?.fields[name]?.span;
      expect
        .soft(
          ahead === undefined || behind === undefined || was == null || is == null
            ? Number.POSITIVE_INFINITY
            : Math.max(
                Math.abs(is.left - behind.head.left - (was.left - ahead.head.left)),
                Math.abs(is.top - behind.head.top - (was.top - ahead.head.top))
              ),
          `${what} at ${width} px: the ${name} stands where it stood before the copy`
        )
        .toBeLessThanOrEqual(1);
    }
  }
  const reference = await header.getAttribute("data-ask-copy");
  expect(reference, `${what}: the header's reference`).not.toBeNull();
  const code = words.locator("code");
  await expect(code).toHaveText(reference ?? "");
  expect(
    await code.evaluate((node) => getComputedStyle(node).userSelect),
    `${what}: the reference is text a reader selects`
  ).not.toBe("none");
}

// SLOW(>=2s): six asks and two issues of decision blocks seeded, the Inbox, three issue pages and
// the Conversation each loaded once, and six headers read at two widths before and after a copy
// that fails.
test("a failed copy's words stand on a line of their own under the header's first line, inside the header, with the reference selectable, in the Inbox card, the margin card, a decision block and the records @phone", async ({
  browser,
}, testInfo) => {
  const { answered, closed, issue, open, resolved, yours } = await seedCopyPlaces();
  const { alice, page } = await alicePage(browser);
  try {
    await failCopies(page);
    await page.goto("/");
    const card = await askCard(page, yours.id);
    await holdsFailedCopy(card.locator("[data-ask-header]").first(), CARD_HEADER, "the Inbox card");

    await page.goto(`/issues/${issue.key}`);
    await page.getByRole("tab", { name: "Spec" }).click();
    await setSheet(page, testInfo.project.name, true);
    await holdsFailedCopy(
      marginCard(page, yours.id).locator("[data-ask-header]").first(),
      CARD_HEADER,
      "the margin card"
    );

    await page.goto(`/issues/${open.key}`);
    const block = documentEditor(page).locator('[data-dispatch-ask-block="yours"]');
    await expectHosted(block);
    await holdsFailedCopy(
      block.locator("article [data-ask-header]").first(),
      BLOCK_CARD,
      "a decision block's card"
    );

    await page.goto(`/issues/${closed.key}`);
    const answeredBlock = documentEditor(page).locator('[data-dispatch-ask-block="answered"]');
    await expect(answeredBlock.locator("[data-dispatch-ask-answered]")).toBeVisible();
    await holdsFailedCopy(
      answeredBlock.locator("header[data-ask-header]"),
      ANSWERED_BLOCK,
      "a closed issue's answered block"
    );

    await page.goto(`/issues/${issue.key}/conversation`);
    for (const [state, ask, notched] of [
      ["answered", answered, true],
      ["resolved", resolved, false],
    ] as const) {
      await holdsFailedCopy(
        page.locator(`[data-turn="ask:${ask.id}"] [data-ask-header]`).first(),
        recordHeader({ anchored: true, notched }),
        `the ${state} record`
      );
    }
  } finally {
    await alice.close();
  }
});

/** A card's header asked by a person, whose name is no session's and draws no live link. */
const PERSON_CARD: Drawn = {
  ...CARD_HEADER,
  fields: Object.fromEntries(
    Object.entries(CARD_HEADER.fields).filter(([name]) => name !== "live link")
  ),
};

/** Presses `header`'s copy control on a page whose copies land, and holds the header to what it
 *  drew before the press while "Copied" shows: at the width its host draws it and at the
 *  narrowest and the widest width a sweep reads, the same lines and the same box, each field
 *  where it stood, and the reader's checks green, the copy control on the kind's line among
 *  them; the confirmation is the check mark in the control's own box, and "Copied" its status.
 *  The readings are taken in the 1.5 s the status shows, and the row says so if it had gone. */
async function holdsCopied(header: Locator, drawn: Drawn, what: string): Promise<void> {
  const widths = [NARROWEST, WIDEST] as const;
  const read = async (when: string) => {
    const host = await readAtHostWidth(header, drawn);
    expect.soft(host.failures, `${what}, ${when}, at its host's width`).toEqual([]);
    return [host, ...(await holdsAt(header, drawn, widths, `${what}, ${when}`))];
  };
  const before = await read("before its copy");
  await header.locator("[data-copy-ref] button").first().click();
  const status = header.locator('[data-copy-status="copied"]');
  await expect(status).toHaveText("Copied");
  // Read at once, not waited for: the readings below are taken in the 1.5 s the status shows,
  // whether or not the control draws its mark.
  const marked = await header.locator("[data-copy-ref] button [data-copy-mark]").isVisible();
  const after = await read("while it says Copied");
  await expect(status, `${what}: its readings were taken while it said Copied`).toHaveCount(1);
  expect
    .soft(marked, `${what}: the copy control draws its check mark while it says Copied`)
    .toBe(true);
  for (const [index, was] of before.entries()) {
    const is = after[index];
    const at = index === 0 ? "its host's width" : `${widths[index - 1]} px`;
    if (is === undefined) continue;
    expect
      .soft(is.lines, `${what} at ${at}: the lines it draws while it says Copied`)
      .toBe(was.lines);
    expect
      .soft(
        Math.abs(is.head.bottom - is.head.top - (was.head.bottom - was.head.top)),
        `${what} at ${at}: the header's height while it says Copied`
      )
      .toBeLessThanOrEqual(1);
    for (const [name, field] of Object.entries(was.fields)) {
      const from = field.span;
      const to = is.fields[name]?.span;
      expect
        .soft(
          from == null || to == null
            ? Number.POSITIVE_INFINITY
            : Math.max(
                Math.abs(to.left - is.head.left - (from.left - was.head.left)),
                Math.abs(to.top - is.head.top - (from.top - was.head.top)),
                Math.abs(to.right - to.left - (from.right - from.left))
              ),
          `${what} at ${at}: the ${name} stands where it stood before the copy`
        )
        .toBeLessThanOrEqual(1);
    }
  }
}

// SLOW(>=2s): six asks, a person's ask and two issues of decision blocks seeded, the Inbox,
// three issue pages and the Conversation each loaded once, and eight headers read at three
// widths before and while a copy confirms.
test("a press of the copy control changes no line of the header and moves no part of it, and confirms in the control's own box, in the Inbox card, the margin card, a decision block and the records, for a person and an agent asker @phone", async ({
  browser,
}, testInfo) => {
  const { answered, closed, issue, open, resolved, yours } = await seedCopyPlaces();
  const person = await createAsk(
    issue.key,
    {
      anchor: { artifact: "spec", quote: "the release" },
      question: "Who keeps the release notes?",
    },
    { login: "bob" }
  );
  // Chromium writes the clipboard only once it is granted; WebKit and Firefox take no such grant,
  // and write it on the press's own gesture.
  const { alice, page } = await alicePage(
    browser,
    browser.browserType().name() === "chromium"
      ? { permissions: ["clipboard-read", "clipboard-write"] }
      : {}
  );
  try {
    await page.goto("/");
    for (const [who, ask, drawn] of [
      ["an agent", yours, CARD_HEADER],
      ["a person", person, PERSON_CARD],
    ] as const) {
      const card = await askCard(page, ask.id);
      await holdsCopied(
        card.locator("[data-ask-header]").first(),
        drawn,
        `the Inbox card asked by ${who}`
      );
    }

    await page.goto(`/issues/${issue.key}`);
    await page.getByRole("tab", { name: "Spec" }).click();
    await setSheet(page, testInfo.project.name, true);
    for (const [who, ask, drawn] of [
      ["an agent", yours, CARD_HEADER],
      ["a person", person, PERSON_CARD],
    ] as const) {
      await holdsCopied(
        marginCard(page, ask.id).locator("[data-ask-header]").first(),
        drawn,
        `the margin card asked by ${who}`
      );
    }

    await page.goto(`/issues/${open.key}`);
    const block = documentEditor(page).locator('[data-dispatch-ask-block="yours"]');
    await expectHosted(block);
    await holdsCopied(
      block.locator("article [data-ask-header]").first(),
      BLOCK_CARD,
      "a decision block's card"
    );

    await page.goto(`/issues/${closed.key}`);
    const answeredBlock = documentEditor(page).locator('[data-dispatch-ask-block="answered"]');
    await expect(answeredBlock.locator("[data-dispatch-ask-answered]")).toBeVisible();
    await holdsCopied(
      answeredBlock.locator("header[data-ask-header]"),
      ANSWERED_BLOCK,
      "a closed issue's answered block"
    );

    await page.goto(`/issues/${issue.key}/conversation`);
    for (const [state, ask, notched] of [
      ["answered", answered, true],
      ["resolved", resolved, false],
    ] as const) {
      await holdsCopied(
        page.locator(`[data-turn="ask:${ask.id}"] [data-ask-header]`).first(),
        recordHeader({ anchored: true, notched }),
        `the ${state} record`
      );
    }
  } finally {
    await alice.close();
  }
});

// SLOW(>=2s): one ask seeded and backdated, the issue page loaded once at 1280 px in German, and
// its header read at each of six widths of the margin column.
test("in German the margin card's header, as the reader narrows its column to 280 px, holds the sweep's rules in two lines at most, the label and the copy control on the first, for an agent asker", async ({
  browser,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({
    project: "CORE",
    spec: "## Specification\n\nThe mirror replays the ledger on a cold start.\n",
    title: "German margin",
  });
  const agent = await createAsk(
    issue.key,
    { anchor: { artifact: "spec", quote: "replays the ledger" }, question: "Who replays it?" },
    asker
  );
  await sql(`update asks set created_at = now() - interval '23 hours' where id = '${agent.id}'`);
  // The time follows the reader's locale, as `main`'s `Timestamp` does, and German's short form
  // ("vor 23 Std.") is wider than English's: where it does not fit beside the name it moves under
  // it, as with "Answered", and the label and the copy control stay on the kind's line.
  const alice = await asUser(browser, "alice", { locale: "de-DE" });
  try {
    const page = await alice.newPage();
    await page.clock.setFixedTime(Date.now());
    await page.setViewportSize({ height: 900, width: 1280 });
    await page.goto(`/issues/${issue.key}`);
    await page.getByRole("tab", { name: "Spec" }).click();
    await expectRootFont(page, DEFAULT_FONT);
    const handle = marginResizeHandle(page);
    await expect(handle).toHaveAttribute("aria-valuenow", String(DEFAULT_MARGIN_WIDTH));
    const header = marginCard(page, agent.id).locator("[data-ask-header]").first();
    await expect(header.locator("[data-ask-card-asked] time")).toContainText("vor 23 Std.");
    for (let column = DEFAULT_MARGIN_WIDTH; ; ) {
      const reading = await readAtHostWidth(header, CARD_HEADER);
      const what = `the margin card in German, at a ${column} px column`;
      expect.soft(reading.failures, what).toEqual([]);
      expect.soft(reading.lines, `${what}: the lines it draws`).toBeLessThanOrEqual(2);
      const label = drawnField(reading, "label");
      const copy = drawnField(reading, "copy");
      expect
        .soft(
          label.lines.includes(0) && copy.lines.includes(0),
          `${what}: the label and the copy control are on the first line`
        )
        .toBe(true);
      if (column === MIN_MARGIN_WIDTH) break;
      column = Math.max(column - MARGIN_WIDTH_STEP, MIN_MARGIN_WIDTH);
      await handle.press("ArrowRight");
      await expect(handle).toHaveAttribute("aria-valuenow", String(column));
    }
  } finally {
    await alice.close();
  }
});

/** The rows run with touch on at two viewport widths: one pixel under the shell's compact
 *  width at the 16 px default (`COMPACT_VIEWPORT_WIDTH`), which is also under `xl` at
 *  `LARGE_FONT`, and at `xl`. With a coarse pointer (touch), the 44 px touch floor applies
 *  under `xl` and outranks each control's own size. At `xl` each control draws its own box. */
const XL_SIDES = [COMPACT_VIEWPORT_WIDTH - 1, XL * LARGE_FONT] as const;

/** Checks that the touch-enabled rows draw the root at `LARGE_FONT` and the copy control
 *  at 44 px under `xl`, where the coarse pointer triggers the touch floor. At `xl` the copy
 *  control draws its own box. A row that read at the browser's own size, or on the other side
 *  of the touch floor, fails here rather than passing for this one. */
async function readsAtLargeFont(header: Locator, compact: boolean): Promise<void> {
  await expectRootFont(header.page(), LARGE_FONT);
  const copy = header.locator("[data-copy-ref] button").first();
  if (compact) await expect(copy).toHaveCSS("min-height", "44px");
  else await expect(copy).not.toHaveCSS("min-height", "44px");
}

/** The question's card under the Inbox's reading column at `LARGE_FONT`: the Inbox lists short
 *  rows there and reads the row a reader opens in place of the list, so this opens
 *  the row's reading view, from the list, and answers the card the view draws. `askCard` reads
 *  which of the two the page draws off the viewport's width against the 16 px default's
 *  1280 px (`READING_PANE_WIDTH`), where the column stands from `XL * LARGE_FONT` px here. */
async function cardInReadingView(page: Page, askId: string): Promise<Locator> {
  const view = readingView(page);
  // A reading view stands open only where an earlier call opened it and waited until it was
  // visible, so one count says whether this page has one to close first.
  if ((await view.count()) > 0) {
    await view.getByRole("button", { exact: true, name: "Back to the Inbox list" }).click();
    await expect(view).toHaveCount(0);
  }
  await inboxRow(page, askId).locator("time").first().click();
  await expect(view.and(page.locator(`[data-inbox-reading-row="${askId}"]`))).toBeVisible();
  return inboxPane(page).getByTestId(`ask-${askId}`);
}

// SLOW(>=2s): six asks seeded, then on each side of `xl` the Inbox, the Conversation and the
// issue page each loaded once, and eleven headers read at eight widths each.
test("at a 20 px default font the cards' and records' headers hold their layout just under and at each width it switches at, on both sides of xl", async ({
  browser,
}) => {
  const { answered, declined, issue, resolved, retracted, theirs, yours } = await seedAsks();
  const { alice, page } = await alicePage(browser, { hasTouch: true });
  try {
    await setDefaultFont(page, LARGE_FONT);
    const widths = switchWidths(LARGE_FONT);
    const card = atRem(CARD_HEADER, LARGE_FONT);
    // The shell switches to its compact bar under `xl` at the default font in force
    // (`useDialog.ts`'s `COMPACT_VIEWPORT_QUERY`, `(width < 80rem)`), as the touch floor does:
    // here under `XL * LARGE_FONT`.
    for (const viewport of XL_SIDES) {
      const compact = viewport < XL * LARGE_FONT;
      const at = `at ${viewport} px with a ${LARGE_FONT} px default font`;
      await page.setViewportSize({ height: 900, width: viewport });

      await page.goto("/");
      for (const [state, ask] of [
        ["waiting on you", yours],
        ["an agent's turn", theirs],
      ] as const) {
        // The Inbox's reading column shows from `xl` (`READING_PANE_QUERY`), where `askCard`
        // selects the row and reads its card there. Under it the Inbox reads the row a reader
        // opens in place of the list, and the card is that view's (`cardInReadingView`).
        const host = compact ? await cardInReadingView(page, ask.id) : await askCard(page, ask.id);
        const header = host.locator("[data-ask-header]").first();
        await readsAtLargeFont(header, compact);
        await holdsAt(header, card, widths, `the Inbox card, ${state}, ${at}`);
      }

      await page.goto(`/issues/${issue.key}/conversation`);
      for (const [state, ask] of [
        ["waiting on you", yours],
        ["an agent's turn", theirs],
      ] as const) {
        const header = page.locator(`[data-turn="ask:${ask.id}"] [data-ask-header]`).first();
        await readsAtLargeFont(header, compact);
        await holdsAt(header, card, widths, `the compact card, ${state}, ${at}`);
      }
      for (const [state, ask, notched, label] of [
        ["answered", answered, true, "Answered"],
        ["resolved", resolved, false, "Resolved"],
        ["retracted", retracted, false, "Retracted"],
        ["declined", declined, false, "Declined"],
      ] as const) {
        const turn = page.locator(`[data-turn="ask:${ask.id}"]`);
        await expect(turn.locator("[data-ask-state-label]")).toHaveText(label);
        await holdsAt(
          turn.locator("[data-ask-header]").first(),
          atRem(recordHeader({ anchored: true, notched }), LARGE_FONT),
          widths,
          `the ${state} record, ${at}`
        );
      }
      await holdsAt(
        await changing(page.locator(`[data-turn="ask:${answered.id}"]`)),
        card,
        widths,
        `the compact card, answered, while the answer changes, ${at}`
      );

      await page.goto(`/issues/${issue.key}`);
      await page.getByRole("tab", { name: "Spec" }).click();
      // Under `xl` the margin is the review sheet over the document, drawn shut until the reader
      // opens it; from `xl` it is the column beside the document.
      if (compact) {
        const sheet = page.getByTestId("margin-sheet");
        await expect(sheet).toHaveAttribute("data-expanded", "false");
        await page.getByRole("button", { name: /^Open review panel/ }).click();
        await expect(sheet).toHaveAttribute("data-expanded", "true");
      }
      for (const [state, ask] of [
        ["waiting on you", yours],
        ["an agent's turn", theirs],
      ] as const) {
        const header = marginCard(page, ask.id).locator("[data-ask-header]").first();
        await readsAtLargeFont(header, compact);
        await holdsAt(header, card, widths, `the margin card, ${state}, ${at}`);
      }
    }
  } finally {
    await alice.close();
  }
});

// SLOW(>=2s): one decision block seeded, answered and its issue closed, then on each side of `xl`
// the issue page loaded once and its block's header read at eight widths.
test("at a 20 px default font a closed issue's answered block's header holds its layout just under and at each width it switches at, on both sides of xl", async ({
  browser,
}) => {
  const { issue } = await seedAnsweredBlock();
  await patchIssue(issue.key, { status: "done" });
  const { alice, page } = await alicePage(browser, { hasTouch: true });
  try {
    await setDefaultFont(page, LARGE_FONT);
    // The shell switches to its compact bar under `xl` at the default font in force
    // (`useDialog.ts`'s `COMPACT_VIEWPORT_QUERY`, `(width < 80rem)`), as the touch floor does:
    // here under `XL * LARGE_FONT`.
    for (const viewport of XL_SIDES) {
      const compact = viewport < XL * LARGE_FONT;
      await page.setViewportSize({ height: 900, width: viewport });
      await page.goto(`/issues/${issue.key}`);
      const header = documentEditor(page).locator(
        '[data-dispatch-ask-block="decide"] header[data-ask-header]'
      );
      await expect(header.locator("[data-dispatch-ask-answered]")).toBeVisible();
      await readsAtLargeFont(header, compact);
      await holdsAt(
        header,
        atRem(ANSWERED_BLOCK, LARGE_FONT),
        switchWidths(LARGE_FONT),
        `a closed issue's answered block, at ${viewport} px with a ${LARGE_FONT} px default font`
      );
    }
  } finally {
    await alice.close();
  }
});
