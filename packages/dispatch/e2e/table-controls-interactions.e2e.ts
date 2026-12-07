/** The shared table controls under a reader's pointer or keyboard: where chips and pickers draw,
 *  how their panels scroll, and where focus goes when a control or selected row disappears.
 *
 *  @stack real seeds enough live rows to fill and scroll the lists and their pickers, then checks
 *  focus and layout as writes, held reads, and live updates change the rows and controls the
 *  reader can reach */
import { IDEMPOTENCY_KEY_COMMITTED, ISSUE_STATUSES } from "@legion/contracts";
import type { Locator, Request, Route } from "@playwright/test";
import { CONTROL, NARROW_BELOW } from "../web/src/components/control-names";
import { presetPath } from "../web/src/features/issue-page/issue-address";
import { agentRow, plannerSession, seedAgents, setInterests, setLiveSessions } from "./agents";
import {
  answerAsk,
  createAsk,
  createComment,
  createIssue,
  createIssueArtifact,
  createMessage,
  createNamedVersion,
  createPriority,
  createProject,
  editArtifact,
  getArtifact,
  getMyState,
  patchIssue,
  putIssueState,
  putProjectDefaultRepository,
  resolveAsk,
  resolveComment,
} from "./api";
import { seedDeliveryFixture, seedSessionGroupsFixture } from "./delivery-seed";
import { connectedDot, documentEditor } from "./editor";
import { seedFakeGithub } from "./fake-github-helpers";
import {
  control,
  controlRow,
  displayTrigger,
  filterPicker,
  listOf,
  listTrigger,
  openFilterPanel,
  pickFromList,
  rowControls,
} from "./filters";
import { focusHolder } from "./focus";
import { nextFrames, settledScrollTop } from "./frames";
import { drawer, peekTrigger, seedAsk } from "./inbox-drawer";
import { hidePhoneOptions, showPhoneOptions } from "./inbox-filter";
import {
  askCard,
  askControls,
  backToList,
  headControls,
  inboxList,
  inboxPane,
  inboxRow,
  paneScroller,
  readingView,
  selectedRow,
  selectRow,
} from "./inbox-pane";
import { asSession, isThreadRow, seedCommentThread } from "./inbox-threads";
import { drawnIds } from "./inbox-view";
import { openIssueDetails } from "./issue-details";
import { gotoIssue, presetChooser, presetMenu } from "./issue-page";
import { focusThePage } from "./issue-page-g";
import { withIssuePage } from "./issue-page-option";
import { rowSnooze } from "./keyboard-inbox";
import { modKey } from "./keyboard-palette";
import { sql } from "./psql";
import { hasReadingPane, isPhone } from "./reading-pane";
import { navigateInApp } from "./sends";
import { expandedState, settledState, settledValue } from "./settled";
import {
  closeControlPanel,
  MORE_CHIPS,
  openIssuesTab,
  openSurface,
  REMOVE_CHIP,
  resetScroll,
  SURFACE_SESSION,
  seedPhoneBar,
  seedSurfaces,
  setBoardLanes,
  topOf,
} from "./table-controls";
import {
  chipNames,
  chipsInLineAndPanel,
  cutInChipsLine,
  DELIVERY_WINDOW,
  focusedRowOf,
  focusOutcome,
  focusPlace,
  seedRealStackSurfaces,
  settledChipsLine,
  shownOf,
  sidewaysScrollers,
  WHEEL_STILL_FRAMES,
} from "./table-controls-real";
import { expect, type Page, test } from "./test";

/** Twenty-two questions, so the list is longer than either window, with no credential request
 *  waiting and nothing selected. Each ask waits on Alice, who holds every issue. */
async function seedLongInbox(): Promise<void> {
  await createProject({ key: "CORE", name: "Core" });
  const priorities = [0, 1, 2, 3] as const;
  const urgencies = ["blocking", "high", "med", "low"] as const;
  for (let index = 0; index < 22; index++) {
    const issue = await createIssue({ project: "CORE", title: `Long inbox item ${index}` });
    await patchIssue(issue.key, { priority: priorities[index % 4] });
    await createAsk(
      issue.key,
      { question: `Item ${index}: what is the rule?`, urgency: urgencies[index % 4] },
      SURFACE_SESSION
    );
  }
}

/** Nine narrowings over the long Inbox that still keep seventeen of its twenty-two items: three
 *  priorities, the three urgencies the seed pairs with them, two kinds and the one project. */
const NINE_NARROWINGS =
  "/?priority=P0,P1,P2&urgency=blocking,high,med&type=question,approval&project=CORE";

// SLOW(>=2s): twenty-two seeded questions, read at three widths with and without nine narrowings.
// R8: the chips stand in the bar's one line, which never grows. From 640 px of the bar's width
// the line draws the chips that fit and one `+N more` for the rest; below it no chip stands in
// the line, **Filter**'s badge says their number, and its panel lists every one.
test("however many narrowings are on, the Inbox's bar stays one line at every width, its chips behind +N more or, below 640 px, in its Filter panel", async ({
  page,
}) => {
  await seedLongInbox();
  const firstRow = page.locator("[data-inbox-row]").first();
  const main = page.getByTestId("main-content");
  const row = controlRow(main);
  const trigger = control(rowControls(main), CONTROL.panelTrigger);
  const readings: string[] = [];
  const over: string[] = [];
  const sideways: string[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 800, width: 1280 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);
    const at = `${size.width}x${size.height}`;
    await page.goto("/");
    await expect(firstRow).toBeVisible();
    await resetScroll(page, firstRow);
    // The first item was waited for and the scroll reset above, so its top is the layout's.
    const plain = await topOf(firstRow);

    await page.goto(NINE_NARROWINGS);
    await expect(firstRow).toBeVisible();
    await showPhoneOptions(page);
    await expect(trigger, `${at}: Filter does not count nine`).toHaveAccessibleName("Filter · 9");
    // Filter's count was waited for above, so the bar is drawn, and its width follows the
    // viewport this turn set at its top.
    const width = await row.evaluate((node) => node.getBoundingClientRect().width);
    let split: string;
    if (width >= NARROW_BELOW) {
      // One chip per narrowing, so nine chips: the ones the line has room for, each whole, and
      // the rest in the panel its `+N more` opens.
      const chips = await chipsInLineAndPanel(row, 9, at);
      split = `${chips.line.length} chips in the line and ${chips.panel.length} behind +N more`;
    } else {
      // Below 640 px of the bar's width no chip stands in the line: the badge says their number,
      // and the panel lists every one with its remove control.
      if (isPhone(page)) {
        await expect(row.getByRole("button", { name: "Inbox options" })).toHaveAttribute(
          "aria-description",
          "9 active filters"
        );
      } else {
        await expect(trigger, `${at}: Filter's badge`).toHaveText("9");
      }
      await expect(
        control(row, CONTROL.chip),
        `${at}: chips stand in the narrow bar's line`
      ).toHaveCount(0);
      const panel = await openFilterPanel(page, main);
      await expect(
        panel.getByRole("button", { name: REMOVE_CHIP }),
        `${at}: the Filter panel does not list the nine narrowings`
      ).toHaveCount(9);
      await closeControlPanel(main);
      split = "no chip in the line, nine in the Filter panel";
    }
    // Nothing in the bar scrolls sideways. The chips were read above from a settled line, so
    // the boxes read here are the narrowed bar's.
    const scrolling = await row.evaluate(sidewaysScrollers);
    sideways.push(...scrolling.map((box) => `${at}: ${box}`));
    await resetScroll(page, firstRow);
    // The nine narrowings were read and the scroll reset above, so this is the narrowed layout.
    const narrowed = await topOf(firstRow);
    const where = `${at}, a ${Math.round(width)}px bar: nine narrowings moved the first item from ${Math.round(plain)}px to ${Math.round(narrowed)}px`;
    readings.push(`${where}, with ${split}`);
    if (Math.abs(narrowed - plain) > 1) over.push(where);
  }
  await test.info().attach("first item with and without nine narrowings", {
    body: readings.join("\n"),
    contentType: "text/plain",
  });
  // R8: the bar never grows, so no narrowing moves the first item, within 1 px.
  expect(over, over.join("; ")).toEqual([]);
  // Nothing in the bar scrolls sideways, at any width: a chip the line has no room for is listed
  // behind its `+N more`, never scrolled to.
  expect(sideways, `${sideways.join("; ")} scroll sideways in the Inbox's bar`).toEqual([]);
});

/** The seven labels every issue of the Board's seed carries: the Board narrows by every label
 *  it names at once, so each issue holds them all and stays on the Board under all seven. */
const BOARD_LABELS = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf"];

// SLOW(>=2s): four seeded issues, read at three widths with and without nine narrowings.
// R8: the chips stand in the bar's one line, which never grows. From 640 px of the bar's width
// the line draws the chips that fit and one `+N more` for the rest; below it no chip stands in
// the line, **Filters**' badge says their number, and its panel lists every one.
test("however many narrowings are on, the Board's bar stays one line at every width, its chips behind +N more or, below 640 px, in its Filters panel", async ({
  page,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  let first = "";
  for (const title of ["Rollout one", "Rollout two", "Rollout three", "Rollout four"]) {
    const issue = await createIssue({ project: "CORE", title });
    await patchIssue(issue.key, { labels: BOARD_LABELS, status: "todo" });
    await createAsk(issue.key, { question: `${title}: what is the rule?` }, SURFACE_SESSION);
    if (first === "") first = issue.key;
  }
  const main = page.getByTestId("main-content");
  const row = controlRow(main);
  const trigger = control(row, CONTROL.panelTrigger);
  const firstCard = page.locator("[data-board-card]").first();
  // Seven labels, the search text and the needs-you flag: nine chips, and every issue kept.
  const nine = `/projects/CORE/issues?${BOARD_LABELS.map((label) => `label=${label}`).join("&")}&q=Rollout&needs-you=1`;
  const readings: string[] = [];
  const over: string[] = [];
  const sideways: string[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 800, width: 1280 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);
    const at = `${size.width}x${size.height}`;
    // The Board is the stored view from here on, so the address below opens on it too.
    await openSurface(page, "project Board", { issue: first, project: "CORE" });
    await resetScroll(page, firstCard);
    // `openSurface` waited for the first card, and the scroll is reset, so this is the layout.
    const plain = await topOf(firstCard);

    await page.goto(nine);
    await expect(firstCard).toBeVisible();
    // The Board opens its Filter panel by itself while a narrowing is on, unless the reader shut
    // it before (`project.issue-filters`). That panel lies over the page and takes the pointer, so
    // it is shut first by its trigger, as a reader shuts it, and the chips are read with no panel
    // open. The panel is drawn over the page, so the layout stays the same.
    await closeControlPanel(main);
    await expect(
      page.getByRole("dialog", { name: "Filters" }),
      `${at}: the Board's Filter panel stayed open over the row`
    ).toHaveCount(0);
    await expect(trigger, `${at}: Filters does not count nine`).toHaveAccessibleName("Filters · 9");
    // Filters' count was waited for above, so the bar is drawn, and its width follows the
    // viewport this turn set at its top.
    const width = await row.evaluate((node) => node.getBoundingClientRect().width);
    let split: string;
    if (width >= NARROW_BELOW) {
      // One chip per narrowing, so nine chips: the ones the line has room for, each whole, and
      // the rest in the panel its `+N more` opens.
      const chips = await chipsInLineAndPanel(row, 9, at);
      split = `${chips.line.length} chips in the line and ${chips.panel.length} behind +N more`;
    } else {
      // Below 640 px of the bar's width no chip stands in the line: the badge says their number,
      // and the panel lists every one with its remove control.
      await expect(trigger, `${at}: Filters' badge`).toHaveText("9");
      await expect(
        control(row, CONTROL.chip),
        `${at}: chips stand in the narrow bar's line`
      ).toHaveCount(0);
      const panel = await openFilterPanel(page, main);
      await expect(
        panel.getByRole("button", { name: REMOVE_CHIP }),
        `${at}: the Filters panel does not list the nine narrowings`
      ).toHaveCount(9);
      await closeControlPanel(main);
      split = "no chip in the line, nine in the Filters panel";
    }
    // Nothing in the row scrolls sideways. The chips were read above from a settled line, so
    // the boxes read here are the narrowed row's.
    const scrolling = await row.evaluate(sidewaysScrollers);
    sideways.push(...scrolling.map((box) => `${at}: ${box}`));
    await resetScroll(page, firstCard);
    // The nine narrowings were read and the scroll reset above, so this is the narrowed layout.
    const narrowed = await topOf(firstCard);
    const where = `${at}, a ${Math.round(width)}px bar: nine narrowings moved the Board's first card from ${Math.round(plain)}px to ${Math.round(narrowed)}px`;
    readings.push(`${where}, with ${split}`);
    if (Math.abs(narrowed - plain) > 1) over.push(where);
  }
  await test.info().attach("first card with and without nine narrowings", {
    body: readings.join("\n"),
    contentType: "text/plain",
  });
  // R8: the bar never grows, so no narrowing moves the first card, within 1 px.
  expect(over, over.join("; ")).toEqual([]);
  // Nothing in the row scrolls sideways, at any width: a chip the line has no room for is listed
  // behind its `+N more`, never scrolled to.
  expect(sideways, `${sideways.join("; ")} scroll sideways in the Board's row`).toEqual([]);
});

/** The widths a reader's window takes, from the desktop down: R1's two, a tablet held upright,
 *  the `sm` breakpoint itself (640 px, where the row stops wrapping), and a phone. */
const READING_WIDTHS = [
  { height: 900, width: 1440 },
  { height: 800, width: 1280 },
  { height: 1024, width: 768 },
  { height: 800, width: 640 },
  { height: 664, width: 390 },
];

/** Whether the Inbox's bar `row`, standing for the narrowings that are on, is in its narrow
 *  layout, below 640 px of its own width, where no chip stands in its line (R8): read here, so a
 *  row that reads the chips line reads the wide layout alone, and the Filter panel, which lists
 *  every chip below 640 px, is read by `k-bar`. */
async function chipsLeaveLine(row: Locator, where: string): Promise<boolean> {
  const page = row.page();
  await showPhoneOptions(page);
  await expect(
    control(rowControls(page.getByTestId("main-content")), CONTROL.panelTrigger)
  ).toHaveAccessibleName(/^Filters? · \d+$/);
  // The trigger's count was waited for above, so the bar is drawn, and it takes its layout from
  // its own width before it first paints: the width read here is the one it chose by.
  const width = await row.evaluate((node) => node.getBoundingClientRect().width);
  if (width >= NARROW_BELOW) return false;
  await expect(
    control(row, CONTROL.chip),
    `${where}: chips stand in the narrow bar's line`
  ).toHaveCount(0);
  return true;
}

// SLOW(>=2s): twenty-two seeded questions, the bar's keyboard order walked at five widths.
// WebKit: Tab walks the chips in the wide bar and in the overflow panel.
test("a chip of the Inbox's bar that has the keyboard focus is shown whole, with its whole name, at every width, and where no whole chip fits +N more stands alone and lists every chip @webkit", async ({
  page,
}) => {
  await seedLongInbox();
  const row = controlRow(page.getByTestId("main-content"));
  const more = row.getByRole("button", { name: MORE_CHIPS });
  /** What the reader sees of the focused control the instant after a key, or null once the focus
   *  is outside `within`: whether it is a chip, and for a chip its name, whether its words are
   *  cut short, and how much of it is shown (`shownOf`). */
  const focusedChip = (within: string) =>
    page.evaluate(
      ({ measure, selector }) => {
        const shown = new Function(`return (${measure})`)() as typeof shownOf;
        const focused = document.activeElement;
        if (!(focused instanceof HTMLElement)) return null;
        if (focused.closest(selector) === null) return null;
        if (focused.getAttribute("data-control") !== "chip") return { chip: false } as const;
        const name = focused.querySelector(".truncate");
        return {
          chip: true,
          label: focused.getAttribute("aria-label") ?? "",
          nameCut: name !== null && name.scrollWidth > name.clientWidth + 1,
          ...shown(focused),
        } as const;
      },
      { measure: shownOf.toString(), selector: within }
    );
  const cut: string[] = [];
  const walks: string[] = [];
  /** Notes a focused chip that the reader does not see whole, or whose name is cut short. */
  const look = (
    where: string,
    reading: { label: string; nameCut: boolean; shown: number; width: number }
  ) => {
    const holder = `${where}: "${reading.label}" has the focus`;
    if (reading.shown < reading.width - 1) {
      cut.push(
        `${holder} and ${Math.round(reading.shown)} of its ${Math.round(reading.width)}px are shown`
      );
    } else if (reading.nameCut) {
      cut.push(`${holder} and its name is cut short`);
    }
  };
  for (const size of READING_WIDTHS) {
    const where = `${size.width}x${size.height}`;
    await page.setViewportSize(size);
    await page.goto(NINE_NARROWINGS);
    // Below 640 px of the bar's width no chip stands in its line (R8).
    if (await chipsLeaveLine(row, where)) continue;
    // Nine chips, one per narrowing: the ones the chips line has room for, each whole, then the
    // ones its `+N more` lists in its panel - every one of them where the line has room for no
    // whole chip, so `+N more` stands alone (R8, `ControlRow`).
    const chips = await chipsInLineAndPanel(row, 9, where);
    const moreName = `${chips.panel.length} more ${chips.panel.length === 1 ? "filter" : "filters"}`;
    // Every chip the line draws shows its whole words, focused or not.
    const cutInLine = await row.evaluate((node) =>
      [...node.querySelectorAll('[data-chip-strip] [data-control="chip"]')]
        .filter((chip) => {
          const words = chip.querySelector(".truncate");
          return words !== null && words.scrollWidth > words.clientWidth + 1;
        })
        .map((chip) => chip.getAttribute("aria-label") ?? "")
    );
    for (const label of cutInLine) cut.push(`${where}: the line draws "${label}" cut short`);
    // The Tab key walks the chips line's chips in their order, then `+N more`, which stands for
    // the chips the line has no room for. The walk starts on the row's first control, its filter
    // trigger: the Inbox's search box stands in its header line, above the row (R8).
    await control(row, CONTROL.panelTrigger).first().focus();
    const walked: string[] = [];
    // The page's own controls and the display menu, then the line's chips, `+N more` and Clear
    // filters: twenty presses walk past the end of the row.
    for (let press = 0; press < 20; press++) {
      await page.keyboard.press("Tab");
      // The Tab moves the focus while the browser handles the press, and nothing in the row
      // scrolls or moves when a control takes it, so the instant after it is what the reader sees.
      const reading = await focusedChip('[data-control="control-row"]');
      if (reading === null) break;
      if (!reading.chip) continue;
      walked.push(reading.label);
      look(where, reading);
    }
    expect(walked, `${where}: the Tab key walks ${walked.join(", ")} in the chips line`).toEqual(
      chips.panel.length === 0 ? chips.line : [...chips.line, moreName]
    );
    // Opening `+N more` from the keyboard reaches the rest: its panel takes the focus onto its
    // first chip, Tab walks the panel's chips, and Tab past the last hands it back to `+N more`.
    const listed: string[] = [];
    if (chips.panel.length > 0) {
      await more.focus();
      await page.keyboard.press("Enter");
      const panel = page.getByRole("dialog", { exact: true, name: moreName });
      await expect(
        panel.getByRole("button").first(),
        `${where}: Enter on ${moreName} put the focus on no chip of its panel`
      ).toBeFocused();
      for (let press = 0; press < 12; press++) {
        // The panel took the focus above, and each Tab moves it at once, to the panel's next chip
        // or past the last onto `+N more`, so the instant after it is what the reader sees.
        const reading = await focusedChip('[role="dialog"]');
        if (reading === null) break;
        if (reading.chip) {
          listed.push(reading.label);
          look(where, reading);
        }
        await page.keyboard.press("Tab");
      }
      await expect(
        panel,
        `${where}: Tab past the last chip of ${moreName} left its panel open`
      ).toHaveCount(0);
    }
    expect(
      listed,
      `${where}: the Tab key walks ${listed.join(", ")} in the panel of ${moreName}`
    ).toEqual(chips.panel);
    walks.push(`${where}: ${walked.join(", ")}; in its panel ${listed.join(", ")}`);
  }
  await test.info().attach("the Inbox's chips walked by the Tab key", {
    body: walks.join("\n"),
    contentType: "text/plain",
  });
  // The row's own promise (components/ControlRow.tsx): the Tab key reaches the chips the line
  // draws in place, and the rest in the panel `+N more` opens, each shown whole. A reader who
  // cannot see the chip they are on cannot tell which narrowing Enter takes off, which the chips
  // showed whole before this change.
  expect(cut, cut.join("; ")).toEqual([]);
});

// SLOW(>=2s): twenty-two seeded questions, read at five widths.
test("Clear filters stays in view in the Inbox's bar however many narrowings are on, wherever the bar is 640 px wide or wider, and is not drawn below", async ({
  page,
}) => {
  await seedLongInbox();
  const row = controlRow(page.getByTestId("main-content"));
  const hidden: string[] = [];
  for (const size of READING_WIDTHS) {
    const where = `${size.width}x${size.height}`;
    await page.setViewportSize(size);
    await page.goto(NINE_NARROWINGS);
    const clear = row.getByRole("button", { exact: true, name: "Clear filters" });
    if (await chipsLeaveLine(row, where)) {
      await expect(clear, `${where}: Clear filters stands in the narrow bar`).toHaveCount(0);
      continue;
    }
    // One chip per narrowing, so nine chips: the ones the chips line has room for, each whole,
    // and the rest behind its `+N more`.
    await settledChipsLine(row, 9, where);
    await expect(clear).toHaveCount(1);
    // The nine chips and Clear filters were waited for above; how much of it shows is the reading.
    const reading = await clear.evaluate((button, measure) => {
      const shown = new Function(`return (${measure})`)() as typeof shownOf;
      return shown(button);
    }, shownOf.toString());
    if (reading.shown < reading.width - 1) {
      hidden.push(
        `${size.width}x${size.height}: ${Math.round(reading.shown)} of Clear filters' ${Math.round(reading.width)}px are in view`
      );
    }
  }
  // R8: Clear filters stays in the bar wherever the bar is 640 px wide or wider, and it is the
  // one press that takes nine narrowings off. A mouse's own wheel does not scroll a strip
  // sideways, so a control scrolled out of view is one a pointer reader cannot find. Below 640 px
  // no Clear filters is drawn: the reader takes the narrowings off in the Filter panel.
  expect(hidden, hidden.join("; ")).toEqual([]);
});

/** Sixteen narrowings over the long Inbox that keep all twenty-two of its items: its four
 *  priorities and four urgencies, four kinds, and four projects of which CORE holds them all (the
 *  address keeps three project keys no project has, EDGE, MESH and PIER, which match no row).
 *  Their chips are more than the chips line holds at any of `READING_WIDTHS`, so each width
 *  draws `+N more`. */
const SIXTEEN_NARROWINGS = `/?${[
  "priority=P0,P1,P2,P3",
  "urgency=blocking,high,med,low",
  "type=question,decision,approval,reply",
  "project=CORE,EDGE,MESH,PIER",
].join("&")}`;

// SLOW(>=2s): twenty-two seeded questions, the bar's chips read at five widths with the panel of
// its +N more opened at each width its line draws chips, and a chip taken off from that panel.
// WebKit: a pointer press focuses the first overflow chip and Escape returns focus to the trigger.
// The pointer removes an overflow chip in the wide bar, where +N more is drawn.
test("the Inbox's chips that the line has no room for are listed behind one +N more, each drawn once, and a pointer takes one off from its panel, at every width its line draws chips @webkit", async ({
  page,
}) => {
  await seedLongInbox();
  const row = controlRow(page.getByTestId("main-content"));
  const more = row.getByRole("button", { name: MORE_CHIPS });
  const readings: string[] = [];
  for (const size of READING_WIDTHS) {
    const where = `${size.width}x${size.height}`;
    await page.setViewportSize(size);
    // Where every chip fits the line no `+N more` is drawn: one chip, which every line holds.
    // Below 640 px of the bar's width no chip stands in its line at all (R8).
    await page.goto("/?priority=P0");
    if (await chipsLeaveLine(row, where)) continue;
    await expect(
      row.getByRole("button", { exact: true, name: "Remove Priority: P0 filter" })
    ).toBeVisible();
    await expect(more, `${where}: one chip, which the line holds, draws +N more`).toHaveCount(0);

    await page.goto(SIXTEEN_NARROWINGS);
    await expect(more, `${where}: sixteen chips draw no +N more`).toBeVisible();
    // `+N more` was waited for above, and the row draws it in the commit that draws the chips
    // beside it, so its name and the line's chips are read from one settled line.
    const name = (await more.getAttribute("aria-label")) ?? "";
    const line = await chipNames(row);
    const cut = await row.evaluate(cutInChipsLine, shownOf.toString());
    expect(cut, `${where}: the chips line cuts ${cut.join(", ")}`).toEqual([]);
    // Opened by a pointer: a panel named as `+N more` is, listing every chip the line left out
    // and none it draws, with the focus on its first chip.
    await more.click();
    const panel = page.getByRole("dialog", { exact: true, name });
    await expect(panel, `${where}: ${name} opened no panel named for it`).toBeVisible();
    await expect(
      panel.getByRole("button").first(),
      `${where}: the panel of ${name} opened with the focus elsewhere`
    ).toBeFocused();
    const listed = await chipNames(panel);
    expect(
      `${line.length + listed.length} chips, ${new Set([...line, ...listed]).size} of them named once, ${listed.length} in the panel`,
      `${where}: the line draws ${line.join(", ")} and the panel of ${name} lists ${listed.join(", ")}`
    ).toBe(`16 chips, 16 of them named once, ${name.split(" ")[0]} in the panel`);
    // Escape closes it, and hands the focus back to `+N more`.
    await page.keyboard.press("Escape");
    await expect(panel, `${where}: Escape left the panel of ${name} open`).toHaveCount(0);
    await expect(more, `${where}: Escape did not hand the focus back to ${name}`).toBeFocused();
    readings.push(`${where}: ${line.length} chips in the line, and ${name} listing the rest`);
  }

  // And a chip the panel lists is one a pointer takes off there, in place.
  await page.setViewportSize({ height: 800, width: 1280 });
  await page.goto(SIXTEEN_NARROWINGS);
  await expect(more, "1280x800: sixteen chips draw no +N more").toBeVisible();
  await more.click();
  const panel = page.getByRole("dialog", { name: MORE_CHIPS });
  const last = panel.getByRole("button", { exact: true, name: "Remove Project: PIER filter" });
  await expect(
    last,
    "1280x800: the panel does not list the last chip, Project: PIER"
  ).toBeVisible();
  await last.click();
  await expect(last, "1280x800: pressing Project: PIER in the panel left it drawn").toHaveCount(0);
  await expect
    .poll(() => new URL(page.url()).searchParams.get("project"), {
      message: "1280x800: the address kept PIER in ?project=",
    })
    .toBe("CORE,EDGE,MESH");
  expect(
    new URL(page.url()).searchParams.get("priority"),
    "1280x800: the press took the priorities"
  ).toBe("P0,P1,P2,P3");
  // The panel still lists the chips before it, so the focus stays in the panel, on its last.
  await expect(
    panel.getByRole("button").last(),
    "1280x800: the focus left the panel when Project: PIER was taken off"
  ).toBeFocused();
  readings.push("1280x800: Project: PIER taken off from the panel of +N more");
  await test.info().attach("the row's chips and the panel of its +N more", {
    body: readings.join("\n"),
    contentType: "text/plain",
  });
});

/** Where the keyboard focus is, as the chips line reads it: on a chip, by its name, of the line or
 *  of the panel its `+N more` opens; on the row's filter trigger; on Clear filters; or anywhere
 *  else - the body included - with how much of the focused element the reader can see. On a phone
 *  the filter trigger stands in the panel Inbox options opens (`ControlRow`'s `phone`), which is
 *  no control row, and with that panel shut its place is Inbox options, in the bar at the head of
 *  the row. */
async function focusInRow(
  row: Locator
): Promise<{ where: "chip" | "trigger" | "clear" | "elsewhere"; label: string; whole: boolean }> {
  return row.evaluate(
    (root, { measure, more }) => {
      const shown = new Function(`return (${measure})`)() as typeof shownOf;
      const focused = document.activeElement;
      // The panel `+N more` opens is drawn on the page's body, outside the row, and is named as
      // `+N more` is; so is the panel a phone's Inbox options opens, which holds the trigger.
      const panel = focused?.closest('[role="dialog"]')?.getAttribute("aria-label") ?? "";
      const inPanel = new RegExp(more).test(panel) || panel === "Inbox options";
      if (!(focused instanceof HTMLElement) || !(root.contains(focused) || inPanel)) {
        return { where: "elsewhere", label: focused?.tagName ?? "nothing", whole: false } as const;
      }
      const reading = shown(focused);
      const whole = reading.shown >= reading.width - 1;
      const label = focused.getAttribute("aria-label") ?? focused.textContent?.trim() ?? "";
      const control = focused.getAttribute("data-control");
      if (control === "chip") return { where: "chip", label, whole } as const;
      const atTrigger =
        control === "panel-trigger" || focused.getAttribute("aria-label") === "Inbox options";
      if (atTrigger) return { where: "trigger", label, whole } as const;
      if (label === "Clear filters") return { where: "clear", label, whole } as const;
      return { where: "elsewhere", label, whole } as const;
    },
    { measure: shownOf.toString(), more: MORE_CHIPS.source }
  );
}

/** The two pages of R2 whose chips this row presses: the Inbox with nine narrowings on, which
 *  draw nine chips, and the project List with a label, its search text and its three flags on,
 *  of which the three flags and the label draw chips, four (the label is its column's filter,
 *  whose chip the row draws whether its column shows or not, and the text is its box).
 *  `chips` is how many chips each address draws, in the chips line and in the panel of its
 *  `+N more` together. */
const CHIP_FOCUS_SURFACES = [
  { chips: 9, name: "Inbox", path: NINE_NARROWINGS },
  {
    chips: 4,
    name: "project List",
    path: "/projects/CORE/issues?label=frontend&q=Rollout&needs-you=1&unread=1&unclaimed=1",
  },
] as const;

// SLOW(>=2s): two pages at two widths, every chip of each taken off from the keyboard.
test("a chip taken off from the keyboard hands the focus to the next chip, then the previous, then the filter trigger, and Clear filters hands it to the trigger", async ({
  page,
}) => {
  await seedLongInbox();
  const scene = await seedSurfaces();
  const main = page.getByTestId("main-content");
  const row = controlRow(main);
  const chips = control(row, CONTROL.chip);
  const more = row.getByRole("button", { name: MORE_CHIPS });
  const panel = page.getByRole("dialog", { name: MORE_CHIPS });
  const wrong: string[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);
    for (const surface of CHIP_FOCUS_SURFACES) {
      const where = `${surface.name} at ${size.width}x${size.height}`;
      // The List is the stored view from here on, so its address below opens on it.
      if (surface.name === "project List") await openSurface(page, "project List", scene);
      await page.goto(surface.path);
      // A narrow bar puts removal controls in the Filter panel. Check both directions of
      // the focus transfer and remove the last chip to check the transfer to the first field.
      const barWidth = await row.evaluate((node) => node.getBoundingClientRect().width);
      if (barWidth < NARROW_BELOW) {
        if (surface.name === "Inbox") await showPhoneOptions(page);
        const trigger = control(rowControls(main), CONTROL.panelTrigger);
        await expect(
          trigger,
          `${where}: the trigger does not count the narrowings`
        ).toHaveAccessibleName(
          `${surface.name === "Inbox" ? "Filter" : "Filters"} · ${surface.chips}`
        );
        await expect(chips, `${where}: chips stand in the narrow bar's line`).toHaveCount(0);
        await expect(
          row.getByRole("button", { exact: true, name: "Clear filters" }),
          `${where}: Clear filters stands in the narrow bar`
        ).toHaveCount(0);
        await trigger.focus();
        await page.keyboard.press("Enter");
        const filters = page.getByRole("dialog", { name: /^Filters?$/ });
        const listed = filters.getByRole("button", { name: REMOVE_CHIP });
        await expect(
          listed,
          `${where}: the Filters panel does not list every narrowing`
        ).toHaveCount(surface.chips);
        // The panel's count of listed chips was waited for above, so the names read here are
        // those of the panel the press opened.
        let order = await chipNames(filters);
        for (let turn = 0; order.length > 0; turn++) {
          const key = turn === 1 ? "Space" : "Enter";
          const index = turn === 0 ? order.length - 1 : 0;
          const taken = order[index] ?? "";
          const chip = filters.getByRole("button", { exact: true, name: taken });
          await chip.focus();
          await page.keyboard.press(key);
          await expect(
            chip,
            `${where}: ${key} on "${taken}" in the Filters panel took it not off`
          ).toHaveCount(0);
          order = order.filter((name) => name !== taken);
          const next = order[index] ?? order[index - 1];
          const landed = () =>
            page.evaluate(() => {
              const focused = document.activeElement;
              return {
                label: (focused?.getAttribute("aria-label") ?? focused?.textContent ?? "").trim(),
                panel: focused?.closest('[role="dialog"]')?.getAttribute("aria-label") ?? "",
              };
            });
          const right = (focus: { label: string; panel: string }) =>
            /^Filters?$/.test(focus.panel) &&
            (next === undefined ? !REMOVE_CHIP.test(focus.label) : focus.label === next);
          const settled = await expect
            .poll(async () => right(await landed()), { timeout: 2_000 })
            .toBe(true)
            .then(() => true)
            .catch(() => false);
          if (!settled) {
            // The poll above gave up after two seconds, so this reads where the focus stood when
            // it did, for the line the failure records.
            const focus = await landed();
            wrong.push(
              `${where}: after ${key} took "${taken}" off in the Filters panel the focus is on "${focus.label}"${/^Filters?$/.test(focus.panel) ? "" : ", outside the panel"}, not on ${next === undefined ? "the panel's first field" : `"${next}"`}`
            );
          }
        }
        await expect(filters, `${where}: the Filters panel shut as its chips went`).toHaveCount(1);
        await page.keyboard.press("Escape");
        await expect(filters).toHaveCount(0);
        continue;
      }
      // Every chip the address's narrowings draw, in their order: the chips line's, then the
      // ones its `+N more` lists in its panel.
      const drawn = await chipsInLineAndPanel(row, surface.chips, where);
      let order = [...drawn.line, ...drawn.panel];
      // A chip taken off hands the focus to the chip now at its place among the chips the row
      // draws, which can be one that moved into the line from the panel, else to the chip before
      // it, else to the filter trigger. One taken off in a panel that stays hands it to the
      // panel's next chip there, else to the one before it, and the panel's last chip, which
      // takes `+N more` with it, hands it on from the place `+N more` stood at. The turns: the
      // line's last chip by Enter, whose place a chip of the panel may take; the line's first by
      // Space; then, while `+N more` stands for a chip, the panel's first, from inside the panel,
      // by Delete and then by Enter; then the line's first by Enter until no chip is left.
      for (let removal = 0; removal < 20 && order.length > 0; removal++) {
        const key = ["Enter", "Space", "Delete"][removal] ?? "Enter";
        // The line was read settled before the first turn, and each later turn follows a
        // removal that was waited for, so the line read here is the one the page settled on.
        const line = await chipNames(row);
        const fromPanel = removal >= 2 && order.length > line.length;
        const index = fromPanel ? line.length : removal === 0 ? line.length - 1 : 0;
        const taken = (fromPanel ? order[index] : line[index]) ?? "";
        const target = (fromPanel ? panel : row).getByRole("button", { exact: true, name: taken });
        const place = fromPanel ? " in the panel of +N more" : "";
        // The panel stays open while a chip taken off in it leaves it any, and else Enter on
        // `+N more` opens it from the keyboard, with the focus on its first chip.
        if (fromPanel && (await expandedState(`${where}: +N more`, more)) === "shut") {
          await more.focus();
          await page.keyboard.press("Enter");
        }
        await target.focus();
        await page.keyboard.press(key);
        const gone = page.getByRole("button", { exact: true, name: taken });
        const took = await expect(gone)
          .toHaveCount(0, { timeout: 5_000 })
          .then(() => true)
          .catch(() => false);
        let used = key;
        if (!took) {
          wrong.push(`${where}: ${key} on "${taken}"${place} took no chip off`);
          await target.focus();
          await page.keyboard.press("Enter");
          await expect(gone).toHaveCount(0);
          used = "Enter";
        }
        order = order.filter((name) => name !== taken);
        // The chip's going was waited for above, and `ControlRow` draws the line, shuts a panel it
        // emptied and hands the focus on in the commit that takes it off, so this read is settled.
        const lineAfter = await chipNames(row);
        // Read after the same commit as the line just above, so the panel is the one it settled on.
        const listedAfter = await chipNames(panel);
        // Each chip is drawn once, in its order: the line's from the first, then an open panel's.
        const shown = [...lineAfter, ...listedAfter];
        if (shown.join("\n") !== order.slice(0, shown.length).join("\n")) {
          wrong.push(
            `${where}: after ${used} took "${taken}" off${place} the row draws ${shown.join(", ")}, not the first of ${order.join(", ")}`
          );
        }
        const standing = fromPanel && listedAfter.length > 0;
        const among = standing ? listedAfter : lineAfter;
        const at = standing ? 0 : index;
        const next = among[at] ?? among[at - 1];
        const expected =
          next === undefined
            ? { where: "trigger", label: "the filter trigger" }
            : { where: "chip", label: next };
        // The chip's going was waited for above, and `ControlRow` hands the focus on in that
        // commit's layout effect, so the focus read is where the removal left it.
        const focus = await focusInRow(row);
        const right =
          focus.where === expected.where &&
          (expected.where === "trigger" || focus.label === expected.label);
        if (!right) {
          wrong.push(
            `${where}: after ${used} took "${taken}" off${place} the focus is on ${focus.where === "elsewhere" ? `${focus.label}, outside the row's controls` : `"${focus.label}"`}, not on ${expected.where === "chip" ? `"${expected.label}"` : expected.label}`
          );
        } else if (!focus.whole) {
          wrong.push(`${where}: after ${used} the focused "${focus.label}" is not shown whole`);
        }
      }
      if (order.length > 0) wrong.push(`${where}: 20 removals left ${order.join(", ")} on`);
      // Clear filters unmounts itself, so the focus it leaves goes to the filter trigger.
      await page.goto(surface.path);
      const clear = row.getByRole("button", { exact: true, name: "Clear filters" });
      await clear.focus();
      await page.keyboard.press("Enter");
      await expect(chips, `${where}: Clear filters left chips on`).toHaveCount(0);
      // The count above saw Clear filters' commit, and `ControlRow` hands the focus on in that
      // commit's layout effect, so the focus read is where the press left it.
      const focus = await focusInRow(row);
      if (focus.where !== "trigger") {
        wrong.push(
          `${where}: after Clear filters the focus is on ${focus.where === "elsewhere" ? `${focus.label}, outside the row's controls` : `"${focus.label}"`}, not on the filter trigger`
        );
      }
    }
  }
  // R6 keeps every chip's removal and Clear filters, and these are now this change's own
  // components: a removal that drops the focus onto the page sends a keyboard reader back to the
  // page's first link for the next chip, which cost 66 presses for 13 chips at 1440 px.
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): two pages at two widths, each page's selection bar taken away from the keyboard.
// WebKit: Escape on the phone's band toggle clears selection without moving its focus.
test("the selection bar gone from the keyboard hands the focus to the row marked last, or after a snooze to the row after the snoozed rows, never the body, on the Inbox and the project List @webkit", async ({
  page,
}) => {
  await seedLongInbox();
  const scene = await seedSurfaces();
  // Forty more issues, so the List's one page holds rows its table does not draw at all: past
  // the window, and past the rows it draws beyond each end of the window.
  for (let index = 0; index < 40; index++) {
    await createIssue({ project: "CORE", title: `Far row ${index}` });
  }
  const main = page.getByTestId("main-content");
  const wrong: string[] = [];
  /** Where the keyboard focus is - the focused element's name, or the tag of the body - and
   *  whether the window and every box that clips it show the whole of it. */
  const focusNow = () =>
    page.evaluate(() => {
      const focused = document.activeElement;
      if (!(focused instanceof HTMLElement) || focused === document.body) {
        return { label: focused?.tagName ?? "nothing", whole: false };
      }
      const own = focused.getBoundingClientRect();
      let top = 0;
      let bottom = window.innerHeight;
      let left = 0;
      let right = window.innerWidth;
      for (let box = focused.parentElement; box !== null; box = box.parentElement) {
        const style = getComputedStyle(box);
        const clip = box.getBoundingClientRect();
        if (style.overflowY !== "visible") {
          top = Math.max(top, clip.top);
          bottom = Math.min(bottom, clip.bottom);
        }
        if (style.overflowX !== "visible") {
          left = Math.max(left, clip.left);
          right = Math.min(right, clip.right);
        }
      }
      const whole =
        own.top >= top - 1 &&
        own.bottom <= bottom + 1 &&
        own.left >= left - 1 &&
        own.right <= right + 1;
      const label = focused.getAttribute("aria-label") ?? focused.textContent?.trim() ?? "";
      return { label: label === "" ? focused.tagName : label, whole };
    });
  /** Records a focus that is not on `wanted`, or is on it out of the reader's sight. The bar
   *  hands the focus on once the commit that took it away has settled, which for a write that
   *  lands rather than a key pressed is a moment after the bar is seen gone; the focus is read
   *  until it is there, for the suite's expect timeout (`playwright.config.ts`). */
  const focusOn = async (where: string, after: string, wanted: string) => {
    const landed = await expect
      .poll(async () => (await focusNow()).label)
      .toBe(wanted)
      .then(() => true)
      .catch(() => false);
    // The poll above waited until the focus landed or its timeout ran out, so this is where the
    // focus settled.
    const focus = await focusNow();
    if (!landed) {
      wrong.push(`${where}: after ${after} the focus is on ${focus.label}, not on "${wanted}"`);
    } else if (!focus.whole) {
      wrong.push(`${where}: after ${after} the focused "${wanted}" is not in view`);
    }
  };
  /** Scrolls the list until `row` is above the window, so a focus handed back to it has to bring
   *  it into view: the box around it that scrolls, or the window where none does. */
  const scrollAbove = (row: Locator) =>
    row.evaluate((node) => {
      const by = node.getBoundingClientRect().bottom + 16;
      for (let box = node.parentElement; box !== null; box = box.parentElement) {
        const { overflowY } = getComputedStyle(box);
        if (
          (overflowY === "auto" || overflowY === "scroll") &&
          box.scrollHeight > box.clientHeight
        ) {
          box.scrollTop += by;
          return;
        }
      }
      window.scrollBy(0, by);
    });
  /** Marks a row from the keyboard, by Space on its checkbox. */
  const mark = async (box: Locator) => {
    await box.focus();
    await page.keyboard.press("Space");
    await expect(box).toBeChecked();
  };
  for (const size of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);

    // The Inbox, whose Escape is the keyboard's Clear while no row holds the focus.
    let where = `Inbox at ${size.width}x${size.height}`;
    await page.goto("/");
    const rows = page.locator("[data-inbox-row]");
    await expect(rows.nth(3), `${where}: fewer than four rows`).toBeVisible();
    const inboxBar = page.getByRole("toolbar", { name: "Selected rows" });
    const inboxBox = (index: number) => rows.nth(index).getByRole("checkbox").first();
    const inboxClear = inboxBar.getByRole("button", { exact: true, name: "Clear selection" });
    // The third row and then the second: the row marked last, which is neither the list's first
    // nor the last marked in the list's order.
    await mark(inboxBox(2));
    await mark(inboxBox(1));
    await expect(inboxBar).toContainText("2 selected");
    await scrollAbove(rows.nth(1));
    await inboxClear.focus();
    await page.keyboard.press("Enter");
    await expect(inboxBar, `${where}: Clear selection left the bar up`).toHaveCount(0);
    await focusOn(
      where,
      "Enter on Clear selection",
      (await inboxBox(1).getAttribute("aria-label")) ?? ""
    );
    await mark(inboxBox(0));
    await mark(inboxBox(3));
    await scrollAbove(rows.nth(3));
    await inboxClear.focus();
    await page.keyboard.press("Escape");
    await expect(inboxBar, `${where}: Escape from the bar left the bar up`).toHaveCount(0);
    await focusOn(
      where,
      "Escape from the bar's Clear selection",
      (await inboxBox(3).getAttribute("aria-label")) ?? ""
    );
    // A snooze picked in the bar folds every marked row into Later, the row marked last with
    // them. Record the next item's ID before the write removes the marked rows. That row
    // must take focus when the bar closes.
    await mark(inboxBox(2));
    await mark(inboxBox(1));
    const afterMarked = (await rows.nth(3).getAttribute("data-inbox-row")) ?? "";
    const picker = listTrigger(inboxBar, "Snooze selected asks");
    await picker.focus();
    await pickFromList(picker, "Later today");
    await expect(inboxBar, `${where}: the snooze left the bar up`).toHaveCount(0);
    // The row is read by its id rather than its name: a row's text holds its age, which moves.
    // Its top is what must be in sight, since a card row at 390 px can be taller than the window.
    const handedTo = () =>
      page.evaluate(() => {
        const focused = document.activeElement;
        const top = focused?.getBoundingClientRect().top ?? -1;
        return {
          row: focused?.getAttribute("data-inbox-row") ?? focused?.tagName ?? "nothing",
          seen: top >= 0 && top < window.innerHeight,
        };
      });
    const landed = await expect
      .poll(async () => (await handedTo()).row, { timeout: 2_000 })
      .toBe(afterMarked)
      .then(() => true)
      .catch(() => false);
    // The poll above waited for the hand-off to land, so this reads where it settled.
    const handed = await handedTo();
    if (!landed) {
      wrong.push(
        `${where}: after a snooze took the marked rows away the focus is on ${handed.row}, not on the row after them`
      );
    } else if (!handed.seen) {
      wrong.push(
        `${where}: after a snooze took the marked rows away their next row is not in view`
      );
    }
    // The bar never held the focus, so it is not the bar's to move: on a control of the page's
    // own, Escape clears the selection and leaves the focus there. The phone selection bar
    // replaces Inbox options, so use a band toggle outside the selection bar there.
    const trigger = isPhone(page)
      ? page
          .getByTestId("inbox-list")
          .getByRole("heading", { level: 2 })
          .getByRole("button")
          .first()
      : control(controlRow(main), CONTROL.panelTrigger).first();
    await mark(inboxBox(1));
    await trigger.focus();
    await page.keyboard.press("Escape");
    await expect(inboxBar, `${where}: Escape on a control outside the bar left it up`).toHaveCount(
      0
    );
    // The bar was waited gone above, and for a key press its hand-off lands with that commit, so
    // this reads where the Escape left the focus.
    if (!(await trigger.evaluate((node) => node === document.activeElement))) {
      // The check above found the focus off the trigger, and this names where it went instead.
      const focus = await focusNow();
      wrong.push(`${where}: Escape on a control outside the bar moved the focus to ${focus.label}`);
    }
    // And on a row: `x` takes the one mark off the row in hand, the bar goes, and the focus stays
    // on the row. Escape is not this case: on a row it steps off the row first. The row in hand
    // is the one the snooze above handed the reader to (R8), which beside the column is also
    // the selected row, the one `x` marks there.
    const handRow = inboxRow(page, afterMarked);
    await handRow.focus();
    await page.keyboard.press("x");
    await expect(
      handRow.getByRole("checkbox").first(),
      `${where}: x marked another row than the focused one`
    ).toBeChecked();
    await expect(inboxBar).toContainText("1 selected");
    await page.keyboard.press("x");
    await expect(inboxBar, `${where}: x on the only marked row left the bar up`).toHaveCount(0);
    // The bar was waited gone above, and for a key press its hand-off lands with that commit, so
    // this reads where the `x` left the focus.
    if (!(await handRow.evaluate((node) => node === document.activeElement))) {
      // The check above found the focus off the row, and this names where it went instead.
      const focus = await focusNow();
      wrong.push(`${where}: x on the focused row moved the focus to ${focus.label}, off the row`);
    }

    // The project List binds no Escape to clearing its selection (`issues-table-page.tsx`,
    // `IssuesTable.tsx`, `components/table-keys.ts`), so its bar goes by its button alone.
    where = `project List at ${size.width}x${size.height}`;
    await openSurface(page, "project List", scene);
    const issueRows = page.locator("[data-issue-row]");
    await expect(issueRows.nth(2), `${where}: fewer than three rows`).toBeVisible();
    const listBar = page.getByRole("toolbar", { name: "Selected issues" });
    const second = await issueRows.nth(1).getAttribute("data-issue-row");
    const third = await issueRows.nth(2).getAttribute("data-issue-row");
    await mark(page.getByRole("checkbox", { exact: true, name: `Select ${third}` }));
    await mark(page.getByRole("checkbox", { exact: true, name: `Select ${second}` }));
    await expect(listBar).toContainText("2 selected");
    await scrollAbove(issueRows.nth(1));
    await listBar.getByRole("button", { exact: true, name: "Clear selection" }).focus();
    await page.keyboard.press("Enter");
    await expect(listBar, `${where}: Clear selection left the bar up`).toHaveCount(0);
    await focusOn(where, "Enter on Clear selection", `Select ${second}`);
    // The row marked last, scrolled so far off that the table no longer draws it: the focus is
    // on its checkbox all the same, brought back into view, and not on a row that happens to be
    // drawn.
    const listBox = page.getByTestId("issues-table-scroll");
    await mark(page.getByRole("checkbox", { exact: true, name: `Select ${second}` }));
    await listBox.evaluate((node) => {
      node.scrollTop = node.scrollHeight;
    });
    await expect(
      page.locator(`[data-issue-row="${second}"]`),
      `${where}: the row marked is still drawn with the list scrolled to its end`
    ).toHaveCount(0);
    await listBar.getByRole("button", { exact: true, name: "Clear selection" }).focus();
    await page.keyboard.press("Enter");
    await expect(listBar, `${where}: Clear selection left the bar up`).toHaveCount(0);
    await focusOn(
      where,
      "Enter on Clear selection with the row marked scrolled out of the drawn rows",
      `Select ${second}`
    );
    // A select-all marks no row of the reader's own. Two rows listed: the reader marks the
    // second, the header's checkbox takes in the first, and the focus goes back to the second.
    await page.goto("/projects/CORE/issues?q=Rollout");
    await expect(issueRows, `${where}: the search does not list two rows`).toHaveCount(2);
    const taken = await issueRows.nth(0).getAttribute("data-issue-row");
    const own = await issueRows.nth(1).getAttribute("data-issue-row");
    await mark(page.getByRole("checkbox", { exact: true, name: `Select ${own}` }));
    await mark(page.getByRole("checkbox", { exact: true, name: "Select every row on this page" }));
    await expect(
      page.getByRole("checkbox", { exact: true, name: `Select ${taken}` })
    ).toBeChecked();
    await expect(listBar).toContainText("2 selected");
    await listBar.getByRole("button", { exact: true, name: "Clear selection" }).focus();
    await page.keyboard.press("Enter");
    await expect(listBar, `${where}: Clear selection left the bar up`).toHaveCount(0);
    await focusOn(where, "Enter on Clear selection after a select-all", `Select ${own}`);
  }
  // A bar that drops the focus onto the page sends a keyboard reader back to its first link, from
  // which the rows they were marking are a walk through every control above them.
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): two widths, a thread dismissed from the bar and moved back to the Inbox from it.
test("a thread dismissed from the selection bar, or moved back to the Inbox from it, hands the focus to the item after it or to the view's empty message, never the body", async ({
  page,
}) => {
  await seedLongInbox();
  // Two threads the reader wrote in, each with a reply under it: the Inbox lists each as a row a
  // reader can mark and dismiss from the bar.
  for (const title of ["Nightly mirror", "Weekly digest"]) {
    const issue = await createIssue({ project: "CORE", title });
    await seedCommentThread(issue.key, `${title}: when does it run?`, "It moved to 03:00.");
  }
  const main = page.getByTestId("main-content");
  const rows = main.locator("[data-inbox-row]");
  const bar = main.locator(`[data-control="${CONTROL.selectionBar}"]`);
  const threads = main.locator('[data-inbox-row^="reply:"]');
  const wrong: string[] = [];
  /** The focused row's id, else the focused element's name, else the tag of what holds the
   *  focus when it is no control. A row is read by its id: its text holds its age, which moves. */
  const focused = () =>
    page.evaluate(() => {
      const element = document.activeElement;
      if (!(element instanceof HTMLElement) || element === document.body) {
        return element?.tagName ?? "nothing";
      }
      return (
        element.getAttribute("data-inbox-row") ??
        element.getAttribute("aria-label") ??
        element.textContent?.trim() ??
        element.tagName
      );
    });
  /** The focus once it lands on `wanted` within two seconds, or wherever it is then. */
  const settled = async (wanted: string) =>
    expect
      .poll(focused, { timeout: 2_000 })
      .toBe(wanted)
      .then(() => wanted)
      .catch(() => focused());
  /** Choose the expected focus target from the order before the press removes the row. */
  const handOffFrom = async (id: string) => {
    const drawn = await drawnIds(main);
    const at = drawn.indexOf(id);
    return drawn[at + 1] ?? drawn[at - 1] ?? "Inbox empty state";
  };
  for (const size of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);
    const where = `Inbox at ${size.width}x${size.height}`;

    // Dismiss: the marked thread leaves this view with the bar, so the focus goes to the row of
    // the item after it in the list.
    await page.goto("/");
    await expect(threads, `${where}: no thread row is listed`).toHaveCount(2);
    const thread = (await threads.first().getAttribute("data-inbox-row")) ?? "";
    const next = await handOffFrom(thread);
    await threads.first().getByRole("checkbox").first().check();
    const dismiss = bar.getByRole("button", { exact: true, name: "Dismiss selected threads" });
    await dismiss.focus();
    await page.keyboard.press("Enter");
    await expect(main.locator(`[data-inbox-row="${thread}"]`)).toHaveCount(0);
    await expect(bar, `${where}: Dismiss left the bar up`).toHaveCount(0);
    // The hand-off may land a moment after the bar goes, so the focus is read until it settles.
    const afterDismiss = await settled(next);
    if (afterDismiss !== next) {
      wrong.push(
        `${where}: after Enter on Dismiss the focus is on ${afterDismiss}, not on "${next}"`
      );
    }

    // Move to Inbox, from the dismissed view: the thread leaves that view with the bar, so the
    // focus goes to the item after it there, or to the view's empty message when none is left.
    await page.goto("/?show=dismissed");
    const back = main.locator(`[data-inbox-row="${thread}"]`);
    await expect(back, `${where}: the dismissed thread is not listed`).toHaveCount(1);
    const target = await handOffFrom(thread);
    await back.getByRole("checkbox").first().check();
    const restore = bar.getByRole("button", {
      exact: true,
      name: "Move to Inbox selected threads",
    });
    await restore.focus();
    await page.keyboard.press("Enter");
    await expect(back).toHaveCount(0);
    await expect(bar, `${where}: Move to Inbox left the bar up`).toHaveCount(0);
    await expect(rows, `${where}: the dismissed view still lists a thread`).toHaveCount(0);
    const afterRestore = await settled(target);
    if (afterRestore !== target) {
      wrong.push(
        `${where}: after Enter on Move to Inbox the focus is on ${afterRestore}, not on "${target}"`
      );
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): four pages, each opened and its one trigger read.
test("every narrowing that is no column opens from its page's one filter trigger", async ({
  page,
}) => {
  await page.setViewportSize({ height: 900, width: 1440 });
  await seedAgents();
  const scene = await seedSurfaces();
  // The session-groups fixture rather than the timeline one: its pull requests name sessions,
  // and the Session facet draws nothing while no pull request in the window names one
  // (`Facet`, `features/delivery/DeliveryPage.tsx`). Its merges are in the last seven days,
  // which is the window the page opens on, so the Delivery surface below names none.
  await seedSessionGroupsFixture();

  const pages: { controls: string[]; name: Parameters<typeof openSurface>[1] }[] = [
    {
      controls: [
        "Filter by priority",
        "Filter by urgency",
        "Filter by type",
        "Filter by project",
        "Filter by assignee",
      ],
      name: "Inbox",
    },
    { controls: ["Labels", "Needs you", "Unread", "Unclaimed"], name: "project Board" },
    { controls: ["Filter by group", "Filter by machine", "Filter by role"], name: "Agents page" },
    { controls: ["Repository", "Session", "Priority", "Component"], name: "Delivery page" },
  ];
  for (const { controls, name } of pages) {
    const surface = await openSurface(page, name, { ...scene, deliveryQuery: "" });
    const triggers = control(controlRow(surface.root), CONTROL.panelTrigger);
    await expect(triggers, `${name} draws more than one filter trigger in its row`).toHaveCount(1);
    const panel = await openFilterPanel(page, surface.root);
    for (const label of controls) {
      // A narrowing is named either on its own control or beside it, which is what the
      // Delivery page's facets do.
      await expect(
        panel
          .getByRole("button", { name: new RegExp(`^${label}`) })
          .or(panel.getByText(label, { exact: true })),
        `${name}: its panel holds no ${label}`
      ).not.toHaveCount(0);
    }
    await closeControlPanel(surface.root);
  }
});

test("selecting a row moves no row, and the bar that appears is fixed over the list", async ({
  page,
}) => {
  await page.setViewportSize({ height: 900, width: 1440 });
  const scene = await seedSurfaces();
  for (const name of ["Inbox", "project List"] as const) {
    const surface = await openSurface(page, name, scene);
    await resetScroll(page, surface.firstRow);
    const before = await topOf(surface.firstRow);
    await surface.select?.();
    await resetScroll(page, surface.firstRow);
    const after = await topOf(surface.firstRow);
    expect(
      after,
      `${name}: selecting a row moved the first row from ${Math.round(before)}px to ${Math.round(after)}px`
    ).toBeCloseTo(before, 0);
    const bar = control(surface.root, CONTROL.selectionBar);
    await expect(bar, `${name}: no selection bar`).toBeVisible();
    await expect(bar, `${name}: the bar does not carry the count`).toContainText("1 selected");
    expect(
      await bar.evaluate((node) => getComputedStyle(node).position),
      `${name}: the selection bar is not fixed over the list`
    ).toBe("fixed");
  }
});

test("the Inbox selection bar sits 16 px above the viewport bottom on the page and in the drawer", async ({
  page,
}) => {
  const { askId, issueKey } = await seedAsk("Ship the drawer behind a flag?");
  const markAndReadBottom = async (root: Locator, where: string) => {
    await inboxList(root).locator(`[data-inbox-row="${askId}"]`).getByRole("checkbox").check();
    const bar = root.getByRole("toolbar", { name: "Selected rows" });
    await expect(bar).toBeVisible();
    await expect
      .poll(
        () => bar.evaluate((node) => window.innerHeight - node.getBoundingClientRect().bottom),
        `${where}: pixels between the selection bar and the viewport bottom`
      )
      .toBeCloseTo(16, 0);
  };

  await page.setViewportSize({ height: 768, width: 1024 });
  await page.goto("/");
  await expect(readingView(page)).toHaveCount(0);
  await markAndReadBottom(page.getByTestId("main-content"), "Inbox page at 1024x768");

  await page.setViewportSize({ height: 900, width: 1440 });
  await page.goto(`/issues/${issueKey}`);
  await peekTrigger(page).click();
  await markAndReadBottom(drawer(page), "Inbox drawer at 1440x900");
});

// SLOW(>=2s): three pages at two widths, a press in each shared control that takes away, hides or
// holds the control it was made on.
// WebKit: when Mark all read goes, focus moves to Blocked on you inside the open Inbox options panel.
test("no press in the shared controls drops the keyboard focus onto the page, at every width @webkit", async ({
  page,
}) => {
  // Three pages at two widths, each press waiting out its write. Measured in an issue pod at
  // c17d720e: the row ran out of the config's 60 s budget 7 of 7 times in Chromium at its last
  // width, and with a longer one it finished in 57.7 s and 1.0 min; it takes its siblings' budget.
  test.setTimeout(150_000);
  const scene = await seedSurfaces();
  // Enough issues for two of the List's pages at 25 a page.
  await Promise.all(
    Array.from({ length: 24 }, (_, index) =>
      createIssue({ project: "CORE", title: `Paged row ${index}` })
    )
  );
  // Two issues in Legion's queue: the second's row offers a Start next of its own, which moves it
  // to the head at the first width, so at the second the other row offers it.
  for (const title of ["Queued first", "Queued second"]) {
    const issue = await createIssue({ project: "CORE", title });
    await patchIssue(issue.key, { labels: ["legion"], status: "todo" });
  }
  const main = page.getByTestId("main-content");
  const row = controlRow(main);
  const wrong: string[] = [];
  /** Where each target has already been missed: a target missed once at a width is not waited
   *  for again there, so a hand-off that is gone costs the row one wait at each width rather
   *  than one for each press that misses it. */
  const missed = new Set<string>();
  /** Holds every issue write until `release`, as a slow server would, so a control can be read
   *  while its write is out; `stop` takes the hold off once the writes have landed. */
  const holdIssueWrites = async () => {
    const { promise, resolve } = Promise.withResolvers<void>();
    const pattern = "**/api/v1/issues/*";
    await page.route(pattern, async (route) => {
      if (route.request().method() !== "PATCH") return route.fallback();
      await promise;
      return route.fallback();
    });
    return { release: resolve, stop: () => page.unroute(pattern) };
  };
  /** The focused element's name, or the tag of the body when nothing is focused. */
  const focusNow = () =>
    page.evaluate(() => {
      const focused = document.activeElement;
      if (!(focused instanceof HTMLElement) || focused === document.body) {
        return focused?.tagName ?? "nothing";
      }
      const label =
        focused.getAttribute("aria-label") ??
        (focused instanceof HTMLInputElement ? focused.labels?.[0]?.textContent?.trim() : null) ??
        focused.textContent?.trim() ??
        "";
      return `"${label === "" ? focused.tagName : label}"`;
    });
  /** Records a focus that has not landed on `wanted` within the suite's expect timeout
   *  (`playwright.config.ts`): the element named, or whatever a check reads off the page. Each
   *  check follows the change it is about - the control gone, the page turned, the bar gone -
   *  and a hand-off lands in that same commit or the frame after it. */
  const focusOn = async (
    where: string,
    press: string,
    wanted: Locator | (() => Promise<boolean>),
    name: string
  ) => {
    if (missed.has(`${where} ${name}`)) return;
    const landed = await (typeof wanted === "function"
      ? expect.poll(wanted).toBe(true)
      : expect(wanted).toBeFocused()
    ).then(
      () => true,
      () => false
    );
    if (!landed) {
      missed.add(`${where} ${name}`);
      wrong.push(`${where}: after ${press} the focus is on ${await focusNow()}, not on ${name}`);
    }
  };

  for (const size of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);
    const at = `${size.width}x${size.height}`;

    // The Inbox's Mark all read, an item of the bar's More, goes once nothing is left unread. In
    // the wide bar More held it alone and goes with it, handing the focus to the next control in
    // its place, the bar's main action New message (R6); on a phone it stands in the panel Inbox
    // options opens, which stays, and the focus goes to the next control in its place there,
    // View. A thread of its own at each width, since the press at the first marks the first one
    // read.
    let where = `Inbox at ${at}`;
    const thread = await createIssue({ project: "CORE", title: `Nightly mirror at ${at}` });
    await seedCommentThread(thread.key, "Is the nightly job still at 02:00?", "It moved to 03:00.");
    await page.goto("/");
    const moreOfBar = row.getByRole("button", { exact: true, name: "More" });
    const options = row.getByRole("button", { exact: true, name: "Inbox options" });
    const phone = isPhone(page);
    const opener = phone ? options : moreOfBar;
    await expect(opener, `${where}: no control opens Mark all read`).toBeVisible();
    // The bar's width is the viewport's, set before the page loaded and drawn by the read above.
    const barWidth = phone ? 0 : await row.evaluate((node) => node.getBoundingClientRect().width);
    const narrowAt = phone || barWidth < NARROW_BELOW;
    const markAll = phone
      ? page
          .getByRole("dialog", { name: "Inbox options" })
          .getByRole("button", { name: "Mark all read" })
      : page.getByRole("menu", { name: "More" }).getByRole("menuitem", { name: "Mark all read" });
    await opener.focus();
    await page.keyboard.press("Enter");
    await expect(markAll, `${where}: no Mark all read`).toBeVisible();
    await markAll.focus();
    await page.keyboard.press("Enter");
    await expect(markAll, `${where}: Enter on Mark all read left it drawn`).toHaveCount(0);
    if (phone) {
      await focusOn(
        where,
        "Enter on Mark all read",
        page.getByRole("dialog", { name: "Inbox options" }).getByRole("button", { name: "View" }),
        "View in Inbox options"
      );
    } else if (narrowAt) {
      await focusOn(where, "Enter on Mark all read", moreOfBar, "More");
    } else {
      await expect(moreOfBar, `${where}: More stayed with nothing in it`).toHaveCount(0);
      await focusOn(
        where,
        "Enter on Mark all read",
        row.getByRole("button", { exact: true, name: "New message" }),
        "New message"
      );
    }

    // `+N more` of the chips line, opened by Enter: its panel takes the focus onto its first chip,
    // Escape hands it back to `+N more`, and a chip taken off in the panel by Enter hands it to
    // the panel's chip now at its place. Below 640 px of the bar's width no chip stands in its
    // line and no `+N more` is drawn (R8), so this is read in the wide bar alone.
    if (!narrowAt) {
      await page.goto(SIXTEEN_NARROWINGS);
      const more = row.getByRole("button", { name: MORE_CHIPS });
      await expect(more, `${where}: sixteen narrowings draw no +N more`).toBeVisible();
      const morePanel = page.getByRole("dialog", { name: MORE_CHIPS });
      const firstInPanel = morePanel.getByRole("button").first();
      await more.focus();
      await page.keyboard.press("Enter");
      await focusOn(where, "Enter on +N more", firstInPanel, "the panel's first chip");
      await page.keyboard.press("Escape");
      await expect(morePanel, `${where}: Escape left the panel of +N more open`).toHaveCount(0);
      await focusOn(where, "Escape in the panel of +N more", more, "+N more");
      await page.keyboard.press("Enter");
      await focusOn(where, "Enter on +N more again", firstInPanel, "the panel's first chip again");
      // The chip the Enter below takes off, read once the panel has handed it the focus above.
      const taken = (await firstInPanel.getAttribute("aria-label")) ?? "";
      await page.keyboard.press("Enter");
      await expect(
        morePanel.getByRole("button", { exact: true, name: taken }),
        `${where}: Enter on "${taken}" in the panel of +N more left it drawn`
      ).toHaveCount(0);
      await focusOn(
        where,
        `Enter on "${taken}" in the panel of +N more`,
        firstInPanel,
        "the panel's chip now at its place"
      );
    }

    // The List's pager: Next pressed until the last page and Previous until the first, each
    // refused there rather than disabled, so the focus stays on the button pressed.
    where = `project List at ${at}`;
    await openSurface(page, "project List", scene);
    await page.goto("/projects/CORE/issues?size=25");
    const pager = control(main, CONTROL.pager);
    await expect(pager, `${where}: the List draws no first page`).toContainText(/Page 1 of \d/);
    // The pager was waited for above until it read `Page 1 of N`, so the count of pages is drawn.
    const pages = Number(/Page 1 of (\d+)/.exec((await pager.textContent()) ?? "")?.[1] ?? "1");
    expect(pages, `${where}: the seed fills fewer than two pages`).toBeGreaterThan(1);
    for (const [step, name, last] of [
      ["Next", "Next ›", pages],
      ["Previous", "‹ Previous", 1],
    ] as const) {
      const button = pager.getByRole("button", { exact: true, name });
      await button.focus();
      for (let press = 1; press < pages; press++) {
        const to = step === "Next" ? press + 1 : pages - press;
        await page.keyboard.press("Enter");
        await expect(pager, `${where}: Enter on ${step} did not reach page ${to}`).toContainText(
          `Page ${to} of ${pages}`
        );
        await focusOn(where, `Enter on ${step} to page ${to}`, button, `"${name}"`);
      }
      await expect(button, `${where}: ${step} on page ${last} is still pressable`).toBeDisabled();
    }

    // A bar action: Take out of epic, held busy while its write is out and through the list's
    // re-read, and pressable by nobody meanwhile. The focus stays on it while it is busy, and once
    // the re-read settles and the bar goes with the selection it hands the focus to the row marked.
    const first = await page.locator("[data-issue-row]").first().getAttribute("data-issue-row");
    const box = page.getByRole("checkbox", { exact: true, name: `Select ${first}` });
    await box.focus();
    await page.keyboard.press("Space");
    await expect(box, `${where}: Space did not mark ${first}`).toBeChecked();
    const bar = page.getByRole("toolbar", { name: "Selected issues" });
    const takeOut = bar.getByRole("button", { exact: true, name: "Take out of epic" });
    const writes = await holdIssueWrites();
    await takeOut.focus();
    await page.keyboard.press("Enter");
    await expect(
      takeOut,
      `${where}: Take out of epic is pressable while its write is out`
    ).toBeDisabled();
    await focusOn(
      where,
      "Enter on Take out of epic, while its write is out",
      takeOut,
      `"Take out of epic"`
    );
    writes.release();
    await expect(bar, `${where}: the write landed and left the bar up`).toHaveCount(0);
    await focusOn(where, "Take out of epic's write landed", box, `"Select ${first}"`);
    await writes.stop();

    // A row's own Start next: held while its write is out, then gone once its issue starts next,
    // while the row stays. The focus stays on it while it is busy, then goes to the control now
    // at its place in the row, else the one before it, else the row itself.
    const offering = page
      .locator("[data-issue-row]")
      .filter({ has: page.getByRole("button", { exact: true, name: "Start next" }) });
    await expect(
      offering.first(),
      `${where}: no row offers a Start next of its own`
    ).toBeAttached();
    const queued = await offering.first().getAttribute("data-issue-row");
    const queuedRow = page.locator(`[data-issue-row="${queued}"]`);
    const startNext = queuedRow.getByRole("button", { exact: true, name: "Start next" });
    const rank = await holdIssueWrites();
    await startNext.focus();
    await page.keyboard.press("Enter");
    await expect(
      startNext,
      `${where}: ${queued}'s Start next is pressable while its write is out`
    ).toBeDisabled();
    await focusOn(
      where,
      `Enter on ${queued}'s Start next, while its write is out`,
      startNext,
      `${queued}'s "Start next"`
    );
    rank.release();
    await expect(startNext, `${where}: Start next did not start ${queued} next`).toHaveCount(0);
    await focusOn(
      where,
      `Start next started ${queued} next`,
      () => queuedRow.evaluate((node) => node.contains(document.activeElement)),
      "that row or a control in it"
    );
    await rank.stop();

    // The search bar's Filter panel: a pick from its Project menu and from its Status menu, and
    // an author taken, each take their own control away; the focus goes to the next control in
    // the panel that takes no typed text, else to the panel's own stop.
    where = `search bar at ${at}`;
    await page.locator("body").focus();
    await page.keyboard.press(`${await modKey(page)}+k`);
    const palette = page.getByRole("dialog", { name: "Search" });
    await expect(palette, `${where}: Control+K opened no search bar`).toBeVisible();
    await control(controlRow(palette), CONTROL.panelTrigger).focus();
    await page.keyboard.press("Enter");
    const filters = page.getByRole("dialog", { name: "Filter" });
    await expect(filters, `${where}: Enter on Filter opened no panel`).toBeVisible();
    const author = filters.getByRole("searchbox", { name: "Author" });
    const lastChip = filters.getByRole("button", { name: REMOVE_CHIP }).last();
    const panelSteps = [
      {
        menu: "Project",
        option: scene.project,
        next: filters.getByRole("button", { exact: true, name: "Status" }),
        nextName: "the Status menu",
      },
      // The Author box now at the Status menu's place takes typed text, so the hand-off passes
      // over it to the nearest control before it that takes none: the last of the chips the
      // panel lists at its top (R8), the narrowing just picked.
      { menu: "Status", option: "Todo", next: lastChip, nextName: "the panel's last chip" },
    ] as const;
    for (const { menu, option, next, nextName } of panelSteps) {
      const opener = filters.getByRole("button", { exact: true, name: menu });
      await opener.focus();
      await page.keyboard.press("Enter");
      const pick = page
        .getByRole("listbox", { name: `${menu} options` })
        .getByRole("option", { exact: true, name: option });
      await pick.focus();
      await page.keyboard.press("Enter");
      await expect(
        opener,
        `${where}: Enter on the ${menu} menu's ${option} left the ${menu} menu drawn`
      ).toHaveCount(0);
      await focusOn(where, `Enter on the ${menu} menu's ${option}`, next, nextName);
    }
    await author.fill("alice");
    await page.keyboard.press("Enter");
    await expect(author, `${where}: Enter on the Author box left it drawn`).toHaveCount(0);
    // The Updated since box now at its place takes typed text too, so the focus goes to the
    // nearest control before it that takes none: again the last chip at the panel's top.
    await focusOn(where, "Enter on the Author box", lastChip, "the panel's last chip");
  }
  // A press that drops the focus onto the page sends a keyboard reader back to its first link,
  // from which the control they were using is a walk through everything above it.
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): four pages, one press of each page's own controls that disables, takes away or
// draws again the control it was made on: the Inbox's reading column at 1440, and the project
// List, the Delivery page and the Artifacts tab at 1440 and 390.
// `@firefox` and `@webkit`: a focused control taken away fires no `focusout` in these engines, the
// clause of `e2e/README.md`, "The Playwright configuration", on a focused control taken away.
test("no page-own press on the project List, the Delivery page, the Artifacts tab or the Inbox's reading column drops the keyboard focus onto the page, at 1440 and 390 @firefox @webkit", async ({
  page,
}) => {
  // Seven presses, four at 1440 and three at 390. A press that loses the focus waits out the
  // suite's 15 s expect timeout (`playwright.config.ts`) for the focus to come back, so the budget
  // holds all seven losing it, 105 s, beside the rest of the row, which took less than the 61.1 s
  // the row took with 24 presses on seven pages (measured in an issue pod, two cores, one worker,
  // in Chromium): the row names every press it lost rather than ending at the budget.
  test.setTimeout(150_000);
  await createProject({ key: "CORE", name: "Core" });
  const issue = (await createIssue({ project: "CORE", title: "Rollout plan" })).key;
  await seedDeliveryFixture();
  await createIssueArtifact(issue, {
    content: "# plan.md\n\nThe rollout plan.\n",
    name: "plan.md",
  });
  const listFirst = await createIssue({ project: "CORE", title: "Epic member one" });
  const listSecond = await createIssue({ project: "CORE", title: "Epic member two" });
  const main = page.getByTestId("main-content");
  const lost: string[] = [];
  /** Reads where the focus went once a press settles, and keeps the ones it lost. */
  const after = async (where: string, press: string) => {
    await expect
      .poll(async () => (await focusOutcome(page)).lost)
      .toBe(false)
      .catch(() => undefined);
    // The poll above waited up to the expect timeout for the focus to land, so this reads where
    // it settled.
    const outcome = await focusOutcome(page);
    if (outcome.lost) lost.push(`${where}: after ${press} the focus is on ${outcome.label}`);
    else if (!outcome.inView) {
      lost.push(`${where}: after ${press} the focused "${outcome.label}" is out of view`);
    }
  };
  /** A question waiting on Alice, with two options to answer it by: its id. */
  const question = async (title: string) => {
    const owner = await createIssue({ project: "CORE", title });
    const ask = await createAsk(
      owner.key,
      { options: [{ label: "Yes" }, { label: "No" }], question: `${title}?` },
      SURFACE_SESSION
    );
    return ask.id;
  };

  for (const [step, size] of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ].entries()) {
    await page.setViewportSize(size);
    const at = `${size.width}x${size.height}`;

    // The Inbox's reading column: a Snooze pick in its head. The row stays in its band while the
    // snooze saves, and folds into Later, which starts folded, once the snooze lands; the column
    // then shows the question seeded before it and hands the focus to its own stop. Below the
    // column's width a row's own Snooze takes its row away with no hand-off of the Inbox's own,
    // so the row presses it only where the column is drawn.
    if (hasReadingPane(page)) {
      const inbox = `Inbox at ${at}`;
      await question(`Renew the lease at ${at}`);
      const snoozed = await question(`Rotate the keys at ${at}`);
      await page.goto("/");
      const snooze = await rowSnooze(page, snoozed);
      await snooze.focus();
      await pickFromList(snooze, "Later today");
      await expect(inboxRow(page, snoozed), `${inbox}: the snooze kept its row`).toHaveCount(0);
      await after(inbox, "a Snooze pick in the reading column's head");
    }

    // The project List's unanswered-epic notice: its Dismiss goes with it. The epic's create is
    // answered as one Dispatch made and kept no answer for (`409 KEY_COMMITTED`), which is what
    // draws the notice.
    let where = `project List at ${at}`;
    const keyCommitted = async (route: Route) => {
      if (route.request().method() !== "POST") return route.fallback();
      return route.fulfill({
        json: { code: IDEMPOTENCY_KEY_COMMITTED, error: "the key's write was made" },
        status: 409,
      });
    };
    await page.route("**/api/v1/issues", keyCommitted);
    await openIssuesTab(page, "CORE", "List");
    await main.getByRole("checkbox", { exact: true, name: `Select ${listFirst.key}` }).check();
    await main.getByRole("checkbox", { exact: true, name: `Select ${listSecond.key}` }).check();
    await page.getByRole("button", { exact: true, name: "New epic from these" }).click();
    await page
      .getByRole("dialog", { name: "Name the new epic" })
      .getByRole("textbox", { name: "Name" })
      .fill(`The unanswered epic at ${at}`);
    await page.getByRole("button", { exact: true, name: "Create epic" }).click();
    const epicNotice = main.getByText(/The selected issues have not been moved/);
    await expect(epicNotice, `${where}: no unanswered-epic notice`).toBeVisible();
    await epicNotice.getByRole("button", { exact: true, name: "Dismiss" }).focus();
    await page.keyboard.press("Enter");
    await expect(epicNotice).toHaveCount(0);
    await after(where, "Enter on the unanswered epic's Dismiss");
    await page.unroute("**/api/v1/issues", keyCommitted);

    // The Delivery page's Window: Apply on a custom range sets a new window.
    where = `Delivery page at ${at}`;
    await page.goto(`/delivery?${DELIVERY_WINDOW}&mode=list`);
    await main.getByLabel("To", { exact: true }).fill(`2024-06-0${step + 3}`);
    await main.getByRole("button", { exact: true, name: "Apply" }).focus();
    await page.keyboard.press("Enter");
    await expect(page).toHaveURL(new RegExp(`to=2024-06-0${step + 4}`));
    await after(where, "Enter on Apply over a custom range");

    // The Artifacts tab: a staged file's Upload holds the focus while the upload is out, and
    // then goes with the staged row.
    where = `Artifacts tab at ${at}`;
    await page.goto(`/issues/${issue}/artifacts`);
    await page.getByLabel("Upload artifact").setInputFiles({
      buffer: Buffer.from(`# Notes at ${at}\n`),
      mimeType: "text/markdown",
      name: `notes-${size.width}.md`,
    });
    const summary = main.getByRole("textbox", { exact: true, name: "Summary (optional)" });
    await expect(summary, `${where}: the file was not staged`).toBeVisible();
    await main.getByRole("button", { exact: true, name: "Upload" }).focus();
    await page.keyboard.press("Enter");
    await expect(summary, `${where}: the upload left the file staged`).toHaveCount(0);
    await after(where, "Enter on a staged file's Upload");
  }
  // The architect's ruling ff1a60f5, read here on the presses whose landing the page itself
  // makes: a press that disables, takes away or draws again the control it was made on hands the
  // focus on, and never to the body.
  expect(lost, lost.join("; ")).toEqual([]);
});

// INFRA-3135's review round 1 (threads PRRT_kwDORFy7ds63p6zI and PRRT_kwDORFy7ds63p6zJ): a panel
// is portalled to the end of the body, outside the dialog it is opened in, so Tab from its last
// control went past the end of the page and on to the page behind the search bar; and after
// Shift+Tab out of the search bar's Project list every Escape was refused while the list stood
// open, so the bar could not be closed from the keyboard. And a list of the shared list's single
// pick closed by Tab or Shift+Tab out of its text box leaves the focus on its trigger, on a page
// and in a dialog (round 12). `@firefox` and `@webkit`: each engine keeps a Tab order of its own -
// a stop for each field of a date box, one for a radio group - and the panel follows the engine's,
// the clause of `e2e/README.md`, "The Playwright configuration", on the engine's own Tab order;
// and each engine takes the focus out of a text box the close removes in its own way, the clause
// on how the engine takes the focus out of one on Tab.
test("Tab and Escape never leave a panel for the page behind it, in a dialog or on a page @firefox @webkit", async ({
  page,
}) => {
  await page.setViewportSize({ height: 900, width: 1440 });
  const { issueKey } = await seedAsk("Which lease holds?");
  const main = page.getByTestId("main-content");

  /** Focuses `last`, the last control of its panel, and presses Tab until the focus has left it:
   *  a date box holds a stop for each of its fields, as many as the engine draws. The control is
   *  held by its handle, since the press that closes the panel takes it out of the page. */
  const tabOutOf = async (last: Locator) => {
    await last.focus();
    // `focus` above waited for the control to attach and focused it, so the handle names it.
    const handle = await last.elementHandle();
    for (let press = 0; press < 5; press++) {
      await page.keyboard.press("Tab");
      // A Tab moves the focus while the browser handles the press, so the instant after it shows
      // whether the focus has left the control.
      if (!(await handle?.evaluate((node) => node === document.activeElement))) break;
    }
    await handle?.dispose();
  };

  // On a page: the Inbox's Filter panel, whose last control is the Assignee filter.
  await page.goto("/");
  const inboxTrigger = control(controlRow(main), CONTROL.panelTrigger);
  const inboxPanel = await openFilterPanel(page, main);
  const assignee = inboxPanel.getByRole("button", { name: "Filter by assignee" });
  await tabOutOf(assignee);
  await expect(
    inboxPanel,
    "Inbox: Tab from the last control left the Filter panel open"
  ).toHaveCount(0);
  await expect(inboxTrigger, "Inbox: Tab from the panel's last control").toBeFocused();

  // In a dialog: the Inbox drawer's View menu, whose last control is its last section's choice.
  // The drawer's bar takes the narrow layout in every window 768 px wide or wider, where its
  // display menu is an item of More (R8): the menu opens from that item, and Tab from its last
  // choice puts the focus back on it, in More, which stays open under the menu it opened.
  await openIssuesTab(page, "CORE", "List");
  await expect(page.locator("[data-issue-row]").first()).toBeVisible();
  await peekTrigger(page).click();
  const viewTrigger = await displayTrigger(page, "View", drawer(page));
  await viewTrigger.click();
  const viewMenu = page.getByRole("dialog", { name: "View" });
  await expect(viewMenu).toHaveCount(1);
  const lastChoice = viewMenu.getByRole("group").last().locator('input[type="radio"]:checked');
  await tabOutOf(lastChoice);
  await expect(
    viewMenu,
    "Inbox drawer: Tab from the last choice left the View menu open"
  ).toHaveCount(0);
  await expect(viewTrigger, "Inbox drawer: Tab from the View menu's last choice").toBeFocused();
  await expect(drawer(page)).toBeVisible();

  // In a dialog again: the search bar's Filter panel, whose last control is Updated since. The
  // key waits for the Inbox's own search box: pressed as the page loads, before the shell has
  // registered its keys, it opened nothing in WebKit (full lane 44466817714, passed on retry).
  await page.goto("/");
  await expect(page.getByRole("searchbox", { name: "Search asks" })).toBeVisible();
  await page.locator("body").focus();
  await page.keyboard.press(`${await modKey(page)}+k`);
  const palette = page.getByRole("dialog", { name: "Search" });
  await expect(palette).toBeVisible();
  const barTrigger = control(controlRow(palette), CONTROL.panelTrigger);
  const barPanel = await openFilterPanel(page, palette);
  const since = barPanel.getByLabel("Updated since");
  await tabOutOf(since);
  await expect(
    barPanel,
    "search bar: Tab from Updated since left the Filter panel open"
  ).toHaveCount(0);
  await expect(barTrigger, "search bar: Tab from the Filter panel's last control").toBeFocused();
  await expect(palette).toBeVisible();

  // Filter, then Project, then Shift+Tab out of the list: three presses of Escape close what is
  // left, the search bar last.
  await barTrigger.click();
  const barProject = listTrigger(page.getByRole("dialog", { name: "Filter" }), "Project");
  await barProject.click();
  await page.getByRole("combobox", { exact: true, name: "Search projects" }).focus();
  await page.keyboard.press("Shift+Tab");
  await expect(
    barProject,
    "search bar: Shift+Tab out of the Project list's text box"
  ).toBeFocused();
  await page.keyboard.press("Escape");
  await page.keyboard.press("Escape");
  await page.keyboard.press("Escape");
  await expect(
    palette,
    "the search bar is still open after Shift+Tab and three Escapes"
  ).toHaveCount(0);

  // On a page: the issue header's Assignee list, which Tab out of its text box closes onto its
  // trigger, the badge.
  await page.goto(`/issues/${issueKey}`);
  const assigneeTrigger = listTrigger(page, `Assignee of ${issueKey}`);
  await assigneeTrigger.click();
  const assigneeBox = page.getByRole("combobox", { exact: true, name: "Search people" });
  await expect(assigneeBox).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(assigneeBox, "issue header: Tab left the Assignee list open").toHaveCount(0);
  await expect(
    assigneeTrigger,
    "issue header: Tab out of the Assignee list's text box"
  ).toBeFocused();
});

// SLOW(>=2s): an ask seeded, the Inbox and the new issue page loaded, and the search bar opened
// and closed over each.
// A dialog that a key opens while a shared panel is open closes the panel first, as a press
// outside does, and Escape then closes the dialog alone. The search bar's `$mod+k` runs from a
// focused choice of the panel (`app.tsx`, the binding is `inEditable`), and the panel's layer
// stands over every dialog, so a panel left open stands over the bar: the Inbox's View menu at
// 1440 px, and the new issue page's view chooser at 1024 px, which the old chooser drew in the
// page, under the bar.
test("the search bar's key over an open shared panel closes the panel first, and Escape then closes the bar alone: the Inbox's View menu and the new issue page's view chooser", async ({
  page,
}) => {
  await page.setViewportSize({ height: 900, width: 1440 });
  const { issueKey } = await seedAsk("Which lease holds?");
  const main = page.getByTestId("main-content");
  const search = page.getByRole("dialog", { name: "Search" });

  await page.goto("/");
  const mod = await modKey(page);
  const viewTrigger = control(controlRow(main), CONTROL.displayMenu);
  await viewTrigger.focus();
  await page.keyboard.press("Enter");
  const viewMenu = page.getByRole("dialog", { name: "View" });
  await expect(viewMenu).toHaveCount(1);
  await page.keyboard.press(`${mod}+k`);
  await expect(search, "Inbox: the search bar's key did not open the bar").toBeVisible();
  await expect
    .soft(viewMenu, "Inbox: the search bar opened and left the View menu open")
    .toHaveCount(0);
  await page.keyboard.press("Escape");
  await expect(search, "Inbox: Escape did not close the search bar").toHaveCount(0);
  await expect.soft(viewMenu, "Inbox: Escape in the bar left the View menu open").toHaveCount(0);

  // Each panel's check is soft, so a panel left open on the Inbox still lets the row read the
  // chooser; the row fails on every check that fails.
  if ((await viewMenu.count()) > 0) await page.keyboard.press("Escape");
  await withIssuePage(page.context(), "alice");
  await page.setViewportSize({ height: 900, width: 1024 });
  await gotoIssue(page, presetPath(issueKey, "spec"));
  await presetChooser(page).focus();
  await page.keyboard.press("Enter");
  await expect(presetMenu(page)).toHaveCount(1);
  await page.keyboard.press(`${mod}+k`);
  await expect(search, "new issue page: the search bar's key did not open the bar").toBeVisible();
  await expect
    .soft(
      presetMenu(page),
      "new issue page: the search bar opened and left the view chooser's menu open"
    )
    .toHaveCount(0);
  await page.keyboard.press("Escape");
  await expect(search, "new issue page: Escape did not close the search bar").toHaveCount(0);
  await expect
    .soft(presetMenu(page), "new issue page: Escape in the bar left the view chooser's menu open")
    .toHaveCount(0);
});

// SLOW(>=2s): an ask seeded, eight wheel steps over the panel, each scroll read once it has held
// still, and a Tab through every control the panel holds (3.8 s in Chromium, 4.6 s in Firefox,
// 5.8 s in WebKit).
// INFRA-3135's review round 1, R10: a panel with no room for itself on either side of its
// trigger is cut to the roomier side. To decide the side, the placement took the cut off the
// panel and read its height, which laid it out at its full height and clamped its own scroll to
// that layout's, after every render and at every scroll, the panel's own included: the wheel's
// scroll was pushed back at each step, and a Tab onto a control below the cut scrolled it into
// view only for the clamp to hide it again. `@firefox` and `@webkit`: each engine lays out a
// scroll box, lands a wheel step's scroll and clamps its scroll its own way, the clause of
// `e2e/README.md`, "The Playwright configuration", on how the engine lays out a scroll box.
test("a filter panel cut to a short window scrolls to its last control @firefox @webkit", async ({
  page,
}) => {
  await page.setViewportSize({ height: 340, width: 1440 });
  await seedAsk("Which lease holds?");
  await page.goto("/");
  const main = page.getByTestId("main-content");
  const trigger = control(controlRow(main), CONTROL.panelTrigger);
  const panel = await openFilterPanel(page, main);
  const measured = await panel.evaluate((node) => ({
    client: node.clientHeight,
    cut: (node as HTMLElement).style.maxHeight,
    holds: node.scrollHeight,
  }));
  const under = await trigger.boundingBox();
  console.log(
    `Filter panel at 1440x340, under a trigger at ${under?.y}-${(under?.y ?? 0) + (under?.height ?? 0)} px: cut to ${measured.cut || "nothing"}, ${measured.client} px shown of ${measured.holds}`
  );
  expect(measured.cut, "the window is not short enough to cut the Filter panel").not.toBe("");
  const wrong: string[] = [];

  await panel.scrollIntoViewIfNeeded();
  // `scrollIntoViewIfNeeded` waited above for the panel to be visible and stable, so it has a box.
  const area = await panel.boundingBox();
  if (area === null) throw new Error("the Filter panel is not on screen");
  await page.mouse.move(area.x + area.width / 2, area.y + area.height / 2);
  // The wheel over the panel, more steps than it has room to move.
  for (let step = 0; step < 8; step++) await page.mouse.wheel(0, 100);
  // `settledScrollTop` waits until the panel held still for three frames: that is the reading.
  const top = await settledScrollTop(panel, WHEEL_STILL_FRAMES);
  // Read after the panel held still above, so its layout and the room it scrolls are settled.
  const end = await panel.evaluate((node) => node.scrollHeight - node.clientHeight);
  if (top < end - 1) wrong.push(`the wheel left the panel at ${top} px of the ${end} it scrolls`);

  // Tab from the control the panel opened on to its last, the Assignee filter, which is then in
  // sight inside the panel. The control is held by its handle, in case a Tab closes the panel;
  // `elementHandle` waits for the filter to attach in the panel opened above.
  const last = await panel.getByRole("button", { name: "Filter by assignee" }).elementHandle();
  let reached = false;
  for (let press = 0; press < 30 && !reached; press++) {
    await page.keyboard.press("Tab");
    // A Tab moves the focus while the browser handles the press, so the instant after it shows
    // where the focus went.
    reached = await last.evaluate((node) => node === document.activeElement);
  }
  if (!reached) wrong.push("Tab never reached the Assignee filter");
  await settledScrollTop(panel, WHEEL_STILL_FRAMES);
  // Read after the panel's scroll held still for three frames above, so this is where it settled.
  const shown = await last.evaluate((node) => {
    const own = node.getBoundingClientRect();
    const box = node.closest('[role="dialog"]')?.getBoundingClientRect();
    return {
      inside: box !== undefined && own.top >= box.top - 1 && own.bottom <= box.bottom + 1,
      place: `${Math.round(own.top)}-${Math.round(own.bottom)} px in a panel at ${Math.round(box?.top ?? 0)}-${Math.round(box?.bottom ?? 0)} px`,
    };
  });
  if (reached && !shown.inside)
    wrong.push(`the focused Assignee filter is out of sight: ${shown.place}`);
  await last.dispose();
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): two surfaces, each with three questions seeded and one withdrawn by its asker.
// INFRA-3135, round 17 (the tester's, measured in builds Job infra-3135-r17h2 at e4d8b3b1): the
// reader is typing an answer in the Inbox's list layout - the Inbox page below 1280 px, and the
// drawer at any width - when the asker withdraws the question. The card swaps to its record
// under them, a loss they did not cause, and the record draws a Reply box where the answer form
// was. At e4d8b3b1 Chromium leaves the focus in that Reply box, in three runs of three, so the
// reader's next `j` is typed into it. At 90fa8211 and at the merge base bacd5d7e the focus goes to
// the question's row and `j` steps to the next row, in Chromium, Firefox and WebKit alike. The
// architect's rule of 2026-11-19 (13:0xZ): a loss the reader did not cause never lands in a field
// that takes typed text. A focused control taken away, for which Firefox and WebKit fire no
// `focusout`: the clause of the `webkit` and `firefox` projects that names the page-own focus
// row (e2e/README.md, "The Playwright configuration").
test("an ask withdrawn while the reader types its answer in the Inbox's list takes none of their next keys as text @firefox @webkit", async ({
  page,
}) => {
  test.setTimeout(180_000);
  const typed = "Only the last lease, on a cold start.";
  await createProject({ key: "CORE", name: "Core" });
  const wrong: string[] = [];
  for (const surface of ["page at 390x664", "drawer at 1440x900"] as const) {
    const ids: string[] = [];
    for (const title of ["Keep going?", "Ship it?", "Describe the lease format."]) {
      const issue = await createIssue({ project: "CORE", title: `${surface}: ${title}` });
      await patchIssue(issue.key, { assignee: "alice" });
      ids.push((await createAsk(issue.key, { question: title }, SURFACE_SESSION)).id);
    }
    // The Inbox lists newest first: the question the reader answers is the first row.
    const withdrawn = ids[2] as string;
    let root: Page | Locator = page;
    if (surface === "page at 390x664") {
      await page.setViewportSize({ height: 664, width: 390 });
      await page.goto("/");
      // Below 1280 px the Inbox draws a row's card only in that row's reading view, so the reader
      // opens the question's row and answers it there.
      await selectRow(page, withdrawn);
      root = readingView(page);
    } else {
      await page.setViewportSize({ height: 900, width: 1440 });
      await page.goto("/settings");
      await expect(page.getByRole("heading", { exact: true, name: "Agent tokens" })).toBeVisible();
      await page.keyboard.press("i");
      root = drawer(page);
      await expect(root).toBeVisible();
    }
    const card = root.getByTestId(`ask-${withdrawn}`);
    const answer = card.locator("[data-ask-answer]");
    await answer.click();
    await answer.fill(typed);
    await expect(answer).toBeFocused();
    await resolveAsk(
      withdrawn,
      { kind: "retracted", reason: "Answered on another issue." },
      SURFACE_SESSION
    );
    // The card shows its closed state, or its row has gone from the list.
    await expect
      .poll(() =>
        page.evaluate((id) => {
          const shown = document.querySelector(`[data-testid="ask-${id}"]`);
          return (
            shown === null || shown.querySelector('[data-testid="ask-resolution-badge"]') !== null
          );
        }, withdrawn)
      )
      .toBe(true);
    await expect(answer).toHaveCount(0);
    // The card's own hand-off runs in the commit, and a component's focus effect after its
    // commit: both are done by now.
    await nextFrames(page);
    await nextFrames(page);
    // One read is the answer: every hand-off of the loss has run, and nothing else moves the focus.
    const holder = await focusHolder(page);
    if (holder.takesText)
      wrong.push(`${surface}: the focus is in ${holder.name}, which takes text`);
    await page.keyboard.press("j");
    await nextFrames(page);
    // One read after the key's frames is the answer: a key typed into a box is there at once.
    const typedInto = await page.evaluate(() =>
      [...document.querySelectorAll<HTMLInputElement | HTMLTextAreaElement>("textarea, input")]
        .filter((field) => field.value.includes("j"))
        .map(
          (field) =>
            field.getAttribute("aria-label") ||
            field.labels?.[0]?.textContent?.trim() ||
            field.getAttribute("placeholder") ||
            field.tagName.toLowerCase()
        )
    );
    if (typedInto.length > 0) {
      wrong.push(`${surface}: j was typed into ${typedInto.join(", ")}`);
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): two widths, each with an issue and four comments seeded and one resolved by its
// author.
// INFRA-3135, round 18 (the tester's, measured in builds Jobs infra-3135-r18xh, -r18xp and
// -r18xb at e9ed2743, 90fa8211 and the merge base a20e0b05): the reader has narrowed an issue's
// Conversation to Open and holds the focus on a comment's Reply when the comment's author
// resolves it, so the filter takes the turn away, a loss the reader did not cause. At e9ed2743
// and at 90fa8211 the focus goes into the next turn - its Pin, its Reply, its Expand thread or its
// body - at 1440 and at 390 px in Chromium, Firefox and WebKit, six runs of six: a turn carries no
// row marker (`components/row-marker.ts`), so a generic hand-off could mistake the next
// turn's controls for controls in the same turn.
// The architect's rule of 2026-11-19: a loss the reader did not cause moves the focus into no
// other row of a list. A focused control taken away, for which Firefox and WebKit fire no
// `focusout`: the clause of the `webkit` and `firefox` projects that names the page-own focus row
// (e2e/README.md, "The Playwright configuration").
test("a Conversation turn resolved elsewhere while its Reply holds the focus hands the focus into no other turn @firefox @webkit", async ({
  page,
}) => {
  test.setTimeout(180_000);
  await createProject({ key: "CORE", name: "Core" });
  const wrong: string[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ]) {
    const issue = await createIssue({ project: "CORE", title: `Conversation at ${size.width} px` });
    const ids: string[] = [];
    for (const turn of [1, 2, 3, 4]) {
      const made = await createComment(
        issue.key,
        { body: `Turn ${turn}: a thought.` },
        SURFACE_SESSION
      );
      ids.push(made.id);
    }
    await page.setViewportSize(size);
    await page.goto(`/issues/${issue.key}/conversation`);
    const resolved = page.locator(`[data-turn="comment:${ids[1]}"]`);
    await expect(resolved).toBeVisible();
    const open = page.getByRole("button", { exact: true, name: "Open" });
    await open.click();
    await expect(open).toHaveAttribute("aria-pressed", "true");
    const reply = resolved.getByRole("button", { exact: true, name: "Reply" });
    await reply.focus();
    await expect(reply).toBeFocused();
    await resolveComment(ids[1] as string, SURFACE_SESSION);
    await expect(resolved).toHaveCount(0);
    // Every hand-off of the loss runs within a frame and a task of it, so it is done by now.
    await nextFrames(page);
    await nextFrames(page);
    // One read is the answer: every hand-off of the loss has run, and nothing else moves the focus.
    const holder = await page.evaluate(() => {
      const active = document.activeElement;
      const named =
        active?.getAttribute("aria-label") ||
        active?.textContent?.replace(/\s+/g, " ").trim().slice(0, 40);
      return {
        name: `${active?.tagName.toLowerCase()} "${named}"`,
        turn: active?.closest("[data-turn]")?.getAttribute("data-turn") ?? null,
      };
    });
    if (holder.turn !== null) {
      wrong.push(`at ${size.width} px: the focus is on ${holder.name} in the turn ${holder.turn}`);
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): two widths, each with an issue and three comments pinned, and one card unpinned.
// INFRA-3135, round 19 (the tester's, measured in builds Jobs infra-3135-r19h and -r19b at
// 89072a56 and e9ed2743): the reader holds the focus on a pinned card's Unpin on the issue
// margin's Pinned tab when their other device unpins that card, a loss the reader did not cause.
// At both commits the focus goes into the next card - its Unpin in Chromium, its author link in
// Firefox and WebKit - at 1440 and 1280 px: there the tab's cards, each an <article> in a <div>
// (`features/margin/PinnedTab.tsx`), have no row marker. A generic hand-off could mistake the
// next card's controls for controls in the same card. A remote removal leaves focus on the body,
// but in an open modal dialog, which takes it itself; so it lands in no card. A focused control
// taken away, for which Firefox and WebKit fire no `focusout`: the clause of the `webkit` and
// `firefox` projects that names the page-own focus row (e2e/README.md, "The Playwright
// configuration").
test("a pinned card unpinned on another device while its Unpin holds the focus hands the focus into no other card @firefox @webkit", async ({
  page,
}) => {
  test.setTimeout(180_000);
  await createProject({ key: "CORE", name: "Core" });
  const wrong: string[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 800, width: 1280 },
  ]) {
    const issue = await createIssue({ project: "CORE", title: `Pinned at ${size.width} px` });
    const markers: string[] = [];
    for (const turn of [1, 2, 3]) {
      const made = await createComment(
        issue.key,
        { body: `Pinned turn ${turn}.` },
        SURFACE_SESSION
      );
      markers.push(`pinned_items:comment:${made.id}`);
    }
    // The reader's own state of the issue, as their other device reads it before it writes.
    const state = async () => {
      const mine = (await getMyState("alice"))[issue.key];
      return { dismissed: mine?.dismissed ?? [], seq: mine?.seq ?? 0 };
    };
    const before = await state();
    await putIssueState(
      issue.key,
      { dismissed: [...before.dismissed, ...markers], seq: before.seq + 1 },
      { login: "alice" }
    );
    await page.setViewportSize(size);
    await page.goto(`/issues/${issue.key}`);
    const margin = page.getByTestId("margin-sheet");
    await margin.getByRole("tab", { name: "Pinned" }).click();
    const cards = margin.getByRole("article");
    await expect(cards).toHaveCount(3);
    const second = cards.filter({ hasText: "Pinned turn 2." });
    const unpin = second.getByRole("button", { name: "Unpin" });
    await unpin.focus();
    await expect(unpin).toBeFocused();
    const now = await state();
    await putIssueState(
      issue.key,
      { dismissed: now.dismissed.filter((marker) => marker !== markers[1]), seq: now.seq + 1 },
      { login: "alice" }
    );
    await expect(second).toHaveCount(0);
    // Every hand-off of the loss runs within a frame and a task of it, so it is done by now.
    await nextFrames(page);
    await nextFrames(page);
    // One read is the answer: every hand-off of the loss has run, and nothing else moves the focus.
    const holder = await page.evaluate(() => {
      const active = document.activeElement;
      const named =
        active?.getAttribute("aria-label") ||
        active?.textContent?.replace(/\s+/g, " ").trim().slice(0, 40);
      return {
        card:
          active
            ?.closest('[data-testid="margin-sheet"] article')
            ?.textContent?.replace(/\s+/g, " ")
            .trim()
            .slice(0, 30) ?? null,
        name: `${active?.tagName.toLowerCase()} "${named}"`,
      };
    });
    if (holder.card !== null) {
      wrong.push(
        `at ${size.width} px: the focus is on ${holder.name} in the card "${holder.card}"`
      );
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): two free-text questions seeded and one snoozed from the reading column's head.
// INFRA-3135, round 20 (the tester's, measured in builds Jobs infra-3135-r20ph, -r20pm and -r20rh
// at 46b75d84 and main's 1c7c8253): at 1440 px the reader snoozes the question the reading
// column shows, by its Snooze in the column's head, a loss the reader caused. Once the write
// lands the row leaves and the column shows the next question. At 46b75d84 the focus then lands
// in that question's own answer box, so the reader's next j, a binding R6 keeps, is typed into
// the answer: 9 of 9 runs in Chromium, Firefox and WebKit (r20rh). At main the focus falls to the
// body and j steps the column's selection. The architect's rule of 2026-11-19 13:0xZ
// (open-items.md, "The replacement rule, narrowed"): in the reading column the focus goes to the
// column's own focus stop, whoever caused the loss. A focused control taken away, for which
// Firefox and WebKit fire no `focusout`: the clause of the `webkit` and `firefox` projects that
// names the page-own focus row (e2e/README.md, "The Playwright configuration").
test("a Snooze pick in the reading column's head takes none of the reader's next keys as text @firefox @webkit", async ({
  page,
}) => {
  test.setTimeout(180_000);
  await createProject({ key: "CORE", name: "Core" });
  const ids: string[] = [];
  for (const question of ["Describe the lease format.", "Describe the handover."]) {
    const issue = await createIssue({ project: "CORE", title: `Reading column: ${question}` });
    await patchIssue(issue.key, { assignee: "alice" });
    ids.push((await createAsk(issue.key, { question }, SURFACE_SESSION)).id);
  }
  await page.setViewportSize({ height: 900, width: 1440 });
  await page.goto("/");
  // The Inbox lists newest first: the question the reader snoozes is the first row.
  const snoozed = ids[1] as string;
  const snooze = listTrigger(await askControls(page, snoozed), /^Snooze /);
  await snooze.focus();
  await pickFromList(snooze, "Later today");
  await expect(inboxRow(page, snoozed)).toHaveCount(0);
  // Every hand-off of the loss runs within a frame and a task of it, so it is done by now.
  await nextFrames(page);
  await nextFrames(page);
  const wrong: string[] = [];
  // One read is the answer: every hand-off of the loss has run, and nothing else moves the focus.
  const holder = await focusHolder(page);
  if (holder.takesText) wrong.push(`the focus is in ${holder.name}, which takes text`);
  await page.keyboard.press("j");
  await nextFrames(page);
  // One read after the key's frames is the answer: a key typed into a box is there at once.
  const typedInto = await page.evaluate(() =>
    [...document.querySelectorAll<HTMLInputElement | HTMLTextAreaElement>("textarea, input")]
      .filter((field) => field.value.includes("j"))
      .map(
        (field) =>
          field.getAttribute("aria-label") ||
          field.labels?.[0]?.textContent?.trim() ||
          field.getAttribute("placeholder") ||
          field.tagName.toLowerCase()
      )
  );
  if (typedInto.length > 0) wrong.push(`j was typed into ${typedInto.join(", ")}`);
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): three priorities and two asks seeded, and two pages opened.
// INFRA-3135's review round 1, follow-up F5: the display menu replaced the Priorities page's
// grouping select, where `j` and `k` did nothing, with radios, which take no text, so `j` on one
// of them walked the table behind the open menu. At 1440 px the Inbox's `j` steps its reading
// column's selection rather than the focus, so there it is the selection that must not move.
// No engine tag: the rule reads the element the key is pressed on, which is the focused element in
// every engine, and the row reads that the focus is on the menu's radio before it presses `j`, so
// another engine would repeat what Chromium shows (e2e/README.md, "The Playwright configuration",
// the paragraph of `phoneTagged`).
test("a page's single-key shortcuts do not act from inside an open panel", async ({ page }) => {
  await page.setViewportSize({ height: 900, width: 1440 });
  // Written one after another, since each takes the last place of the one order.
  for (const title of ["Ship the daemon", "Cut the review queue", "Retire the old ledger"]) {
    await createPriority({ owner: "alice", title });
  }
  const menu = page.getByRole("dialog", { name: "View" });
  /** Opens the View menu from its trigger with the keyboard, and checks the focus went to one of
   *  its radios. */
  const openFromKeyboard = async (trigger: Locator) => {
    await trigger.focus();
    await page.keyboard.press("Enter");
    await expect(menu).toHaveCount(1);
    await expect(menu.getByRole("radio").first()).toBeFocused();
  };
  /** Presses `j` and reads, two frames later, whether the focus is still in the View menu and
   *  whether it is in a row `rows` names. */
  const pressJ = async (rows: string) => {
    await page.keyboard.press("j");
    await nextFrames(page);
    return page.evaluate(
      (selector) => ({
        inPanel: document.activeElement?.closest('[role="dialog"][aria-label="View"]') != null,
        inRow: document.activeElement?.closest(selector) != null,
      }),
      rows
    );
  };

  await page.goto("/priorities");
  const priorities = page.locator('section[aria-label="Priorities"]');
  await expect(priorities.locator("[data-priority-row]")).toHaveCount(3);
  await openFromKeyboard(control(controlRow(priorities), CONTROL.displayMenu));
  expect(await pressJ("[data-priority-row]"), "Priorities: j on the View menu's radio").toEqual({
    inPanel: true,
    inRow: false,
  });
  await expect(menu, "Priorities: j closed the View menu").toHaveCount(1);

  const { issueKey } = await seedAsk("Which lease holds?");
  await createAsk(issueKey, { question: "Which mirror replays first?" }, asSession());
  await page.goto("/");
  const rows = page.locator("[data-inbox-row]");
  await expect(rows).toHaveCount(2);
  // The two rows were counted above, and a row carries its id from its first render.
  const top = await rows.first().getAttribute("data-inbox-row");
  if (top === null) throw new Error("the Inbox's first row carries no id");
  await selectRow(page, top);
  const main = page.getByTestId("main-content");
  await openFromKeyboard(control(controlRow(main), CONTROL.displayMenu));
  expect(await pressJ("[data-inbox-row]"), "Inbox: j on the View menu's radio").toEqual({
    inPanel: true,
    inRow: false,
  });
  await expect(selectedRow(page), "Inbox: j moved the reading column's selection").toHaveAttribute(
    "data-inbox-row",
    top
  );
  await expect(menu, "Inbox: j closed the View menu").toHaveCount(1);
});

/** What a text box is, in the count R3 reads inside a list's own panel: each kind of field a
 *  reader types into. */
const TEXT_BOXES = [
  "input:not([type])",
  'input[type="text"]',
  'input[type="search"]',
  "textarea",
  '[role="combobox"]',
  '[role="searchbox"]',
  '[role="textbox"]',
].join(", ");

/** One list of options R3 holds to a text box, as the row below drives it at one width. */
interface PickList {
  /** The list as a failure names it: its page, and its trigger's words. */
  readonly name: string;
  /** Brings the page to where the trigger is drawn; absent where the list read before this one
   *  leaves it drawn. */
  readonly reach?: () => Promise<void>;
  readonly trigger: Locator;
  /** The list's value, where a reader reads it: the trigger's words, or - where a pick takes the
   *  trigger away - the chip the pick puts in the row. */
  readonly value: () => Promise<string>;
  /** A word a reader types into the list's text box, and the options it leaves, in order. */
  readonly word: string;
  readonly left: readonly (string | RegExp)[];
  /** What `value` reads once Enter has picked the option the word left. */
  readonly picked: RegExp;
  /** Where the pick leaves the focus, where that is not the trigger: the control the panel
   *  hands it to when the pick takes the trigger away, or the message the composer's pick hands
   *  the reader to. Null where the row reads no focus after the pick: no hand-off of the page's
   *  own lands the focus the pick took away. */
  readonly focusAfterPick?: Locator | null;
  /** Where Escape leaves the focus, where that is not the trigger: the composer's row. */
  readonly focusAfterEscape?: Locator;
}

/** What the lists are read over, as `seedPickLists` made it. */
interface PickListSeed {
  /** One question waiting on alice for each width, since a width's pick hands its own on. */
  readonly asks: readonly string[];
  /** The one member of the first epic, which the List's selection marks. */
  readonly member: string;
  /** The issue whose spec, and whose `notes.md`, are each in two versions. */
  readonly documented: string;
  /** The issue whose header's Assignee, Repository and Edit priorities are read, assigned to
   *  alice and inheriting CORE's default repository. */
  readonly header: string;
  /** For each width, three questions waiting on alice that the Inbox lists newest first, one
   *  after another: the one a row's Snooze defers, the one the selection bar's Snooze defers, and
   *  the one that moves up into its place. */
  readonly snoozes: readonly {
    readonly after: string;
    readonly bulk: string;
    readonly row: string;
  }[];
  /** For each width, an issue of CORE at P3 with a question waiting on alice, whose priority the
   *  List's row, the Board's card and the Inbox's question pick in turn, and that question. */
  readonly priorities: readonly { readonly ask: string; readonly issue: string }[];
}

/** The Agents page's two live sessions and CORE's Keyboard issue and Rollout plan
 *  (`seedAgents`); a second project, OPS, which carol makes, so the search bar's and the Create
 *  issue dialog's Project lists and the Settings page's Source project list hold more than one
 *  project, OPS names carol as its default assignee, and the people a question can be handed to,
 *  an issue assigned to, or a project named by, are alice, bob and carol; three epics, the first
 *  with a member; a spec and a second document of one issue, each in two versions; a question for
 *  each width; CORE's default repository, acme/widgets; three priorities; an issue of CORE
 *  assigned to alice, which names no repository of its own and advances no priority; for each
 *  width an issue of CORE at P3 with a question; the Delivery page's fixture
 *  (`seedDeliveryFixture`), which adds project ACME; and, last, so the Inbox lists them first,
 *  three questions for each width that the Snoozes defer. */
async function seedPickLists(): Promise<PickListSeed> {
  await seedAgents();
  await createProject({ key: "OPS", name: "Ops" }, { login: "carol" });
  const epics: string[] = [];
  for (const title of ["Lease epic", "Mirror epic", "Ledger epic"]) {
    const epic = await createIssue({ project: "CORE", title });
    await patchIssue(epic.key, { labels: ["epic"] });
    epics.push(epic.key);
  }
  const member = await createIssue({ project: "CORE", parent: epics[0], title: "Handover step" });
  const documented = await createIssue({
    project: "CORE",
    spec: "The lease passes at noon.\n",
    title: "Lease handover",
  });
  const notes = await createIssueArtifact(documented.key, {
    content: "The ledger keeps three leases.\n",
    name: "notes.md",
  });
  for (const [id, find, replacement] of [
    [documented.primary_artifact_id, "noon", "midnight"],
    [notes.artifact.id, "three", "seven"],
  ] as const) {
    await editArtifact(id, { ops: [{ find, op: "replace", with: replacement }] }, { as: "agent" });
    await expect
      .poll(async () => ((await getArtifact(id)).versions ?? []).length)
      .toBeGreaterThanOrEqual(2);
  }
  const asks: string[] = [];
  for (const width of [1440, 390]) {
    const owner = await createIssue({ project: "CORE", title: `Lease question at ${width}` });
    const ask = await createAsk(
      owner.key,
      { question: `Who holds the lease at ${width}?` },
      SURFACE_SESSION
    );
    asks.push(ask.id);
  }
  await putProjectDefaultRepository("CORE", "acme/widgets");
  for (const title of ["Ship the daemon", "Cut the review queue", "Retire the old ledger"]) {
    await createPriority({ owner: "alice", title });
  }
  const header = await createIssue({ project: "CORE", title: "Harbour crane" });
  await patchIssue(header.key, { assignee: "alice" });
  const priorities: { ask: string; issue: string }[] = [];
  for (const width of [1440, 390]) {
    const owner = await createIssue({
      priority: 3,
      project: "CORE",
      title: `Priority picked at ${width}`,
    });
    const ask = await createAsk(
      owner.key,
      { question: `How urgent is it at ${width}?` },
      SURFACE_SESSION
    );
    priorities.push({ ask: ask.id, issue: owner.key });
  }
  await seedDeliveryFixture();
  const snoozes: { after: string; bulk: string; row: string }[] = [];
  for (const width of [1440, 390]) {
    // Made oldest first, so the Inbox lists the row's question, the bar's, then the one after.
    const ids: string[] = [];
    for (const part of ["moves up", "bar", "row"]) {
      const owner = await createIssue({ project: "CORE", title: `Snooze ${part} at ${width}` });
      const question = `Defer the ${part} at ${width}?`;
      ids.push((await createAsk(owner.key, { question }, SURFACE_SESSION)).id);
    }
    const [after = "", bulk = "", row = ""] = ids;
    snoozes.push({ after, bulk, row });
  }
  return {
    asks,
    documented: documented.key,
    header: header.key,
    member: member.key,
    priorities,
    snoozes,
  };
}

/** The twenty-five single-pick lists, in the order the row reads them at one width; `step` is the
 *  width's place, which picks the question it hands on, the issue it addresses, and the person
 *  and the repository the issue header's lists and the Settings page's people lists pick. */
function pickLists(page: Page, seed: PickListSeed, step: number): PickList[] {
  const main = page.getByTestId("main-content");
  const palette = page.getByRole("dialog", { name: "Search" });
  const filters = page.getByRole("dialog", { name: "Filter" });
  /** The words a trigger shows. */
  const shown = (trigger: Locator) => async () =>
    (await trigger.innerText()).replace(/\s+/g, " ").trim();
  /** The search bar's chip for one narrowing, where the open Filter panel lists it at its top: the
   *  panel lists each narrowing that is on at every width, while the bar's line takes its chips
   *  out below 640 px and puts the ones that do not fit behind `+N more` (R8). The panel stands
   *  open across both of the bar's lists. */
  const chip = (narrowing: string) => async () =>
    (
      await control(filters, CONTROL.chip).evaluateAll((chips) =>
        chips.map((node) => node.getAttribute("aria-label") ?? "")
      )
    )
      .filter((label) => label.startsWith(`Remove ${narrowing} `))
      .join("; ");
  const project = listTrigger(filters, "Project");
  const status = listTrigger(filters, "Status");
  const moveTo = listTrigger(page, "Move to epic");
  const mergeInto = listTrigger(page, "Merge into another epic");
  const question = seed.asks[step];
  const handOn = listTrigger(page.getByTestId(`ask-${question}`), "Hand this question to");
  const agent = agentRow(page, plannerSession.session_id);
  const issue = listTrigger(agent, "Choose issue");
  const version = listTrigger(page, "Version");
  const compare = page.getByRole("region", { name: "Compare versions for notes.md" });
  const from = listTrigger(compare, "Compare notes.md from");
  const to = listTrigger(compare, "Compare notes.md to");
  const notesPage = `/issues/${seed.documented}/artifacts/notes-md`;
  // A version is typed as the words its option starts with, `Version <n>`, which a summary may
  // follow; the current text's option, `Current` or `Current version`, holds neither.
  const versionOne = /^Version 1(?: — .+)?$/;
  const versionTwo = /^Version 2(?: — .+)?$/;
  // The issue each width's pick addresses, so the second width's pick is a change whatever the
  // composer kept of the first.
  const [issueWord, issueOption, issueKey] =
    step === 0
      ? ["rollout", "CORE-2 · Rollout plan", "CORE-2"]
      : ["keyboard", "CORE-1 · Keyboard issue", "CORE-1"];
  const assignee = listTrigger(page, `Assignee of ${seed.header}`);
  const repository = listTrigger(page, `Repository of ${seed.header}`);
  const createIssueDialog = page.getByRole("dialog", { name: "Create issue" });
  const dialogProject = listTrigger(createIssueDialog, "Project");
  // The Settings page's lists. The New project form's Default assignee is the one whose label
  // does not go on with " of <KEY>".
  const opsDefault = listTrigger(page, "Default assignee of OPS");
  const newProjectDefault = listTrigger(page, /^Default assignee(?! of )/);
  const sourceProject = listTrigger(page, "Source project");
  // Each width's pick is a change: the first hands the issue from alice to bob, the second from
  // bob to carol, and OPS's default from carol to bob and back; the first gives the issue
  // acme/gadgets of its own, typed, since the list suggests the project's default alone and the
  // word leaves no option it holds, and the second takes it back to the default it inherits.
  const [personWord, person] = step === 0 ? ["bo", "bob"] : ["car", "carol"];
  const [repositoryWord, repositoryLeft, repositoryPicked] =
    step === 0 ? ["acme/gadgets", [], /^acme\/gadgets$/] : ["inh", ["Inherit"], /^acme\/widgets$/];
  // The head of the pane a row opens, for the row picked: the reading column's, or below its
  // width the reading view's (INFRA-5200), whose head's controls a phone draws under the view's
  // More (#6159's `PhoneReadingView`), outside the pane, which each list's reach opens there
  // (`headControls`).
  const paneHead = inboxPane(page).or(readingView(page).locator("[data-inbox-more-menu]"));
  // The Inbox's two Snoozes. A row's Snooze is in the head of the pane its row opens.
  const snoozed = seed.snoozes[step] ?? { after: "", bulk: "", row: "" };
  const rowSnooze = listTrigger(paneHead, /^Snooze /);
  const bulkSnooze = listTrigger(
    page.getByRole("toolbar", { name: "Selected rows" }),
    "Snooze selected asks"
  );
  /** Where a reader reads what a Snooze did: how many rows the Inbox's Later band holds, in the
   *  band's own words, `Later (0)` while there is no band. Which of the two the Inbox shows is
   *  read once its list has settled on one of them (`settledState`): the band, or the list drawn
   *  with no band in it. Below the reading column's width a row's Snooze is picked in the reading
   *  view, which stands in the list's place and keeps the list mounted and hidden until the
   *  reader goes back to it: while the view shows, the band is read in that hidden list, the
   *  count the reader finds there on going back. Its words are read until two reads a poll apart
   *  agree (`settledValue`), with no band reading `Later (0)`. */
  const later = async () => {
    const band = page.getByRole("button", { name: /^Later \(\d+\)/ });
    const shown = await settledState("the Inbox's Later band", [
      ["band", band],
      ["no band", inboxList(page).filter({ hasNot: band })],
      ["reading view", readingView(page)],
    ]);
    if (shown === "no band") return "Later (0)";
    if (shown === "band") {
      return /Later \(\d+\)/.exec((await band.innerText()).replace(/\s+/g, " "))?.[0] ?? "";
    }
    return settledValue("the Inbox's Later band in the hidden list", async () => {
      const words = await inboxList(page)
        .getByRole("button", { includeHidden: true, name: /^Later \(\d+\)/ })
        .allTextContents();
      return /Later \(\d+\)/.exec(words.join(" ").replace(/\s+/g, " "))?.[0] ?? "Later (0)";
    });
  };
  // Each Snooze pick defers one more question, two at each width, so Later counts one more.
  const laterAfter = (picks: number) => new RegExp(`^Later \\(${2 * step + picks}\\)$`);
  const mode = listTrigger(page.getByRole("region", { name: "Broadcast" }), "Delivery mode");
  const [modeWord, modeOption] = step === 0 ? ["asi", "Aside"] : ["sen", "Send"];
  const rowsPerPage = listTrigger(control(main, CONTROL.pager), "Rows per page");
  const [sizeWord, sizeOption] = step === 0 ? ["250", "250 per page"] : ["100", "100 per page"];
  // The priority of the width's own issue, which the List's row, the Board's card and the
  // Inbox's question pick in turn: P3 to P1, P1 to P2, then P2 to P0. The Inbox draws a
  // question's priority in the head of the pane its row opens, for the row picked: the reading
  // column's, or below its width the reading view's.
  const prioritized = seed.priorities[step] ?? { ask: "", issue: "" };
  const priorityOf = (scope: Locator) => listTrigger(scope, `Priority of ${prioritized.issue}`);
  const listPriority = priorityOf(main.locator(`[data-issue-row="${prioritized.issue}"]`));
  const cardPriority = priorityOf(main.locator(`[data-board-card="${prioritized.issue}"]`));
  const inboxPriority = priorityOf(paneHead);
  // The Delivery page over the fixture's custom range, so the Window starts on Custom range….
  const deliveryPage = `/delivery?${DELIVERY_WINDOW}&mode=list`;
  const deliveryWindow = listTrigger(main, "Window");
  const [windowWord, windowOption] = step === 0 ? ["84", "Last 84 days"] : ["14", "Last 14 days"];
  const colorBy = listTrigger(main, "Color merges by");
  const [colorWord, colorOption] = step === 0 ? ["prio", "Priority"] : ["comp", "Component"];
  return [
    {
      name: "the search bar's Project",
      reach: async () => {
        await navigateInApp(page, "/");
        await expect(page.locator("[data-inbox-row]").first()).toBeVisible();
        await page.locator("body").focus();
        await page.keyboard.press(`${await modKey(page)}+k`);
        await expect(palette).toBeVisible();
        await openFilterPanel(page, palette);
      },
      trigger: project,
      value: chip("Project"),
      word: "op",
      left: ["OPS"],
      picked: /^Remove Project OPS filter$/,
      // A pick takes the list's control out of the panel, which hands the focus to the control
      // now at its place, as the shared controls' focus row reads it.
      focusAfterPick: status,
    },
    {
      name: "the search bar's Status",
      trigger: status,
      value: chip("Status"),
      word: "prog",
      left: ["In progress"],
      picked: /^Remove Status In progress filter$/,
      // The control now at its place is the Author box, which takes typed text, so the hand-off
      // passes over the box to the control before it: the chip the pick put at the top of the
      // panel, which lists each narrowing that is on (R8).
      focusAfterPick: filters.getByRole("button", {
        exact: true,
        name: "Remove Status In progress filter",
      }),
    },
    {
      name: "the List's Move to epic",
      reach: async () => {
        await openIssuesTab(page, "CORE", "List");
        await main.getByRole("checkbox", { exact: true, name: `Select ${seed.member}` }).check();
      },
      trigger: moveTo,
      value: shown(moveTo),
      word: "mirr",
      left: ["Mirror epic"],
      picked: /^Mirror epic$/,
    },
    {
      name: "an epic's Merge into another epic",
      reach: async () => {
        await navigateInApp(page, "/projects/CORE/issues?group=epic");
        await page
          .getByRole("row")
          .filter({ has: page.getByRole("button", { name: /Lease epic/ }) })
          .getByRole("button", { name: "Epic actions ▾" })
          .click();
      },
      trigger: mergeInto,
      value: shown(mergeInto),
      word: "ledg",
      left: ["Ledger epic"],
      picked: /^Ledger epic$/,
    },
    {
      name: "the List's Rows per page",
      reach: async () => {
        await openIssuesTab(page, "CORE", "List");
      },
      trigger: rowsPerPage,
      value: shown(rowsPerPage),
      word: sizeWord,
      left: [sizeOption],
      picked: new RegExp(`^${sizeOption}$`),
    },
    {
      name: "the List's Priority of a row",
      trigger: listPriority,
      value: shown(listPriority),
      word: "p1",
      left: ["P1"],
      picked: /^P1$/,
    },
    {
      name: "the Board's Priority of a card",
      reach: async () => {
        await openIssuesTab(page, "CORE", "Board");
        await setBoardLanes(page, "hidden");
      },
      trigger: cardPriority,
      value: shown(cardPriority),
      word: "p2",
      left: ["P2"],
      picked: /^P2$/,
    },
    {
      // Every person's questions, so the question stays listed once it waits on bob. Its list is
      // on its card, in the pane its row opens: the reading column's, or below its width the
      // reading view's.
      name: "the Inbox's Hand this question to",
      reach: async () => {
        await navigateInApp(page, "/?assignee=everyone");
        await selectRow(page, question);
      },
      trigger: handOn,
      value: shown(handOn),
      word: "bo",
      // The list heads its people with Nobody, the row no pick takes, which "bo" leaves too.
      left: ["Nobody", "bob"],
      picked: /^Asked of bob$/,
    },
    {
      // The reader's own questions, newest first. The row's question is picked first, so the
      // head of its pane draws its Snooze.
      name: "the Inbox's Snooze of a row",
      reach: async () => {
        await navigateInApp(page, "/");
        await expect(inboxRow(page, snoozed.row)).toBeVisible();
        await selectRow(page, snoozed.row);
        await headControls(page);
      },
      trigger: rowSnooze,
      value: later,
      word: "tom",
      left: ["Tomorrow"],
      picked: laterAfter(1),
      // The pick takes the row away once its write lands. With the reading column the focus goes
      // to the column's own stop; below its width the pick is the reading view's, which reads the
      // next row once the write lands, and the row reads no focus after it.
      focusAfterPick: hasReadingPane(page) ? paneScroller(page) : null,
    },
    {
      // The marks the bar acts on are put on the list's rows. Below the reading column's width
      // the row's Snooze above was picked in the reading view, which stays open on the next row
      // in the list's place, so the reader goes back to the list first.
      name: "the Inbox's Snooze selected asks",
      reach: async () => {
        await backToList(page);
        await inboxRow(page, snoozed.bulk).getByRole("checkbox").first().check();
      },
      trigger: bulkSnooze,
      value: later,
      word: "week",
      left: ["Next week"],
      picked: laterAfter(2),
      // The bar goes with the row it deferred, and R8 hands the focus to the row of the item
      // after it, the row that moves up into its place.
      focusAfterPick: inboxRow(page, snoozed.after),
    },
    {
      // The reader's own questions; the question is picked first, so the head of its pane draws
      // its priority.
      name: "the Inbox's Priority of a question",
      reach: async () => {
        await navigateInApp(page, "/");
        await expect(inboxRow(page, prioritized.ask)).toBeVisible();
        await selectRow(page, prioritized.ask);
        await headControls(page);
      },
      trigger: inboxPriority,
      value: shown(inboxPriority),
      word: "p0",
      left: ["P0"],
      picked: /^P0$/,
    },
    {
      name: "the Agents composer's Issue",
      reach: async () => {
        await navigateInApp(page, "/agents");
        const toggle = agent.locator("[data-agent-toggle]");
        await expect(toggle).toBeVisible();
        if ((await expandedState("the agent row", toggle)) === "shut") await toggle.click();
      },
      trigger: issue,
      value: shown(issue),
      word: issueWord,
      left: [issueOption],
      picked: new RegExp(`^Issue: ${issueKey}$`),
      // The architect's ruling: a pick hands the reader to the message it addresses, and Escape
      // is one level out, to the row.
      focusAfterPick: agent.getByRole("textbox", { name: "Comment" }),
      focusAfterEscape: agent,
    },
    {
      // The broadcast composer opens with a session ticked for it.
      name: "the Agents page's Delivery mode",
      reach: async () => {
        await navigateInApp(page, "/agents");
        await main
          .getByRole("checkbox", { name: /^Select .* for broadcast$/ })
          .first()
          .check();
      },
      trigger: mode,
      value: shown(mode),
      word: modeWord,
      left: [modeOption],
      picked: new RegExp(`^${modeOption}$`),
    },
    {
      name: "the Spec tab's Version",
      reach: async () => {
        await navigateInApp(page, `/issues/${seed.documented}/spec`);
      },
      trigger: version,
      value: shown(version),
      word: "version 1",
      left: [versionOne],
      picked: versionOne,
    },
    {
      // From starts on the older version and To on the newer, so each word picks the other.
      name: "a document page's compare From",
      reach: async () => {
        await navigateInApp(page, notesPage);
        // The editor draws the document's text after the page has drawn the rest, and that text
        // is above the compare: in Firefox at 1440 a press made while it was still to come
        // opened nothing, and the trace's next snapshot held the text the press came before.
        await expect(documentEditor(page)).toContainText("seven leases");
        await expect(connectedDot(page)).toHaveText("connected");
        await compare.getByRole("button", { name: "Show comparison" }).click();
        await expect(compare.getByRole("button", { name: "Hide comparison" })).toBeVisible();
      },
      trigger: from,
      value: shown(from),
      word: "version 2",
      left: [versionTwo],
      picked: versionTwo,
    },
    {
      name: "a document page's compare To",
      trigger: to,
      value: shown(to),
      word: "version 1",
      left: [versionOne],
      picked: versionOne,
    },
    {
      // Last on the page, since its pick leaves the page on a past version.
      name: "a document page's Version",
      trigger: version,
      value: shown(version),
      word: "version 1",
      left: [versionOne],
      picked: versionOne,
    },
    {
      name: "the issue header's Assignee",
      reach: async () => {
        await navigateInApp(page, `/issues/${seed.header}`);
      },
      trigger: assignee,
      value: shown(assignee),
      word: personWord,
      left: [person],
      picked: new RegExp(`^${person}$`),
    },
    {
      // The trigger's visible text is the badge; its description is outside the trigger.
      name: "the issue header's Repository",
      // The list is the value of the Repository row of the header's Details, which the reader
      // opens, on the issue the Assignee's list was read on.
      reach: async () => {
        await openIssueDetails(page);
      },
      trigger: repository,
      value: async () => (await repository.innerText()).trim(),
      word: repositoryWord,
      left: repositoryLeft,
      picked: repositoryPicked,
    },
    {
      // Opened with `c` over the issue page, whose project it starts on, and read once its title
      // has the focus the dialog gives it on opening. The focus is taken off the list read before
      // this one first: a character typed on a list's closed trigger is the list's search, so `c`
      // pressed on it opens that list rather than the dialog (`MultiSelect`).
      name: "the Create issue dialog's Project",
      reach: async () => {
        await page.evaluate(() => (document.activeElement as HTMLElement | null)?.blur());
        await page.keyboard.press("c");
        await expect(createIssueDialog.getByRole("textbox", { name: "Title" })).toBeFocused();
      },
      trigger: dialogProject,
      value: shown(dialogProject),
      word: "op",
      left: ["OPS · Ops"],
      picked: /^OPS · Ops$/,
    },
    {
      // A project's own list, read once the defaults are: until then it is disabled and shows
      // that they are loading.
      name: "the Settings page's Default assignee of OPS",
      reach: async () => {
        // The list before this one leaves the Create issue dialog open, and a route change, unlike
        // a load, keeps the shell's open dialog: close it first.
        await page.keyboard.press("Escape");
        await expect(createIssueDialog).toHaveCount(0);
        await navigateInApp(page, "/settings");
        await expect(opsDefault).toBeEnabled();
      },
      trigger: opsDefault,
      value: shown(opsDefault),
      word: personWord,
      left: [person],
      picked: new RegExp(`^${person}$`),
    },
    {
      // The New project form's, which starts on the viewer, alice, at each visit to the page.
      name: "the Settings page's New project Default assignee",
      trigger: newProjectDefault,
      value: shown(newProjectDefault),
      word: personWord,
      left: [person],
      picked: new RegExp(`^${person}$`),
    },
    {
      name: "the Settings page's Source project",
      trigger: sourceProject,
      value: shown(sourceProject),
      word: "op",
      left: ["OPS · Ops"],
      picked: /^OPS · Ops$/,
    },
    {
      name: "the Delivery page's Window",
      reach: async () => {
        await navigateInApp(page, deliveryPage);
      },
      trigger: deliveryWindow,
      value: shown(deliveryWindow),
      word: windowWord,
      left: [windowOption],
      picked: new RegExp(`^${windowOption}$`),
    },
    {
      // Read over the fixture's range again, which draws its merges and the list beside them.
      name: "the Delivery page's Color merges by",
      reach: async () => {
        await navigateInApp(page, deliveryPage);
      },
      trigger: colorBy,
      value: shown(colorBy),
      word: colorWord,
      left: [colorOption],
      picked: new RegExp(`^${colorOption}$`),
    },
  ];
}

// SLOW(>=2s): twenty-six lists on nine pages, each list opened three times at each of two widths.
// R3: "Every list of options a reader picks from holds a text box that narrows the options."
// The row covers the twenty-five single picks of the shared list (`components/MultiSelect.tsx`),
// the lists whose options grow with the project among them: the search bar's Project and Status,
// the List's Move to epic and Rows per page (`Pager`), an epic's Merge into another epic, the
// priority of a List row, a Board card and an Inbox question (`PriorityControl`), the Inbox's
// Hand this question to (`AskHandOn`), a row's Snooze (`SnoozeControl`) and the selection bar's
// Snooze selected asks (`Inbox`), the Agents composer's Issue, the Agents page's Delivery mode
// (`BroadcastComposer`), the Spec tab's Version (`SpecToolbar`), a document page's Version
// (`ArtifactHeader`) and its compare From and To (`ArtifactDetails`), the issue header's Assignee
// (`AssigneeControl`) and Repository (`RepoControl`),
// the Create issue dialog's Project (`CreateIssueDialog`), the Settings page's Default assignee
// of a project and the New project form's Default assignee (`ProjectsSection`), and its Source
// project (`ProjectSelect`), and the Delivery page's Window (`WindowControl`) and
// Color merges by (`DeliveryPage`), and, in multi-pick mode, the issue header's Edit priorities
// (`IssuePriorityLine`). The issue header's Status is the shared single pick too
// (20f534c5); this row does not open it, and its own unit cases hold its text box
// (`features/issue/IssuePage.test.tsx`, `features/issue/issue-writes.test.tsx`). At each width
// each list is
// opened from its trigger: exactly one text box is in the list's own panel - at 390 an `input` of
// 16 px, the size `styles.css` gives every input below 1280 px and under which iOS Safari zooms
// the page onto the box - the option a typed word leaves is not the value the list starts on, the
// word leaves only the options it matches, Escape picks nothing and changes no value, Tab out of
// the text box (Shift+Tab at the second width) picks nothing and leaves the reader on the
// trigger, `?` pressed then on the closed trigger opens the list with `?` in its text box and no
// Keyboard shortcuts, since a character typed on a closed trigger is the list's search
// (`MultiSelect`), and Enter picks the option the word left - the trigger shows it with the focus
// back on it, or where the pick takes the trigger away the panel hands the focus on. A Snooze's
// pick shows in the Inbox's Later band, which holds one more row once the write lands; at 390 a
// row's Snooze is picked in the reading view (INFRA-5200), which hides the list, and the band is
// read in the list it keeps mounted. The selection bar's Snooze, whose marks are put on the
// list's rows, hands the reader on to the row of the item after the one it deferred (R8), the
// row now at the deferred row's place, which takes the focus itself; a row's Snooze, with the
// reading column drawn, hands it to the column's own stop; at 390 the row reads none.
// A list that holds no text box is named and the row goes on, so one run names every such list.
// WebKit: opening Hand on focuses the shared list's text box; typing narrows its listbox to Nobody
// and bob, Tab and Escape leave the value alone, and Enter picks the person. The other lists use
// the same component. Firefox keeps the cheaper keyboard checks in `keyboard-agents-picker` and
// the Tab and Escape panel row: this full sweep took 2.1 min per engine in run 44206548149.
test("every list of options a reader picks from holds a text box that narrows it, at 1440 and 390 @webkit", async ({
  page,
}) => {
  // Pages after the first are reached by route change (`navigateInApp`), not a load: a load at each
  // reach spent 40.1 s on WebKit in a two-core issue pod against 24.0 s on Chromium, and with route
  // changes the row took 119 to 123 s on WebKit and 72 to 73 s on Chromium there.
  test.setTimeout(360_000);
  const seed = await seedPickLists();
  /** The lists the row could not read: no trigger, a trigger that names no list of its own, or
   *  a list holding other than one text box. */
  const missing: string[] = [];
  /** The closed triggers a page's single key acted through. */
  const keyed: string[] = [];
  const shortcuts = page.getByRole("dialog", { name: "Keyboard shortcuts" });
  /** Opens `list` from its trigger and answers the options of its own panel, once the focus is
   *  in that panel's one text box; or records why not, and shuts what the press opened. */
  const open = async (
    list: Pick<PickList, "trigger">,
    at: string
  ): Promise<Locator | undefined> => {
    await list.trigger.click();
    const named = await expect(list.trigger)
      .toHaveAttribute("aria-controls", /\S/)
      .then(
        () => true,
        () => false
      );
    if (named) {
      const panel = listOf(list.trigger);
      await expect(panel, `${at}: the list its trigger names is not drawn`).toBeVisible();
      const box = panel.locator(TEXT_BOXES);
      // The panel was waited for above, and the shared list draws its text box in the panel's
      // own render, so how many it draws is the count this row records.
      const boxes = await box.count();
      if (boxes === 1) {
        await expect(box, `${at}: the open list left the focus outside its text box`).toBeFocused();
        if ((page.viewportSize()?.width ?? Number.POSITIVE_INFINITY) < 1280) {
          expect(
            await box.evaluate((node) => `${node.tagName} ${getComputedStyle(node).fontSize}`),
            `${at}: the list's text box is not an input of 16 px`
          ).toBe("INPUT 16px");
        }
        // A row that takes the typed text as it is (the Repository list's `Use "…"`, a single
        // pick's `onCreate`, drawn with a leading `+`) is no option the list holds.
        return panel.getByRole("option").filter({ hasNotText: /^\+/ });
      }
      missing.push(`${at}: the list its trigger opens holds ${boxes} text boxes, not one`);
    } else {
      missing.push(`${at}: its trigger names no list of its own once pressed`);
    }
    await page.keyboard.press("Escape");
    return undefined;
  };
  await page.goto("/");

  for (const [step, size] of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ].entries()) {
    await page.setViewportSize(size);
    for (const list of pickLists(page, seed, step)) {
      const at = `${list.name} at ${size.width}x${size.height}`;
      await list.reach?.();
      const drawn = await expect(list.trigger)
        .toBeVisible()
        .then(
          () => true,
          () => false
        );
      if (!drawn) {
        missing.push(`${at}: no control opens the list`);
        continue;
      }
      // A trigger says its list is loading until the read of its options lands: read before then,
      // the value the row compares each later read with would be one no press of the reader's gave.
      await expect
        .poll(() => list.value(), { message: `${at}: the list's options never loaded` })
        .not.toMatch(/^Loading/);
      const before = await list.value();
      expect(
        before,
        `${at}: the list starts on the option "${list.word}" leaves, so no pick could change it`
      ).not.toMatch(list.picked);

      // The word makes an option other than the value the active one, and Escape picks nothing.
      const escaped = await open(list, at);
      if (escaped === undefined) continue;
      await expect
        .poll(() => escaped.count(), {
          message: `${at}: the list holds no option "${list.word}" does not match`,
        })
        .toBeGreaterThan(list.left.length);
      await page.keyboard.type(list.word);
      await expect(escaped, `${at}: "${list.word}" left other options than its own`).toHaveText(
        list.left
      );
      await page.keyboard.press("Escape");
      await expect(list.trigger, `${at}: Escape left the list open`).toHaveAttribute(
        "aria-expanded",
        "false"
      );
      await expect(
        list.focusAfterEscape ?? list.trigger,
        `${at}: Escape left the focus elsewhere`
      ).toBeFocused();
      expect(await list.value(), `${at}: Escape changed the list's value`).toBe(before);

      // Tab out of the text box, or Shift+Tab, picks nothing and leaves the reader on the trigger.
      const tab = step === 0 ? "Tab" : "Shift+Tab";
      const tabbed = await open(list, at);
      if (tabbed === undefined) continue;
      await page.keyboard.press(tab);
      await expect(list.trigger, `${at}: ${tab} left the list open`).toHaveAttribute(
        "aria-expanded",
        "false"
      );
      await expect(list.trigger, `${at}: ${tab} left the focus elsewhere`).toBeFocused();
      expect(await list.value(), `${at}: ${tab} changed the list's value`).toBe(before);

      // A single key of the page, pressed on the closed trigger, is the list's: it opens the list
      // with that character in its text box, and the shell's `?` opens no Keyboard shortcuts.
      await page.keyboard.press("?");
      await nextFrames(page);
      // One read after the press's frames is the answer: the shell draws Keyboard shortcuts in
      // the render the key's binding starts, which nextFrames has let run.
      if ((await shortcuts.count()) > 0) {
        keyed.push(`${at}: ? on the closed trigger opened the Keyboard shortcuts`);
        await page.keyboard.press("Escape");
        await expect(shortcuts, `${at}: Escape left the Keyboard shortcuts open`).toHaveCount(0);
        await list.trigger.focus();
      } else {
        const typed = listOf(list.trigger).locator(TEXT_BOXES);
        await expect(
          typed,
          `${at}: ? on the closed trigger is not in its list's text box`
        ).toHaveValue("?");
        await expect(
          typed,
          `${at}: ? on the closed trigger left the focus off its list`
        ).toBeFocused();
        await page.keyboard.press("Escape");
        await expect(list.trigger, `${at}: Escape left the list ? opened open`).toHaveAttribute(
          "aria-expanded",
          "false"
        );
        expect(await list.value(), `${at}: ? and Escape changed the list's value`).toBe(before);
      }

      // Enter picks the option the word left.
      const entered = await open(list, at);
      if (entered === undefined) continue;
      await page.keyboard.type(list.word);
      await expect(entered, `${at}: "${list.word}" left other options than its own`).toHaveText(
        list.left
      );
      await page.keyboard.press("Enter");
      await expect
        .poll(list.value, { message: `${at}: Enter did not pick the option "${list.word}" left` })
        .toMatch(list.picked);
      if (list.focusAfterPick !== null) {
        await expect(
          list.focusAfterPick ?? list.trigger,
          `${at}: the pick left the focus elsewhere`
        ).toBeFocused();
      }
    }
    // The issue header's Edit priorities (main's #4316) is the shared list in multi-pick mode:
    // its trigger stays `+`, Enter toggles the narrowed priority in the draft, and closing saves.
    const at = `the issue header's Edit priorities at ${size.width}x${size.height}`;
    const [priorityWord, priorityOption] =
      step === 0
        ? ["queue", /^#\d+ Cut the review queue$/]
        : ["ledger", /^#\d+ Retire the old ledger$/];
    await navigateInApp(page, `/issues/${seed.header}`);
    // Edit priorities and the chips are the Advances row of the header's Details.
    await openIssueDetails(page);
    const header = page.getByTestId("issue-header");
    const editPriorities = header.getByRole("button", { exact: true, name: "Edit priorities" });
    const chipLink = header.getByRole("link", { name: priorityOption });
    const drawn = await expect(editPriorities)
      .toBeVisible()
      .then(
        () => true,
        () => false
      );
    if (!drawn) {
      missing.push(`${at}: no control opens the list`);
    } else {
      await expect(chipLink, `${at}: the priority is already on the issue`).toHaveCount(0);
      const escaped = await open({ trigger: editPriorities }, at);
      if (escaped !== undefined) {
        await expect
          .poll(() => escaped.count(), {
            message: `${at}: the list holds no option "${priorityWord}" does not match`,
          })
          .toBeGreaterThan(1);
        await page.keyboard.type(priorityWord);
        await expect(
          escaped,
          `${at}: "${priorityWord}" left other options than its own`
        ).toHaveText([priorityOption]);
        await page.keyboard.press("Escape");
        await expect(editPriorities, `${at}: Escape left the list open`).toHaveAttribute(
          "aria-expanded",
          "false"
        );
        await expect(editPriorities, `${at}: Escape left the focus elsewhere`).toBeFocused();
        await expect(chipLink, `${at}: Escape added a priority`).toHaveCount(0);

        const tab = step === 0 ? "Tab" : "Shift+Tab";
        const tabbed = await open({ trigger: editPriorities }, at);
        if (tabbed !== undefined) {
          await page.keyboard.press(tab);
          await expect(editPriorities, `${at}: ${tab} left the list open`).toHaveAttribute(
            "aria-expanded",
            "false"
          );
          await expect(editPriorities, `${at}: ${tab} left the focus elsewhere`).toBeFocused();
          await expect(chipLink, `${at}: ${tab} added a priority`).toHaveCount(0);
        }

        await page.keyboard.press("?");
        const typed = listOf(editPriorities).locator(TEXT_BOXES);
        const opened = await settledState(`${at} after ?`, [
          ["shortcuts", shortcuts],
          ["list", typed],
        ]);
        if (opened === "shortcuts") {
          keyed.push(`${at}: ? on the closed trigger opened the Keyboard shortcuts`);
          await page.keyboard.press("Escape");
          await expect(shortcuts, `${at}: Escape left the Keyboard shortcuts open`).toHaveCount(0);
          await editPriorities.focus();
        } else {
          await expect(
            typed,
            `${at}: ? on the closed trigger is not in its list's text box`
          ).toHaveValue("?");
          await expect(
            typed,
            `${at}: ? on the closed trigger left the focus off its list`
          ).toBeFocused();
          await page.keyboard.press("Escape");
          await expect(editPriorities, `${at}: Escape left the list ? opened open`).toHaveAttribute(
            "aria-expanded",
            "false"
          );
          await expect(chipLink, `${at}: ? and Escape added a priority`).toHaveCount(0);
        }

        const entered = await open({ trigger: editPriorities }, at);
        if (entered !== undefined) {
          await page.keyboard.type(priorityWord);
          await expect(
            entered,
            `${at}: "${priorityWord}" left other options than its own`
          ).toHaveText([priorityOption]);
          await page.keyboard.press("Enter");
          await expect(
            entered.first(),
            `${at}: Enter did not tick the option "${priorityWord}" left`
          ).toHaveAttribute("aria-selected", "true");
          await page.keyboard.press("Escape");
          await expect(
            editPriorities,
            `${at}: Escape left the list open after pick`
          ).toHaveAttribute("aria-expanded", "false");
          await expect(editPriorities, `${at}: closing left the focus elsewhere`).toBeFocused();
          await expect(chipLink, `${at}: closing did not save the ticked priority`).toBeVisible();
        }
      }
    }
  }
  expect(missing, missing.join("; ")).toEqual([]);
  expect(keyed, keyed.join("; ")).toEqual([]);
});

/** A title wider than any list's trigger is at 1024x768, given to an epic and a named version,
 *  each of which a list then picks. */
const LONG_TITLE =
  "Retire the ledger mirror and hand every lease it still holds to the regional daemons";

/** What is wrong with how a list's trigger draws a value longer than it: the element the value's
 *  text is in has to be the box that cuts it (its `scrollWidth` past its `clientWidth`) and end
 *  it in an ellipsis, and the trigger's chevron has to be drawn whole, 16 px wide, at the end of
 *  the trigger's content box. A value that fits is named, since then the read shows nothing. The
 *  chevron turns back over `transition-transform` as the list closes, and a box read while it
 *  turns is wider than the chevron (CI read 17.5 to 21 px), so the read waits for the trigger's
 *  own animations to end first. */
function longValueDrawing(trigger: Locator): Promise<string[]> {
  return trigger.evaluate(async (node) => {
    await Promise.all(node.getAnimations({ subtree: true }).map((animation) => animation.finished));
    const walker = document.createTreeWalker(node, NodeFilter.SHOW_TEXT);
    let text = walker.nextNode();
    while (text !== null && (text.textContent ?? "").trim() === "") text = walker.nextNode();
    const holder = text?.parentElement;
    if (text === null || holder === null || holder === undefined) return ["it holds no text"];
    const style = getComputedStyle(node);
    const box = node.getBoundingClientRect();
    const contentRight =
      box.right - Number.parseFloat(style.borderRightWidth) - Number.parseFloat(style.paddingRight);
    const room =
      node.clientWidth -
      Number.parseFloat(style.paddingLeft) -
      Number.parseFloat(style.paddingRight);
    const range = document.createRange();
    range.selectNodeContents(text);
    const width = range.getBoundingClientRect().width;
    if (width <= room) {
      return [`its value is ${Math.round(width)} px wide, which fits its ${Math.round(room)} px`];
    }
    const wrong: string[] = [];
    const element = `the value's own element, a ${holder.tagName.toLowerCase()}`;
    if (!(holder.scrollWidth > holder.clientWidth)) {
      wrong.push(
        `${element}, is as wide as the value, so a box around it cuts it with no ellipsis`
      );
    }
    const ending = getComputedStyle(holder).textOverflow;
    if (ending !== "ellipsis") wrong.push(`${element}, ends it in "${ending}", not an ellipsis`);
    const chevron = node.querySelector("svg");
    if (chevron === null) {
      wrong.push("it draws no chevron");
    } else {
      const own = chevron.getBoundingClientRect();
      if (Math.abs(own.width - 16) > 0.5 || Math.abs(own.right - contentRight) > 1) {
        wrong.push(
          `its chevron is ${own.width} px wide at ${Math.round(own.left)}-${Math.round(own.right)} px, not whole at the trigger's end, ${Math.round(contentRight)} px`
        );
      }
    }
    return wrong;
  });
}

// SLOW(>=2s): three pages and a document version, four lists each picked from at 1024x768.
// INFRA-3135, round 12: below 1280 px `styles.css` makes every button a flex box, whose own text
// ends in no ellipsis (`TruncatedText`), so a list's trigger cut a long picked value mid-word; no
// trigger showed that it opens a list, as a `<select>`'s arrow did. At 1024x768, between `md`
// and `xl`, three lists of the shared list (`components/MultiSelect.tsx`) each pick a value
// longer than their trigger - the List's Move to epic, an epic's Merge into another epic, and
// the Spec tab's Version: the element holding the value cuts it and ends it in an ellipsis, and
// the chevron is whole at the trigger's end. (Priority to advance became the fixed `+` multi-pick
// Edit priorities trigger in main's #4316, which displays no picked title and has no chevron.)
test("a picked value too long for its list's trigger ends in an ellipsis before a whole chevron, at 1024x768", async ({
  page,
}) => {
  await page.setViewportSize({ height: 768, width: 1024 });
  await createProject({ key: "CORE", name: "Core" });
  const longEpic = await createIssue({ project: "CORE", title: LONG_TITLE });
  const shortEpic = await createIssue({ project: "CORE", title: "Short epic" });
  for (const epic of [longEpic, shortEpic]) await patchIssue(epic.key, { labels: ["epic"] });
  const member = await createIssue({
    project: "CORE",
    parent: shortEpic.key,
    title: "Handover step",
  });
  const documented = await createIssue({
    project: "CORE",
    spec: "The lease passes at noon.\n",
    title: "Lease handover",
  });
  await createNamedVersion(documented.primary_artifact_id, LONG_TITLE);
  const wrong: string[] = [];
  /** Opens `trigger`'s list, types `word`, and takes the one option the word leaves with Enter. */
  const pick = async (trigger: Locator, word: string) => {
    await trigger.click();
    await expect(listOf(trigger).getByRole("combobox")).toBeFocused();
    await page.keyboard.type(word);
    await expect(listOf(trigger).getByRole("option")).toHaveCount(1);
    await page.keyboard.press("Enter");
    await expect(trigger).toHaveAttribute("aria-expanded", "false");
  };
  /** Records what is wrong with how `trigger` draws the long value just picked. */
  const read = async (name: string, trigger: Locator) => {
    await expect(trigger, `${name} does not show the value picked`).toContainText(LONG_TITLE);
    // The value was waited for above, and `longValueDrawing` waits out the trigger's animations
    // before it measures, so the drawing read is the settled one.
    for (const what of await longValueDrawing(trigger)) wrong.push(`${name}: ${what}`);
  };

  await openIssuesTab(page, "CORE", "List");
  await page
    .getByTestId("main-content")
    .getByRole("checkbox", { exact: true, name: `Select ${member.key}` })
    .check();
  const moveTo = listTrigger(page, "Move to epic");
  await pick(moveTo, "regional");
  await read("the List's Move to epic", moveTo);

  await page.goto("/projects/CORE/issues?group=epic");
  await page
    .getByRole("row")
    .filter({ has: page.getByRole("button", { name: /Short epic/ }) })
    .getByRole("button", { name: "Epic actions ▾" })
    .click();
  const mergeInto = listTrigger(page, "Merge into another epic");
  await pick(mergeInto, "regional");
  await read("an epic's Merge into another epic", mergeInto);

  await page.goto(`/issues/${documented.key}/spec`);
  const version = listTrigger(page, "Version");
  await pick(version, "regional");
  await read("the Spec tab's Version", version);
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): one issue page at two widths, Edit priorities opened and dismissed four times.
// INFRA-3135, round 13 (the tester's, rewritten in round 28 after main's #4316 replaced the
// inline Add a priority form with the Edit priorities multi-pick trigger): pressing Edit
// priorities opens its list wholly in view with the focus in its Priority to advance text box,
// and Escape closes the list and gives the focus back to the trigger. Escape unmounts the
// portalled list while its text box holds the focus, for which Firefox and WebKit fire no
// `focusout`: the clause of the `webkit` and `firefox` projects that names the page-own focus row
// (e2e/README.md, "The Playwright configuration"). By a press of Enter and by a click, at 1440 and
// 390: the panel stands whole in the window, its text box holds the focus, and Escape returns it to
// the trigger.
test("Edit priorities opens its list in view with the focus in its text box, and Escape gives the focus back, at 1440 and 390 @firefox @webkit", async ({
  page,
}) => {
  test.setTimeout(120_000);
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Harbour crane" });
  await createPriority({ owner: "alice", title: "Ship the daemon" });
  const wrong: string[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);
    for (const press of ["Enter", "click"] as const) {
      const at = `${size.width}x${size.height}, by ${press}`;
      await page.goto(`/issues/${issue.key}`);
      // Edit priorities is in the Advances row of the header's Details, which the reader opens.
      await openIssueDetails(page);
      const trigger = page
        .getByTestId("issue-header")
        .getByRole("button", { exact: true, name: "Edit priorities" });
      await expect(trigger).toBeVisible();
      if (press === "Enter") {
        await trigger.focus();
        await page.keyboard.press("Enter");
      } else {
        await trigger.click();
      }
      const panel = listOf(trigger);
      await expect(panel, `${at}: Edit priorities opened no list`).toBeVisible();
      const search = panel.getByRole("combobox", { name: "Priority to advance" });
      const focused = await expect(search)
        .toBeFocused()
        .then(
          () => true,
          () => false
        );
      if (!focused) {
        const holder = await page.evaluate(
          () =>
            `${document.activeElement?.tagName.toLowerCase()} "${document.activeElement?.getAttribute("aria-label") ?? document.activeElement?.textContent?.trim().slice(0, 40)}"`
        );
        wrong.push(`${at}: the focus is on ${holder}, not on Priority to advance`);
      }
      const placed = await expect
        .poll(() =>
          panel.evaluate((node) => {
            const box = node.getBoundingClientRect();
            const inWindow =
              box.left >= 0 &&
              box.right <= window.innerWidth &&
              box.top >= 0 &&
              box.bottom <= window.innerHeight;
            return inWindow
              ? "whole"
              : `at ${Math.round(box.left)}-${Math.round(box.right)} x ${Math.round(box.top)}-${Math.round(box.bottom)} px in ${window.innerWidth}x${window.innerHeight}`;
          })
        )
        .toBe("whole")
        .then(
          () => "whole",
          async () =>
            panel.evaluate((node) => {
              const box = node.getBoundingClientRect();
              return `at ${Math.round(box.left)}-${Math.round(box.right)} x ${Math.round(box.top)}-${Math.round(box.bottom)} px in ${window.innerWidth}x${window.innerHeight}`;
            })
        );
      if (placed !== "whole") {
        wrong.push(`${at}: the Priorities list stands ${placed}, out of the window`);
      }
      await page.keyboard.press("Escape");
      await expect(trigger, `${at}: Escape left the list open`).toHaveAttribute(
        "aria-expanded",
        "false"
      );
      const back = await expect(trigger)
        .toBeFocused()
        .then(
          () => true,
          () => false
        );
      if (!back) {
        const holder = await page.evaluate(
          () =>
            `${document.activeElement?.tagName.toLowerCase()} "${document.activeElement?.getAttribute("aria-label") ?? document.activeElement?.textContent?.trim().slice(0, 40)}"`
        );
        wrong.push(`${at}: Escape left the focus on ${holder}, not on Edit priorities`);
      }
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): 39 Inbox rows seeded, and at two widths one thread and then two dismissed deep in
// the list.
// INFRA-3135, round 22 (the tester's, measured in builds Jobs infra-3135-p5-h2 and -p5-b2 at
// da0804df and a1c78223): the Inbox lists 38 asks and comment threads. The reader scrolls a thread
// row to the middle of the list, marks it (and the thread after it) with Space, and presses the
// selection bar's Dismiss with Enter. At da0804df the focus goes to the checkbox of the row after
// the dismissed ones while they are still drawn. As they leave, the list scrolls by their height,
// so that row stays where it stood rather than taking the marked row's place. At 1440 px the
// list's scrollTop drops by 81 to 82 px for one thread and by 162 to 163 px for two. At 390 px
// window.scrollY drops by 470 to 472 px and by 941 to 995 px, and the focused row is left below
// the window. This happened in Chromium, Firefox and WebKit, in 2 of 2 runs each. At a1c78223
// the focus goes to the list's first row, and the list scrolls to its top. The architect's ruling
// of 2026-11-21 06:0xZ (open-items.md, "The selection bar's return"): after a bulk action takes
// away the row marked last, the focus goes to the row that now stands at that row's place when it
// is in sight, else to the nearest row in sight before it, else to the list's own stop, and never
// to the body. That ruling also said the press never scrolls; INFRA-3135's architect's ruling of
// 2026-11-23 11:42Z replaces that rule: the press scrolls by no more than the line that closes
// above the list in its commit, so the landing's row stands
// where the row marked last stood. A focused control taken away, for which Firefox and WebKit
// fire no `focusout`: the clause of the `webkit` and `firefox` projects that names the page-own
// focus row (e2e/README.md, "The Playwright configuration").
// Measure after the marked rows disappear because removing them moves the destination.
// The next row itself takes focus. Measure the scroll from the visible edge, not the root's
// bottom scroll padding, which exists for the page footer.
test("a bulk Dismiss deep in the Inbox's list hands the focus to the row now at the marked row's place, and scrolls by no more than the line that closes above the list and what shows that row whole @firefox @webkit", async ({
  page,
}) => {
  test.setTimeout(180_000);
  await createProject({ key: "CORE", name: "Core" });
  const seedQuestion = async (title: string) => {
    const issue = await createIssue({ project: "CORE", title });
    await createAsk(issue.key, { question: `${title}: what is the rule?` }, SURFACE_SESSION);
  };
  // Written oldest first and listed newest first, so the seven threads stand between the late
  // asks above them and the early asks below them: rows 20 to 26 of 39. The four cases take six
  // of them, so each case's landing is a thread's row.
  for (let index = 0; index < 12; index++) await seedQuestion(`Early ask ${index}`);
  for (let index = 0; index < 7; index++) {
    const issue = await createIssue({ project: "CORE", title: `Thread issue ${index}` });
    await seedCommentThread(issue.key, `Thread ${index}: when does it run?`, "At 03:00.");
  }
  for (let index = 0; index < 20; index++) await seedQuestion(`Late ask ${index}`);
  const list = page.getByTestId("inbox-list");
  const rows = page.locator("[data-inbox-row]");
  const bar = page.getByRole("toolbar", { name: "Selected rows" });
  const inboxRowOf = (id: string) => page.locator(`[data-inbox-row="${id}"]`);
  /** Where the window and the list's box stand, and what holds the focus: its name, the row it
   *  is in, whether it is that row itself, its top, and whether its box is inside the window and
   *  inside the list's box. */
  const landing = () =>
    page.evaluate(() => {
      const frame = document.querySelector<HTMLElement>('[data-testid="inbox-list"]');
      const scrollTop = Math.round(frame?.scrollTop ?? 0);
      const scrollY = Math.round(window.scrollY);
      const focused = document.activeElement;
      if (!(focused instanceof HTMLElement) || focused === document.body) {
        return {
          inSight: false,
          isRow: false,
          name: "the body",
          row: null,
          scrollTop,
          scrollY,
          top: null,
        };
      }
      const own = focused.getBoundingClientRect();
      const clip = frame?.getBoundingClientRect();
      const top = Math.max(0, clip?.top ?? 0);
      const bottom = Math.min(window.innerHeight, clip?.bottom ?? window.innerHeight);
      const label =
        focused instanceof HTMLInputElement || focused instanceof HTMLSelectElement
          ? focused.labels?.[0]?.textContent?.trim()
          : undefined;
      return {
        inSight:
          own.top >= top - 1 &&
          own.bottom <= bottom + 1 &&
          own.left >= -1 &&
          own.right <= window.innerWidth + 1,
        isRow: focused.matches("[data-inbox-row]"),
        name:
          focused.getAttribute("aria-label") ||
          label ||
          focused.textContent?.trim().slice(0, 40) ||
          focused.tagName.toLowerCase(),
        row: focused.closest("[data-inbox-row]")?.getAttribute("data-inbox-row") ?? null,
        scrollTop,
        scrollY,
        top: Math.round(own.top),
      };
    });
  /** Where the list's box stands in the page and whether it is the box that scrolls the rows,
   *  the part of the window the reader sees through it - the visible edges the landing shows a
   *  row whole between (`landNearest`), with no scroll padding - and where a row stands on screen
   *  and how tall it is: the row `id` names, else the row that holds the focus. */
  const rowAndList = (id: string | null) =>
    page.evaluate((rowId) => {
      const frame = document.querySelector('[data-testid="inbox-list"]');
      const row =
        rowId === null
          ? document.activeElement?.closest("[data-inbox-row]")
          : document.querySelector(`[data-inbox-row="${CSS.escape(rowId)}"]`);
      const box = frame?.getBoundingClientRect();
      const { overflowY } = frame === null ? { overflowY: "visible" } : getComputedStyle(frame);
      const listScrolls =
        frame !== null &&
        (overflowY === "auto" || overflowY === "scroll") &&
        frame.scrollHeight > frame.clientHeight;
      const rect = row?.getBoundingClientRect();
      return {
        listScrolls,
        listTop: (box?.top ?? 0) + window.scrollY,
        rowHeight: rect?.height ?? 0,
        rowTop: rect?.top ?? null,
        viewBottom: Math.min(box?.bottom ?? window.innerHeight, window.innerHeight),
        viewTop: Math.max(box?.top ?? 0, 0),
      };
    }, id);
  const wrong: string[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);
    // One thread, then two: each case takes threads the cases before it left in the list.
    for (const count of [1, 2]) {
      const where = `Inbox at ${size.width}x${size.height}, ${count} thread${count === 1 ? "" : "s"} dismissed`;
      await page.goto("/?group=none");
      await expect.poll(() => rows.count()).toBeGreaterThanOrEqual(30);
      // One read of the order: the poll above found the list drawn, and nothing moves it before the marks.
      const order = await rows.evaluateAll((nodes) =>
        nodes.map((node) => node.getAttribute("data-inbox-row") ?? "")
      );
      // The first run of `count` threads at least twelve rows down, with a row after it.
      let first = -1;
      for (let index = 12; first === -1 && index + count < order.length; index++) {
        if (order.slice(index, index + count).every((id) => id.startsWith("reply:"))) first = index;
      }
      expect(first, `${where}: no ${count} threads twelve rows down`).toBeGreaterThanOrEqual(12);
      const marked = order.slice(first, first + count);
      const after = order[first + count] as string;
      const afterName = await inboxRowOf(after)
        .getByRole("checkbox")
        .first()
        .getAttribute("aria-label");
      // The first marked row to the middle of what shows it: the list's own box beside the
      // reading column, else the window.
      await inboxRowOf(marked[0] as string).evaluate((node) => {
        const by = node.getBoundingClientRect().top;
        for (let box = node.parentElement; box !== null; box = box.parentElement) {
          const { overflowY } = getComputedStyle(box);
          if (
            (overflowY === "auto" || overflowY === "scroll") &&
            box.scrollHeight > box.clientHeight
          ) {
            const view = box.getBoundingClientRect();
            box.scrollTop += by - (view.top + view.height * 0.4);
            return;
          }
        }
        window.scrollBy(0, by - window.innerHeight * 0.4);
      });
      await settledScrollTop(list);
      await settledScrollTop(page);
      // The thread listed first is marked last: the row whose place the focus is to take.
      for (const id of [...marked].reverse()) {
        const box = inboxRowOf(id).getByRole("checkbox").first();
        await box.focus();
        await page.keyboard.press("Space");
        await expect(box).toBeChecked();
      }
      await expect(bar).toContainText(`${count} selected`);
      await bar.getByRole("button", { exact: true, name: "Dismiss selected threads" }).focus();
      await nextFrames(page);
      // One instant is the point: where the list and the window stand just before the press.
      const before = await landing();
      // One instant is the point here too: where the row marked last stands on screen and where
      // the list's box stands in the page, just before the press.
      const stood = await rowAndList(marked[0] as string);
      await page.keyboard.press("Enter");
      for (const id of marked) await expect(inboxRowOf(id)).toHaveCount(0);
      await expect(bar).toHaveCount(0);
      // The bar's hand-off and the list's hold of its rows run with the commits that took the
      // rows away, so both are done by now.
      await nextFrames(page);
      await nextFrames(page);
      // One read is the answer: every hand-off of the press has run, and nothing else moves.
      const now = await landing();
      const numbers = `window.scrollY ${before.scrollY} -> ${now.scrollY}, list scrollTop ${before.scrollTop} -> ${now.scrollTop}`;
      if (now.row === null || marked.includes(now.row)) {
        wrong.push(`${where}: the focus is on ${now.name}, in no listed row (${numbers})`);
      } else if (!now.inSight) {
        wrong.push(
          `${where}: the focus is on ${now.name}, out of sight at ${now.top} px in a ${size.height} px window (${numbers})`
        );
      } else if (now.row !== after || !now.isRow) {
        wrong.push(
          `${where}: the focus is on ${now.name}, not on the row of "${afterName}", the row now at the marked row's place (${numbers})`
        );
      }
      // The focused row takes the last marked row's place, or the nearest edge that shows it
      // whole (`nearestEdgeTop`). Only the scroller that shows the row moves for this adjustment.
      // The window also adjusts for any height removed above the list. Below 768 px, Mark all
      // read is in the Inbox options panel, so its removal closes no line in the header.
      // Read the list and focused row after the focus hand-off and scroll finish.
      const placed = await rowAndList(null);
      const closed = stood.listTop - placed.listTop;
      const atPlace =
        stood.rowTop === null
          ? null
          : nearestEdgeTop(stood.rowTop, placed.rowHeight, placed.viewTop, placed.viewBottom);
      if (placed.rowTop === null || atPlace === null || Math.abs(placed.rowTop - atPlace) > 1) {
        wrong.push(
          `${where}: the row of ${now.name} stands at ${placed.rowTop} px, not where the row marked last stood, at ${stood.rowTop} px, nor at the nearest edge that shows it whole there, ${atPlace} px (${numbers})`
        );
      }
      const shown = stood.rowTop === null || atPlace === null ? 0 : stood.rowTop - atPlace;
      const [windowBy, listBy] = placed.listScrolls ? [-closed, shown] : [shown - closed, 0];
      if (
        Math.abs(now.scrollY - before.scrollY - windowBy) > 1 ||
        Math.abs(now.scrollTop - before.scrollTop - listBy) > (listBy === 0 ? 0 : 1)
      ) {
        wrong.push(
          `${where}: the press scrolled by more than the ${Math.round(closed)} px that closed above the list and the ${Math.round(shown)} px that show ${now.name} whole: ${numbers}`
        );
      }
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

/** Predict the landing with `scrollIntoView({ block: "nearest" })` geometry but no scroll padding. */
function nearestEdgeTop(top: number, height: number, viewTop: number, viewBottom: number): number {
  const bottom = top + height;
  const fits = height <= viewBottom - viewTop;
  if ((top >= viewTop && bottom <= viewBottom) || (top < viewTop && bottom > viewBottom)) {
    return top;
  }
  return top < viewTop === fits ? viewTop : viewBottom - height;
}

// SLOW(>=2s): at each of two widths, an epic of ninety issues and an epic of two seeded, each merged
// into another epic from the project List with its close held until the List has drawn the moves.
// INFRA-3135, the architect's census (dispatch://INFRA-3135/comment/329916e9-0496-4bd9-afcf-
// 63d27d2f8d70, item 2), and builds Job infra-3135-m32-p09i-8smhv at 75c2e232, which logged the
// loss in Chromium and WebKit at 1440 and 390, the same each time: on the project List grouped by
// epic, the reader picks another epic in an epic group's Merge into another epic and confirms the
// merge, which hands the focus back to the group's Epic actions. The merge moves the source's
// issues under the target, and the List draws each move as its live update reads the list again,
// so the source's heading line still stands when they have all moved, with the source epic's own
// row under it. The read after the source's close takes that line and that row away together. At
// 75c2e232 the focus then landed above the table's rows, on 'Epic' at 1440 and 'Priority' at 390
// by the architect's count, in Chromium, Firefox and WebKit, never on a heading line: the table's
// hand-off walked back over the main content from the place the line left, over the column head's
// controls, and took no control at that place, since none stood in the lost line. The architect's
// rule: a group's heading line that leaves under the reader's press hands the focus to the heading
// line now at its place among the table's heading lines, at the lost control's place in its own
// line, else to the heading line before it, each only while the reader can see it, else to the
// list's own stop with no scroll.
// The close is held here until the List draws the source epic's own row, which it draws only once
// no issue is under the source, so each run reads the order the probe logged. Two cases, each
// failing at 75c2e232. The source drawn first, with the target's line after it: that line moves up
// into the place, and at 75c2e232 the walk back passed over it, at the place but no line of the
// source's, to the column head, the nearest controls before the place. The source drawn last, with
// the target's line before it: no line stands at the place, and at 75c2e232 the walk back reached
// the controls of the last issue moved under the target first, the nearest before the place.
// At 95febf16 the source drawn last failed at 390 alone, 3 of 3, the same in Chromium and WebKit:
// the focus ended on the page's body. Builds Jobs infra-3135-m33-p09c-l66gj and
// infra-3135-m33-p09d-wqwm8 logged why. Playwright's click scrolled the source's Epic actions into
// view, the page's `scrollY` at 513 and the table's box's `scrollTop` at 20, and the press noted
// them in sight at 347..391 px. The List's draw of the moves - the source's two issues under the
// target's heading line, above the source's line, and the source epic's own row under the
// source's line - then took them 153 px down, to 500..544 px, below the bottom of the table's box
// (-8..392 px), with `scrollY` still 513 and `scrollTop` still 20; the press read that move as the
// reader's scroll out of their sight, and the hand-off moved nothing. The rule: an element the
// press watches counts as scrolled out of the reader's sight only where the window's scroll
// position, or that of a box that clips it, differs from what it was at the last read that found
// it in sight (`focus-place.ts`'s `readSight`), so a move of the page's own draw is handed on.
// Its engines: a focused control taken away with a parent, for which WebKit fires no `focusout`:
// the clause of the `webkit` project that names the page-own focus row (e2e/README.md, "The
// Playwright configuration").
test("an epic group's Merge hands the focus from its Epic actions to the Epic actions of the heading line now at their place once its line goes, or of the line before it where the group was drawn last, never the column head or the body, at 1440 and 390 @webkit", async ({
  page,
}) => {
  test.setTimeout(240_000);
  // The close of the epic `holding` names is held until the row lets it through.
  let holding = "";
  const held: Route[] = [];
  await page.route(/\/api\/v1\/issues\/[^/?]+$/, async (route) => {
    const request = route.request();
    if (
      request.method() !== "PATCH" ||
      holding === "" ||
      new URL(request.url()).pathname !== `/api/v1/issues/${holding}`
    ) {
      return route.fallback();
    }
    held.push(route);
  });
  const headings = page.getByTestId("issues-table-scroll").locator("[data-hand-off-container]");
  const lineOf = (name: string) =>
    page.locator("tr", { has: page.getByRole("link", { exact: true, name }) });
  /** What holds the focus: its name, the epic whose heading line holds it, whether it is in the
   *  table's head, and whether its box lies whole inside the window and the table's box, below the
   *  table's sticky head. */
  const landing = () =>
    page.evaluate(() => {
      const focused = document.activeElement;
      if (!(focused instanceof HTMLElement) || focused === document.body) {
        return { inHead: false, line: null, name: "the body", whole: false };
      }
      const scroller = document.querySelector('[data-testid="issues-table-scroll"]');
      const frame = scroller?.getBoundingClientRect();
      const head = scroller?.querySelector("thead th")?.getBoundingClientRect();
      const own = focused.getBoundingClientRect();
      const top = Math.max(0, frame?.top ?? 0, head?.bottom ?? 0);
      const bottom = Math.min(window.innerHeight, frame?.bottom ?? window.innerHeight);
      const left = Math.max(0, frame?.left ?? 0);
      const right = Math.min(window.innerWidth, frame?.right ?? window.innerWidth);
      return {
        inHead: focused.closest("thead") !== null,
        line:
          focused
            .closest("[data-hand-off-container]")
            ?.querySelector("a[href]")
            ?.textContent?.trim() ?? null,
        name:
          focused.getAttribute("aria-label") ||
          focused.textContent?.trim().slice(0, 40) ||
          focused.tagName.toLowerCase(),
        whole:
          own.top >= top - 1 &&
          own.bottom <= bottom + 1 &&
          own.left >= left - 1 &&
          own.right <= right + 1,
      };
    });
  const wrong: string[] = [];
  for (const [step, size] of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ].entries()) {
    for (const merge of [
      { drawn: "first", issues: 90, prefix: "MF" },
      { drawn: "last", issues: 2, prefix: "ML" },
    ] as const) {
      const where = `project List at ${size.width}x${size.height}, the source drawn ${merge.drawn}`;
      // One project per width and case. The epic made first takes the lower key, and the List
      // draws its group first.
      const key = `${merge.prefix}${step === 0 ? "A" : "B"}`;
      await createProject({ key, name: `Merge ${merge.drawn} ${size.width}` });
      const keys: Record<string, string> = {};
      for (const title of merge.drawn === "first"
        ? ["Table epic", "Other epic"]
        : ["Other epic", "Table epic"]) {
        const epic = await createIssue({ labels: ["epic"], project: key, title });
        keys[title] = epic.key;
      }
      const source = keys["Table epic"] ?? "";
      const target = keys["Other epic"] ?? "";
      for (let batch = 0; batch < merge.issues; batch += 10) {
        await Promise.all(
          Array.from({ length: Math.min(10, merge.issues - batch) }, (_, offset) =>
            createIssue({ parent: source, project: key, title: `Merged row ${batch + offset}` })
          )
        );
      }
      const sourceName = `${source} · Table epic`;
      const targetName = `${target} · Other epic`;
      const sourceLine = lineOf(sourceName);
      const sourceActions = sourceLine.getByRole("button", { name: "Epic actions ▾" });
      await page.setViewportSize(size);
      await page.goto(`/projects/${key}/issues?group=epic`);
      await sourceActions.click();
      await pickFromList(listTrigger(page, "Merge into another epic"), "Other epic");
      await page.getByRole("button", { name: "Merge…" }).click();
      holding = source;
      await page
        .getByRole("dialog", { name: "Merge this epic?" })
        .getByRole("button", { exact: true, name: "Merge" })
        .click();
      await expect(sourceActions, `${where}: the confirm kept no focus there`).toBeFocused();
      // The List draws the source epic's own row once no issue is under it: every move is drawn,
      // and the source's line still stands, ahead of the target's or after it.
      await expect(page.locator(`[data-issue-row="${source}"]`)).toBeAttached({ timeout: 60_000 });
      await expect(headings).toHaveCount(2);
      await expect(headings.nth(merge.drawn === "first" ? 0 : 1)).toContainText(sourceName);
      await expect(headings.nth(merge.drawn === "first" ? 1 : 0)).toContainText(targetName);
      await expect(sourceActions, `${where}: the focus left before the close`).toBeFocused();
      await expect
        .poll(() => held.length, { message: `${where}: the source's close was never sent` })
        .toBeGreaterThan(0);
      holding = "";
      for (const route of held.splice(0)) await route.continue().catch(() => undefined);
      await expect(sourceLine).toHaveCount(0, { timeout: 30_000 });
      await expect(
        page.getByRole("region", { name: "Project issues" }).getByRole("status")
      ).toContainText("Merged “Table epic” into “Other epic”.");
      // The List lets its controls go once the read after the merge has settled.
      await expect(
        lineOf(targetName).getByRole("button", { name: "Epic actions ▾" })
      ).not.toHaveAttribute("aria-disabled", "true");
      await nextFrames(page);
      await nextFrames(page);
      // One read is the answer: the merge and the read after it are over, and nothing moves now.
      const now = await landing();
      const said = `the focus is on ${now.name}${now.line === null ? "" : ` in the heading line of ${now.line}`}`;
      if (now.inHead || now.name !== "Epic actions ▾" || now.line !== targetName) {
        wrong.push(`${where}: ${said}, not on the Epic actions of ${targetName}`);
      } else if (!now.whole) {
        wrong.push(`${where}: ${said}, not wholly in sight`);
      }
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): eight pages opened at two widths over three seeded fixtures, with rows marked, the
// reading column drawn and the Agents page's broadcast composer open.
// INFRA-3135, round 24 (the tester's, from the architect's goal red team of 2026-11-22T11:06Z;
// measured in builds Job infra-3135-s-h-z2mdn at 3fce6150): the pages R2 lists draw lists of
// options as native `<select>` elements, whose list holds no text box that narrows it. At 1440
// px the Inbox draws "Snooze selected asks" in its selection bar, and "Priority of <issue>" and
// "Snooze <ask>" in the reading column's head; the Inbox drawer those three and a Priority and a
// Snooze on each row; the project List a Priority on each row and its pager's "Rows per page";
// the Board a Priority on each card; the Agents page's broadcast composer "Delivery mode"; the
// Delivery page "Window" and "Color merges by", in its list and in its timeline. At 390 px the
// same, the Inbox's own rows each drawing a Priority and a Snooze. The search bar and the
// Artifacts tab's own panel draw none, and every other list of options on these pages opened
// with a text box of its own: the filter panels' lists, the column filters, "Asked of" and
// "Move to epic". Spec v8, R3: "Every list of options a reader picks from holds a text box that
// narrows the options." The issue page above an Artifacts tab is not the tab (the architect's
// ruling of 2026-11-22 11:1xZ), so on that page only the tab's own panel is read.
test("no list of options on R2's pages lacks a text box: no page draws a native select, at 1440 and 390", async ({
  page,
}) => {
  test.setTimeout(300_000);
  const real = await seedRealStackSurfaces();
  const scene = { ...(await seedSurfaces()), deliveryQuery: real.deliveryQuery };
  /** The native selects `root` draws, each by its accessible name: its own label, or the words of
   *  the `<label>` around it without the text of its options. */
  const nativeSelects = (root: Locator) =>
    root.evaluate((node) =>
      [...node.querySelectorAll("select")]
        .filter((select) => select.getClientRects().length > 0)
        .map((select) => {
          const label = select.labels?.[0];
          const words =
            label === undefined
              ? ""
              : [...label.childNodes]
                  .filter((part) => part.nodeType === Node.TEXT_NODE)
                  .map((part) => part.textContent ?? "")
                  .join("")
                  .trim();
          return select.getAttribute("aria-label") || words || select.title || "unnamed";
        })
    );
  const wrong: string[] = [];
  /** Names the native selects one page draws. A row's own control names its row's issue, so the
   *  names are folded at the issue's key and counted, and each page is one line. */
  const refuse = (where: string, selects: readonly string[]) => {
    const counted = new Map<string, number>();
    for (const select of selects) {
      const control = select.replace(/\b[A-Z][A-Z0-9]*-\d+\b.*$/, "<row>");
      counted.set(control, (counted.get(control) ?? 0) + 1);
    }
    if (counted.size === 0) return;
    const names = [...counted].map(([control, count]) =>
      count > 1 ? `"${control}" x${count}` : `"${control}"`
    );
    wrong.push(`${where}: ${names.join(", ")} list options in a native select with no text box`);
  };
  for (const size of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);
    for (const name of [
      "Inbox",
      "Inbox drawer",
      "project List",
      "project Board",
      "Agents page",
      "Delivery page",
      "search bar",
      "Artifacts tab",
    ] as const) {
      const surface = await openSurface(page, name, scene, { phone: size.width < 1280 });
      // Each list the page holds is drawn: the Inbox's reading column for its selected row, the
      // selection bar for a marked row, and the Agents page's broadcast composer.
      if (name === "Inbox" && hasReadingPane(page)) {
        await surface.firstRow.locator("time").first().click();
        await expect(surface.firstRow).toHaveAttribute("data-inbox-selected", "true");
      }
      await surface.select?.();
      if (name === "Agents page") {
        await surface.root
          .getByRole("checkbox", { exact: true, name: "Select all matching agents" })
          .check();
        await expect(surface.root.getByRole("region", { name: "Broadcast" })).toBeVisible();
      }
      const root = name === "Artifacts tab" ? page.locator("#issue-artifacts-panel") : surface.root;
      // One read is the answer: the waits above found every list this page draws drawn.
      refuse(`${name} at ${size.width}x${size.height}`, await nativeSelects(root));
      // The Delivery page's timeline, beside the list `openSurface` opens it on.
      if (name === "Delivery page") {
        await page.goto(`/delivery?${real.deliveryQuery}`);
        await expect(page.getByTestId("delivery-chart")).toBeVisible();
        // One read is the answer: the chart is drawn, and the header's controls with it.
        const timeline = await nativeSelects(surface.root);
        refuse(`Delivery page timeline at ${size.width}x${size.height}`, timeline);
      }
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): two pages opened twice each at 390 px, once with no narrowing and once with more
// chips than one line holds.
// INFRA-3135, round 24 (the tester's, from the architect's goal red team of 2026-11-22T11:06Z;
// measured in builds Job infra-3135-s-h-z2mdn at 3fce6150): at 390x664, with more narrowings on
// than one line of chips holds, the chips stand in one strip that scrolls sideways
// (`ControlRow.tsx`, the strip's `flex-nowrap ... overflow-x-auto`). On the Inbox, with the 17
// chips this row puts on, the strip is 253 px wide with a scrollWidth of 2342 px, a scrollLeft
// set to 120 reads back 120, and 14 chips stand right of the row's 24..366 px; the row grows from
// 96 to 148 px and the first row moves 52 px, from 305 to 357 px. On the project List, with six
// labels and three narrowings, the strip's scrollWidth is 1502 px against 253, 6 chips stand
// outside the row, and the first row holds at 611 px. Spec v8, R1: "At a phone's width the
// row wraps rather than scrolling sideways, and the rule above holds there too", the rule being
// that the chips may take one more line inside the row, at most 52 px. The architect's ruling of
// 2026-11-22 11:1xZ: chips that do not fit the one chip line collapse into one shared '+N more'
// chip that opens the page's Filter panel, at every width, so nothing in the row scrolls sideways
// and the chip line stays one line within 52 px. A box scrolls sideways where its `overflow-x`
// lets the reader scroll it and its content is wider than it is; a chip's own text cut short with
// an ellipsis is clipped rather than scrolled.
test("at 390 px narrowings over one line scroll nothing in the bar sideways and move no first row, on the Inbox and the project List", async ({
  page,
}) => {
  test.setTimeout(120_000);
  const labels = [
    "alpha-rollout-review",
    "beta-ledger-mirror",
    "gamma-clock-drift",
    "delta-replay-window",
    "epsilon-lease-handover",
    "zeta-budget-plan",
  ];
  await createProject({ key: "CORE", name: "Core" });
  for (const title of ["Rollout order", "Rollout budget", "Ledger mirror", "Clock drift"]) {
    const issue = await createIssue({ project: "CORE", title });
    await patchIssue(issue.key, { labels, status: "todo" });
    await createAsk(issue.key, { question: `${title}: what is the rule?` }, SURFACE_SESSION);
  }
  await page.setViewportSize({ height: 664, width: 390 });
  // The List is the view the project page opens on from here on: the reader's stored choice.
  await openIssuesTab(page, "CORE", "List");
  const row = controlRow(page.getByTestId("main-content"));
  const wrong: string[] = [];
  for (const [name, address, narrowed, rows] of [
    // Every value of the Inbox's four fields that a seeded row holds, and some it does not, so
    // every row stays listed under 17 narrowings.
    [
      "Inbox",
      "/",
      "/?priority=P0,P1,P2,P3,none&urgency=blocking,high,med,low,none&type=question,decision,approval,reply,agent&project=CORE,none",
      "[data-inbox-row]",
    ],
    // Six labels every seeded issue carries, and three narrowings every one of them passes.
    [
      "project List",
      "/projects/CORE/issues",
      `/projects/CORE/issues?${labels.map((label) => `label=${label}`).join("&")}&needs-you=1&status=todo&f.key=CORE`,
      "[data-issue-row]",
    ],
  ] as const) {
    const at = `${name} at 390x664 with narrowings over one line`;
    const firstRow = page.locator(rows).first();
    await page.goto(address);
    await expect(firstRow).toBeVisible();
    await resetScroll(page, firstRow);
    // One read is the measure: the list is drawn with no narrowing, scrolled to its top.
    const plain = await topOf(firstRow);
    await page.goto(narrowed);
    await expect(firstRow).toBeVisible();
    if (name === "Inbox") {
      const options = page.getByRole("button", { exact: true, name: "Inbox options" });
      await expect(options).toHaveAccessibleDescription("17 active filters");
      await showPhoneOptions(page);
    }
    // The List's bar and the Inbox's are on the slots (R8): below 640 px of the bar's width no
    // chip stands in its line, and the trigger's badge stands for every narrowing.
    await expect(
      control(rowControls(page.getByTestId("main-content")), CONTROL.panelTrigger),
      `${at}: the trigger does not count the narrowings`
    ).toHaveAccessibleName(name === "Inbox" ? "Filter · 17" : "Filters · 9");
    if (name === "Inbox") await hidePhoneOptions(page);
    await expect(
      control(row, CONTROL.chip),
      `${at}: chips stand in the narrow bar's line`
    ).toHaveCount(0);
    await resetScroll(page, firstRow);
    await nextFrames(page);
    // One read is the measure: the bar stands for the narrowings and the list is at its top.
    const top = await topOf(firstRow);
    if (Math.abs(top - plain) > 1) {
      // R8: the bar never grows, so the first row stays where it was, within 1 px.
      wrong.push(
        `${at}: the first row moved from ${Math.round(plain)} px to ${Math.round(top)} px, though the bar never grows`
      );
    }
    // One read is the answer: the chips are drawn, and nothing redraws the row now.
    const read = await row.evaluate((node) => {
      const box = node.getBoundingClientRect();
      const scrolls = [node, ...node.querySelectorAll<HTMLElement>("*")]
        .filter((element) => {
          const { overflowX } = getComputedStyle(element);
          const scrollable = overflowX === "auto" || overflowX === "scroll";
          return (
            (scrollable || element.hasAttribute("data-chip-strip")) &&
            element.scrollWidth > element.clientWidth + 1
          );
        })
        .map(
          (element) =>
            `${element.hasAttribute("data-chip-strip") ? "the chip strip" : element.tagName.toLowerCase()} (overflow-x ${getComputedStyle(element).overflowX}, scrollWidth ${element.scrollWidth} against clientWidth ${element.clientWidth})`
        );
      const outside = [...node.querySelectorAll<HTMLElement>("a, button, input, select")]
        .filter((element) =>
          element.checkVisibility({ opacityProperty: true, visibilityProperty: true })
        )
        .flatMap((element) => {
          const own = element.getBoundingClientRect();
          return own.left < box.left - 1 || own.right > box.right + 1
            ? [
                `"${element.getAttribute("aria-label") ?? (element.textContent ?? "").trim()}" at ${Math.round(own.left)}..${Math.round(own.right)} px`,
              ]
            : [];
        });
      return { left: Math.round(box.left), outside, right: Math.round(box.right), scrolls };
    });
    for (const scroll of read.scrolls) wrong.push(`${at}: ${scroll} scrolls sideways`);
    if (read.outside.length > 0) {
      wrong.push(
        `${at}: ${read.outside.length} controls stand outside the row's ${read.left}..${read.right} px: ${read.outside.join(", ")}`
      );
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): three comment threads seeded at each of two widths, and the Inbox opened at each.
// INFRA-3135, round 24 (the tester's, measured in builds Jobs infra-3135-a5b-h and -a5b-b at
// 3fce6150 and da0804df, and infra-3135-a5m at main's merge base 143b57a7): the Inbox lists
// three comment threads, newest first, and the reader presses Enter on the first one's Dismiss.
// The row goes once its write lands, and the next thread's row moves up into its place. At 1440
// nothing scrolls. At 390 the rows are 459 px tall and the focus put on the first Dismiss has
// scrolled the window to 437 px, with that row's top 132 px above the window. In Chromium and
// Firefox the window holds at 437 px. In WebKit it scrolls up to 167 px, though it can scroll to
// 1642 px, so the page did not clamp it; at both commits. At main, WebKit scrolls the window at
// 390 from 445 px to 0, though it can scroll to 1650 px. The architect's ruling of 2026-11-21
// 17:0xZ: a row the reader's own press takes away frees its whole height and nothing scrolls. A
// focused control taken away, for which Firefox and WebKit fire no `focusout`: the clause of the
// `webkit` and `firefox` projects that names the page-own focus row (e2e/README.md, "The Playwright
// configuration").
test("a thread's Dismiss in the Inbox's list scrolls nothing, at 1440 and 390 @firefox @webkit", async ({
  page,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const list = page.getByTestId("inbox-list");
  /** Where the window, the list's box and the reading column's box, where it is drawn, stand and
   *  how far each can scroll, and, for a failure's message, what holds the focus and its top. */
  const standing = () =>
    page.evaluate(() => {
      const frame = document.querySelector<HTMLElement>('[data-testid="inbox-list"]');
      const column = document.querySelector<HTMLElement>('[data-testid="inbox-pane-scroller"]');
      const scroller = document.scrollingElement ?? document.documentElement;
      const scroll = {
        farthestTop: frame === null ? 0 : Math.round(frame.scrollHeight - frame.clientHeight),
        farthestY: Math.round(scroller.scrollHeight - scroller.clientHeight),
        pane:
          column === null
            ? null
            : {
                farthest: Math.round(column.scrollHeight - column.clientHeight),
                top: Math.round(column.scrollTop),
              },
        scrollTop: Math.round(frame?.scrollTop ?? 0),
        scrollY: Math.round(window.scrollY),
      };
      const focused = document.activeElement;
      if (!(focused instanceof HTMLElement) || focused === document.body) {
        return { ...scroll, name: "the body", top: null };
      }
      const words = (focused.getAttribute("aria-label") || focused.textContent || "")
        .trim()
        .slice(0, 60);
      return {
        ...scroll,
        name: `${focused.tagName.toLowerCase()} "${words}"`,
        top: Math.round(focused.getBoundingClientRect().top),
      };
    });
  const wrong: string[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);
    const where = `Inbox at ${size.width}x${size.height}`;
    const issue = await createIssue({ project: "CORE", title: `Mirror lag at ${size.width}` });
    for (const word of ["first", "second", "third"]) {
      await seedCommentThread(
        issue.key,
        `Is the ${word} mirror caught up at ${size.width}?`,
        "It is."
      );
    }
    await page.goto("/");
    const dismissable = page
      .locator("[data-inbox-row]")
      .filter({ has: page.locator("[data-inbox-dismiss]") });
    await expect(dismissable.nth(2)).toBeVisible();
    // One read of the order: the wait above found three thread rows drawn, newest first.
    const target = (await dismissable.first().getAttribute("data-inbox-row")) ?? "";
    const row = page.locator(`[data-inbox-row="${target}"]`);
    await row.locator("[data-inbox-dismiss]").focus();
    await nextFrames(page);
    // One instant is the point: where the window, the list and the reading column stand just
    // before the press.
    const before = await standing();
    await page.keyboard.press("Enter");
    await expect(row).toHaveCount(0);
    // A scroll lands over frames, so each box is read once it holds still.
    await settledScrollTop(list);
    await settledScrollTop(page);
    // The reading column's box, where it was drawn before the press, is read once it holds still
    // too: the Inbox's own hand-off can land in it at 1440.
    if (before.pane !== null) await settledScrollTop(page.getByTestId("inbox-pane-scroller"));
    // One read is the answer: every box holds still, and nothing else moves them.
    const now = await standing();
    const columnNumbers =
      before.pane === null || now.pane === null
        ? ""
        : `, reading column scrollTop ${before.pane.top} -> ${now.pane.top} (farthest ${now.pane.farthest})`;
    const numbers = `window.scrollY ${before.scrollY} -> ${now.scrollY} (farthest ${now.farthestY}), list scrollTop ${before.scrollTop} -> ${now.scrollTop} (farthest ${now.farthestTop})${columnNumbers}`;
    // A box the page clamped stands at its farthest scroll now, and stood farther before.
    const windowClamped = now.scrollY >= now.farthestY - 1 && before.scrollY > now.farthestY;
    const listClamped = now.scrollTop >= now.farthestTop - 1 && before.scrollTop > now.farthestTop;
    if (Math.abs(now.scrollY - before.scrollY) > 1 && !windowClamped) {
      wrong.push(
        `${where}: after Enter on the first thread's Dismiss the window scrolled ${now.scrollY - before.scrollY} px, with the focus on ${now.name} at ${now.top} px (${numbers})`
      );
    }
    if (Math.abs(now.scrollTop - before.scrollTop) > 1 && !listClamped) {
      wrong.push(
        `${where}: after Enter on the first thread's Dismiss the list scrolled ${now.scrollTop - before.scrollTop} px, with the focus on ${now.name} at ${now.top} px (${numbers})`
      );
    }
    if (before.pane !== null && now.pane !== null) {
      const columnClamped =
        now.pane.top >= now.pane.farthest - 1 && before.pane.top > now.pane.farthest;
      if (Math.abs(now.pane.top - before.pane.top) > 1 && !columnClamped) {
        wrong.push(
          `${where}: after Enter on the first thread's Dismiss the reading column scrolled ${now.pane.top - before.pane.top} px, with the focus on ${now.name} at ${now.top} px (${numbers})`
        );
      }
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// The row above reads the reading column's scroll at 1440, where its threads' replies are one
// line: the column then cannot scroll, and that reading proves nothing. Here each reply is as tall
// as forty paragraphs, so the column overflows the 900 px window, and the row fails where the
// column cannot scroll. The same press takes away the focused Dismiss, so the same clause of the
// `webkit` and `firefox` projects as the row above: the page-own focus row
// (e2e/README.md, "The Playwright configuration").
test("a thread's Dismiss in the Inbox's list leaves a reading column that can scroll where it stood, at 1440 @firefox @webkit", async ({
  page,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  await page.setViewportSize({ height: 900, width: 1440 });
  const issue = await createIssue({ project: "CORE", title: "Mirror lag with a long reply" });
  const reply = Array.from({ length: 40 }, (_, line) => `Line ${line + 1} of the report.`).join(
    "\n\n"
  );
  for (const word of ["first", "second", "third"]) {
    await seedCommentThread(issue.key, `Is the ${word} mirror caught up?`, reply);
  }
  await page.goto("/");
  const dismissable = page
    .locator("[data-inbox-row]")
    .filter({ has: page.locator("[data-inbox-dismiss]") });
  await expect(dismissable.nth(2)).toBeVisible();
  // One read of the order: the wait above found three thread rows drawn, newest first.
  const target = (await dismissable.first().getAttribute("data-inbox-row")) ?? "";
  const row = page.locator(`[data-inbox-row="${target}"]`);
  await row.locator("[data-inbox-dismiss]").focus();
  await nextFrames(page);
  const column = page.getByTestId("inbox-pane-scroller");
  /** Where the reading column stands and how far it can scroll. */
  const standing = () =>
    column.evaluate((box) => ({
      farthest: Math.round(box.scrollHeight - box.clientHeight),
      top: Math.round(box.scrollTop),
    }));
  // The column draws its thread's forty paragraphs over frames, so the row waits until the column
  // can scroll and holds still; then one read is where it stands just before the press.
  await expect
    .poll(async () => (await standing()).farthest, {
      message: "the reading column can scroll before the press",
    })
    .toBeGreaterThan(0);
  await settledScrollTop(column);
  const before = await standing();
  await page.keyboard.press("Enter");
  await expect(row).toHaveCount(0);
  // A scroll lands over frames, so the column is read once it holds still.
  await settledScrollTop(column);
  const now = await standing();
  // A column the page clamped stands at its farthest scroll now, and stood farther before.
  const clamped = now.top >= now.farthest - 1 && before.top > now.farthest;
  expect(
    Math.abs(now.top - before.top) <= 1 || clamped,
    `after Enter on the first thread's Dismiss the reading column scrolled from ${before.top} to ${now.top} px (farthest ${before.farthest} -> ${now.farthest})`
  ).toBe(true);
});

// SLOW(>=2s): three questions seeded and the Inbox opened at each of two widths, and a decline
// held through a Tab at each.
// INFRA-3135, round 24 (the tester's, measured in builds Jobs infra-3135-n-h2 and -n-b at 3fce6150
// and da0804df, and this row in -n-red at 3fce6150): the reader opens a question's Decline to
// answer from its card in the Inbox, types a note, and presses Enter on the dialog's Decline to
// answer with the decline held. The dialog's button turns "Declining…" and is natively disabled
// (`disabled={saving}`, features/inbox/DeclineControl.tsx:150), and so are its Cancel (:142) and
// its note (:116), so nothing in the dialog can hold the focus. The dialog stays open, modal, and
// the focus falls to the body: in Chromium and Firefox within 40 ms of the press, in WebKit at its
// next rendering update, 65 to 1060 ms after it. A Tab then moves the focus out of the open dialog,
// to the card's Reaches 1 behind it, in Chromium, Firefox and WebKit at 1440x900 and 390x664, at
// both commits. After the decline lands at 1440, with the focus the Tab took on that card's
// Reaches 1, the focus is on a control in sight, in all three engines at 3fce6150; without the Tab
// it is on the Resize reading pane divider at 3fce6150 and on the next card's Reaches 1 at
// da0804df. The rules: a control held while the write its press started is out is held through
// components/held-press.ts, never natively disabled, so it keeps the keyboard focus
// (its own doc comment); a focus never leaves an open modal dialog, whose own stop
// takes it (the architect's correction of 2026-11-22 02:2xZ); and in the reading column the focus
// goes to the column's own focus stop, whoever caused the loss (2026-11-19 13:0xZ, open-items.md,
// "The replacement rule, narrowed"). Below the column's width no hand-off of the Inbox's own lands
// the focus the decline took, so the row reads the landing at 1440 alone. A focused control
// disabled under the press, which each engine moves to the body at its own time, and a focused
// control taken away, for which Firefox and WebKit fire no `focusout`: the clause of the `webkit`
// and `firefox` projects that names the page-own focus row (e2e/README.md, "The Playwright
// configuration").
test("the Inbox's Decline dialog keeps the keyboard focus inside itself while its write is out, and the reading column keeps it on a control after it lands @firefox @webkit", async ({
  page,
}) => {
  // Two widths, each with three questions seeded and a decline held through a Tab.
  test.setTimeout(120_000);
  await createProject({ key: "CORE", name: "Core" });
  const asker = {
    actor: { id: "e2e-decline-asker", kind: "session" as const },
    as: "agent" as const,
  };
  // Every decline is held until the row lets it through, so the page is read while it is out.
  const held: Route[] = [];
  await page.route("**/api/v1/asks/*/decline", async (route) => {
    if (route.request().method() !== "POST") return route.fallback();
    held.push(route);
  });
  const inDialog = '[role="dialog"][aria-label="Decline to answer"]';
  const wrong: string[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);
    const where = `Inbox at ${size.width}x${size.height}`;
    const asks: string[] = [];
    for (const what of ["lease format", "rollout order", "cache size"]) {
      const issue = await createIssue({ project: "CORE", title: `The ${what} at ${size.width}` });
      await patchIssue(issue.key, { assignee: "alice" });
      const question = `Which ${what} at ${size.width}?`;
      const ask = await createAsk(
        issue.key,
        { options: [{ label: "Ship" }, { label: "Hold" }], question },
        asker
      );
      asks.push(ask.id);
    }
    await page.goto("/");
    for (const id of asks) await expect(inboxRow(page, id)).toBeVisible();
    const target = asks[0] ?? "";
    const card = await askCard(page, target);
    const trigger = card.getByRole("button", { exact: true, name: "Decline to answer" });
    await trigger.focus();
    await page.keyboard.press("Enter");
    const dialog = page.getByRole("dialog", { name: "Decline to answer" });
    await expect(dialog).toBeVisible();
    // The dialog puts the focus in its note a frame after it opens.
    await expect(dialog.getByLabel("Note (optional)")).toBeFocused();
    await page.keyboard.type("Not ours to decide.");
    await dialog.getByRole("button", { exact: true, name: "Decline to answer" }).focus();
    await page.keyboard.press("Enter");
    // The store sends a write again under its own key when a request got no answer, so the
    // declines are counted by their Idempotency-Keys: one per decline, however many requests.
    await expect
      .poll(
        () => new Set(held.map((route) => route.request().headers()["idempotency-key"])).size,
        `${where}: the decline was never sent`
      )
      .toBe(1);
    await expect(dialog.getByRole("button", { name: "Declining…" })).toBeVisible();
    // The focus fixup of a disabled control runs in a rendering update; two frames hold one.
    await nextFrames(page);
    await nextFrames(page);
    // One read is the answer: the decline is held, and its press's renders have all run.
    const holding = await focusPlace(page, inDialog);
    if (!holding.inside) {
      wrong.push(
        `${where}: with the decline held the focus is on ${holding.name}, outside the open Decline to answer dialog`
      );
    }
    await page.keyboard.press("Tab");
    await nextFrames(page);
    // One read is the answer: the Tab has moved the focus, and its renders have run.
    const tabbed = await focusPlace(page, inDialog);
    if (!tabbed.inside) {
      wrong.push(
        `${where}: with the decline held a Tab moves the focus to ${tabbed.name}, outside the open Decline to answer dialog`
      );
    }
    for (const route of held.splice(0)) await route.continue();
    await expect(dialog).toHaveCount(0);
    await expect(inboxRow(page, target)).toHaveCount(0);
    // The reading column hands the focus its question took with it to the column's own stop.
    // Below the column's width no hand-off of the Inbox's own lands it, so the landing is read
    // where the column is drawn alone.
    if (hasReadingPane(page)) {
      await settledScrollTop(page);
      await nextFrames(page);
      // One read is the answer: the decline has landed, its row is gone, the window holds still.
      const landed = await focusPlace(page);
      if (landed.body) {
        wrong.push(`${where}: after the decline lands the focus is on the body`);
      } else if (!landed.inSight) {
        wrong.push(
          `${where}: after the decline lands the focus is on ${landed.name}, out of sight (window.scrollY ${landed.scrollY})`
        );
      }
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): a question's backlinks read answered, failed over its answer and retried in the
// Inbox, at each of two widths.
// INFRA-3135, round 24 (the tester's, measured in builds Jobs infra-3135-n2-h and -n2-b at 3fce6150
// and da0804df, and this row in -n-red at 3fce6150): a message on another issue mentions a
// question, and the reader opens Referenced by (1) on the question's card in the Inbox, which reads
// its backlinks. A second such message makes the live feed read them again, which fails (500, three
// times by the shared retry policy), and the panel says "Referenced by unavailable." with Retry
// over the list it still holds. Enter on Retry, with the read it sends held, draws Retry natively
// disabled (`disabled={query.isFetching}`, features/refs/ReferencedBy.tsx:323; the card's panel,
// features/inbox/AskCard.tsx:558, passes no `retried`, which only the new issue page's Details
// does), and the focus falls to the body for the whole hold, in Chromium, Firefox and WebKit at
// 1440x900 and 390x664, at both commits. A read that holds no answer yet is another path, which
// this row does not take: TanStack sets it back to pending the moment Retry sends, so the line and
// Retry go in the press's own render. The rule: a control held while the read its press started is
// out is held through components/held-press.ts, never natively disabled, so it keeps the keyboard
// focus (its own doc comment). A focused control disabled under the press, which each
// engine moves to the body at its own time: the clause of the `webkit` and `firefox` projects that
// names the page-own focus row (e2e/README.md, "The Playwright configuration").
test("the Inbox card's Referenced by Retry keeps the keyboard focus while its read is out @firefox @webkit", async ({
  page,
}) => {
  // Two widths, each with a read answered, failed through the shared policy's retries and held.
  test.setTimeout(120_000);
  await createProject({ key: "CORE", name: "Core" });
  await createProject({ key: "OPS", name: "Operations" });
  const asker = {
    actor: { id: "e2e-backlink-asker", kind: "session" as const },
    as: "agent" as const,
  };
  // The backlinks read of the question the row is on: answered, failed or held as the row says.
  const reads = { held: [] as Route[], mode: "answer" as "answer" | "fail" | "hold", target: "" };
  await page.route(
    (url) =>
      url.pathname === "/api/v1/references" &&
      reads.target !== "" &&
      (url.searchParams.get("to") ?? "").includes(reads.target),
    async (route) => {
      if (route.request().method() !== "GET") return route.fallback();
      if (reads.mode === "hold") {
        reads.held.push(route);
        return;
      }
      if (reads.mode === "answer") return route.continue();
      await route.fulfill({
        body: JSON.stringify({ code: "INTERNAL", error: "The backlinks read failed." }),
        contentType: "application/json",
        status: 500,
      });
    }
  );
  const wrong: string[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);
    const where = `Inbox at ${size.width}x${size.height}`;
    const issue = await createIssue({ project: "CORE", title: `Rollout order at ${size.width}` });
    await patchIssue(issue.key, { assignee: "alice" });
    const ask = await createAsk(
      issue.key,
      {
        options: [{ label: "Ship" }, { label: "Hold" }],
        question: `Which rollout order at ${size.width}?`,
      },
      asker
    );
    const source = await createIssue({ project: "OPS", title: `Mirror plan at ${size.width}` });
    await createMessage(source.key, { body: `Depends on dispatch://${issue.key}/ask/${ask.id}.` });
    reads.mode = "answer";
    reads.target = ask.id;
    await page.goto("/");
    await expect(inboxRow(page, ask.id)).toBeVisible();
    const card = await askCard(page, ask.id);
    await card.getByRole("button", { name: /^Referenced by \(1\)$/ }).focus();
    await page.keyboard.press("Enter");
    const panel = card.getByRole("region", { name: "Referenced by" });
    // The read has answered once the panel lists the message that mentions the question.
    await expect(panel.getByText(`Message · ${source.key}`).first()).toBeVisible();
    reads.mode = "fail";
    await createMessage(source.key, { body: `Again dispatch://${issue.key}/ask/${ask.id}.` });
    // The live feed reads the backlinks again, and the shared policy retries the 500 twice.
    const failed = panel.getByText("Referenced by unavailable.");
    await expect(failed).toBeVisible();
    await panel.getByRole("button", { exact: true, name: "Retry" }).focus();
    reads.mode = "hold";
    await page.keyboard.press("Enter");
    await expect.poll(() => reads.held.length, `${where}: Retry sent no read`).toBe(1);
    // The focus fixup of a disabled control runs in a rendering update; two frames hold one.
    await nextFrames(page);
    await nextFrames(page);
    // One read is the answer: Retry's read is held, and its press's renders have all run.
    const holding = await focusPlace(page);
    if (holding.body) {
      wrong.push(`${where}: with the read Retry sent held the focus is on the body`);
    }
    reads.mode = "answer";
    for (const route of reads.held.splice(0)) await route.continue();
    await expect(failed).toHaveCount(0);
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): four questions seeded with a follower and a subscriber, and an Unfollow and an
// Unsubscribe confirmed and held, at each of two widths.
// INFRA-3135, round 24 (the tester's, measured in builds Jobs infra-3135-n-h2 and -n-b at 3fce6150
// and da0804df, and this row in -n-red at 3fce6150): a question in the Inbox reaches its asker, a
// session that replied to it, and a session subscribed to its issue, so its card reads Reaches 3
// and lists an Unfollow for each follower and an Unsubscribe for the subscriber. The reader presses
// Enter on the replier's Unfollow, or on the subscriber's Unsubscribe, and Enter on the dialog's
// Confirm, with the write held. Confirm closes the dialog in the same press
// (AskRecipients.tsx:484-485, :501-502), and the dialog gives the focus back to the control that
// opened it (features/shell/useDialog.ts:180-184), which is natively disabled while the write is
// out (`disabled={unfollow.isPending}`, features/inbox/AskRecipients.tsx:365, every Unfollow of the
// card; `disabled={unsubscribe.isPending}`, :420), so the focus falls to the body and the app-wide
// hand-off those commits had lands it: after Unfollow on the subscriber's Unsubscribe, after
// Unsubscribe at 1440 on the subscriber's own name link, and at 390 on another question's Select
// checkbox, outside the card, in Chromium, Firefox and WebKit at both commits. The rule: a control
// held while the write its press started is out is held through components/held-press.ts, never
// natively disabled, so it keeps the keyboard focus, and the dialog's hand-back finds it (its own
// doc comment). A focused control disabled under the press, which each engine moves to the body
// at its own time, and Confirm taken away with its dialog, for which Firefox and WebKit fire no
// `focusout`: the clause of the `webkit` and `firefox` projects that names the page-own focus row
// (e2e/README.md, "The Playwright configuration").
test("Unfollow and Unsubscribe on an Inbox card's recipients keep the keyboard focus on a control of the card while their write is out @firefox @webkit", async ({
  page,
}) => {
  // Two widths by two removals, each with a question seeded and the Inbox opened for it.
  test.setTimeout(150_000);
  await createProject({ key: "CORE", name: "Core" });
  const asker = { id: "e2e-recipients-asker", kind: "session" as const };
  const replier = { id: "e2e-recipients-replier", kind: "session" as const };
  const watcher = "e2e-recipients-watcher";
  await setLiveSessions([
    { session_id: asker.id, title: "Asker (e2e)" },
    { session_id: replier.id, title: "Replier (e2e)" },
    { session_id: watcher, title: "Watcher (e2e)" },
  ]);
  // The removal the row presses is held until the row lets it through.
  const writes = { held: [] as Route[], path: "" };
  await page.route(
    (url) => url.pathname === writes.path,
    async (route) => {
      if (route.request().method() !== "DELETE") return route.fallback();
      writes.held.push(route);
    }
  );
  const wrong: string[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);
    for (const label of ["Unfollow", "Unsubscribe"] as const) {
      const where = `Inbox at ${size.width}x${size.height}, ${label}`;
      const issue = await createIssue({
        project: "CORE",
        title: `Who hears the ${label} at ${size.width}`,
      });
      await patchIssue(issue.key, { assignee: "alice" });
      const ask = await createAsk(
        issue.key,
        {
          options: [{ label: "Ship" }, { label: "Hold" }],
          question: `Ship the ${label} at ${size.width}?`,
        },
        { actor: asker, as: "agent" }
      );
      await createComment(
        issue.key,
        { ask_id: ask.id, body: "Tests are green on my side." },
        { actor: replier, as: "agent" }
      );
      await setInterests([
        { session_id: watcher, topics: [`notifications.dispatch.issue.${issue.key}.>`] },
      ]);
      const who = label === "Unfollow" ? replier.id : watcher;
      writes.path =
        label === "Unfollow"
          ? `/api/v1/asks/${ask.id}/followers/${replier.id}`
          : `/api/v1/issues/${issue.key}/subscribers/${watcher}`;
      await page.goto("/");
      await expect(inboxRow(page, ask.id)).toBeVisible();
      const card = await askCard(page, ask.id);
      const inCard = `[data-testid="ask-${ask.id}"]`;
      const recipients = card.getByRole("region", { name: "Recipients" });
      const reaches = recipients.getByRole("button", { name: /^Reaches/ });
      await expect(reaches).toHaveText(/^Reaches 3/);
      await reaches.focus();
      await page.keyboard.press("Enter");
      const chip = recipients
        .getByRole("listitem")
        .filter({ has: page.locator(`[title="${who}"]`) });
      const opener = chip.getByRole("button", { exact: true, name: label });
      await opener.focus();
      await page.keyboard.press("Enter");
      const dialog = page.getByRole("dialog", { name: label });
      await expect(dialog).toBeVisible();
      await dialog.getByRole("button", { exact: true, name: "Confirm" }).focus();
      await page.keyboard.press("Enter");
      // A DELETE carries no key, and the store may send it again when a request got no answer,
      // so the row asks only that Confirm sent it.
      await expect.poll(() => writes.held.length > 0, `${where}: Confirm sent no write`).toBe(true);
      await expect(dialog).toHaveCount(0);
      // The focus fixup of a disabled control runs in a rendering update; two frames hold one.
      await nextFrames(page);
      await nextFrames(page);
      // One read is the answer: the write is held, and its press's renders have all run.
      const holding = await focusPlace(page, inCard);
      if (!holding.inside) {
        wrong.push(
          `${where}: with the write held the focus is on ${holding.name}, not on a control of the card`
        );
      }
      for (const route of writes.held.splice(0)) await route.continue();
      await expect(chip).toHaveCount(0);
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): one issue's Conversation at two widths, its decided ask changed four times.
// INFRA-3135, round 14 (the tester's, measured in builds Job infra-3135-r14flake at aa057a19):
// Change answer on a decided ask takes itself away and puts the answer form in its place, as
// Add a priority's + does. At aa057a19 a click on it scrolled the page 65 px at 1440 in Firefox
// and WebKit. Restored by the tester in round 25, by the architect's ruling of 2026-11-24
// 08:07Z: by a press of Enter and by a click, at 1440 and 390, the form opens and its first
// choice, Ship, stands whole in the window. In builds Job infra-3135-r-cah-ml77m at 683f1fdf it
// did in Chromium, Firefox and WebKit, Ship at 650 px in the 900 px window at 1440 and at 388 px
// in the 664 px one at 390, and the press scrolled nothing. Where the focus goes once the button
// has gone is not read: the round-14 row's check that it lands in the form read a landing the
// page's focus rescue made, and it left with the rescue (dispatch://INFRA-5564). A focused
// control taken away, for which Firefox and WebKit fire no `focusout`: the clause of the
// `webkit` and `firefox` projects that names the page-own focus row (e2e/README.md, "The Playwright
// configuration").
test("Change answer opens the answer form with its first choice whole in the window, at 1440 and 390 @firefox @webkit", async ({
  page,
}) => {
  test.setTimeout(120_000);
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Release train" });
  const ask = await createAsk(
    issue.key,
    { options: [{ label: "Ship" }, { label: "Hold" }], question: "Ship it?" },
    SURFACE_SESSION
  );
  await answerAsk(ask.id, { expected_edited_at: null, selected: ["Ship"] });
  const wrong: string[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);
    for (const press of ["Enter", "click"] as const) {
      const at = `${size.width}x${size.height}, by ${press}`;
      await page.goto(`/issues/${issue.key}/conversation`);
      const turn = page.locator(`[data-turn="ask:${ask.id}"]`);
      await expect(turn).toContainText("Answered by alice");
      const change = turn.getByRole("button", { name: "Change answer" });
      await change.scrollIntoViewIfNeeded();
      if (press === "Enter") {
        await change.focus();
        await page.keyboard.press("Enter");
      } else {
        await change.click();
      }
      const form = turn.locator("form").filter({ has: page.getByRole("radio", { name: "Ship" }) });
      await expect(form, `${at}: Change answer opened no answer form`).toBeVisible();
      const ship = form.getByRole("radio", { name: "Ship" });
      const whole = await expect
        .poll(() =>
          ship.evaluate((node) => {
            const box = node.getBoundingClientRect();
            return (
              box.top >= 0 &&
              box.bottom <= window.innerHeight &&
              box.left >= 0 &&
              box.right <= window.innerWidth
            );
          })
        )
        .toBe(true)
        .then(
          () => true,
          () => false
        );
      if (!whole) wrong.push(`${at}: the form's first choice, Ship, is not whole in the window`);
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): an issue page opened at each of two widths, and its Status list walked by the arrows
// through its eight open statuses at each.
// INFRA-3135, round 25 (the tester's, measured in builds Jobs infra-3135-p-hc-fhjbh, -p-hf-x8mfh
// and -p-hw-m2tvp at 683f1fdf and -p-bc-cdxbx, -p-bf-45fn7 and -p-bw-ptvwn at 3fce6150, and
// this row in infra-3135-p-red2-kvtkk at 683f1fdf): the reader opens the issue header's Status
// from the keyboard, over the issue's Artifacts tab, and walks its statuses with ArrowDown. The
// list holds the eight open statuses in a box 286 px tall whose text box stands stuck to its top,
// so it shows five of them; at the sixth, Testing, the option the list marks active (its text
// box's `aria-activedescendant`) stands below what the box shows, and so do Needs review and
// Retro, in Chromium, Firefox and WebKit at 1440x900 and 390x664. Enter there picks an option the
// reader cannot see (components/MultiSelect.tsx:436-442); a pointer reaches the three by
// scrolling the box. At 3fce6150 the Status was a native select, whose popup the browser draws
// and scrolls. The cause: the shared list's ArrowDown and ArrowUp move its active row and scroll
// nothing (components/MultiSelect.tsx:424-435), in a panel capped at `max-h-72` (:548), and
// 20f534c5 made the Status that list (features/issue/IssueHeader.tsx:538-563). The rule: a list
// the reader walks with the arrows shows the option it marks active, as the select it replaced
// did (the round's item 6: every option of an open list can be reached).
// Its engines: the clause of the `webkit` and `firefox` projects that names the rows
// INFRA-3135's round-25 tester pinned (e2e/README.md, "The Playwright configuration").
test("the issue header's Status list keeps the option its arrows mark active wholly inside the list's box, at 1440 and 390 @firefox @webkit", async ({
  page,
}) => {
  // Two widths, each with an issue page opened and its eight statuses walked.
  test.setTimeout(90_000);
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Statuses in sight" });
  // The statuses an open issue's Status offers, in the list's order: every one but done.
  const statuses = ISSUE_STATUSES.filter((status) => status !== "done");
  /** Where the option the open list marks active (the text box's `aria-activedescendant`) stands
   *  in the list's scroll box, in that box's content: the option's top and bottom, and the part
   *  of the content the box shows - below what it draws stuck to its top (the text box), above
   *  what it draws stuck to its bottom, and cut to the window - with the box's scrollTop and
   *  height. `inside` is whether the option stands wholly in that part. */
  const activeOptionSight = () =>
    page.evaluate(() => {
      const id = document.activeElement?.getAttribute("aria-activedescendant") ?? "";
      const option = id === "" ? null : document.getElementById(id);
      const none = {
        bottom: 0,
        height: 0,
        inside: false,
        name: "no option",
        scrollTop: 0,
        shownBottom: 0,
        shownTop: 0,
        top: 0,
      };
      if (option === null) return none;
      const name = `"${(option.textContent ?? "").replace("✓", "").replace(/\s+/g, " ").trim()}"`;
      let found = option.parentElement;
      while (found !== null && !/(auto|scroll)/.test(getComputedStyle(found).overflowY)) {
        found = found.parentElement;
      }
      if (found === null) return { ...none, name };
      const box = found;
      const boxTop = box.getBoundingClientRect().top + box.clientTop;
      let shownTop = Math.max(boxTop, 0);
      let shownBottom = Math.min(boxTop + box.clientHeight, window.innerHeight);
      for (const child of box.children) {
        if (getComputedStyle(child).position !== "sticky") continue;
        const stuck = child.getBoundingClientRect();
        if (stuck.top <= boxTop + 1) shownTop = Math.max(shownTop, stuck.bottom);
        else if (stuck.bottom >= boxTop + box.clientHeight - 1) {
          shownBottom = Math.min(shownBottom, stuck.top);
        }
      }
      const own = option.getBoundingClientRect();
      const content = (y: number) => Math.round(y - boxTop + box.scrollTop);
      return {
        bottom: content(own.bottom),
        height: box.clientHeight,
        inside: own.top >= shownTop - 1 && own.bottom <= shownBottom + 1,
        name,
        scrollTop: Math.round(box.scrollTop),
        shownBottom: content(shownBottom),
        shownTop: content(shownTop),
        top: content(own.top),
      };
    });
  const wrong: string[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);
    const where = `the issue header's Status at ${size.width}x${size.height}`;
    await page.goto(`/issues/${issue.key}/artifacts`);
    const trigger = listTrigger(page.getByTestId("issue-header"), "Status");
    await expect(trigger).toBeVisible();
    await trigger.focus();
    await page.keyboard.press("Enter");
    const panel = listOf(trigger);
    await expect(panel.getByRole("combobox", { name: "Search statuses" })).toBeFocused();
    await expect(panel.getByRole("option")).toHaveCount(statuses.length);
    // The list opens on the status the issue holds, Triage, the first, so the arrows mark every
    // status active once in as many steps as there are statuses.
    for (let step = 0; step < statuses.length; step += 1) {
      if (step > 0) {
        await page.keyboard.press("ArrowDown");
        await nextFrames(page);
      }
      // One read is the answer: the key's render has run, and nothing else scrolls the box.
      const sight = await activeOptionSight();
      if (!sight.inside) {
        wrong.push(
          `${where}: after ${step} ArrowDown the list marks ${sight.name} active at ${sight.top}-${sight.bottom} px of its content, and its box shows ${sight.shownTop}-${sight.shownBottom} px of it (scrollTop ${sight.scrollTop}, height ${sight.height}): the active option is out of sight`
        );
        break;
      }
    }
    await page.keyboard.press("Escape");
    await expect(trigger).toHaveAttribute("aria-expanded", "false");
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): eight questions seeded at each of two widths, and two snoozes of two marked rows
// held through the reader's presses at each.
// INFRA-3135, round 25 (the tester's, measured in builds Jobs infra-3135-p-hc-fhjbh, -p-hf-x8mfh
// and -p-hw-m2tvp at 683f1fdf and -p-bc-cdxbx, -p-bf-45fn7 and -p-bw-ptvwn at 3fce6150, isolated
// in -p3-h-cj42g at 683f1fdf and -p3-b-zzd9d at 3fce6150, and this row in
// infra-3135-p-red2-kvtkk at 683f1fdf): the reader marks Inbox rows, picks Tomorrow from the
// selection bar's Snooze selected asks with the keyboard, and presses Enter again on the trigger
// while the snooze is out. The trigger is held (`aria-disabled`), keeps the focus, opens nothing
// and sends no second snooze. Once the snooze lands and the bar goes, the focus is on the body,
// in Chromium, Firefox and WebKit at 1440x900 and 390x664. The same pick with no second Enter
// puts it on a row's checkbox at 1440 and on the Inbox list's own stop at 390, as the bar's
// hand-off says. At 3fce6150 the page's focus rescue put it on Answered by you, a row's checkbox
// or the Inbox list. The cause: the pick's Enter arms the bar's hand-off on the list's text box
// (the shared list picks at that box's keydown, components/MultiSelect.tsx:436-443, and puts the
// focus on its trigger, :312-318), which the pick takes away. A second Enter on the held trigger
// is a press on another control: armHandOff keeps the first press only for a press on its
// control or inside a control that press holds (components/focus-place.ts:782-795), read by
// `heldControl`, which answers null for an element gone from the page (:664-666). So it ends the
// pick's press and arms one on the trigger, held already at the arm, which nothing keeps live
// (:900-905), and when the snooze lands the bar's hand-off (components/SelectionBar.tsx:371-380)
// finds nothing armed. The rules: a repeated Enter on a held control keeps the first press as the
// cause (components/focus-place.ts:744-747), and a shared control whose own press takes the
// focused control away and drops the focus onto the body, where its code arms a hand-off, fails
// (the architect's ruling of 2026-11-23 21:2xZ, open-items.md, "#3729 sheds the rescue").
// Its engines: the clause of the `webkit` and `firefox` projects that names the rows
// INFRA-3135's round-25 tester pinned (e2e/README.md, "The Playwright configuration").
test("a second Enter on the held Snooze selected asks leaves the focus where the pick alone puts it once the snooze lands and the bar goes, never on the body @firefox @webkit", async ({
  page,
}) => {
  // Two widths, each with eight questions seeded and two snoozes held.
  test.setTimeout(120_000);
  await createProject({ key: "CORE", name: "Core" });
  // Every snooze sent while `holding` is held until the row lets it through, so the page is read
  // while the bar's write is out; the row lets each through once the reader's presses are done.
  let holding = false;
  const held: Route[] = [];
  await page.route("**/api/v1/me/asks/*/snooze", async (route) => {
    if (route.request().method() !== "PUT" || !holding) return route.fallback();
    held.push(route);
  });
  /** Where the keyboard focus rests once the selection bar has gone: the body, or the focused
   *  element and its place among the rows a pick seeded (`slots`, by ask id), as "the checkbox
   *  of the row below the marked two". An element in no seeded row - the Inbox list's own stop -
   *  is its own place. */
  const landingOf = (slots: Record<string, string>) =>
    page.evaluate((slots) => {
      const focused = document.activeElement;
      if (!(focused instanceof HTMLElement) || focused === document.body) {
        return { body: true, name: "the body", place: "the body" };
      }
      const words = (focused.getAttribute("aria-label") || focused.textContent || "")
        .replace(/\s+/g, " ")
        .trim()
        .slice(0, 40);
      const name = `${focused.tagName.toLowerCase()} "${words}"`;
      const row = focused.closest<HTMLElement>("[data-inbox-row]")?.dataset.inboxRow;
      if (row === undefined) return { body: false, name, place: name };
      const what = focused.matches('input[type="checkbox"]')
        ? "the checkbox"
        : `a ${focused.tagName.toLowerCase()}`;
      return { body: false, name, place: `${what} of ${slots[row] ?? "a row no pick seeded"}` };
    }, slots);
  const wrong: string[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);
    const landings: Partial<
      Record<"no second Enter" | "a second Enter", { body: boolean; name: string; place: string }>
    > = {};
    for (const press of ["no second Enter", "a second Enter"] as const) {
      const where = `Snooze selected asks at ${size.width}x${size.height} with ${press}`;
      // Four questions made oldest first, so the Inbox lists them newest first, over the rows an
      // earlier pick left: one above the two the reader marks, and one below them. Their titles
      // share most of their words, so each is filed past the server's duplicate check.
      const ids: string[] = [];
      for (const part of ["below", "second marked", "first marked", "above"]) {
        const owner = await createIssue({
          force: true,
          project: "CORE",
          title: `Snooze the ${part} row at ${size.width} with ${press}`,
        });
        const question = `Defer the ${part} row at ${size.width} with ${press}?`;
        ids.push((await createAsk(owner.key, { question }, SURFACE_SESSION)).id);
      }
      const [below = "", second = "", first = "", above = ""] = ids;
      const slots = {
        [above]: "the row above the marked two",
        [first]: "the first marked row",
        [second]: "the second marked row",
        [below]: "the row below the marked two",
      };
      await page.goto("/");
      for (const id of ids) await expect(inboxRow(page, id)).toBeVisible();
      await inboxRow(page, first).getByRole("checkbox").first().check();
      await inboxRow(page, second).getByRole("checkbox").first().check();
      const bar = page.getByRole("toolbar", { name: "Selected rows" });
      const trigger = listTrigger(bar, "Snooze selected asks");
      await trigger.focus();
      holding = true;
      await page.keyboard.press("Enter");
      await page.keyboard.type("tom");
      await expect(listOf(trigger).getByRole("option")).toHaveText(["Tomorrow"]);
      await page.keyboard.press("Enter");
      await expect
        .poll(() => held.length, { message: `${where}: the bar sent no snooze` })
        .toBeGreaterThan(0);
      await expect(trigger, `${where}: the trigger is not held`).toHaveAttribute(
        "aria-disabled",
        "true"
      );
      await expect(trigger, `${where}: the held trigger lost the focus`).toBeFocused();
      if (press === "a second Enter") {
        await page.keyboard.press("Enter");
        await nextFrames(page);
        await expect(trigger, `${where}: the held trigger opened its list`).toHaveAttribute(
          "aria-expanded",
          "false"
        );
      }
      holding = false;
      for (const route of held.splice(0)) await route.continue();
      await expect(bar).toHaveCount(0);
      await expect(inboxRow(page, first)).toHaveCount(0);
      await expect(inboxRow(page, second)).toHaveCount(0);
      // The bar's hand-off runs after the commit that took the bar away, so it is done after
      // these frames.
      await nextFrames(page);
      await nextFrames(page);
      // One read is the answer: the snooze has landed, the bar has gone and its hand-off has run.
      const landed = await landingOf(slots);
      landings[press] = landed;
      if (landed.body && press === "no second Enter") {
        wrong.push(`${where}: once the snooze lands and the bar goes the focus is on the body`);
      }
    }
    const alone = landings["no second Enter"];
    const again = landings["a second Enter"];
    if (alone !== undefined && again !== undefined && again.place !== alone.place) {
      wrong.push(
        `Snooze selected asks at ${size.width}x${size.height}: with a second Enter on the held trigger, once the snooze lands and the bar goes the focus is on ${again.body ? "the body" : `${again.name} (${again.place})`}; the same pick with no second Enter puts it on ${alone.name} (${alone.place})`
      );
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// INFRA-3135, round 25 (the tester's): the panel `+N more` opens lists the chips the line has no
// room for in a box at most 20rem tall that scrolls what it cannot hold (`MORE_PANEL_CLASS`,
// web/src/components/ControlRow.tsx:36, over `PANEL_FRAME`, web/src/components/PanelTrigger.tsx:12-13,
// drawn at ControlRow.tsx:524-552). At 390x664 these eleven narrowings put ten chips in it, 528 px
// of chips in a box 318 px tall, so the Tab key walks onto chips that start out of sight. Chromium
// and WebKit scroll each chip the focus lands on wholly into the box. Firefox scrolls the panel to
// 183 of the 210 px it can go and leaves the last chip, Waiting on you, 19 of its 44 px below the
// box's bottom, the same 600 ms later (builds Jobs infra-3135-c2-h-wp7ns and infra-3135-c3-h-rjqps
// at 683f1fdf). A keyboard reader then sees part of the chip Enter takes off, which round 13
// failed. The earlier chip focus row walks the same panel by Tab but reads a chip's clip sideways
// alone (`shownOf`), so a chip cut at the panel's bottom passes it.
// On a narrow bar the removal controls are in Filter. Seed enough chips to require vertical
// scrolling so the test catches clipping below the panel's visible edge.
// Its engines: the clause of the `webkit` and `firefox` projects that names the rows
// INFRA-3135's round-25 tester pinned (e2e/README.md, "The Playwright configuration").
// SLOW(>=2s): twenty-two seeded questions, ten narrowings, and the Filter panel walked chip by chip.
test("each chip the Tab key reaches in the Inbox's Filter panel stands wholly inside the panel's visible box while the panel scrolls, at 390 @firefox @webkit", async ({
  page,
}) => {
  await seedLongInbox();
  await page.setViewportSize({ height: 664, width: 390 });
  const main = page.getByTestId("main-content");
  const row = controlRow(main);
  const trigger = control(rowControls(main), CONTROL.panelTrigger);
  // Three priorities, three urgencies, two kinds, the one project and everyone's asks, a chip
  // each, over the seventeen questions they keep in the needs-you section; neither the text nor
  // the switch's choice draws one.
  await page.goto(
    "/?section=needs-you&q=Item&assignee=everyone&priority=P0,P1,P2&urgency=blocking,high,med&type=question,approval&project=CORE"
  );
  await showPhoneOptions(page);
  expect(
    await chipsLeaveLine(row, "390x664"),
    "390x664: the Inbox's bar is 640 px wide or wider"
  ).toBe(true);
  await expect(
    trigger,
    "390x664: the trigger does not count the ten narrowings"
  ).toHaveAccessibleName("Filter · 10");
  // Opened from the keyboard, the panel takes the focus onto its first control, its first chip.
  await trigger.focus();
  await page.keyboard.press("Enter");
  const panel = page.getByRole("dialog", { name: "Filter" });
  await expect(
    panel.getByRole("button", { name: REMOVE_CHIP }),
    "390x664: the Filter panel does not list every narrowing"
  ).toHaveCount(10);
  // The count of listed chips was waited for above, so the names read here are the whole list.
  const listed = await chipNames(panel);
  const standing: {
    name: string;
    above: number;
    below: number;
    left: number;
    right: number;
    chip: string;
    box: string;
    scrolled: number;
  }[] = [];
  for (const [index, name] of listed.entries()) {
    const chip = panel.getByRole("button", { exact: true, name });
    // The panel opens with the focus on its first chip, and each Tab moves it to the next.
    if (index > 0) await page.keyboard.press("Tab");
    await expect(
      chip,
      `390x664: the Tab key did not bring the focus to "${name}" in the Filter panel`
    ).toBeFocused();
    // The browser scrolls the panel to the chip as the focus moves onto it, so the boxes read
    // once the chip holds the focus are where they settle: Firefox's stood the same 600 ms later.
    // The visible box is the panel's padding box, cut by the window.
    const reading = await chip.evaluate((node) => {
      const holder = node.closest('[role="dialog"]') ?? document.documentElement;
      const frame = holder.getBoundingClientRect();
      const top = Math.max(0, frame.top + holder.clientTop);
      const left = Math.max(0, frame.left + holder.clientLeft);
      const bottom = Math.min(innerHeight, frame.top + holder.clientTop + holder.clientHeight);
      const right = Math.min(innerWidth, frame.left + holder.clientLeft + holder.clientWidth);
      const own = node.getBoundingClientRect();
      return {
        above: Math.max(0, top - own.top),
        below: Math.max(0, own.bottom - bottom),
        left: Math.max(0, left - own.left),
        right: Math.max(0, own.right - right),
        chip: `${Math.round(own.top)}-${Math.round(own.bottom)} px down, ${Math.round(own.left)}-${Math.round(own.right)} px across`,
        box: `${Math.round(top)}-${Math.round(bottom)} px down, ${Math.round(left)}-${Math.round(right)} px across`,
        scrolled: Math.round(holder.scrollTop),
      };
    });
    standing.push({ name, ...reading });
  }
  await test.info().attach("the Filter panel's chips walked by the Tab key at 390x664", {
    body: standing
      .map(
        ({ name, chip, box, scrolled }) => `${name}: ${chip}, box ${box}, scrolled ${scrolled} px`
      )
      .join("\n"),
    contentType: "text/plain",
  });
  // The row is about chips that start out of sight, so a panel that never scrolled read none.
  expect(
    Math.max(...standing.map(({ scrolled }) => scrolled)),
    `390x664: the Filter panel never scrolled while the Tab key walked ${listed.join(", ")}`
  ).toBeGreaterThan(0);
  // A pixel of rounding either way is no cut.
  const cut = standing.flatMap(({ name, above, below, left, right, chip, box, scrolled }) => {
    const sides = [
      [above, "above"],
      [below, "below"],
      [left, "left of"],
      [right, "right of"],
    ] as const;
    const out = sides
      .filter(([pixels]) => pixels > 1)
      .map(([pixels, side]) => `${Math.round(pixels)}px ${side}`);
    return out.length === 0
      ? []
      : [
          `390x664: "${name}" holds the focus with ${out.join(" and ")} the panel's visible box (the chip at ${chip}, the box at ${box}, the panel scrolled ${scrolled} px)`,
        ];
  });
  // R1, R8 and the keyboard's own promise in ControlRow.tsx: below 640 px every chip is one the
  // Filter panel lists at its top and the Tab key reaches whole, so a keyboard reader sees which
  // narrowing Enter takes off.
  expect(cut, cut.join("; ")).toEqual([]);
});

// INFRA-3135, round 25 (the tester's; measured at 683f1fdf in builds Jobs
// infra-3135-f-h-ch-2mcxd, infra-3135-f-h-fi-j5t4t and infra-3135-f-h-we-glhk8, again in
// infra-3135-f-h2-ch-g4f2b, infra-3135-f-h2-fi-k2jtf and infra-3135-f-h2-we-spngw, and at 3fce6150
// in infra-3135-f-b-ch-6v9q6, infra-3135-f-b-fi-scqg8 and infra-3135-f-b-we-mx5fq): on the Inbox at
// 390x664, narrowed to its questions with threads waiting above them, the window scrolled 30 px
// with the control row in sight, Enter on the only chip hands the focus to the Filter trigger
// (components/ControlRow.tsx:438-439), and in the same commit the Inbox's anchor holds the row
// nearest the list's centre in place once the window is scrolled at all
// (features/shell/ViewportAnchor.tsx:541-549, mounted at features/inbox/Inbox.tsx:2634) and
// scrolls the window by every row the cleared narrowing draws above that row
// (ViewportAnchor.tsx:744-748). The window went from 30 px to 797 px and the trigger stood at
// -668 px; Enter on Clear filters took it from 30 px to 1,740 px, the trigger at -1,611 px.
// This row, run at 683f1fdf in builds Job infra-3135-f-red-62spp over three threads, read 30 px
// -> 1,269 px with the trigger at -1,140 px after either press (Firefox: 1,265.7 px, -1,137 px).
// Chromium, Firefox and WebKit alike; with the window at 0 the anchor holds no row and the trigger
// stays wholly in sight. A shared control's own press that lands the focus out of sight is a
// failure of this pull request's controls (open-items.md, the rescue's removal, 2026-11-23 21:2xZ).
// WebKit's own scroll anchoring adjusts a layout late (features/shell/ViewportAnchor.tsx:328-332),
// beside the anchor's, so the row runs in all three engines.
// The panel stays open after its last chip is removed. Check its first field after the list's
// scroll settles so a later scroll cannot leave the focused control out of view.
// Its engines: the clause of the `webkit` and `firefox` projects that names the rows
// INFRA-3135's round-25 tester pinned (e2e/README.md, "The Playwright configuration").
// SLOW(>=2s): twenty-three seeded rows, and two presses at 390 px waiting out the list's redraw.
test("taking off the Inbox's only narrowing by its chip in the Filter panel at 390 leaves the focus on a control in sight, with the window scrolled a little or not at all, and no Clear filters is drawn there @firefox @webkit", async ({
  page,
}) => {
  test.setTimeout(120_000);
  await page.setViewportSize({ height: 664, width: 390 });
  await createProject({ key: "CORE", name: "Core" });
  // The questions first and the threads last, so the threads are the newest rows: the ones the
  // narrowing to questions leaves out and that come back at the head of the list when it goes.
  for (let index = 0; index < 20; index++) {
    const issue = await createIssue({ project: "CORE", title: `Narrowed ask ${index}` });
    await createAsk(
      issue.key,
      { question: `Narrowed ${index}: what is the rule?` },
      SURFACE_SESSION
    );
  }
  for (let index = 0; index < 3; index++) {
    const issue = await createIssue({ project: "CORE", title: `Unnarrowed thread ${index}` });
    await seedCommentThread(issue.key, `Unnarrowed ${index}: when does it run?`, "At 03:00.");
  }
  const main = page.getByTestId("main-content");
  const row = controlRow(main);
  const trigger = control(rowControls(main), CONTROL.panelTrigger);
  const panel = page.getByRole("dialog", { name: "Filter" });
  const chip = panel.getByRole("button", { name: REMOVE_CHIP });
  const clear = row.getByRole("button", { exact: true, name: "Clear filters" });
  const rows = page.locator("[data-inbox-row]");
  const threads = page.locator('[data-inbox-row^="reply:"]');
  /** What holds the keyboard focus: its name, its `data-control`, its top, and whether the
   *  window and every box that clips it show the whole of it; the body is in no sight. */
  const focusNow = () =>
    page.evaluate(() => {
      const focused = document.activeElement;
      if (!(focused instanceof HTMLElement) || focused === document.body) {
        return { control: null, inSight: false, name: "the body", top: null };
      }
      const own = focused.getBoundingClientRect();
      let top = 0;
      let bottom = window.innerHeight;
      let left = 0;
      let right = window.innerWidth;
      for (let box = focused.parentElement; box !== null; box = box.parentElement) {
        const style = getComputedStyle(box);
        const clip = box.getBoundingClientRect();
        if (style.overflowY !== "visible") {
          top = Math.max(top, clip.top);
          bottom = Math.min(bottom, clip.bottom);
        }
        if (style.overflowX !== "visible") {
          left = Math.max(left, clip.left);
          right = Math.min(right, clip.right);
        }
      }
      return {
        control: focused.getAttribute("data-control"),
        inSight:
          own.height > 0 &&
          own.top >= top - 1 &&
          own.bottom <= bottom + 1 &&
          own.left >= left - 1 &&
          own.right <= right + 1,
        name: focused.getAttribute("aria-label") || focused.textContent?.trim() || focused.tagName,
        top: Math.round(own.top),
      };
    });
  const wrong: string[] = [];
  for (const offset of [30, 0]) {
    const where = `Inbox at 390x664, the window at ${offset} px, Enter on the only chip`;
    await page.goto("/?group=none&type=question");
    await showPhoneOptions(page);
    await expect(
      trigger,
      `${where}: the trigger does not count one narrowing`
    ).toHaveAccessibleName("Filter · 1");
    await expect(rows.nth(12), `${where}: the list is no longer than the window`).toBeAttached();
    await expect(threads, `${where}: the narrowing lists a thread`).toHaveCount(0);
    // R8: below 640 px of the bar's width no Clear filters stands beside the trigger.
    expect(await chipsLeaveLine(row, where), `${where}: the bar is 640 px wide or wider`).toBe(
      true
    );
    await expect(clear, `${where}: Clear filters stands in the narrow bar`).toHaveCount(0);
    await page.evaluate((top) => window.scrollTo(0, top), offset);
    // The trigger is focused where it stands, so the focus itself scrolls nothing; Enter opens
    // the panel with the focus on its first control, the only chip.
    await trigger.evaluate((node) => (node as HTMLElement).focus({ preventScroll: true }));
    await page.keyboard.press("Enter");
    await expect(chip, `${where}: the Filter panel does not list the one narrowing`).toHaveCount(1);
    await expect(chip, `${where}: the Filter panel opened with the focus elsewhere`).toBeFocused();
    // Where the window stands just before the press, read once it has held still after the
    // scroll and the open above; it is only reported, never branched on.
    const before = await settledScrollTop(page);
    await page.keyboard.press("Enter");
    await expect(chip, `${where}: the narrowing stayed on`).toHaveCount(0);
    await expect(threads, `${where}: the list did not draw the threads again`).toHaveCount(3);
    // The commit that drew the threads ran the panel's hand-off and the list's anchor in its
    // layout effects, so the window is read once it has held still after them; it is only
    // reported.
    await nextFrames(page);
    const after = await settledScrollTop(page);
    // One read is the answer: the hand-off and the anchor ran in the commit waited for above,
    // and the window has settled since, so nothing moves the focus or the page after this.
    const focus = await focusNow();
    if (!focus.inSight) {
      wrong.push(
        `${where}: the focus is on "${focus.name}" (data-control ${focus.control}), its top at ${focus.top} px in the 664 px window, out of sight; window.scrollY ${before} -> ${after}`
      );
    }
  }
  // A keyboard reader who takes the narrowing off is left on a control they cannot see: their next
  // Tab starts from a place the window has carried away from them.
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): twenty labelled issues seeded, and at each of two widths the issue header's Status
// and the project List's Labels filter walked by the arrows, then narrowed by a word and cleared.
// INFRA-3135, round 26 (the tester's, measured in builds Jobs infra-3135-p-hc-pmzhr and
// infra-3135-p-hfw-wx7zj at 8e7e463a and infra-3135-p-bc-td6pm and infra-3135-p-bfw-4tfm7 at
// 34dc6a07, and this row in infra-3135-p-red-7lb7z and infra-3135-p-red2-p8kpf at 8e7e463a): the
// reader opens a shared list from the keyboard, walks it with ArrowDown until its box has scrolled,
// and types a letter that narrows it. The list marks its first remaining option active and the box
// stays where the arrows left it, so that option stands wholly above what the box shows: Triage 39
// px above it in the issue header's Status after "e", lab-01 259 px above it in the project List's
// Labels filter after "1", and the same in the Inbox Filter panel's Project list, the issue's
// Assignee and the Delivery page's Repository and Author lists, in Chromium, Firefox and WebKit at
// 1440x900 and 390x664. Clearing the word leaves the first option out of sight too: lab-01 611 px
// above it in Firefox and WebKit, 655 px in Chromium. Enter then picks an option the reader cannot
// see. At 34dc6a07 the arrows scrolled the box nothing, so a walk never took the box off its top; a
// box the reader scrolled with PageDown left the first option out of sight the same way once the
// word was cleared. The cause: a change of the text box's word sets no active value
// (components/MultiSelect.tsx:704-711), so the list marks its first row active (:322), and only the
// arrows and a single pick's open scroll the box to the option they mark (`showOption`). The rule
// (the architect's ruling of 2026-11-24 08:07Z on round 25's Status row): the shared list shows the
// option it marks active, on every list it draws.
// Its engines: the clause of the `webkit` and `firefox` projects that names the rows
// INFRA-3135's round-26 tester pinned (e2e/README.md, "The Playwright configuration").
test("the shared list keeps the option it marks active wholly inside its box when a typed word narrows it and when the word is cleared, in the issue header's Status and the project List's Labels filter, at 1440 and 390 @firefox @webkit", async ({
  page,
}) => {
  // Two widths, each with an issue page's Status and the project List's Labels filter walked.
  test.setTimeout(120_000);
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Statuses in sight" });
  for (let label = 1; label <= 20; label += 1) {
    const labelled = await createIssue({ project: "CORE", title: `Labelled ${label}` });
    await patchIssue(labelled.key, { labels: [`lab-${String(label).padStart(2, "0")}`] });
  }
  /** Where the option the open list marks active (its text box's `aria-activedescendant`) stands
   *  in the list's scroll box, in that box's content: the option's top and bottom, and the part
   *  of the content the box shows - below what it draws stuck to its top (the text box), above
   *  what it draws stuck to its bottom (the Clear foot), and cut to the window - with the box's
   *  scrollTop and height. `inside` is whether the option stands wholly in that part. */
  const activeOptionSight = () =>
    page.evaluate(() => {
      const id = document.activeElement?.getAttribute("aria-activedescendant") ?? "";
      const option = id === "" ? null : document.getElementById(id);
      const none = {
        bottom: 0,
        height: 0,
        inside: false,
        name: "no option",
        scrollTop: 0,
        shownBottom: 0,
        shownTop: 0,
        top: 0,
      };
      if (option === null) return none;
      const spoken = option.getAttribute("aria-label") ?? option.textContent ?? "";
      const name = `"${spoken.replace("✓", "").replace(/\s+/g, " ").trim()}"`;
      let found = option.parentElement;
      while (found !== null && !/(auto|scroll)/.test(getComputedStyle(found).overflowY)) {
        found = found.parentElement;
      }
      if (found === null) return { ...none, name };
      const box = found;
      const boxTop = box.getBoundingClientRect().top + box.clientTop;
      let shownTop = Math.max(boxTop, 0);
      let shownBottom = Math.min(boxTop + box.clientHeight, window.innerHeight);
      for (const child of box.children) {
        if (getComputedStyle(child).position !== "sticky") continue;
        const stuck = child.getBoundingClientRect();
        if (stuck.top <= boxTop + 1) shownTop = Math.max(shownTop, stuck.bottom);
        else if (stuck.bottom >= boxTop + box.clientHeight - 1) {
          shownBottom = Math.min(shownBottom, stuck.top);
        }
      }
      const own = option.getBoundingClientRect();
      const content = (y: number) => Math.round(y - boxTop + box.scrollTop);
      return {
        bottom: content(own.bottom),
        height: box.clientHeight,
        inside: own.top >= shownTop - 1 && own.bottom <= shownBottom + 1,
        name,
        scrollTop: Math.round(box.scrollTop),
        shownBottom: content(shownBottom),
        shownTop: content(shownTop),
        top: content(own.top),
      };
    });
  // Each list: how it is reached, its options, how many ArrowDown take its box off its top (its
  // box shows five options), and the letter that narrows it while leaving more than the box shows.
  // The Labels filter is walked to its last option: with its box scrolled 215 px, at lab-10, the
  // narrowing left lab-01 in sight in all three engines (builds Job infra-3135-p-red-7lb7z), and
  // with the box scrolled to its end the narrowing leaves it at 259 px.
  const lists = [
    {
      name: "the issue header's Status",
      listbox: "Status options",
      options: 8,
      downs: 5,
      word: "e",
      narrowed: 6,
      reach: async () => {
        await page.goto(`/issues/${issue.key}/artifacts`);
        return listTrigger(page.getByTestId("issue-header"), "Status");
      },
    },
    {
      name: "the project List's Labels filter",
      listbox: "Labels options",
      options: 20,
      downs: 19,
      word: "1",
      narrowed: 11,
      reach: async () => {
        await openIssuesTab(page, "CORE", "List");
        await expect(page.locator("[data-issue-row]").first()).toBeVisible();
        return filterPicker(page, "Labels");
      },
    },
  ];
  const wrong: string[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);
    for (const list of lists) {
      const where = `${list.name} at ${size.width}x${size.height}`;
      const trigger = await list.reach();
      await expect(trigger).toBeVisible();
      await trigger.focus();
      await page.keyboard.press("Enter");
      const listbox = page.getByRole("listbox", { name: list.listbox });
      await expect(listbox.getByRole("option")).toHaveCount(list.options);
      for (let step = 0; step < list.downs; step += 1) {
        await page.keyboard.press("ArrowDown");
        await nextFrames(page);
      }
      // The word below is typed into a list whose box the arrows have taken off its top.
      await expect
        .poll(() => listbox.evaluate((node) => node.parentElement?.scrollTop ?? 0), {
          message: `${where}: ${list.downs} ArrowDown scrolled the list's box nothing`,
        })
        .toBeGreaterThan(0);
      for (const { change, key, count } of [
        { change: `typing "${list.word}"`, key: list.word, count: list.narrowed },
        { change: "clearing the word", key: "Backspace", count: list.options },
      ]) {
        await page.keyboard.press(key);
        await expect(listbox.getByRole("option")).toHaveCount(count);
        await nextFrames(page);
        // One read is the answer: the list has drawn its rows, and nothing else scrolls the box.
        const sight = await activeOptionSight();
        if (!sight.inside) {
          wrong.push(
            `${where}: after ${list.downs} ArrowDown and ${change} the list marks ${sight.name} active at ${sight.top}-${sight.bottom} px of its content, and its box shows ${sight.shownTop}-${sight.shownBottom} px of it (scrollTop ${sight.scrollTop}, height ${sight.height}): the active option is out of sight`
          );
        }
      }
      await page.keyboard.press("Escape");
      await expect(trigger).toHaveAttribute("aria-expanded", "false");
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// INFRA-3135, round 27 (the tester's), by the architect's rulings of 2026-11-25 05:3xZ (every
// landing of the selection bar's return takes the least scroll, to the nearest edge) and 13:21Z,
// which counts this row: the least scroll shows the checkbox whole by the least distance, with no
// room added for the foot the bar left. Measured at 7deb75af in builds Jobs infra-3135-f-h1-qgpz2
// (the List) and infra-3135-f-h2-n8pwt (the Inbox), in Chromium, Firefox and WebKit at 390x664:
// with the checkbox of the row marked last cut by the window's bottom edge, Clear selection
// scrolls the window 80 px past the cut - 86 px for a cut of 6 px on the project List, 85 px for
// 4.5 px and 92 px for 11.5 px on the Inbox - and leaves the checkbox 80 px above the window's
// bottom. Cut by the window's top edge, the same press scrolls the cut alone. 5ae79d88
// (infra-3135-f-b1-q7ttr, infra-3135-f-b2-jwrlv) centred the checkbox instead, 372 px and 369 px.
// The landing shows the checkbox with `scrollIntoView({ block: "nearest" })`
// (components/focus-place.ts:528, through `landWhole` from components/SelectionBar.tsx:314), and
// the engine keeps clear of the root's `scroll-padding-bottom: 5rem`, which main sets below
// 1280 px for the review sheet at the foot of the screen (web/src/styles.css:415).
// Its engines: the clause of the `webkit` and `firefox` projects that names the rows
// INFRA-3135's round-27 tester pinned (e2e/README.md, "The Playwright configuration").
// SLOW(>=2s): forty issues and thirty asks seeded, and three Clear selection presses read once the window settles.
test("at 390 the selection bar's return to the row marked last, with its checkbox cut by the window's bottom edge, scrolls the window no further than the cut, on the project List and the Inbox, as it does with the checkbox cut by the window's top edge @firefox @webkit", async ({
  page,
}) => {
  test.setTimeout(180_000);
  await page.setViewportSize({ height: 664, width: 390 });
  await createProject({ key: "WIN", name: "Window" });
  for (let index = 0; index < 40; index++) {
    await createIssue({ project: "WIN", title: `Window row ${index}` });
  }
  await createProject({ key: "ASKS", name: "Asks" });
  for (let index = 0; index < 30; index++) {
    const owner = await createIssue({ force: true, project: "ASKS", title: `Ask owner ${index}` });
    await createAsk(owner.key, { question: `Ask ${index}: which way?` }, SURFACE_SESSION);
  }
  /** The rect of the element `selector` finds and the window's scroll. */
  const standing = (selector: string) =>
    page.evaluate((selector) => {
      const own = document.querySelector(selector)?.getBoundingClientRect();
      return {
        bottom: own?.bottom ?? Number.NaN,
        scrollY: window.scrollY,
        top: own?.top ?? Number.NaN,
      };
    }, selector);
  /** Whether the focused element is the one `selector` finds. */
  const focusedIs = (selector: string) =>
    page.evaluate(
      (selector) => document.activeElement === document.querySelector(selector),
      selector
    );
  const landings: { ok: boolean; text: string }[] = [];
  /** Presses Clear selection in `bar` and reads how far the checkbox `selector` finds moved,
   *  against the cut it stood at before the press. */
  const clearAndRead = async (
    where: string,
    bar: Locator,
    selector: string,
    edge: "bottom" | "top"
  ) => {
    const before = await standing(selector);
    const cut = edge === "bottom" ? before.bottom - 664 : -before.top;
    await bar.getByRole("button", { exact: true, name: "Clear selection" }).focus();
    await page.keyboard.press("Enter");
    await expect(bar).toHaveCount(0);
    await expect
      .poll(() => focusedIs(selector), { message: `${where}: the focus is not on the checkbox` })
      .toBe(true);
    await settledScrollTop(page);
    await nextFrames(page);
    // One read is the answer: the bar has gone, the focus has landed on the checkbox and the
    // window has held still, so nothing moves the focus or the window after this.
    const after = await standing(selector);
    const moved = Math.abs(after.top - before.top);
    const scrolled = Math.round(after.scrollY - before.scrollY);
    landings.push({
      ok: after.top >= -1 && after.bottom <= 665 && moved <= cut + 1,
      text:
        `${where}: the checkbox was cut by ${Math.round(cut * 10) / 10} px, and the window ` +
        `scrolled ${scrolled} px, leaving it at top ${Math.round(after.top * 10) / 10} to bottom ` +
        `${Math.round(after.bottom * 10) / 10}`,
    });
  };

  // The project List: the table's box stands below the window's middle and runs past its bottom,
  // and the box scrolls the checkbox of the row marked last to half its height below that bottom.
  const issueBar = page.getByRole("toolbar", { name: "Selected issues" });
  const box = page.getByTestId("issues-table-scroll");
  const issueRows = page.locator("[data-issue-row]");
  await openIssuesTab(page, "WIN", "List");
  await expect.poll(() => issueRows.count()).toBeGreaterThanOrEqual(12);
  await box.evaluate((node) => {
    window.scrollBy(0, node.getBoundingClientRect().top - 60);
    node.scrollTop = (node.scrollHeight - node.clientHeight) / 2;
  });
  await settledScrollTop(page);
  await settledScrollTop(box);
  // The rows read once the box has held still; they only name the row marked, one in the middle.
  const order = await issueRows.evaluateAll((nodes) =>
    nodes.map((node) => node.getAttribute("data-issue-row") ?? "")
  );
  const issue = order[Math.floor(order.length / 2)] ?? "";
  const issueMark = page.getByRole("checkbox", { exact: true, name: `Select ${issue}` });
  await issueMark.focus();
  await page.keyboard.press("Space");
  await expect(issueMark).toBeChecked();
  await issueMark.evaluate((mark) => {
    const scroller = mark.closest<HTMLElement>('[data-testid="issues-table-scroll"]');
    window.scrollBy(0, (scroller?.getBoundingClientRect().top ?? 0) - (window.innerHeight - 260));
    const own = mark.getBoundingClientRect();
    scroller?.scrollBy(0, own.top - (window.innerHeight - own.height / 2));
  });
  await settledScrollTop(page);
  await settledScrollTop(box);
  await clearAndRead(
    "project List with the checkbox cut by the window's bottom edge",
    issueBar,
    `[data-issue-row="${issue}"] input[type="checkbox"]`,
    "bottom"
  );

  // The Inbox: the window scrolls its rows, and the checkbox of the row marked last stands cut by
  // 30% of its height at the window's bottom edge, then at its top edge.
  const rowBar = page.getByRole("toolbar", { name: "Selected rows" });
  for (const edge of ["bottom", "top"] as const) {
    await page.goto("/?group=none");
    await expect.poll(() => page.locator("[data-inbox-row]").count()).toBeGreaterThanOrEqual(20);
    // The rows read once the poll above found the list drawn; they only name the rows marked.
    const ids = await page
      .locator("[data-inbox-row]")
      .evaluateAll((nodes) => nodes.map((node) => node.getAttribute("data-inbox-row") ?? ""));
    const upper = ids[12] ?? "";
    const lower = ids[13] ?? "";
    // The lower row first, so the row marked last is the upper one.
    for (const id of [lower, upper]) await inboxRow(page, id).getByRole("checkbox").first().check();
    await expect(rowBar).toBeVisible();
    await inboxRow(page, upper)
      .getByRole("checkbox")
      .first()
      .evaluate((mark, edge) => {
        const own = mark.getBoundingClientRect();
        window.scrollBy(
          0,
          edge === "bottom"
            ? own.bottom - (window.innerHeight + own.height * 0.3)
            : own.top + own.height * 0.3
        );
      }, edge);
    await settledScrollTop(page);
    await clearAndRead(
      `Inbox with the checkbox cut by the window's ${edge} edge`,
      rowBar,
      `[data-inbox-row="${upper}"] input[type="checkbox"]`,
      edge
    );
  }
  // A scroll past the cut moves the reader's rows further than showing the checkbox needs, here
  // by the room main keeps for a foot sheet that neither page draws.
  expect(
    landings.map((landing) => landing.ok),
    landings.map((landing) => landing.text).join("; ")
  ).toEqual(landings.map(() => true));
});

/** The rect of the Inbox row `id` itself, the element R8's landing gives the focus to. */
function rowRect(page: Page, id: string): Promise<{ bottom: number; top: number }> {
  return page.evaluate((id) => {
    const own = document.querySelector(`[data-inbox-row="${id}"]`)?.getBoundingClientRect();
    return { bottom: own?.bottom ?? Number.NaN, top: own?.top ?? Number.NaN };
  }, id);
}

// INFRA-3135, round 28 (the tester's), by the architect's ruling of 2026-11-25 05:3xZ (every
// landing of the selection bar's return takes the least scroll to its nearest edge, and a landing
// partly in sight is shown whole). Measured at 5a444912 in builds Job infra-3135-f8-h3-wwf5b and
// at 4f1ad776 in infra-3135-f8-b3-4prbk: with two Inbox threads marked and the checkbox of the
// row marked last cut by 30% at the bottom edge of what the reader sees (the list's box at
// 1440x900, the window at 390x664), the bar's Dismiss lands the focus on the checkbox of the row
// now at the place in Chromium and Firefox, shown whole by a scroll of the cut alone (5 px), and
// 4f1ad776 shows it whole in all three engines. In WebKit at 5a444912 the box (1440) or the window (390)
// instead moves back by the rows the Dismiss took away - 162 px in the box, 940 px in the window
// - and the focus is left on that checkbox wholly below the reader's sight (its top at 1027 px
// under a box that ends at 876, at 1593 px in a window 664 px high), with no scroll to show it:
// `ViewportAnchor.showFocused` (features/shell/ViewportAnchor.tsx:679) leaves a control wholly out
// of sight where it is, and by the time it reads the landing, the anchoring has moved it out.
// The race is WebKit's: this row failed 4 of 6 WebKit repeats at 5a444912 (builds Jobs
// infra-3135-infra-3135-red28-krw9f and -final28-wglpb), both widths together in a failing run,
// and it passes in every Chromium and Firefox run there, where the landing is right; at 4f1ad776
// WebKit's landing at 1440 was whole in 3 of 3 probe runs. So a pass at a fixed head counts only
// over 8 or more WebKit repeats (the architect, 2026-11-25 21:20Z).
// Clip the row rather than its checkbox. The next row itself takes focus, so its box
// determines the least scroll needed after the marked rows leave.
// Its engines: the clause of the `webkit` and `firefox` projects that names the rows
// INFRA-3135's round-28 tester pinned (e2e/README.md, "The Playwright configuration").
// SLOW(>=2s): eighty threads seeded, and two Dismiss presses read once the scroll settles.
test("the Inbox bar's Dismiss with the row marked last cut by 30% at the bottom of the reader's sight shows the row now at the place whole by the least scroll, at 1440 and 390 @firefox @webkit", async ({
  page,
}) => {
  test.setTimeout(240_000);
  await createProject({ key: "CORE", name: "Core" });
  for (let index = 0; index < 80; index++) {
    const issue = await createIssue({ project: "CORE", title: `Thread issue ${index}` });
    await seedCommentThread(
      issue.key,
      `Thread ${index}: when does it run?`,
      `At 0${index % 10}:00.`
    );
  }
  const bar = page.getByRole("toolbar", { name: "Selected rows" });
  /** The part of the window the reader sees the Inbox's rows in: the list's own box where it
   *  scrolls (a desktop), else the window; and that scroller's scroll. */
  const readerSight = () =>
    page.evaluate(() => {
      const box = document.querySelector<HTMLElement>('[data-testid="inbox-list"]');
      const scrolls =
        box !== null &&
        box.scrollHeight > box.clientHeight + 1 &&
        getComputedStyle(box).overflowY !== "visible";
      const frame = scrolls && box !== null ? box.getBoundingClientRect() : null;
      return {
        bottom: Math.min(window.innerHeight, frame?.bottom ?? window.innerHeight),
        scroll: scrolls && box !== null ? box.scrollTop : window.scrollY,
        top: Math.max(0, frame?.top ?? 0),
      };
    });
  /** The rect of the checkbox of the Inbox row `id`. */
  const checkboxRect = (id: string) =>
    page.evaluate((id) => {
      const own = document
        .querySelector(`[data-inbox-row="${id}"] input[type="checkbox"]`)
        ?.getBoundingClientRect();
      return {
        bottom: own?.bottom ?? Number.NaN,
        height: own?.height ?? Number.NaN,
        top: own?.top ?? Number.NaN,
      };
    }, id);
  const landings: { ok: boolean; text: string }[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 664, width: 390 },
  ]) {
    const where = `Inbox at ${size.width}x${size.height}`;
    await page.setViewportSize(size);
    await page.goto("/?group=none");
    await expect.poll(() => page.locator("[data-inbox-row]").count()).toBeGreaterThanOrEqual(20);
    // The rows read once the poll above found the list drawn; they only name the rows marked and
    // the one after them.
    const ids = await page
      .locator("[data-inbox-row]")
      .evaluateAll((nodes) => nodes.map((node) => node.getAttribute("data-inbox-row") ?? ""));
    const upper = ids[12] ?? "";
    const lower = ids[13] ?? "";
    const after = ids[14] ?? "";
    // The lower row first, so the row marked last is the upper one.
    for (const id of [lower, upper]) await inboxRow(page, id).getByRole("checkbox").first().check();
    await expect(bar).toBeVisible();
    // The upper row's checkbox is cut by 30% of its height at the bottom of the reader's sight.
    const view = await readerSight();
    const own = await checkboxRect(upper);
    const by = own.bottom - (view.bottom + own.height * 0.3);
    await page.evaluate((by) => {
      const box = document.querySelector<HTMLElement>('[data-testid="inbox-list"]');
      if (
        box !== null &&
        box.scrollHeight > box.clientHeight + 1 &&
        getComputedStyle(box).overflowY !== "visible"
      )
        box.scrollBy(0, by);
      else window.scrollBy(0, by);
    }, by);
    await settledScrollTop(page);
    await settledScrollTop(page.getByTestId("inbox-list"));
    await nextFrames(page);
    const before = await readerSight();
    const placed = await rowRect(page, upper);
    const cut = placed.bottom - before.bottom;
    await bar.getByRole("button", { name: /selected threads$/u }).focus();
    await page.keyboard.press("Enter");
    await expect(page.locator(`[data-inbox-row="${upper}"]`)).toHaveCount(0, { timeout: 15_000 });
    await expect(page.locator(`[data-inbox-row="${lower}"]`)).toHaveCount(0, { timeout: 15_000 });
    await expect
      .poll(
        () =>
          page.evaluate(
            (id) => document.activeElement === document.querySelector(`[data-inbox-row="${id}"]`),
            after
          ),
        { message: `${where}: the focus is not on the row now at the place` }
      )
      .toBe(true);
    await settledScrollTop(page);
    await settledScrollTop(page.getByTestId("inbox-list"));
    await nextFrames(page);
    // One read is the answer: both rows have gone, the focus has landed and the scroll has held
    // still, so nothing moves the focus or the rows after this.
    const now = await readerSight();
    // Read in the same settled moment as the sight above, so it is where the press left it.
    const landed = await rowRect(page, after);
    const scrolled = Math.round(now.scroll - before.scroll);
    landings.push({
      ok:
        landed.top >= now.top - 1 &&
        landed.bottom <= now.bottom + 1 &&
        Math.abs(scrolled) <= cut + 1,
      text:
        `${where}: the row marked last was cut by ${Math.round(cut * 10) / 10} px, ` +
        `the rows scrolled ${scrolled} px, and the row now at the place stands at top ` +
        `${Math.round(landed.top)} to bottom ${Math.round(landed.bottom)} in a sight from ` +
        `${Math.round(now.top)} to ${Math.round(now.bottom)}`,
    });
  }
  expect(
    landings.map((landing) => landing.ok),
    landings.map((landing) => landing.text).join("; ")
  ).toEqual(landings.map(() => true));
});

// INFRA-3135, round 28 (the tester's), by the architect's rulings of 2026-11-25 05:3xZ (every
// landing of the selection bar's return takes the least scroll to its nearest edge, and a landing
// partly in sight is shown whole) and 20:3xZ, which counts this row: it is the 70%-cut rule of the
// round-27 row on Take out of epic (eba5a52d), on the Inbox's Snooze, since the shared bar carries
// one rule on both pages. Measured at 5a444912 in builds Job infra-3135-f8-h3-wwf5b and at
// 4f1ad776 in infra-3135-f8-b3-4prbk, at 1440x900: with two asks marked and the checkbox of the
// row marked last cut by 70% at the bottom edge of the Inbox list's box, the bar's Snooze
// (Tomorrow) lands the focus on the checkbox of the row now at the place in Chromium and Firefox,
// shown whole by a scroll of the cut (11 px). In WebKit it leaves the focus on the page body.
// Measure the cut and landing with the full rows. A visible checkbox does not establish
// that the focused row is visible.
// Its engines: the clause of the `webkit` and `firefox` projects that names the rows
// INFRA-3135's round-28 tester pinned (e2e/README.md, "The Playwright configuration").
// SLOW(>=2s): thirty asks seeded, and one Snooze read once the list's box settles.
test("the Inbox bar's Snooze with the row marked last cut by 70% at the list's bottom edge shows the row now at the place whole by the least scroll @firefox @webkit", async ({
  page,
}) => {
  test.setTimeout(180_000);
  await page.setViewportSize({ height: 900, width: 1440 });
  await createProject({ key: "ASKS", name: "Asks" });
  for (let index = 0; index < 30; index++) {
    const owner = await createIssue({ force: true, project: "ASKS", title: `Ask owner ${index}` });
    await createAsk(owner.key, { question: `Ask ${index}: which way?` }, SURFACE_SESSION);
  }
  const bar = page.getByRole("toolbar", { name: "Selected rows" });
  const list = page.getByTestId("inbox-list");
  /** The part of the window the list's box shows its rows in, and the box's scroll. */
  const readerSight = () =>
    list.evaluate((box) => {
      const frame = box.getBoundingClientRect();
      return {
        bottom: Math.min(window.innerHeight, frame.bottom),
        scroll: box.scrollTop,
        top: Math.max(0, frame.top),
      };
    });
  /** The rect of the checkbox of the Inbox row `id`. */
  const checkboxRect = (id: string) =>
    page.evaluate((id) => {
      const own = document
        .querySelector(`[data-inbox-row="${id}"] input[type="checkbox"]`)
        ?.getBoundingClientRect();
      return {
        bottom: own?.bottom ?? Number.NaN,
        height: own?.height ?? Number.NaN,
        top: own?.top ?? Number.NaN,
      };
    }, id);
  await page.goto("/?group=none");
  await expect.poll(() => page.locator("[data-inbox-row]").count()).toBeGreaterThanOrEqual(20);
  // The rows read once the poll above found the list drawn; they only name the rows marked and
  // the one after them.
  const ids = await page
    .locator("[data-inbox-row]")
    .evaluateAll((nodes) => nodes.map((node) => node.getAttribute("data-inbox-row") ?? ""));
  const upper = ids[12] ?? "";
  const lower = ids[13] ?? "";
  const after = ids[14] ?? "";
  // The lower row first, so the row marked last is the upper one.
  for (const id of [lower, upper]) await inboxRow(page, id).getByRole("checkbox").first().check();
  await expect(bar).toBeVisible();
  // The upper row's checkbox is cut by 70% of its height at the bottom edge of the list's box.
  const view = await readerSight();
  const own = await checkboxRect(upper);
  await list.evaluate(
    (box, by) => box.scrollBy(0, by),
    own.bottom - (view.bottom + own.height * 0.7)
  );
  await settledScrollTop(list);
  await nextFrames(page);
  const before = await readerSight();
  const placed = await rowRect(page, upper);
  const cut = placed.bottom - before.bottom;
  const trigger = listTrigger(bar, "Snooze selected asks");
  await trigger.focus();
  await page.keyboard.press("Enter");
  await page.keyboard.type("tom");
  // Match the label prefix because the shortcut digit follows the option's words.
  await expect(listOf(trigger).getByRole("option")).toHaveText([/^Tomorrow/]);
  await page.keyboard.press("Enter");
  await expect(page.locator(`[data-inbox-row="${upper}"]`)).toHaveCount(0, { timeout: 15_000 });
  await expect(page.locator(`[data-inbox-row="${lower}"]`)).toHaveCount(0, { timeout: 15_000 });
  await settledScrollTop(list);
  await settledScrollTop(page);
  await nextFrames(page);
  // One read is the answer: both rows have gone and the box has held still, so nothing moves the
  // focus or the rows after this.
  const now = await readerSight();
  // Read in the same settled moment as the sight above, so it is where the press left it.
  const landed = await rowRect(page, after);
  // The focus read once, in that same settled moment: nothing moves it after the box holds still.
  const focused = await page.evaluate(
    (id) => ({
      name:
        document.activeElement?.getAttribute("aria-label") ??
        document.activeElement?.tagName ??
        "nothing",
      onRow: document.activeElement === document.querySelector(`[data-inbox-row="${id}"]`),
    }),
    after
  );
  const scrolled = Math.round(now.scroll - before.scroll);
  const text =
    `the row marked last was cut by ${Math.round(cut * 10) / 10} px; the focus is on ` +
    `${focused.name}, the box scrolled ${scrolled} px, and the row now at the place stands at ` +
    `top ${Math.round(landed.top)} to bottom ${Math.round(landed.bottom)} in a sight from ` +
    `${Math.round(now.top)} to ${Math.round(now.bottom)}`;
  expect(
    focused.onRow &&
      landed.top >= now.top - 1 &&
      landed.bottom <= now.bottom + 1 &&
      Math.abs(scrolled) <= cut + 1,
    text
  ).toBe(true);
});

// INFRA-3135, round 29 (the implementer's own row, named in the bar-return design note): the
// bar's Snooze names its rows as leaving from the pick until the first read of the Inbox the list
// adopts after the write, and the bar's hand-off waits only while a named row is still listed.
// Under `?group=none` the snoozed rows leave the list once the write lands, in the commit the
// bar goes in, while the read that will end their names is still out (builds Jobs
// `infra-3135-infra-3135-r30t-heldp` and `-r30v-namep`, Chromium: the rows and the bar gone 14 ms
// after the writes landed, the read asked at once and held, the landing made while both names
// stood, and the names ended two seconds later, when the list adopted that read). So with every
// read of the Inbox held for two seconds, the landing is made while the read is still held, on the
// row now at the snoozed rows' place. Then each read the route held is let go, and once the answer
// of every one of them has reached the page and the page has drawn two frames after it, the focus
// is still on that landing and the snoozed rows are still gone: a name that outlives the write
// neither holds the landing back nor moves it once the read that ends it is adopted. The row waits
// for those answers themselves, since a read the route lets go is not yet a read the page has: two
// frames after the route let go can come before the answer arrives, and would read the page as the
// held read left it. `@firefox` and `@webkit`: WebKit drew a snoozed row in its band in a commit
// after its write had settled (builds Job `infra-3135-infra-3135-r30f-s70p`), so the row runs in
// each engine.
// Hold only Inbox reads, not the Snooze write. Focus can move as soon as the rows leave.
// SLOW(>=2s): thirty asks seeded, and the reads of the Inbox held for two seconds.
test("the Inbox bar's Snooze with the Inbox's own read held lands while the read is out, on the row now at the snoozed rows' place, and the held read's answer moves nothing once the page has it @firefox @webkit", async ({
  page,
}) => {
  test.setTimeout(180_000);
  await page.setViewportSize({ height: 900, width: 1440 });
  await createProject({ key: "ASKS", name: "Asks" });
  for (let index = 0; index < 30; index++) {
    const owner = await createIssue({ force: true, project: "ASKS", title: `Ask owner ${index}` });
    await createAsk(owner.key, { question: `Ask ${index}: which way?` }, SURFACE_SESSION);
  }
  const bar = page.getByRole("toolbar", { name: "Selected rows" });
  await page.goto("/?group=none");
  await expect.poll(() => page.locator("[data-inbox-row]").count()).toBeGreaterThanOrEqual(20);
  const ids = await page
    .locator("[data-inbox-row]")
    .evaluateAll((nodes) => nodes.map((node) => node.getAttribute("data-inbox-row") ?? ""));
  const upper = ids[4] ?? "";
  const lower = ids[5] ?? "";
  const after = ids[6] ?? "";
  // The lower row first, so the row marked last is the upper one.
  for (const id of [lower, upper]) await inboxRow(page, id).getByRole("checkbox").first().check();
  await expect(bar).toBeVisible();
  // From here on every read of the Inbox is held for two seconds. `heldNow` counts the reads held
  // at this moment, and `unanswered` keeps each read the route held until its answer has reached
  // the page, or until it failed: a read the page cancels while it is held brings no answer.
  let heldNow = 0;
  const unanswered = new Set<Request>();
  page.on("requestfinished", (request) => unanswered.delete(request));
  page.on("requestfailed", (request) => unanswered.delete(request));
  await page.route(/\/api\/v1\/inbox(?:\?|$)/u, async (route) => {
    unanswered.add(route.request());
    heldNow += 1;
    await new Promise((settle) => setTimeout(settle, 2_000));
    heldNow -= 1;
    return route.fallback();
  });
  const trigger = listTrigger(bar, "Snooze selected asks");
  await trigger.focus();
  await page.keyboard.press("Enter");
  await page.keyboard.type("tom");
  // Match the label prefix because the shortcut digit follows the option's words.
  await expect(listOf(trigger).getByRole("option")).toHaveText([/^Tomorrow/]);
  await page.keyboard.press("Enter");
  const landing = inboxRow(page, after);
  await expect(landing).toBeFocused({ timeout: 1_500 });
  expect(heldNow, "no read of the Inbox was out when the landing was made").toBeGreaterThan(0);
  await expect(page.locator(`[data-inbox-row="${upper}"]`)).toHaveCount(0);
  await expect(page.locator(`[data-inbox-row="${lower}"]`)).toHaveCount(0);
  // The route lets every held read go, and is taken off, so no later read is held.
  await expect.poll(() => heldNow, { timeout: 15_000 }).toBe(0);
  await page.unroute(/\/api\/v1\/inbox(?:\?|$)/u);
  // Each held read's answer reaches the page, and the page draws two frames after the last of
  // them, in which the list adopts it: the focus stays where the landing put it.
  await expect.poll(() => unanswered.size, { timeout: 15_000 }).toBe(0);
  await nextFrames(page);
  await expect(landing).toBeFocused();
  await expect(page.locator(`[data-inbox-row="${upper}"]`)).toHaveCount(0);
  await expect(page.locator(`[data-inbox-row="${lower}"]`)).toHaveCount(0);
});

// INFRA-3135, round 28 (the tester's finding beside its red row `35bec491`, which the architect
// ruled on at 2026-11-25 21:20Z: the implementer fixes it in the same change, and the next round
// checks it in five or more WebKit repeats). Measured at 5a444912 in builds Jobs
// infra-3135-f8-h3-wwf5b and infra-3135-infra-3135-conf-h-c58jz, 3 of 3 runs, and at 4f1ad776 in
// 3 of 3: in WebKit at 1440x900, with two Inbox threads marked and the checkbox of the row marked
// last cut by 70% of its height at the bottom edge of the list's box, the bar's Dismiss moves the
// box back 162 px - the height of the rows it took away - and leaves the focus on the checkbox of
// the row now at the place wholly below the reader's sight, at 1034 to 1050 under a box that ends
// at 876. Chromium and Firefox show that checkbox whole by the cut alone. The same landing at 30%
// is the row above; this one is its deeper cut, where the rows the press takes away free the most
// space above the place.
// Measure the next row itself. A visible checkbox would not catch a cut at the row's foot.
// Its engines: the clause of the `webkit` and `firefox` projects that names the rows
// INFRA-3135's round-28 tester pinned (e2e/README.md, "The Playwright configuration").
// SLOW(>=2s): eighty threads seeded, and one Dismiss read once the box settles.
test("the Inbox bar's Dismiss with the row marked last cut by 70% at the list's bottom edge shows the row now at the place whole by the least scroll @firefox @webkit", async ({
  page,
}) => {
  test.setTimeout(180_000);
  await page.setViewportSize({ height: 900, width: 1440 });
  await createProject({ key: "CORE", name: "Core" });
  for (let index = 0; index < 80; index++) {
    const issue = await createIssue({ project: "CORE", title: `Thread issue ${index}` });
    await seedCommentThread(
      issue.key,
      `Thread ${index}: when does it run?`,
      `At 0${index % 10}:00.`
    );
  }
  const bar = page.getByRole("toolbar", { name: "Selected rows" });
  const list = page.getByTestId("inbox-list");
  /** The part of the window the list's box shows its rows in, and the box's scroll. */
  const readerSight = () =>
    list.evaluate((box) => {
      const frame = box.getBoundingClientRect();
      return {
        bottom: Math.min(window.innerHeight, frame.bottom),
        scroll: box.scrollTop,
        top: Math.max(0, frame.top),
      };
    });
  /** The rect of the checkbox of the Inbox row `id`. */
  const checkboxRect = (id: string) =>
    page.evaluate((id) => {
      const own = document
        .querySelector(`[data-inbox-row="${id}"] input[type="checkbox"]`)
        ?.getBoundingClientRect();
      return {
        bottom: own?.bottom ?? Number.NaN,
        height: own?.height ?? Number.NaN,
        top: own?.top ?? Number.NaN,
      };
    }, id);
  await page.goto("/?group=none");
  await expect.poll(() => page.locator("[data-inbox-row]").count()).toBeGreaterThanOrEqual(20);
  // The rows read once the poll above found the list drawn; they only name the rows marked and
  // the one after them.
  const ids = await page
    .locator("[data-inbox-row]")
    .evaluateAll((nodes) => nodes.map((node) => node.getAttribute("data-inbox-row") ?? ""));
  const upper = ids[12] ?? "";
  const lower = ids[13] ?? "";
  const after = ids[14] ?? "";
  // The lower row first, so the row marked last is the upper one.
  for (const id of [lower, upper]) await inboxRow(page, id).getByRole("checkbox").first().check();
  await expect(bar).toBeVisible();
  // The upper row's checkbox is cut by 70% of its height at the bottom edge of the list's box.
  const view = await readerSight();
  const own = await checkboxRect(upper);
  await list.evaluate(
    (box, by) => box.scrollBy(0, by),
    own.bottom - (view.bottom + own.height * 0.7)
  );
  await settledScrollTop(list);
  await nextFrames(page);
  const before = await readerSight();
  const placed = await rowRect(page, upper);
  const cut = placed.bottom - before.bottom;
  await bar.getByRole("button", { name: /selected threads$/u }).focus();
  await page.keyboard.press("Enter");
  await expect(page.locator(`[data-inbox-row="${upper}"]`)).toHaveCount(0, { timeout: 15_000 });
  await expect(page.locator(`[data-inbox-row="${lower}"]`)).toHaveCount(0, { timeout: 15_000 });
  await settledScrollTop(list);
  await settledScrollTop(page);
  await nextFrames(page);
  // One read is the answer: both rows have gone and the box has held still, so nothing moves the
  // focus or the rows after this.
  const now = await readerSight();
  // Read in the same settled moment as the sight above, so it is where the press left it.
  const landed = await rowRect(page, after);
  // The focus read once, in that same settled moment: nothing moves it after the box holds still.
  const focused = await page.evaluate(
    (id) => ({
      name:
        document.activeElement?.getAttribute("aria-label") ??
        document.activeElement?.tagName ??
        "nothing",
      onRow: document.activeElement === document.querySelector(`[data-inbox-row="${id}"]`),
    }),
    after
  );
  const scrolled = Math.round(now.scroll - before.scroll);
  const text =
    `the row marked last was cut by ${Math.round(cut * 10) / 10} px; the focus is on ` +
    `${focused.name}, the box scrolled ${scrolled} px, and the row now at the place stands at ` +
    `top ${Math.round(landed.top)} to bottom ${Math.round(landed.bottom)} in a sight from ` +
    `${Math.round(now.top)} to ${Math.round(now.bottom)}`;
  expect(
    focused.onRow &&
      landed.top >= now.top - 1 &&
      landed.bottom <= now.bottom + 1 &&
      Math.abs(scrolled) <= cut + 1,
    text
  ).toBe(true);
});

// SLOW(>=2s): seeded asks and a thread, then the phone's two bar replacements.
test("at 390 the Inbox selection bar replaces the reading strip and preserves item control focus @phone @phone-only", async ({
  page,
}) => {
  const scene = await seedPhoneBar(4);
  await page.goto("/?group=none");
  await selectRow(page, scene.id);
  const strip = readingView(page).locator("[data-inbox-reading-bar]");
  const bar = page.getByRole("toolbar", { name: "Selected rows" });
  const item = (surface: Locator, name: string) =>
    surface.getByRole("button", { exact: true, name });
  for (const name of ["Next item", "Previous item", "More", "Back to the Inbox list"]) {
    const control = item(strip, name);
    // An arrow with no row on its side is disabled, and a disabled control takes no focus.
    const state = await settledState(`${name} in the reading strip`, [
      ["enabled", control.and(page.locator(":enabled"))],
      ["disabled", control.and(page.locator(":disabled"))],
    ]);
    if (state === "disabled") continue;
    await control.focus();
    await page.keyboard.press("x");
    await expect(item(bar, name), `${name} in the selection bar`).toBeFocused();
    await page.keyboard.press("x");
    await expect(control, `${name} back in the reading strip`).toBeFocused();
  }

  await strip.getByRole("link", { name: new RegExp(scene.issue) }).focus();
  await page.keyboard.press("x");
  await expect(paneScroller(page), "the selection bar has no matching title link").toBeFocused();
});

// SLOW(>=2s): seeded asks and a thread, then a mark that does not itself take focus.
test("at 390 marking while Inbox options holds focus moves it into the list selection bar @phone @phone-only", async ({
  page,
}) => {
  const scene = await seedPhoneBar(2);
  await page.goto("/?group=none");
  const options = page.getByRole("button", { name: "Inbox options" });
  await options.focus();
  // In the list, x only marks a row that holds focus. Dispatch a checkbox click without a
  // pointer focus change to exercise the case where the old bar still holds the focus.
  await page.keyboard.press("x");
  const bar = page.getByRole("toolbar", { name: "Selected rows" });
  await expect(bar).toHaveCount(0);
  await expect(options).toBeFocused();
  await inboxRow(page, scene.id)
    .getByRole("checkbox")
    .evaluate((mark: HTMLInputElement) => mark.click());
  await expect(bar.getByRole("button", { name: "Snooze selected asks" })).toBeFocused();
});

// SLOW(>=2s): a long question opened, scrolled, marked and cleared.
test("at 390 an upward scroll after Clear selection keeps the reading strip shown @phone @phone-only", async ({
  page,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const owner = await createIssue({ project: "CORE", title: "Long report" });
  const ask = await createAsk(
    owner.key,
    {
      question: Array.from({ length: 25 }, (_, i) => `Paragraph ${i + 1}: which way?`).join("\n\n"),
    },
    SURFACE_SESSION
  );
  await page.goto("/?group=none");
  await selectRow(page, ask.id);
  const strip = readingView(page).locator("[data-inbox-reading-bar]");
  const scroller = paneScroller(page);
  await scroller.evaluate((node) => node.scrollTo(0, 400));
  await expect(strip).toHaveAttribute("data-inbox-strip-hidden", "");
  await page.keyboard.press("x");
  await page.getByRole("button", { name: "Clear selection" }).click();
  await expect(strip).not.toHaveAttribute("data-inbox-strip-hidden", "");
  const before = await scroller.evaluate((node) => node.scrollTop);
  expect(before, "the pane is still scrolled below its strip").toBeGreaterThan(54);
  await scroller.evaluate((node) => node.scrollBy(0, -10));
  await nextFrames(page);
  expect(await scroller.evaluate((node) => node.scrollTop)).toBe(before - 10);
  await expect(strip, "the upward scroll must not slide the strip away").not.toHaveAttribute(
    "data-inbox-strip-hidden",
    ""
  );
});

// Below 1280 px the Inbox's reading view replaces the list, which the page keeps mounted under
// `hidden` (#5223). A focus put in the hidden list falls to the page's body. The selection bar's
// hand-off therefore uses the reading view's row and scroller: since #6159 an opened item draws
// no Select box of its own, and the landing is the view's scroller (the architect's ruling,
// dispatch://INFRA-3135/comment/24595f9b-6084-4b5a-891f-136c6a1a8727, condition 4). At 390x664,
// with one row marked in the list and another open, Clear selection removes the bar while it holds
// focus. Focus lands on the open row's scroller, wholly in view and unobscured, not in the hidden
// list. The `webkit` and `firefox` projects include this case (e2e/README.md, "The Playwright
// configuration") because those engines remove the focused Clear selection control without firing
// `focusout`.
// SLOW(>=2s): six asks seeded, and a reading view opened before the press.
test("at 390 the Inbox selection bar replaces the reading strip, and clearing it focuses the open item's scroller @phone @firefox @webkit", async ({
  page,
}) => {
  test.setTimeout(120_000);
  await page.setViewportSize({ height: 664, width: 390 });
  await createProject({ key: "ASKS", name: "Asks" });
  for (let index = 0; index < 6; index++) {
    const owner = await createIssue({ force: true, project: "ASKS", title: `Ask owner ${index}` });
    await createAsk(owner.key, { question: `Ask ${index}: which way?` }, SURFACE_SESSION);
  }
  const bar = page.getByRole("toolbar", { name: "Selected rows" });
  await page.goto("/?group=none");
  await expect(page.locator("[data-inbox-row]")).toHaveCount(6);
  const ids = await page
    .locator("[data-inbox-row]")
    .evaluateAll((nodes) => nodes.map((node) => node.getAttribute("data-inbox-row") ?? ""));
  // The last two rows of six, away from the top of the list and its sticky selection bar.
  const marked = ids[4] ?? "";
  const open = ids[5] ?? "";
  await inboxRow(page, marked).getByRole("checkbox").first().check();
  await expect(bar).toContainText("1 selected");
  await selectRow(page, open);
  // The view of the open row stands in the list's place, and the list is hidden under it.
  const view = readingView(page);
  await expect(view).toHaveAttribute("data-inbox-reading-row", open);
  await expect(inboxList(page)).toBeHidden();
  const strip = view.locator("[data-inbox-reading-bar]");
  await expect(strip).toBeHidden();
  await expect.poll(async () => (await bar.boundingBox())?.height).toBe(44);
  await expect(bar.getByRole("button", { name: "Back to the Inbox list" })).toBeVisible();
  // The row marked is the hidden one, and the open row's own checkbox, in the hidden list, is not
  // marked. The view's scroller, which opening the row focused, has given the focus up to the
  // bar's Clear selection before the press.
  const openMark = inboxRow(page, open).locator('input[type="checkbox"]').first();
  const scroller = paneScroller(page);
  await expect(openMark).not.toBeChecked();
  await expect(bar).toContainText("1 selected");

  // As a keyboard reader goes: from the view's scroller, where opening the row put the focus,
  // Shift+Tab walks back to Clear selection in the replacement strip.
  const clear = bar.getByRole("button", { name: "Clear selection" });
  for (let press = 0; press < 12; press++) {
    // Each Shift+Tab moves the focus at once, and nothing else moves it while this loop runs, so
    // one read of where the focus stands is the answer.
    if (await clear.evaluate((node) => node === document.activeElement)) break;
    await page.keyboard.press("Shift+Tab");
  }
  await expect(clear).toBeFocused();
  await expect(scroller).not.toBeFocused();
  await page.keyboard.press("Enter");
  await expect(bar).toHaveCount(0);
  await expect(strip).toBeVisible();
  await expect(scroller).toBeFocused();
  await nextFrames(page);
  // Read once the landing has settled: the focus and where the scroller stands in the window.
  const sight = await scroller.evaluate((box) => {
    const rect = box.getBoundingClientRect();
    const drawn = document.elementFromPoint(rect.left + rect.width / 2, rect.top + rect.height / 2);
    return {
      bottom: rect.bottom,
      focused: document.activeElement === box,
      height: window.innerHeight,
      left: rect.left,
      // The scroller holds the item: what is drawn at its middle is its own, and nothing over it.
      onTop: drawn !== null && box.contains(drawn),
      right: rect.right,
      top: rect.top,
      width: window.innerWidth,
    };
  });
  expect(
    sight.focused &&
      sight.onTop &&
      sight.top >= 0 &&
      sight.left >= 0 &&
      sight.bottom <= sight.height &&
      sight.right <= sight.width,
    `the view's scroller ${sight.focused ? "holds" : "does not hold"} the focus and stands at ` +
      `${Math.round(sight.left)}-${Math.round(sight.right)} x ${Math.round(sight.top)}-` +
      `${Math.round(sight.bottom)} in ${sight.width}x${sight.height}, ` +
      `${sight.onTop ? "drawn over by nothing" : "under another element"}`
  ).toBe(true);
  // The scroller's ring follows the browser's own `:focus-visible`, as every landing target's
  // does (the architect's goal red team of 530b6eb4..b9c9b69a,
  // dispatch://INFRA-3135/comment/1e143e25-65aa-40b4-a213-a1ded5602b85): the hand-off a key drove
  // shows it, and a pointer's press on the scroller does not. The row reaches Clear selection by
  // Shift+Tab, as a keyboard reader does, because the browsers decide the next focus's ring partly
  // from how the focus moved before (the architect's ruling,
  // dispatch://INFRA-3135/comment/c03894e5-f319-4070-bfd8-810eeebf8fc1): in builds Job
  // infra-3135-m30-fv3-zkqr4 a hand-off after Shift+Tab to Clear selection and Enter gave the ring
  // in Chromium, Firefox and WebKit, to the scroller at 390 and to a row's checkbox at 1440.
  expect(
    await scroller.evaluate((box) => box.matches(":focus-visible")),
    "the view's scroller, landed on by the hand-off Enter drove, does not match :focus-visible"
  ).toBe(true);
  await scroller.evaluate((box) => box.blur());
  await expect(scroller).not.toBeFocused();
  // A press in the scroller's own inset left of the item, below the strip that lies over its top:
  // the scroller is the nearest element there that takes the focus.
  await scroller.click({ position: { x: 4, y: 60 } });
  await expect(scroller).toBeFocused();
  expect(
    await scroller.evaluate((box) => box.matches(":focus-visible")),
    "the view's scroller, focused by a pointer's press, matches :focus-visible"
  ).toBe(false);
});

// At 390 the selection bar replaces the list's own bar and does not add room at the foot.
// At 1440 it still overlays the foot, publishing its band under `--inbox-selection-bar-top`
// for the list's end room, so the last checkbox can take a press.
// At both widths Snooze removes its own focused control while the bar stays for a marked thread.
// The bar's hand-off lands on the next row itself, wholly in sight on the list's side of the bar.
// SLOW(>=2s): twenty-four asks and a thread seeded, and a snooze written from the bar at each of
// two widths.
test("the Inbox selection bar keeps the last checkbox reachable and Snooze lands clear of the bar at 390 and 1440 @phone", async ({
  page,
}) => {
  test.setTimeout(180_000);
  await createProject({ key: "ASKS", name: "Asks" });
  // The thread first, so it is the oldest row and stands near the list's end.
  const threadOwner = await createIssue({ force: true, project: "ASKS", title: "Thread owner" });
  await seedCommentThread(threadOwner.key, "When does the mirror run?", "At 03:00.");
  for (let index = 0; index < 24; index++) {
    const owner = await createIssue({ force: true, project: "ASKS", title: `Ask owner ${index}` });
    await createAsk(owner.key, { question: `Ask ${index}: which way?` }, SURFACE_SESSION);
  }
  const bar = page.getByRole("toolbar", { name: "Selected rows" });
  const rows = page.locator("[data-inbox-row]");
  const list = page.getByTestId("inbox-list");
  /** Where the row or checkbox stands against the bar, and the space at the list's end. */
  const standing = (box: Locator) =>
    box.evaluate((node) => {
      const own = node.getBoundingClientRect();
      const bar = document.querySelector('[data-control="selection-bar"]')?.getBoundingClientRect();
      const barTop = bar?.top ?? Number.NaN;
      const held = document.querySelector('[data-testid="inbox-list"]');
      const middle = document.elementFromPoint(own.left + own.width / 2, own.top + own.height / 2);
      return {
        band: window.innerHeight - barTop,
        barBottom: bar?.bottom ?? Number.NaN,
        barHeight: bar?.height ?? Number.NaN,
        barTop,
        bottom: own.bottom,
        height: window.innerHeight,
        onTop: node.contains(middle),
        room: held === null ? Number.NaN : Number.parseFloat(getComputedStyle(held).paddingBottom),
        top: own.top,
      };
    });
  /** Whether the whole row or checkbox is in sight on the list's side of the bar. */
  const clearOfBar = (
    reading: {
      barBottom: number;
      barTop: number;
      bottom: number;
      height: number;
      onTop: boolean;
      top: number;
    },
    phone: boolean
  ) => ({
    ok:
      (phone
        ? reading.top >= reading.barBottom && reading.bottom <= reading.height
        : reading.top >= 0 && reading.bottom <= reading.barTop) && reading.onTop,
    text: `stands from ${Math.round(reading.top)} to ${Math.round(reading.bottom)} px with the bar at ${Math.round(reading.barTop)}–${Math.round(reading.barBottom)} px, ${reading.onTop ? "drawn over by nothing" : "under another element"}`,
  });
  const roomAtEnd = () => list.evaluate((node) => getComputedStyle(node).paddingBottom);
  /** Scrolls the list to its end - the window, which scrolls it at 390, and the list's own column,
   *  which scrolls it at 1440 - and waits until both hold still there. */
  const toEnd = async () => {
    await page.evaluate(() => window.scrollTo(0, document.documentElement.scrollHeight));
    await list.evaluate((node) => {
      node.scrollTop = node.scrollHeight;
    });
    await settledScrollTop(page);
    await settledScrollTop(list);
  };
  for (const size of [
    { height: 664, width: 390 },
    { height: 900, width: 1440 },
  ]) {
    await page.setViewportSize(size);
    const phone = size.width === 390;
    const phoneHeader = page.locator("header[data-inbox-phone-bar]");
    const where = `Inbox at ${size.width}x${size.height}`;
    await page.goto("/?group=none");
    await expect.poll(() => rows.count()).toBeGreaterThanOrEqual(20);
    // No row marked, no bar: the list keeps no room at its end.
    await expect(bar).toHaveCount(0);
    if (phone) await expect(phoneHeader).toBeVisible();
    expect(await roomAtEnd(), `${where}: the list keeps room at its end with no bar`).toBe("0px");

    // A row marked, and the list scrolled to its end: the last checkbox is clear of the bar.
    // Only the desktop list keeps extra room for the bar at its end.
    await rows.first().getByRole("checkbox").first().check();
    await expect(bar).toContainText("1 selected");
    if (phone) await expect(phoneHeader).toBeHidden();
    await toEnd();
    const lastBox = rows.last().getByRole("checkbox").first();
    const atEnd = await standing(lastBox);
    const last = clearOfBar(atEnd, phone);
    expect(last.ok, `${where}, the list at its end: the last row's checkbox ${last.text}`).toBe(
      true
    );
    if (phone) {
      expect(atEnd.barTop, where).toBe(0);
      expect(atEnd.barHeight, where).toBe(44);
      expect(atEnd.room, where).toBe(0);
    } else {
      expect(
        Math.abs(atEnd.band - atEnd.room),
        `${where}: the bar's band is ${atEnd.band} px and the room at the list's end ${atEnd.room} px`
      ).toBeLessThanOrEqual(1);
    }
    await lastBox.click();
    await expect(
      lastBox,
      `${where}: a click on the last row's checkbox did not tick it`
    ).toBeChecked();
    await expect(bar).toContainText("2 selected");
    // The room goes with the bar.
    await bar.getByRole("button", { exact: true, name: "Clear selection" }).click();
    await expect(bar).toHaveCount(0);
    await expect
      .poll(roomAtEnd, { message: `${where}: the room at the list's end outlived the bar` })
      .toBe("0px");

    // A thread and an ask near the end, the ask marked last.
    const ids = await rows.evaluateAll((nodes) =>
      nodes.map((node) => node.getAttribute("data-inbox-row") ?? "")
    );
    const thread = ids.find((id) => isThreadRow(id)) ?? "";
    const ask = [...ids].reverse().find((id) => id !== "" && !isThreadRow(id)) ?? "";
    const askIndex = ids.indexOf(ask);
    const nextRow = inboxRow(page, ids[askIndex + 1] ?? ids[askIndex - 1] ?? "");
    await toEnd();
    await inboxRow(page, thread).getByRole("checkbox").first().check();
    await expect(bar).toContainText("1 selected");
    await toEnd();
    await inboxRow(page, ask).getByRole("checkbox").first().check();
    await expect(bar).toContainText("2 selected");
    // The bar's Snooze of the ask: the ask leaves, and the bar stays for the thread without its
    // Snooze, which held the focus. The row after the ask takes the focus, not its checkbox.
    const picker = listTrigger(bar, "Snooze selected asks");
    await picker.focus();
    await pickFromList(picker, "Later today");
    await expect(picker, `${where}: the Snooze left its control in the bar`).toHaveCount(0);
    await expect(bar).toContainText("1 selected");
    await expect(nextRow, `${where}: the bar's Snooze did not focus the next row`).toBeFocused();
    await nextFrames(page);
    await settledScrollTop(page);
    await settledScrollTop(list);
    // Read once the list holds still after the landing: nothing moves the focus after it.
    const landed = clearOfBar(await standing(nextRow), phone);
    expect(landed.ok, `${where}: after the bar's Snooze the focused row ${landed.text}`).toBe(true);
    // The thread's mark off again, so the next width starts with no row marked.
    await bar.getByRole("button", { exact: true, name: "Clear selection" }).click();
    await expect(bar).toHaveCount(0);
    if (phone) {
      await page.evaluate(() => window.scrollTo(0, 0));
      await settledScrollTop(page);
      await expect(phoneHeader).toBeVisible();
    }
  }
});

// INFRA-3135, round 29 (the tester's), by the architect's ruling of 2026-11-26 14:10Z on the
// selection bar's return (dispatch://INFRA-3135/artifact/bar-return-design-md version 7): after the
// reader's act while a landing is owed, once the rows the press took have gone, the focus is on a
// control of the list and never on the page's body; it stands where the reader's act put it when
// that control is still drawn, else where the hand-off lands. Measured at b04db619 in builds Jobs
// infra-3135-i-h7-b6rbn (the build as shipped) and infra-3135-i-h2-lh6c2, in Chromium and WebKit at
// 1024x768 and 390x664, three runs each: with two Inbox threads marked and the pointer travelling
// over the list, so the Inbox's motion hold keeps the rows the bar's Dismiss took drawn after the
// bar goes, the hand-off parks the focus on the checkbox of the row marked last, `j` moves it into
// the other row the press took, and when that row goes the focus falls to the page body, 12 of 12.
// At 53f87411 the focus stood on the next row's checkbox before the rows went and `j` took it to the
// row after, where it stayed, 12 of 12 (infra-3135-i-b7-7t2sw). The park
// (components/SelectionBar.tsx:363-372) puts the reader's `j` inside the rows being taken, and the
// act's own check (:199) answers only a focus left on the parked checkbox itself. The bar's Snooze
// is the second case, one bar and one rule on both (the architect, 14:10Z); it ends on the body at
// both heads.
// Its engines: the clause of the `webkit` and `firefox` projects that names the rows
// INFRA-3135's round-29 tester pinned (e2e/README.md, "The Playwright configuration").
// SLOW(>=2s): thirty threads and thirty asks seeded, and four bar presses with a `j` while the rows
// the press took are still drawn.
test("a j while the selection bar's landing is owed leaves the focus on a control of the Inbox list, never the page body, once the rows the bar's Dismiss or Snooze took have gone, at 1024 and 390 @firefox @webkit", async ({
  page,
}) => {
  test.setTimeout(240_000);
  await createProject({ key: "CORE", name: "Core" });
  for (let index = 0; index < 30; index++) {
    const owner = await createIssue({ force: true, project: "CORE", title: `Ask owner ${index}` });
    await createAsk(owner.key, { question: `Ask ${index}: which way?` }, SURFACE_SESSION);
  }
  for (let index = 0; index < 30; index++) {
    const issue = await createIssue({ project: "CORE", title: `Thread issue ${index}` });
    await seedCommentThread(
      issue.key,
      `Thread ${index}: when does it run?`,
      `At 0${index % 10}:00.`
    );
  }
  const bar = page.getByRole("toolbar", { name: "Selected rows" });
  /** Starts or stops a pointer travelling over the Inbox list: a pointermove on the list's root every
   *  40 ms, which the Inbox's motion hold answers by keeping the read the list draws. */
  const pointerTravels = (on: boolean) =>
    page.evaluate((go) => {
      const w = window as unknown as { __travelTimer?: number };
      window.clearInterval(w.__travelTimer);
      if (!go) return;
      w.__travelTimer = window.setInterval(() => {
        const root =
          document.querySelector('[data-testid="inbox-list"]')?.firstElementChild ?? null;
        const target = root?.querySelector("ul") ?? root;
        if (target === null || target === undefined) return;
        const rect = target.getBoundingClientRect();
        target.dispatchEvent(
          new PointerEvent("pointermove", {
            bubbles: true,
            clientX: rect.left + 3,
            clientY: rect.top + 3,
            pointerType: "mouse",
          })
        );
      }, 40);
    }, on);
  const wrong: string[] = [];
  for (const size of [
    { height: 768, width: 1024 },
    { height: 664, width: 390 },
  ]) {
    await page.setViewportSize(size);
    for (const press of ["Dismiss", "Snooze"] as const) {
      const where = `${press} at ${size.width}x${size.height}`;
      await page.goto("/?group=none");
      await expect.poll(() => page.locator("[data-inbox-row]").count()).toBeGreaterThanOrEqual(20);
      // The rows read once the poll above found the list drawn; they only name the two rows marked:
      // two neighbours of the press's own kind with rows below them.
      const ids = await page
        .locator("[data-inbox-row]")
        .evaluateAll((nodes) => nodes.map((node) => node.getAttribute("data-inbox-row") ?? ""));
      const threadRow = (id: string) => id.startsWith("reply:") || id.startsWith("agent:");
      const kindRows = ids.filter((id) => threadRow(id) === (press === "Dismiss"));
      const upper = kindRows[8] ?? "";
      const lower = kindRows[9] ?? "";
      for (const id of [lower, upper]) {
        const mark = inboxRow(page, id).getByRole("checkbox").first();
        await mark.evaluate((node) => (node as HTMLInputElement).click());
        await expect(mark).toBeChecked();
      }
      await expect(bar).toBeVisible();
      // The row marked last's checkbox stands in the middle of the reader's sight.
      await inboxRow(page, upper)
        .getByRole("checkbox")
        .first()
        .evaluate((node) => node.scrollIntoView({ block: "center" }));
      await settledScrollTop(page);
      await settledScrollTop(page.getByTestId("inbox-list"));
      await pointerTravels(true);
      if (press === "Dismiss") {
        await bar.getByRole("button", { name: /selected threads$/u }).focus();
        await page.keyboard.press("Enter");
      } else {
        const trigger = listTrigger(bar, "Snooze selected asks");
        await trigger.focus();
        await page.keyboard.press("Enter");
        await page.keyboard.type("tom");
        await expect(listOf(trigger).getByRole("option")).toHaveText(["Tomorrow"]);
        await page.keyboard.press("Enter");
      }
      await expect(bar).toHaveCount(0, { timeout: 15_000 });
      await nextFrames(page);
      await page.keyboard.press("j");
      await nextFrames(page);
      await pointerTravels(false);
      await expect(inboxRow(page, upper)).toHaveCount(0, { timeout: 15_000 });
      await expect(inboxRow(page, lower)).toHaveCount(0, { timeout: 15_000 });
      await settledScrollTop(page);
      await nextFrames(page);
      // One read is the answer: both rows have gone and the window holds still, so nothing moves
      // the focus after this.
      const focus = await page.evaluate(() => {
        const active = document.activeElement;
        const list = document.querySelector('[data-testid="inbox-list"]');
        return {
          body: active === null || active === document.body,
          inList: active !== null && list?.contains(active) === true,
          name:
            active === null
              ? "nothing"
              : `${active.tagName.toLowerCase()} "${(active.getAttribute("aria-label") ?? active.textContent ?? "").trim().slice(0, 60)}"`,
        };
      });
      if (focus.body || !focus.inList) {
        wrong.push(
          `${where}: after j and the rows' going the focus is on ${focus.body ? "the page body" : focus.name}`
        );
      }
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// INFRA-3135, round 29 (the tester's), by the architect's ruling of 2026-11-26 14:10Z: the design of
// the selection bar's return (dispatch://INFRA-3135/artifact/bar-return-design-md version 7, approved
// on the condition that the scroll anchor and the hand-off read one predicate of the rows leaving)
// and the rules of 2026-11-25 05:3xZ (the least scroll, then nothing moves) and 2026-11-21 17:0xZ (a
// bulk action the reader pressed frees the whole height of the rows it takes). Measured at b04db619
// in builds Job infra-3135-i-h5-g6tnd, at 1440x900, Chromium once and WebKit three times, flat and
// grouped: with two asks marked above the reader's row and the pointer travelling over the list, the
// bar's Snooze lands the focus on the checkbox of the row now at the place, and 11 to 16 ms later the
// scroll anchor (`ViewportAnchor.contentResized`, features/shell/ViewportAnchor.tsx:453-470) scrolls
// the list's box back by the 134 px the snoozed rows freed, so the landed row and the reader's row
// move 134 px down after the landing. The Inbox names a snoozed row to the anchor only while its write
// is out (`snoozing.has(id) || bulkSnoozing.has(id)`, features/inbox/Inbox.tsx:2757-2764), where the
// hand-off reads the Snooze name, which lasts until the row has gone (`snoozedHere`). At 53f87411
// the same scroll-back happens and the focus is lost to the body (infra-3135-i-b5-fkz95).
// Its engines: the clause of the `webkit` and `firefox` projects that names the rows
// INFRA-3135's round-29 tester pinned (e2e/README.md, "The Playwright configuration").
// SLOW(>=2s): sixty asks seeded, and one bar Snooze read for two seconds after its landing.
test("after the Inbox bar's Snooze lands with the pointer travelling over the list, the list's box scrolls by nothing and the landed row and the reader's row stay where the landing left them @firefox @webkit", async ({
  page,
}) => {
  test.setTimeout(180_000);
  await page.setViewportSize({ height: 900, width: 1440 });
  await createProject({ key: "CORE", name: "Core" });
  for (let index = 0; index < 60; index++) {
    const owner = await createIssue({ force: true, project: "CORE", title: `Ask owner ${index}` });
    await createAsk(owner.key, { question: `Ask ${index}: which way?` }, SURFACE_SESSION);
  }
  const bar = page.getByRole("toolbar", { name: "Selected rows" });
  const list = page.getByTestId("inbox-list");
  await page.goto("/?group=none");
  await expect.poll(() => page.locator("[data-inbox-row]").count()).toBeGreaterThanOrEqual(20);
  // The rows read once the poll above found the list drawn; they only name the rows marked, the row
  // after them and the reader's own row further down.
  const ids = await page
    .locator("[data-inbox-row]")
    .evaluateAll((nodes) => nodes.map((node) => node.getAttribute("data-inbox-row") ?? ""));
  const upper = ids[12] ?? "";
  const lower = ids[13] ?? "";
  const after = ids[14] ?? "";
  const reader = ids[17] ?? "";
  for (const id of [lower, upper]) {
    const mark = inboxRow(page, id).getByRole("checkbox").first();
    await mark.evaluate((node) => (node as HTMLInputElement).click());
    await expect(mark).toBeChecked();
  }
  await expect(bar).toBeVisible();
  // The row marked last's checkbox a fifth of the way down the list's box, the reader's row below it.
  await list.evaluate((box, id) => {
    const mark = box.querySelector(`[data-inbox-row="${id}"] input[type="checkbox"]`);
    if (mark === null) return;
    const frame = box.getBoundingClientRect();
    box.scrollTop += mark.getBoundingClientRect().top - (frame.top + frame.height * 0.2);
  }, upper);
  await settledScrollTop(list);
  // The pointer rests on the reader's row, at its right edge clear of every control, and then
  // travels over the list: a pointermove on the list's root every 40 ms, which the Inbox's motion
  // hold answers by keeping the read the list draws.
  const readerBox = await inboxRow(page, reader).boundingBox();
  expect(readerBox, "the reader's row is drawn").not.toBeNull();
  await page.mouse.move(
    (readerBox?.x ?? 0) + (readerBox?.width ?? 0) - 8,
    (readerBox?.y ?? 0) + 10
  );
  await list.evaluate((box) => {
    const w = window as unknown as { __travelTimer?: number };
    window.clearInterval(w.__travelTimer);
    w.__travelTimer = window.setInterval(() => {
      const root = box.firstElementChild;
      const target = root?.querySelector("ul") ?? root;
      if (target === null || target === undefined) return;
      const rect = target.getBoundingClientRect();
      target.dispatchEvent(
        new PointerEvent("pointermove", {
          bubbles: true,
          clientX: rect.left + 3,
          clientY: rect.top + 3,
          pointerType: "mouse",
        })
      );
    }, 40);
  });
  // Every frame from the pick on, the page records the box's scroll and the two rows' tops at the
  // first frame the focus stands on the landed checkbox with the bar gone, and again at the last.
  await list.evaluate(
    (box, rows) => {
      const w = window as unknown as {
        __afterLanding?: { first: number[] | null; last: number[] | null; on: boolean };
      };
      const record = { first: null as number[] | null, last: null as number[] | null, on: true };
      w.__afterLanding = record;
      const top = (id: string) =>
        box.querySelector(`[data-inbox-row="${id}"]`)?.getBoundingClientRect().top ?? Number.NaN;
      const step = () => {
        if (!record.on) return;
        // Read the first frame after focus reaches the row itself, not one of its controls.
        const landedRow = box.querySelector(`[data-inbox-row="${rows.after}"]`);
        const barGone =
          document.querySelector('[role="toolbar"][aria-label="Selected rows"]') === null;
        if (barGone && landedRow !== null && document.activeElement === landedRow) {
          const now = [box.scrollTop, top(rows.after), top(rows.reader)];
          if (record.first === null) record.first = now;
          record.last = now;
        }
        requestAnimationFrame(step);
      };
      requestAnimationFrame(step);
    },
    { after, reader }
  );
  const trigger = listTrigger(bar, "Snooze selected asks");
  await trigger.focus();
  await page.keyboard.press("Enter");
  await page.keyboard.type("tom");
  await expect(listOf(trigger).getByRole("option")).toHaveText(["Tomorrow"]);
  await page.keyboard.press("Enter");
  await expect(bar).toHaveCount(0, { timeout: 15_000 });
  // The pointer goes on travelling for a second and a half after the bar has gone, as a reader's
  // hand moving over the list does, which keeps the snoozed rows drawn that long.
  await page.waitForTimeout(1500);
  await list.evaluate(() => {
    const w = window as unknown as { __travelTimer?: number };
    window.clearInterval(w.__travelTimer);
  });
  await expect(inboxRow(page, upper)).toHaveCount(0, { timeout: 15_000 });
  await expect(inboxRow(page, lower)).toHaveCount(0, { timeout: 15_000 });
  // A second after the rows have gone, which is past the 11 to 16 ms the scroll-back took, so the
  // page's record holds every frame the landing could still be moved in.
  await page.waitForTimeout(1000);
  await settledScrollTop(list);
  // One read is the answer: the rows have gone, the pointer rests and the box holds still, so the
  // record's first and last frames on the landed row are final.
  const seen = await page.evaluate(() => {
    const w = window as unknown as {
      __afterLanding?: { first: number[] | null; last: number[] | null; on: boolean };
    };
    const record = w.__afterLanding;
    if (record !== undefined) record.on = false;
    return { first: record?.first ?? null, last: record?.last ?? null };
  });
  const [scrollAt, landedAt, readerAt] = seen.first ?? [Number.NaN, Number.NaN, Number.NaN];
  const [scrollNow, landedNow, readerNow] = seen.last ?? [Number.NaN, Number.NaN, Number.NaN];
  const text =
    seen.first === null
      ? "the focus never stood on the row now at the place once the bar had gone"
      : `from the landing on, the box scrolled ${Math.round(scrollNow - scrollAt)} px, the landed row moved ` +
        `${Math.round(landedNow - landedAt)} px and the reader's row ${Math.round(readerNow - readerAt)} px`;
  expect(
    seen.first !== null &&
      Math.abs(scrollNow - scrollAt) <= 1 &&
      Math.abs(landedNow - landedAt) <= 1 &&
      Math.abs(readerNow - readerAt) <= 1,
    text
  ).toBe(true);
});

// INFRA-3135, round 31 (the tester's), by the architect's ruling of 2026-11-30 09:28Z
// (dispatch://INFRA-3135/comment/c1837d63-443a-4354-9a8e-9d44758b5c2a) on the red team's note
// that the Inbox list pads its end with the selection bar's band in the drawer too: a list keeps
// room at its end only for a selection bar that stands over that list (design note v15, "A bar
// at the foot keeps the list's end room"). Measured on 356d5990 merged with main 85cd747c in
// builds Job infra-3135-r31drawer-m-nnrpc, in Chromium, Firefox and WebKit at 1440x900 and
// 1280x800: with two rows of the project List marked, the List's bar stands at the foot and
// writes `--selection-bar-top` (58px) on the document, and the Inbox drawer opened over the List,
// which covers the bar where they meet, pads its own list by that band (Inbox.tsx's list section,
// `pb-[var(--selection-bar-top,0px)]`, adb697b5). Scrolled to its end the drawer shows 73.8 px
// below its last row, against 15.8 px with no List row marked; on main 85cd747c it shows 15.8 px
// in both (infra-3135-r31drawer-b-5nrqv). The rule: the drawer's room at its end is the same
// with List rows marked as with none.
// SLOW(>=2s): thirty issues and fourteen asks seeded, and the drawer opened twice at each of two widths.
test("with rows of the project List marked, the Inbox drawer opened over the List keeps no room at its list's end for the List's selection bar, which the drawer covers, at 1440 and 1280", async ({
  page,
}) => {
  test.setTimeout(180_000);
  await createProject({ key: "CORE", name: "Core" });
  const keys: string[] = [];
  for (let index = 0; index < 30; index++) {
    keys.push((await createIssue({ project: "CORE", title: `Drawer row ${index}` })).key);
  }
  for (let index = 0; index < 14; index++) {
    await createAsk(
      keys[index] ?? "",
      { options: [{ label: "Yes" }, { label: "No" }], question: `Drawer ask ${index}: ship it?` },
      asSession()
    );
  }
  const bar = page.getByRole("toolbar", { name: "Selected issues" });
  const aside = page.getByTestId("inbox-drawer");
  /** Opens the drawer over the List, scrolls it to its end and gives the space between its last
   *  row's bottom and the drawer's visible bottom, then closes it. */
  const roomAtDrawerEnd = async (): Promise<number> => {
    await peekTrigger(page).click();
    await expect(drawer(page)).toBeVisible();
    await expect.poll(() => aside.locator("[data-inbox-row]").count()).toBeGreaterThanOrEqual(5);
    await aside.evaluate((node) => {
      node.scrollTop = node.scrollHeight;
    });
    await settledScrollTop(aside);
    await nextFrames(page);
    // Read once the drawer holds still at its end: nothing the page does moves its rows after.
    const room = await aside.evaluate((node) => {
      const rows = node.querySelectorAll("[data-inbox-row]");
      const last = rows[rows.length - 1];
      const bottom = Math.min(window.innerHeight, node.getBoundingClientRect().bottom);
      return last === undefined ? Number.NaN : bottom - last.getBoundingClientRect().bottom;
    });
    await page.keyboard.press("Escape");
    await expect(drawer(page)).toHaveCount(0);
    return room;
  };
  const wrong: string[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 800, width: 1280 },
  ]) {
    await page.setViewportSize(size);
    const where = `the Inbox drawer over the project List at ${size.width}x${size.height}`;
    await page.goto("/projects/CORE/issues");
    await expect.poll(() => page.locator("[data-issue-row]").count()).toBeGreaterThanOrEqual(8);
    const unmarked = await roomAtDrawerEnd();
    const order = await page.evaluate(() =>
      [...document.querySelectorAll<HTMLElement>("[data-issue-row]")]
        .sort((a, b) => a.getBoundingClientRect().top - b.getBoundingClientRect().top)
        .map((row) => row.getAttribute("data-issue-row") ?? "")
    );
    for (const key of [order[2] ?? "", order[3] ?? ""]) {
      const mark = page.getByRole("checkbox", { exact: true, name: `Select ${key}` });
      await mark.focus();
      await page.keyboard.press("Space");
      await expect(mark).toBeChecked();
    }
    await expect(bar).toContainText("2 selected");
    const marked = await roomAtDrawerEnd();
    await expect(bar, `${where}: the List's bar went with the drawer`).toHaveCount(1);
    if (!(Math.abs(marked - unmarked) <= 1)) {
      wrong.push(
        `${where}: scrolled to its end the drawer shows ${Math.round(marked * 10) / 10} px below its last row with two List rows marked, against ${Math.round(unmarked * 10) / 10} px with none`
      );
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// INFRA-3135, round 32 (the tester's), on the goal red team's O1 of 2026-11-30 13:40Z
// (dispatch://INFRA-3135/comment/7a4bcdf4-2b2a-4f94-930f-b074948b4693): a landing of the Inbox
// drawer's selection bar counts the project List's bar, which the drawer covers, as a cover at the
// drawer's foot, since `barAtFoot()` (SelectionBar.tsx) takes the first selection bar in the
// document, the List's while List rows are marked. Measured on f3962b93 merged with main 8d354c25
// in builds Job infra-3135-r32o1-fm25s, in Chromium, Firefox and WebKit at 1440x900 and 1280x800:
// with two rows of the drawer marked and the mark of the row marked last 30 px above the drawer's
// bottom edge, the drawer bar's Clear selection lands the focus on that mark and scrolls the
// drawer's list 36 px with two List rows marked, which stands the mark on the List bar's top edge
// (842 px at 1440), and 0 px with none. The rule (design note v15, "A bar at the foot keeps the
// list's end room", and dispatch://INFRA-3135/comment/c1837d63-443a-4354-9a8e-9d44758b5c2a): only
// the bar that stands over a list counts for that list, so the drawer's landing is the same with
// List rows marked as with none.
// SLOW(>=2s): thirty issues and eighteen asks seeded, and the drawer opened twice at each of two widths.
test("with rows of the project List marked, a landing of the Inbox drawer's selection bar near the drawer's foot scrolls the drawer's list no more than with none marked, at 1440 and 1280", async ({
  page,
}) => {
  test.setTimeout(240_000);
  await createProject({ key: "CORE", name: "Core" });
  const keys: string[] = [];
  for (let index = 0; index < 30; index++) {
    keys.push((await createIssue({ project: "CORE", title: `Drawer row ${index}` })).key);
  }
  for (let index = 0; index < 18; index++) {
    await createAsk(
      keys[index] ?? "",
      { options: [{ label: "Yes" }, { label: "No" }], question: `Drawer ask ${index}: ship it?` },
      asSession()
    );
  }
  const listBar = page.getByRole("toolbar", { name: "Selected issues" });
  const drawerBar = page.getByRole("toolbar", { name: "Selected rows" });
  const aside = page.getByTestId("inbox-drawer");
  const markOf = (id: string) => aside.locator(`[data-inbox-row="${id}"] input[type="checkbox"]`);
  /** Opens the drawer over the List, marks two of its rows, the mark of the row marked last 30 px
   *  above the drawer's bottom edge, and presses the drawer bar's Clear selection: gives how far
   *  that landing scrolled the drawer's list and whether the focus is on that mark. */
  const clearLanding = async (): Promise<{ focused: boolean; moved: number }> => {
    await peekTrigger(page).click();
    await expect(drawer(page)).toBeVisible();
    await expect.poll(() => aside.locator("[data-inbox-row]").count()).toBeGreaterThanOrEqual(10);
    const ids = await aside.evaluate((node) =>
      [...node.querySelectorAll<HTMLElement>("[data-inbox-row]")]
        .filter((row) => row.querySelector('input[type="checkbox"]') !== null)
        .map((row) => row.getAttribute("data-inbox-row") ?? "")
    );
    const last = ids[7] ?? "";
    // Stands the mark of the row marked last with its centre 30 px above the drawer's bottom edge.
    const place = async () => {
      await markOf(last).evaluate((mark) => {
        const box = mark.closest('[data-testid="inbox-drawer"]');
        if (box === null) return;
        const own = mark.getBoundingClientRect();
        const bottom = Math.min(window.innerHeight, box.getBoundingClientRect().bottom);
        box.scrollTop += (own.top + own.bottom) / 2 - (bottom - 30);
      });
      await settledScrollTop(aside);
      await nextFrames(page);
    };
    await place();
    for (const id of [ids[5] ?? "", last]) {
      await markOf(id).focus();
      await page.keyboard.press("Space");
      await expect(markOf(id)).toBeChecked();
    }
    await expect(drawerBar).toBeVisible();
    await place();
    await drawerBar.getByRole("button", { exact: true, name: "Clear selection" }).focus();
    const before = await aside.evaluate((node) => node.scrollTop);
    await page.keyboard.press("Enter");
    await expect(drawerBar).toHaveCount(0);
    await settledScrollTop(aside);
    await nextFrames(page);
    // One read is the answer: the bar has gone, its landing is made, and nothing moves now.
    return {
      focused: await markOf(last).evaluate((mark) => mark === document.activeElement),
      moved: (await aside.evaluate((node) => node.scrollTop)) - before,
    };
  };
  const wrong: string[] = [];
  for (const size of [
    { height: 900, width: 1440 },
    { height: 800, width: 1280 },
  ]) {
    await page.setViewportSize(size);
    const where = `the Inbox drawer over the project List at ${size.width}x${size.height}`;
    await page.goto("/projects/CORE/issues");
    await expect.poll(() => page.locator("[data-issue-row]").count()).toBeGreaterThanOrEqual(8);
    const none = await clearLanding();
    await page.goto("/projects/CORE/issues");
    await expect.poll(() => page.locator("[data-issue-row]").count()).toBeGreaterThanOrEqual(8);
    const order = await page.evaluate(() =>
      [...document.querySelectorAll<HTMLElement>("[data-issue-row]")]
        .sort((a, b) => a.getBoundingClientRect().top - b.getBoundingClientRect().top)
        .map((row) => row.getAttribute("data-issue-row") ?? "")
    );
    for (const key of [order[2] ?? "", order[3] ?? ""]) {
      const mark = page.getByRole("checkbox", { exact: true, name: `Select ${key}` });
      await mark.focus();
      await page.keyboard.press("Space");
      await expect(mark).toBeChecked();
    }
    await expect(listBar).toContainText("2 selected");
    const marked = await clearLanding();
    await expect(listBar, `${where}: the List's bar went with the drawer's landing`).toHaveCount(1);
    if (!none.focused || !marked.focused) {
      wrong.push(
        `${where}: the drawer bar's Clear selection left the focus off the mark of the row marked last`
      );
    }
    if (!(Math.abs(marked.moved - none.moved) <= 1)) {
      wrong.push(
        `${where}: the drawer bar's Clear selection, landing on a mark 30 px above the drawer's bottom edge, scrolled the drawer's list ${Math.round(marked.moved)} px with two List rows marked, against ${Math.round(none.moved)} px with none`
      );
    }
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): the Delivery page opened four times, in each view, at two widths.
// A facet can narrow the Timeline from the address even when its control is missing.
// Check the panel, chip and count so a working address filter alone cannot pass.
test("the Delivery page reaches every facet from its row, in both views, and its list answers keys only on a focused row", async ({
  page,
}) => {
  await page.setViewportSize({ height: 900, width: 1440 });
  // The delivery fixture with its reconcile verdict pinned, as `seedRealStackSurfaces` pins it,
  // and one more pull request merged in its window: another author's, written by a session, so
  // taking the Author chip off gives a pull request back and the Session facet has a value.
  await seedDeliveryFixture();
  await sql(
    `UPDATE delivery_settings
       SET last_error = 'the GitHub App is not installed on acme/widgets'
     WHERE singleton`,
    `INSERT INTO delivery_pull_requests (
       repo, number, title, url, author, created_at, merged_at, additions, deletions, rework, issue_key, sessions, partial
     ) VALUES
       ('acme/widgets', 3, 'feat: a hubot widget', 'https://github.com/acme/widgets/pull/3', 'hubot',
        '2024-06-01T04:00:00Z', '2024-06-01T05:00:00Z', 2, 1, false, null, ARRAY['e2e-delivery-row'], false)`
  );
  const main = page.getByTestId("main-content");
  const row = controlRow(main);
  const trigger = control(row, CONTROL.panelTrigger);
  const shown = main.getByText(/^\d+ PRs in current filter\/window$/);

  // A link naming one of the five column facets, on the Timeline: its chip and its count are in
  // the row, and the chip takes it off.
  await page.goto(`/delivery?${DELIVERY_WINDOW}&author=octocat`);
  await expect(main.getByRole("img", { name: /^Delivery timeline/ })).toBeVisible();
  await expect(shown).toHaveText("2 PRs in current filter/window");
  const octocat = row.getByRole("button", { exact: true, name: "Remove Author: octocat filter" });
  await expect(octocat, "the Timeline draws no chip for ?author=").toBeVisible();
  await expect(trigger).toHaveText("Filter · 1");
  await octocat.click();
  await expect(shown).toHaveText("3 PRs in current filter/window");
  await expect(page).not.toHaveURL(/[?&]author=/);
  // In the bar's look the trigger says its count only while a narrowing is on (R8).
  await expect(trigger).toHaveText("Filter");

  // No column header is drawn on the Timeline, so its panel holds all nine.
  const panel = await openFilterPanel(page, main);
  for (const facet of [
    "Repository",
    "Session",
    "Priority",
    "Component",
    "Issue",
    "Parent agent",
    "Author",
    "Rework",
    "Deployed",
  ]) {
    await expect(
      panel.getByRole("button", { name: new RegExp(`^${facet}: `) }),
      `the Timeline's panel offers no ${facet}`
    ).toHaveCount(1);
  }
  await closeControlPanel(main);

  // In the List, Author is filtered on its column's header, and what it picks is a chip of the
  // row, whose press takes it off the header too.
  await page.goto(`/delivery?${DELIVERY_WINDOW}&mode=list`);
  const prs = page.locator("tbody tr[data-pr-row]");
  await expect(prs).toHaveCount(3);
  await main.getByRole("button", { exact: true, name: "Filter Author" }).click();
  await page
    .getByRole("listbox", { name: "Author options" })
    .getByRole("option", { name: /^hubot/ })
    .click();
  await page.keyboard.press("Escape");
  await expect(prs).toHaveCount(1);
  const hubot = row.getByRole("button", { exact: true, name: "Remove Author: hubot filter" });
  await expect(hubot, "the List draws no chip for its Author column's filter").toBeVisible();
  await expect(trigger).toHaveText("Filter · 1");
  await hubot.click();
  await expect(prs).toHaveCount(3);
  await expect(main.getByRole("button", { exact: true, name: "Filter Author" })).toBeVisible();

  // Below `xl` the list's box is three quarters of the window under the page's measures, so the
  // page scrolls. With the focus on the body, ArrowDown is the page's: it scrolls, and no row
  // takes the focus.
  await page.setViewportSize({ height: 768, width: 1024 });
  await page.goto(`/delivery?${DELIVERY_WINDOW}&mode=list`);
  await expect(prs).toHaveCount(3);
  await focusThePage(page);
  expect(await page.evaluate(() => window.scrollY)).toBe(0);
  await page.keyboard.press("ArrowDown");
  expect(
    await focusedRowOf(page, "data-pr-row"),
    "ArrowDown with the focus on the body put it in a row"
  ).toBeNull();
  await expect
    .poll(() => page.evaluate(() => window.scrollY), {
      message: "ArrowDown with the focus on the body did not scroll the page",
    })
    .toBeGreaterThan(0);
});

// Hiding a column must not hide the only way to see or remove its active filter.
test("a column filter is visible and removable from the row even while its column is hidden", async ({
  page,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  for (const [title, label] of [
    ["Ledger rollout", "frontend"],
    ["Mirror retries", "backend"],
  ] as const) {
    const issue = await createIssue({ project: "CORE", title });
    await patchIssue(issue.key, { labels: [label] });
  }
  const main = page.getByTestId("main-content");
  const row = controlRow(main);
  const trigger = control(row, CONTROL.panelTrigger);
  const rows = page.locator("[data-issue-row]");
  const chip = row.getByRole("button", { exact: true, name: "Remove Label: frontend filter" });

  // A link narrowing by a label: one row, one chip, and the trigger counts it.
  await openIssuesTab(page, "CORE", "List");
  await page.goto("/projects/CORE/issues?label=frontend");
  await expect(rows).toHaveCount(1);
  await expect(chip).toBeVisible();
  await expect(trigger).toHaveText("Filters · 1");

  // The reader hides the Labels column: its header, and the filter control on it, leave the
  // page, and the narrowing stays on.
  await control(row, CONTROL.columnsMenu).click();
  await page.getByRole("checkbox", { exact: true, name: "Labels" }).click();
  await page.keyboard.press("Escape");
  await expect(main.getByRole("button", { name: /^Filter Labels/ })).toHaveCount(0);
  await expect(rows).toHaveCount(1);

  // The chip is the one place that narrowing is now, and its press takes it off.
  await expect(chip, "no chip is left for a filter whose column is hidden").toBeVisible();
  await expect(trigger).toHaveText("Filters · 1");
  await chip.click();
  await expect(rows).toHaveCount(2);
  await expect(page).not.toHaveURL(/[?&]label=/);
  // In the bar's look the trigger says its count only while a narrowing is on (R8).
  await expect(trigger).toHaveText("Filters");
  await expect(chip).toHaveCount(0);
});

// SLOW(>=2s): the search bar and its Filter panel opened twice, for a typed date and a set one.
// The Filter panel draws its Updated since box only while no date is set (`SearchPalette.tsx`),
// and the box takes a typed date once its year has four digits, so the reader's own date takes
// the focused box away. A date set or typed in the box is the reader's press, whether the engine
// fires `change` before the page drops the box (Chromium, for a typed date) or `input` alone
// (Firefox, as the last digit completes the date, and Playwright's fill(), the value set without
// keys as assistive technology sets it). A caused walk-back passes over Author, which takes typed
// text, so the reader's date keeps the focus inside the Filter panel on no text field; a loss
// misread as uncaused leaves the focus on the page's body, outside that panel. WebKit's date box
// takes no typed date from Playwright's keys, so the typed case is not read there. A focused
// control taken away, for which Firefox and WebKit fire no `focusout`: the clause of the `webkit`
// and `firefox` projects that names the page-own focus row (e2e/README.md, "The Playwright
// configuration").
test("a date the reader gives the search bar's Updated since is their press, so the focus stays in the Filter panel @firefox @webkit", async ({
  browserName,
  page,
}) => {
  test.setTimeout(180_000);
  await createProject({ key: "CORE", name: "Core" });
  await createIssue({ project: "CORE", title: "Harbour lights" });
  await page.setViewportSize({ height: 900, width: 1440 });
  const wrong: string[] = [];
  for (const how of ["typed", "set"] as const) {
    if (how === "typed" && browserName === "webkit") continue;
    await page.goto("/");
    // The Inbox heading can draw before KeymapProvider binds window keydown in a passive
    // effect. This seed has no Inbox rows, so wait for the empty state after the Inbox reads.
    await expect(page.getByText("Nothing needs you", { exact: true })).toBeVisible();
    await page.keyboard.press(`${await modKey(page)}+k`);
    const bar = page.getByRole("dialog", { name: "Search" });
    await expect(bar).toBeVisible();
    await page.keyboard.type("Harbour");
    await control(controlRow(bar), CONTROL.panelTrigger).click();
    const filters = page.getByRole("dialog", { name: "Filter" });
    // The label whole: once the date is set, the top of the panel lists its chip, whose
    // "Remove Updated since …" holds these words too, and the chip is not the box.
    const since = filters.getByLabel("Updated since", { exact: true });
    await expect(since).toBeVisible();
    const day = await page.evaluate(() => {
      const next = new Date();
      next.setDate(next.getDate() + 1);
      const pad = (value: number) => String(value).padStart(2, "0");
      return {
        iso: `${next.getFullYear()}-${pad(next.getMonth() + 1)}-${pad(next.getDate())}`,
        typed: `${pad(next.getMonth() + 1)}${pad(next.getDate())}${next.getFullYear()}`,
      };
    });
    if (how === "typed") {
      await since.focus();
      await page.keyboard.type(day.typed);
    } else {
      await since.fill(day.iso);
    }
    await expect(since).toHaveCount(0);
    // Every hand-off of the loss runs within a frame and a task of it, so it is done by now.
    await nextFrames(page);
    await nextFrames(page);
    // The answer is read now: every hand-off of the loss has run, and nothing else moves the focus.
    const holder = await focusHolder(page);
    // Read after the same hand-offs as the holder above, so where the focus is is settled.
    const inFilter = await filters.evaluate((panel) => panel.contains(document.activeElement));
    if (!inFilter)
      wrong.push(`a ${how} date: the focus is on ${holder.name}, outside the Filter panel`);
    else if (holder.takesText)
      wrong.push(`a ${how} date: the focus is in ${holder.name}, which takes text`);
  }
  expect(wrong, wrong.join("; ")).toEqual([]);
});

// SLOW(>=2s): a save whose re-read is held offline until the 30 s request deadline ends its hold.
// An offline reread can outlast the write, but the hold must still expire. Restore focus
// to Save so the next Space cannot toggle an unrelated setting.
test("Save delivery settings keeps the keyboard focus through a save whose re-read the browser cannot send", async ({
  page,
}) => {
  test.setTimeout(120_000);
  await seedDeliveryFixture();
  // The save proves the GitHub App can read the deploy repository; the fake answers it.
  await seedFakeGithub({ "acme/widgets": { contents: "read", installation_id: 301 } });
  await page.setViewportSize({ height: 900, width: 1440 });
  await page.goto("/settings");
  const save = page.getByRole("button", { name: "Save delivery settings" });
  await expect(save).toBeEnabled();
  await page.getByLabel("Deploy workflow").fill(".github/workflows/deploy-two.yml");
  const context = page.context();
  // The save reaches Dispatch and lands. The browser is offline before the page has its answer,
  // so the re-read the answer starts is one the browser cannot send.
  await page.route("**/api/v1/settings/delivery", async (route) => {
    if (route.request().method() !== "PUT") return route.fallback();
    const response = await route.fetch();
    await context.setOffline(true);
    await page.waitForFunction(() => !navigator.onLine);
    await route.fulfill({ response });
  });
  try {
    await save.focus();
    // A log, not one instant's read: every element the focus enters after the press.
    const entered = await save.evaluateHandle((button) => {
      const log: string[] = [];
      document.addEventListener(
        "focusin",
        (event) => {
          const target = event.target;
          if (target === button) {
            log.push("Save");
            return;
          }
          if (!(target instanceof HTMLElement)) return;
          const label = target instanceof HTMLInputElement ? target.labels?.[0]?.textContent : null;
          const named = target.getAttribute("aria-label") || label || target.textContent || "";
          log.push(`${target.tagName.toLowerCase()} "${named.trim().slice(0, 40)}"`);
        },
        true
      );
      return log;
    });
    await page.keyboard.press("Enter");
    // The hold's own contract is the request deadline, 30 s from the save's answer
    // (REQUEST_DEADLINE_MS, web/src/api/client.ts); 45 s holds it with room to spare.
    await expect(save).toBeEnabled({ timeout: 45_000 });
    // Every hand-off runs within a frame and a task of the commit that drew Save again, so it is
    // done by now.
    await nextFrames(page);
    await nextFrames(page);
    const wrong: string[] = [];
    // One read is the answer: Save is enabled again, and nothing else moves the focus now.
    const onSave = await save.evaluate((button) => button === document.activeElement);
    // Read after the same hand-offs as the read above, so where the focus is is settled.
    const holder = await focusHolder(page);
    if (!onSave) wrong.push(`1440 px, offline re-read: the focus is on ${holder.name}, not Save`);
    const others = (await entered.jsonValue()).filter((name) => name !== "Save");
    if (others.length > 0)
      wrong.push(
        `1440 px, offline re-read: after the press the focus entered ${others.join(", ")}`
      );
    expect(wrong, wrong.join("; ")).toEqual([]);
  } finally {
    await context.setOffline(false);
  }
});
