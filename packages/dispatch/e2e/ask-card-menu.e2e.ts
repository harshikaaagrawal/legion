/** @stack real Each key of the card writes or reads the server: a rewrite through the stand-in, an ask back,
 *  a hand-on, a decline, a definition, and the Reaches list the server and the fake Envoy
 *  answer. */

import { setInterests, setLiveSessions } from "./agents";
import { createComment, getAsk, getIssue, listAskFollowers, requestApproval } from "./api";
import {
  askNow,
  asTester,
  badgeOf,
  defineRule,
  type Hand,
  ISSUE_PAGE_SURFACES,
  keptRewrite,
  openSurface,
  rewriteRule,
  type Seeded,
  SURFACES,
  type Surface,
  seedProject,
  seedSurface,
  selectWords,
  TESTER,
} from "./ask-card";
import { setModelRules } from "./fake-model-helpers";
import { drawer, peekTrigger } from "./inbox-drawer";
import { inboxRow } from "./inbox-pane";
import { expect, type Locator, type Page, test } from "./test";
import { asUser } from "./users";

/**
 * The ask card's one control and its keys (check a48f52d8): the card on each surface. The card
 * has one split button
 * - Answer, a thin divider and a chevron - and no other button that opens its menu; the chevron
 * opens it even while Answer cannot be pressed; the menu holds Rewrite, Ask back, Hand this
 * question to…, Decline to answer and Define selected words, in that order, in three groups, each
 * with its key, and Define is greyed until words of the question are selected; an approval
 * request's holds Ask back, Hand this question to… and Define selected words. The card shows no
 * urgency label but on a decision block and on the two views of an issue's page whose ask body
 * keeps main's urgency word (the Dashboard tab's waiting list and the new page's thread record,
 * which draw the same split button), no Asked of label and no separate Decline button, names
 * whose turn it is only when it is not the reader's, and names who last handed the question on
 * and when. The chevron beside the asking agent's name opens the Reaches list, whose Unfollow and
 * Unsubscribe take a session off it. With the card, row or block in hand, `1`-`9`, Enter, `r`,
 * `b`, `n` and `a` act; inside the answer box they type.
 *
 * The check that reads the keymap registry is the web app's unit test
 * (`web/src/features/shell/keymap.test.ts`): it reads no page.
 *
 * At the commit before the change this file fails: the card has no split button, and `r`, `b`,
 * `n` and `a` do nothing.
 */

/** The menu's groups in order, and in each its items, the label and the key each one shows. */
const GROUPS = [
  [
    ["rewrite", "Rewrite", "r"],
    ["ask-back", "Ask back", "b"],
    ["hand-on", "Hand this question to…", "a"],
  ],
  [["decline", "Decline to answer", "n"]],
  [["define", "Define selected words", "d"]],
] as const;

type MenuItem = readonly [string, string, string];

function menu(page: Page): Locator {
  return page.locator("[data-ask-menu]");
}

/** Every surface of the card: the six card surfaces and the issue page's two views. */
const ALL_SURFACES: readonly Surface[] = [...SURFACES, ...ISSUE_PAGE_SURFACES];

/** The card's one split button: its action and its chevron, and no other control that opens a
 *  menu. */
async function expectOneSplitButton(card: Locator): Promise<void> {
  await expect(card.locator('[data-control="split-button"]')).toHaveCount(1);
  await expect(card.locator("[data-ask-action]")).toHaveCount(1);
  await expect(card.locator("[data-ask-menu-button]")).toHaveCount(1);
  await expect(card.locator('[aria-haspopup="menu"]')).toHaveCount(1);
  await expect(card.getByRole("button", { name: /Decline/ })).toHaveCount(0);
  await expect(card).not.toContainText("Asked of");
}

/** Opens the menu by the chevron and reads its groups in order, their items and their keys, and
 *  whether Define can be pressed. */
async function expectMenu(
  page: Page,
  card: Locator,
  groups: readonly (readonly MenuItem[])[],
  defineRefused = true
): Promise<void> {
  await card.locator("[data-ask-menu-button]").click();
  await expect(menu(page)).toBeVisible();
  const drawn = await menu(page)
    .locator(":scope > div")
    .evaluateAll((all) =>
      all.map((group) =>
        [...group.querySelectorAll("[data-ask-menu-item]")].map((item) =>
          item.getAttribute("data-ask-menu-item")
        )
      )
    );
  expect(drawn).toEqual(groups.map((group) => group.map(([id]) => id)));
  for (const [id, label, key] of groups.flat()) {
    const item = menu(page).locator(`[data-ask-menu-item="${id}"]`);
    await expect(item).toContainText(label);
    await expect(item.locator("kbd")).toHaveText(key);
  }
  // Define is greyed until words of the question are selected.
  await expect(menu(page).locator('[data-ask-menu-item="define"]')).toHaveAttribute(
    "aria-disabled",
    String(defineRefused)
  );
  await page.keyboard.press("Escape");
  await expect(menu(page)).toHaveCount(0);
}

/** Takes away the reader's selection of words. */
async function clearSelection(page: Page): Promise<void> {
  await page.evaluate(() => window.getSelection()?.removeAllRanges());
}

/** Menu and keys on one surface: the one split button and its menu, Define greyed until words
 *  are selected, what the card leaves out, and the keys 1 to the last option, r, b, n and a. */
async function menuOn(page: Page, surface: Surface): Promise<void> {
  await seedProject();
  const seeded = await seedSurface(surface);
  await setModelRules([rewriteRule(await keptRewrite(seeded.askId), { delayMs: 1_000 })]);
  const hand = await openSurface(page, surface, seeded);
  const { card } = hand;
  await expectOneSplitButton(card);
  // Answer cannot be pressed before a pick, and the chevron opens the menu all the same.
  await expect(card.locator("[data-ask-action]")).toBeDisabled();
  await hand.grab();
  await expectMenu(page, card, GROUPS);

  // With words of the question selected, the menu's Define can be pressed. A decision block's
  // question is the document's text, outside its card, which holds the options.
  await selectWords(
    surface === "decision block" ? card.locator("fieldset") : hand.question,
    surface === "decision block" ? "Run it first" : "flip audit"
  );
  await expectMenu(page, card, GROUPS, false);
  await clearSelection(page);

  // The urgency is the card's edge alone, but a decision block keeps the header the design
  // draws, and the issue page's two views keep the word beside the kind.
  if (surface === "decision block") {
    await expect(hand.frame).toContainText("High");
  } else if (ISSUE_PAGE_SURFACES.includes(surface)) {
    await expect(card.getByText("High", { exact: true })).toHaveCount(1);
  } else {
    await expect(card.getByText("High", { exact: true })).toHaveCount(0);
    await expect(card).toHaveAttribute("aria-label", "Urgency: High");
  }
  // Whose turn it is, only where it is not the reader's: the reply thread's question waits on bob.
  if (surface === "reply thread") {
    await expect(card.getByTestId(`turn-${seeded.askId}`)).toContainText("Waiting on bob");
  } else {
    await expect(card.getByTestId(`turn-${seeded.askId}`)).toHaveCount(0);
  }

  // 1 picks the first option, and 2 the second, the fixture's last.
  const options = card.locator("[data-ask-option]");
  await expect(options).toHaveCount(2);
  await hand.grab();
  await page.keyboard.press("1");
  await expect(options.first()).toBeChecked();
  await expect(card.locator("[data-ask-action]")).toBeEnabled();
  await page.keyboard.press("2");
  await expect(options.nth(1)).toBeChecked();
  await expect(options.first()).not.toBeChecked();

  // b asks back: the cursor in the answer box, the action reading Ask back; Escape answers again.
  await hand.grab();
  await page.keyboard.press("b");
  const box = card.locator("[data-ask-answer]");
  await expect(box).toBeFocused();
  await expect(box).toHaveAttribute("data-asking-back", "true");
  await expect(card.locator("[data-ask-action]")).toHaveText("Ask back");
  await page.keyboard.press("Escape");
  await expect(box).toHaveAttribute("data-asking-back", "false");
  await expect(card.locator("[data-ask-action]")).toHaveText("Answer");

  // n opens Decline to answer; a opens Hand this question to.
  await hand.grab();
  await page.keyboard.press("n");
  const decline = page.getByRole("dialog", { name: "Decline to answer" });
  await expect(decline).toBeVisible();
  // The new page's thread record takes the first Escape from the reason box itself.
  await closeDialog(page, decline, surface === "thread record");
  await hand.grab();
  await page.keyboard.press("a");
  const picker = page.getByRole("dialog", { name: "Hand this question to" });
  await expect(picker).toBeVisible();
  await closeDialog(page, picker, false);

  // r rewrites.
  await hand.grab();
  await page.keyboard.press("r");
  await expect(badgeOf(hand.frame)).toHaveText(/Rewriting…|Rewritten/);
  await expect(badgeOf(hand.frame)).toHaveText("Rewritten", { timeout: 20_000 });
  expect((await askNow(seeded.askId)).state).toBe("open");
}

for (const surface of ALL_SURFACES) {
  // SLOW(>=2s): a seed, a page, the menu read twice and five keys, each opening something and
  // closing it.
  test(`on the ${surface} the card's one split button holds every action, and its keys act`, async ({
    browser,
  }) => {
    const alice = await asUser(browser, "alice");
    try {
      await menuOn(await alice.newPage(), surface);
    } finally {
      await alice.close();
    }
  });
}

for (const surface of ALL_SURFACES) {
  // SLOW(>=2s): a seed and a page, for one key.
  test(`with the card in hand on the ${surface}, Enter puts the cursor in the answer box`, async ({
    browser,
  }) => {
    await seedProject();
    const seeded = await seedSurface(surface);
    const alice = await asUser(browser, "alice");
    try {
      const page = await alice.newPage();
      const hand = await openSurface(page, surface, seeded);
      const box = hand.card.locator("[data-ask-answer]");
      await expect(box).not.toBeFocused();
      await holdCard(page, surface, hand, seeded);
      await page.keyboard.press("Enter");
      await expect(box).toBeFocused();
      expect((await askNow(seeded.askId)).state).toBe("open");
    } finally {
      await alice.close();
    }
  });
}

/** Closes a dialog the card's key opened, by Escape. The new issue page's thread record takes the
 *  first Escape from a text field itself, which takes the caret out of it (`ThreadRecord.tsx`):
 *  where `caretFirst`, the dialog stays open with the caret out of its field, and closes on the
 *  next Escape. The dialog takes the focus itself as it opens and hands it to its field a frame
 *  later (`useDialog`), so the first Escape waits for the field to hold it: one pressed before
 *  then finds no field in hand and closes the dialog. */
async function closeDialog(page: Page, dialog: Locator, caretFirst: boolean): Promise<void> {
  if (caretFirst) {
    await expect(dialog.getByRole("textbox")).toBeFocused();
  }
  await page.keyboard.press("Escape");
  if (caretFirst) {
    await expect(dialog).toBeVisible();
    await expect
      .poll(() => dialog.evaluate((element) => element.contains(document.activeElement)))
      .toBe(false);
    await page.keyboard.press("Escape");
  }
  await expect(dialog).toHaveCount(0);
}

/** Puts the card itself in hand, which Enter reads: in the Inbox's drawer its row, the Inbox's own
 *  hand; in the Inbox's column its row as the reading pane's hand does; on a decision block, whose
 *  words are the document's and whose card holds its options, the card by its focus; elsewhere a
 *  press on the card's own words, which gives the card its focus. */
async function holdCard(page: Page, surface: Surface, hand: Hand, seeded: Seeded): Promise<void> {
  if (surface === "inbox row") {
    const row = drawer(page).locator(`[data-inbox-row="${seeded.askId}"]`);
    await row.focus();
    await expect(row).toBeFocused();
    return;
  }
  if (surface === "reading pane") {
    await hand.grab();
    return;
  }
  if (surface === "decision block") {
    await hand.card.focus();
  } else {
    await hand.question.click({ position: { x: 2, y: 2 } });
  }
  await expect(hand.card).toBeFocused();
}

/** The reading pane on one question of an issue alice holds. */
async function paneSeed(
  browser: Parameters<typeof asUser>[0],
  seed: Parameters<typeof seedSurface>[1] = {}
) {
  await seedProject();
  const seeded = await seedSurface("reading pane", seed);
  const alice = await asUser(browser, "alice");
  const page = await alice.newPage();
  const hand = await openSurface(page, "reading pane", seeded);
  return { alice, hand, page, seeded };
}

// An ask holds at most eight options (`maxAskOptions`, the server's `api/asks.go`), so `9` has no
// option to pick.
// SLOW(>=2s): a page, and nine keys each read on the options.
test("in the Inbox 1 to 8 pick each option of a question with eight, and 9 picks none", async ({
  browser,
}) => {
  const labels = ["One", "Two", "Three", "Four", "Five", "Six", "Seven", "Eight"];
  const { alice, hand, page } = await paneSeed(browser, {
    options: labels.map((label) => ({ label })),
  });
  try {
    const options = hand.card.locator("[data-ask-option]");
    await expect(options).toHaveCount(labels.length);
    for (const [index] of labels.entries()) {
      await hand.grab();
      await page.keyboard.press(String(index + 1));
      await expect(options.nth(index), labels[index]).toBeChecked();
    }
    await hand.grab();
    await page.keyboard.press("9");
    await expect(options.nth(labels.length - 1)).toBeChecked();
    await expect(hand.card.locator("[data-ask-option]:checked")).toHaveCount(1);
  } finally {
    await alice.close();
  }
});

// SLOW(>=2s): two questions asked back, each a write the thread reads back.
test("b keeps the text, Ask back sends it as a comment with either modified Enter, and Escape answers again", async ({
  browser,
}) => {
  const { alice, hand, page, seeded } = await paneSeed(browser);
  try {
    const box = hand.card.locator("[data-ask-answer]");
    await box.fill("Which mirror do you mean?");
    await hand.grab();
    await page.keyboard.press("b");
    await expect(box).toBeFocused();
    await expect(box).toHaveValue("Which mirror do you mean?");
    await expect(hand.card.locator("[data-ask-action]")).toHaveText("Ask back");
    await page.keyboard.press("Control+Enter");
    await expect(box).toHaveValue("");
    await expect
      .poll(async () => ((await getAsk(seeded.askId)).replies ?? []).map((reply) => reply.body))
      .toEqual(["Which mirror do you mean?"]);
    // The question stays open, and the turn is the agent's.
    expect((await askNow(seeded.askId)).state).toBe("open");
    await expect(hand.card.getByTestId(`turn-${seeded.askId}`)).toContainText("Waiting on");

    await hand.grab();
    await page.keyboard.press("b");
    await box.fill("And which ledger?");
    await page.keyboard.press("Meta+Enter");
    await expect.poll(async () => ((await getAsk(seeded.askId)).replies ?? []).length).toBe(2);
    expect((await askNow(seeded.askId)).state).toBe("open");

    await hand.grab();
    await page.keyboard.press("b");
    await expect(box).toHaveAttribute("data-asking-back", "true");
    await page.keyboard.press("Escape");
    await expect(box).toHaveAttribute("data-asking-back", "false");
    await expect(hand.card.locator("[data-ask-action]")).toHaveText("Answer");
  } finally {
    await alice.close();
  }
});

// SLOW(>=2s): a definition, then three Escapes read one at a time.
test("with a definition open and the box asking back, Escape closes the definition, then answers again, then goes back to the row", async ({
  browser,
}) => {
  const { alice, hand, page, seeded } = await paneSeed(browser);
  try {
    await setModelRules([defineRule("flip audit", "The check of the ledger's mirror.", [])]);
    await hand.grab();
    await selectWords(hand.question, "flip audit");
    await page.keyboard.press("d");
    const definition = page.locator("[data-define-popover]");
    await expect(definition).toContainText("The check of the ledger's mirror.");
    await page.keyboard.press("b");
    const box = hand.card.locator("[data-ask-answer]");
    await expect(box).toHaveAttribute("data-asking-back", "true");

    await page.keyboard.press("Escape");
    await expect(definition).toHaveCount(0);
    await expect(box).toHaveAttribute("data-asking-back", "true");
    await page.keyboard.press("Escape");
    await expect(box).toHaveAttribute("data-asking-back", "false");
    await page.keyboard.press("Escape");
    await expect(inboxRow(page, seeded.askId)).toBeFocused();
  } finally {
    await alice.close();
  }
});

// SLOW(>=2s): a page, and every key of the card typed into its box.
test("inside the answer box the card's keys type text", async ({ browser }) => {
  const { alice, hand, page } = await paneSeed(browser);
  try {
    const box = hand.card.locator("[data-ask-answer]");
    await box.focus();
    await page.keyboard.type("rbnad1w");
    await expect(box).toHaveValue("rbnad1w");
    await expect(page.getByRole("dialog")).toHaveCount(0);
    await expect(menu(page)).toHaveCount(0);
    await expect(badgeOf(hand.card)).toHaveCount(0);
    await expect(hand.card.locator("[data-ask-option]").first()).not.toBeChecked();
  } finally {
    await alice.close();
  }
});

// SLOW(>=2s): an issue page, and two presses of one key, the second a priority write.
test("on an issue page 2 picks the card's second option with the card in hand, and sets the priority without it", async ({
  browser,
}) => {
  await seedProject();
  const seeded = await seedSurface("conversation");
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    // Every change of the issue's fields the page sends, the priority's among them.
    const patches: string[] = [];
    page.on("request", (request) => {
      if (
        request.method() === "PATCH" &&
        new URL(request.url()).pathname === `/api/v1/issues/${seeded.issueKey}`
      ) {
        patches.push(request.postData() ?? "");
      }
    });
    const hand = await openSurface(page, "conversation", seeded);
    await hand.grab();
    await page.keyboard.press("2");
    await expect(hand.card.locator("[data-ask-option]").nth(1)).toBeChecked();
    // The keys' handlers are synchronous, so a priority write the press let through had left
    // before a request the page issues next is answered: that answer is the barrier.
    await page.evaluate(() => fetch("/auth/whoami").then(({ status }) => status));
    expect(patches).toHaveLength(0);
    await page.evaluate(() => (document.activeElement as HTMLElement | null)?.blur());
    await page.keyboard.press("2");
    await expect.poll(() => getIssue(seeded.issueKey)).toMatchObject({ priority: 2 });
    expect(patches).toHaveLength(1);
  } finally {
    await alice.close();
  }
});

/** The card's keys as the shortcut help and the command bar label them. */
const CARD_KEYS = [
  "Pick an option",
  "Put the cursor in the answer box",
  "Rewrite",
  "Ask back",
  "Hand this question to…",
  "Decline to answer",
  "Define selected words",
  "Show or hide the original wording",
  "Send the answer, or the question back",
  "Close a definition, or stop asking back",
];

// SLOW(>=2s): a rewrite, so `w` acts, then the help and the command bar each opened once.
test("the shortcut help lists the card's keys under one heading, and the command bar lists them for the card in hand", async ({
  browser,
}) => {
  const { alice, hand, page, seeded } = await paneSeed(browser);
  try {
    await setModelRules([rewriteRule(await keptRewrite(seeded.askId))]);
    await hand.grab();
    await page.keyboard.press("r");
    await expect(badgeOf(hand.frame)).toHaveText("Rewritten", { timeout: 20_000 });

    await hand.grab();
    await page.keyboard.press("Shift+Slash");
    const help = page.getByRole("dialog", { name: "Keyboard shortcuts" });
    await expect(help).toBeVisible();
    await expect(help.getByRole("heading", { exact: true, name: "Ask card" })).toHaveCount(1);
    const section = help.getByRole("region", { name: "Ask card" });
    for (const label of CARD_KEYS) {
      await expect(section.getByText(label, { exact: true }).first()).toBeVisible();
    }
    await page.keyboard.press("Escape");
    await expect(help).toHaveCount(0);

    await hand.grab();
    await selectWords(hand.question, "flip audit");
    await page.keyboard.press("Control+k");
    const actions = page
      .getByRole("dialog", { name: "Search" })
      .getByRole("group", { name: "Actions" });
    await expect(actions).toBeVisible();
    for (const label of [
      "Pick option 1",
      "Pick option 2",
      "Put the cursor in the answer box",
      "Rewrite",
      "Ask back",
      "Decline to answer",
      "Hand this question to…",
      "Define selected words",
      "Show or hide the original wording",
    ]) {
      await expect(actions.getByRole("option", { name: label }).first(), label).toBeVisible();
    }
  } finally {
    await alice.close();
  }
});

// SLOW(>=2s): an approval request, its menu, a key that must do nothing, New message and a
// definition.
test("an approval request's chevron opens Ask back, Hand this question to and Define; r does nothing, n opens New message, and d defines", async ({
  browser,
}) => {
  await seedProject();
  const seeded: Seeded = await seedSurface("conversation");
  const approval = await requestApproval(
    seeded.artifactId,
    { summary: "The flip audit plan." },
    asTester
  );
  const id = approval.ask?.id ?? "";
  expect(id).not.toBe("");
  await setModelRules([defineRule("Approve", "Say whether the plan may go ahead.", [])]);
  // The Inbox's reading column, and the reading view below its width, draw an approval request's
  // document and the head above it rather than a card; the drawer draws every row as its own
  // card, which is where the request's split button is.
  const alice = await asUser(browser, "alice", { viewport: { height: 900, width: 1440 } });
  try {
    const page = await alice.newPage();
    const rewrites: string[] = [];
    page.on("request", (request) => {
      if (request.url().endsWith(`/api/v1/asks/${id}/rewrites`)) rewrites.push(request.url());
    });
    await page.goto("/agents");
    await peekTrigger(page).click();
    const card = drawer(page).locator(`[data-inbox-row="${id}"] [data-ask-card="${id}"]`);
    await expect(card).toBeVisible();
    await expectOneSplitButton(card);
    const grab = async () => {
      const option = card.locator("[data-ask-option]").first();
      await option.focus();
      await expect(option).toBeFocused();
    };
    await grab();
    await expectMenu(page, card, [
      [
        ["ask-back", "Ask back", "b"],
        ["hand-on", "Hand this question to…", "a"],
      ],
      [["define", "Define selected words", "d"]],
    ]);

    await grab();
    await page.keyboard.press("r");
    await page.keyboard.press("n");
    // The keys' handlers are synchronous, so a write either let through had left before a
    // request the page issues next is answered: that answer is the barrier.
    await page.evaluate(() => fetch("/auth/whoami").then(({ status }) => status));
    expect(rewrites).toHaveLength(0);
    await expect(page.getByRole("dialog", { name: "Decline to answer" })).toHaveCount(0);
    await expect(badgeOf(card)).toHaveCount(0);
    // The card offers no Decline, so `n` is the Inbox's: New message. Escape closes it and gives
    // the focus back to the card.
    const compose = page.getByRole("dialog", { name: "New message" });
    await expect(compose, "the n key").toBeVisible();
    await page.keyboard.press("Escape");
    await expect(compose).toHaveCount(0);
    await expect(card.locator("[data-ask-option]").first()).toBeFocused();

    await selectWords(card.locator("[data-ask-question]"), "Approve");
    await page.keyboard.press("d");
    await expect(page.locator("[data-define-popover]")).toContainText(
      "Say whether the plan may go ahead."
    );
  } finally {
    await alice.close();
  }
});

// SLOW(>=2s): a hand-on written and read back on the card.
test("a question handed on names who handed it on and when, and whose turn it is", async ({
  browser,
}) => {
  await seedProject();
  const seeded = await seedSurface("conversation");
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    const hand = await openSurface(page, "conversation", seeded);
    await expect(hand.card.locator("[data-ask-handed-on]")).toHaveCount(0);
    await hand.grab();
    await page.keyboard.press("a");
    const picker = page.getByRole("dialog", { name: "Hand this question to" });
    await picker.locator('[data-ask-hand-on-person="bob"]').click();
    const handedOn = hand.card.locator("[data-ask-handed-on]");
    await expect(handedOn).toContainText("handed on by alice");
    await expect(hand.card.getByTestId(`turn-${seeded.askId}`)).toContainText("Waiting on bob");
    // When: the time the server stored for the hand-on.
    await expect.poll(async () => (await askNow(seeded.askId)).asked_of_by).toBe("alice");
    const at = (await askNow(seeded.askId)).asked_of_at ?? "";
    expect(at).not.toBe("");
    const drawn = await handedOn.locator("time").getAttribute("datetime");
    expect(Date.parse(drawn ?? "")).toBe(Date.parse(at));
  } finally {
    await alice.close();
  }
});

// SLOW(>=2s): two removals confirmed and read back, from the popover the asker's chevron opens.
test("the chevron beside the asking agent's name opens the Reaches list, whose Unfollow and Unsubscribe take a session off", async ({
  browser,
}) => {
  await seedProject();
  const seeded = await seedSurface("reading pane");
  const replier = { id: "legion-demo-demo-1-reviewer", kind: "session" as const };
  const watcher = "legion-demo-watcher";
  await createComment(
    seeded.issueKey,
    { ask_id: seeded.askId, body: "The mirror run is green on my side." },
    { actor: replier, as: "agent" }
  );
  await setLiveSessions([
    TESTER,
    { session_id: replier.id, title: "DEMO-1 reviewer" },
    { session_id: watcher, title: "Watcher" },
  ]);
  await setInterests([
    { session_id: watcher, topics: [`notifications.dispatch.issue.${seeded.issueKey}.>`] },
  ]);
  const alice = await asUser(browser, "alice", { viewport: { height: 900, width: 1440 } });
  try {
    const page = await alice.newPage();
    const hand: Hand = await openSurface(page, "reading pane", seeded);
    // No line of the card carries the list: it is behind the chevron.
    await expect(hand.card.getByRole("region", { name: "Recipients" })).toHaveCount(0);
    // The asker's name is the trigger of the asker's popover (`PanelTrigger`), its chevron
    // beside the name.
    const asker = hand.card.locator('[data-control="panel-trigger"]');
    await expect(asker).toHaveCount(1);
    await expect(asker).toHaveAttribute("aria-haspopup", "dialog");
    await asker.click();
    const recipients = page.getByRole("dialog").getByRole("region", { name: "Recipients" });
    await expect(recipients).toContainText("Reaches 3");
    const followers = recipients.getByRole("list", { name: "Followers" });
    await expect(followers.locator(`[title='${TESTER.session_id}']`)).toHaveCount(1);
    await followers
      .getByRole("listitem")
      .filter({ has: page.locator(`[title='${replier.id}']`) })
      .getByRole("button", { name: "Unfollow" })
      .click();
    await page
      .getByRole("dialog", { name: "Unfollow" })
      .getByRole("button", { name: "Confirm" })
      .click();
    await expect
      .poll(async () =>
        ((await listAskFollowers(seeded.askId)).followers ?? []).map((row) => row.session_id)
      )
      .toEqual([TESTER.session_id]);
    await expect(recipients.locator(`[title='${replier.id}']`)).toHaveCount(0);

    const viaIssue = recipients.getByRole("list", { name: "Via issue subscription" });
    await viaIssue.getByRole("button", { name: "Unsubscribe" }).click();
    await page
      .getByRole("dialog", { name: "Unsubscribe" })
      .getByRole("button", { name: "Confirm" })
      .click();
    await expect(recipients.locator(`[title='${watcher}']`)).toHaveCount(0);
    await expect(recipients).toContainText("Reaches 1");
  } finally {
    await alice.close();
  }
});
