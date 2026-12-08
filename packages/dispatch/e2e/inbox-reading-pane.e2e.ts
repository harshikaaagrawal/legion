/** @stack real the answer is a write; approval is the server's computation; the withdrawal is the
 *  server's */
import {
  createAsk,
  createIssue,
  createIssueArtifact,
  createProject,
  editArtifact,
  getArtifact,
  getAsk,
  getInbox,
  getIssue,
  patchIssue,
  requestApproval,
  resolveAsk,
  reviewArtifact,
  withOpenedAsk,
} from "./api";
import { documentEditor } from "./editor";
import { listTrigger, pickFromList } from "./filters";
import { handTo } from "./hand-on";
import {
  askControls,
  headControls,
  inboxList,
  inboxPane,
  readingView,
  selectedRow,
  selectRow,
} from "./inbox-pane";
import {
  ADDED_WORD,
  ANCHORED_QUESTION,
  CHANGE_CLASSES,
  CHANGED_BLOCKS,
  DECISION_BLOCK,
  DECISION_QUESTION,
  expectTwoColumns,
  INBOX,
  inboxAt,
  OPEN_BEFORE_HEADING,
  OPEN_PROJECT,
  OPEN_RUNBOOK_HEADING,
  OPEN_SPEC_HEADING,
  OPEN_TALK_DECISION,
  OPEN_TALK_HEADING,
  paneOffsets,
  REMOVED_WORD,
  RETIRED_BLOCK,
  SCOPE_ANCHOR,
  seedInbox,
  seedOpenPage,
  session,
  WINDOW_ANCHOR,
} from "./inbox-reading-pane";
import { answerTo, pendingWrites, watchWrites } from "./keyed-writes";
import {
  expectReadWhileHeld,
  holdIssuePatches,
  inboxRead,
  logReads,
  savesEnded,
  watchShown,
} from "./pick-writes";
import { isPhone } from "./reading-pane";
import { navigateInApp } from "./sends";
import { expect, type Locator, type Page, test } from "./test";
import { assertPageFits } from "./unclipped";
import { asUser } from "./users";

/**
 * The Inbox's reading column (INFRA-575), in the rows whose claim reaches the server: an answer
 * and an approval written and read back, the two withdrawals the server makes while the page
 * watches, the refusal that reads the Inbox back after it, and the row that reads a decision
 * block out of the live document editor. What the column draws over one fixed list - its two
 * shapes of card, its keys and its address, and the widths that take it away - is in
 * `inbox-reading-pane.stub.e2e.ts`; the seed both files read is in `inbox-reading-pane.ts`.
 */

test("the Inbox shows a decision block in the reading pane and answers it in two taps", async ({
  browser,
}) => {
  const seed = await seedInbox();
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    const list = inboxList(page);
    const pane = inboxPane(page);
    const block = pane.locator(`[data-dispatch-ask-block="${DECISION_BLOCK}"]`);

    // The column shows from 1280 px, so both widths draw the same two columns, select the same
    // first row, and place the same section heading at the top of the right column.
    for (const width of [1440, 1280]) {
      await page.setViewportSize({ height: 900, width });
      await page.goto(INBOX);
      await expectTwoColumns(page);
      await expect(list.locator("[data-inbox-row]").first()).toHaveAttribute(
        "data-inbox-selected",
        "true"
      );
      await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", seed.decisionAskId);
      await expect(block).toContainText(DECISION_QUESTION);
      await expect(pane.getByTestId("pane-section-bar")).toBeVisible();
      // The column places the section's heading at its top, with the question below it. The
      // editor draws its blocks after the socket syncs, so the placement is polled for.
      await expect
        .poll(async () => {
          const offsets = await paneOffsets(page, DECISION_BLOCK);
          return offsets.heading - offsets.columnTop;
        })
        .toBeLessThanOrEqual(8);
      const placed = await paneOffsets(page, DECISION_BLOCK);
      expect(placed.heading - placed.columnTop).toBeGreaterThanOrEqual(0);
      expect(placed.block).toBeGreaterThan(placed.heading);
      // 36 lines stand between the heading and the question, so the answer is off the column.
      expect(placed.block).toBeGreaterThan(placed.columnBottom);
    }

    // "Skip to the answer" brings the decision block into the column it heads.
    await pane.getByRole("button", { name: "Skip to the answer" }).click();
    await expect
      .poll(async () => {
        const offsets = await paneOffsets(page, DECISION_BLOCK);
        return offsets.block >= offsets.columnTop - 1 && offsets.block < offsets.columnBottom;
      })
      .toBe(true);

    // Two taps answer it: the option, then Answer. The answer box stands in place and keeps
    // nothing the reader did not type - a reader who picks an option is done - and nothing else
    // is pressed.
    const card = block.locator("article[data-testid^=ask-]");
    const answerBox = card.locator("[data-ask-answer]");
    await expect(answerBox).toHaveValue("");
    await card.getByRole("radio", { exact: true, name: "Ledger first" }).click();
    await expect(answerBox).toHaveValue("");
    await card.getByRole("button", { exact: true, name: "Answer" }).click();

    // The answered row leaves the list and the Inbox read behind it, and the next row is shown.
    await expect(list.locator(`[data-inbox-row="${seed.decisionAskId}"]`)).toHaveCount(0);
    await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", seed.approvalAskId);
    await expect
      .poll(async () => (await getInbox()).some((row) => row.id === seed.decisionAskId))
      .toBe(false);
  } finally {
    await alice.close();
  }
});

test("the reading pane approves a version and marks what changed since the last approval", async ({
  browser,
}) => {
  const seed = await seedInbox();
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.setViewportSize({ height: 900, width: 1440 });
    const pane = inboxPane(page);
    await page.goto(inboxAt(seed.approvalAskId));
    await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", seed.approvalAskId);

    // The column shows the version Approve approves, with Approve at its head. The request is a
    // fresh one at version 4, so the chip is "Awaiting approval" and its action is plain Approve.
    const approve = pane.locator("header").getByRole("button", { exact: true, name: "Approve" });
    await expect(approve).toBeVisible();
    await expect(pane.getByRole("region", { name: "Document version 4" })).toBeVisible();

    // Every block changed since the approved version 3 carries the changed-block class.
    const changed = pane.locator(".dispatch-change-block");
    await expect(changed).toHaveCount(CHANGED_BLOCKS);

    // Inside one changed paragraph the word marks cover the words that changed, and nothing else.
    const words = pane.locator(".dispatch-change-block", { hasText: "The retry budget is" });
    await expect(words).toHaveCount(1);
    await expect(words.locator(".dispatch-change-added")).toHaveText([ADDED_WORD]);
    await expect(words.locator(".dispatch-change-removed-words")).toHaveText([REMOVED_WORD]);

    // The removed block is drawn struck through between the two blocks it sat between.
    const removed = pane.locator(".dispatch-change-removed");
    await expect(removed).toHaveText([RETIRED_BLOCK]);
    const placement = await removed.evaluate((node) => ({
      after: node.nextElementSibling?.textContent ?? null,
      before: node.previousElementSibling?.textContent ?? null,
      struck: window.getComputedStyle(node).textDecorationLine,
    }));
    expect(placement.before).toBe(SCOPE_ANCHOR);
    expect(placement.after).toBe(WINDOW_ANCHOR);
    expect(placement.struck).toContain("line-through");

    // A paragraph both versions hold carries no mark at all.
    const unchanged = pane.locator("p", { hasText: SCOPE_ANCHOR });
    await expect(unchanged).toHaveCount(1);
    await expect(unchanged).not.toHaveClass(/dispatch-change-block/);
    await expect(
      unchanged.locator(".dispatch-change-added, .dispatch-change-removed-words")
    ).toHaveCount(0);

    // One tap approves the version the column is showing.
    await approve.click();
    await expect
      .poll(async () => (await getArtifact(seed.approvalArtifactId, { login: "alice" })).approval)
      .toMatchObject({ state: "approved", version: 4 });
    await expect(inboxList(page).locator(`[data-inbox-row="${seed.approvalAskId}"]`)).toHaveCount(
      0
    );

    // A first request has no approval to compare against, so the column marks nothing.
    // The reader moves to it in the list, as a tap does: this row proves what the column marks,
    // not what a cold load of its address draws.
    await navigateInApp(page, inboxAt(seed.firstApprovalAskId));
    await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", seed.firstApprovalAskId);
    await expect(pane.getByRole("region", { name: "Document version 1" })).toBeVisible();
    for (const mark of CHANGE_CLASSES) {
      await expect(pane.locator(`.${mark}`)).toHaveCount(0);
    }
  } finally {
    await alice.close();
  }
});

/**
 * Whether the reading column holds `text` where a reader can read and copy it: as drawn text, or
 * as the value of a box it keeps. The column may keep a reader's unsent answer either way, so the
 * row reads the behaviour rather than one markup.
 */
function paneHoldsText(page: Page, text: string): Promise<boolean> {
  return page.evaluate((wanted) => {
    const pane = document.querySelector<HTMLElement>('[data-testid="inbox-pane"]');
    if (pane === null) return false;
    if ((pane.textContent ?? "").includes(wanted)) return true;
    return [
      ...pane.querySelectorAll<HTMLTextAreaElement | HTMLInputElement>("textarea, input"),
    ].some((field) => field.value.includes(wanted));
  }, text);
}

test("a question the server withdraws leaves the list at once and the next row is selected", async ({
  browser,
}) => {
  const seed = await seedInbox();
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.setViewportSize({ height: 900, width: 1440 });
    const list = inboxList(page);
    const pane = inboxPane(page);
    await page.goto(INBOX);
    await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", seed.decisionAskId);

    // The server takes the selected question away. The reader has typed nothing into it: the
    // Inbox selected its row for them when the page opened.
    await resolveAsk(
      seed.decisionAskId,
      { kind: "retracted", reason: "A newer question supersedes this one." },
      session
    );

    // It leaves at once, with no reload and no second look: a withdrawn question with a live
    // answer form invites an answer the server refuses. The next visible row in list order is
    // selected, as after an answer in the column, and the address follows it.
    await expect(list.locator(`[data-inbox-row="${seed.decisionAskId}"]`)).toHaveCount(0);
    await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", seed.approvalAskId);
    await expect(page).toHaveURL(inboxAt(seed.approvalAskId));
    await expect(
      pane.locator("header").getByRole("button", { exact: true, name: "Approve" })
    ).toBeVisible();
    await expect(pane.getByTestId(`ask-${seed.decisionAskId}`)).toHaveCount(0);
  } finally {
    await alice.close();
  }
});

test("a withdrawn question the reader was answering keeps its text in the column, closed", async ({
  browser,
}) => {
  const seed = await seedInbox();
  const alice = await asUser(browser, "alice");
  const typed = "Only on a cold start, and only back to the last lease.";
  try {
    const page = await alice.newPage();
    await page.setViewportSize({ height: 900, width: 1440 });
    const pane = inboxPane(page);
    await page.goto(inboxAt(seed.anchoredAskId));
    const card = pane.getByTestId(`ask-${seed.anchoredAskId}`);
    await expect(card).toContainText(ANCHORED_QUESTION);

    // The reader is writing an answer to this question when the server takes it away.
    await card.locator("[data-ask-answer]").fill(typed);
    await resolveAsk(
      seed.anchoredAskId,
      { kind: "retracted", reason: "Answered on another issue." },
      session
    );

    // The one exception to the rule above: the column keeps the question, shows its closed state
    // in place of the answer form, and keeps what the reader typed where they can copy it.
    await expect(card.getByTestId("ask-resolution-badge")).toBeVisible();
    await expect(card.getByRole("button", { exact: true, name: "Answer" })).toHaveCount(0);
    await expect(card.locator("[data-ask-answer]")).toHaveCount(0);
    await expect.poll(() => paneHoldsText(page, typed)).toBe(true);

    // Until the reader selects another row, which shows that row's question and nothing of this
    // one: the question is gone from the Inbox and its row with it.
    await page.keyboard.press("j");
    await expect(selectedRow(page)).not.toHaveAttribute("data-inbox-row", seed.anchoredAskId);
    await expect(pane.getByTestId(`ask-${seed.anchoredAskId}`)).toHaveCount(0);
    await expect(inboxList(page).locator(`[data-inbox-row="${seed.anchoredAskId}"]`)).toHaveCount(
      0
    );
  } finally {
    await alice.close();
  }
});

// @pr: An ask answered and refused: the server's No keeps the question in the column with a Retry, rather than losing the answer.
test("an options-only answer the server refuses keeps its question in the column, with a Retry @pr", async ({
  browser,
}) => {
  const seed = await seedInbox();
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.setViewportSize({ height: 900, width: 1440 });
    const list = inboxList(page);
    const pane = inboxPane(page);
    await page.goto(INBOX);
    await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", seed.decisionAskId);

    // The server refuses this one answer, in the words of its own route, and refuses it for a
    // reason the same answer may get past: the card offers Retry rather than closing its form.
    await page.route(`**/api/v1/asks/${seed.decisionAskId}/answer`, (route) =>
      route.fulfill({
        body: JSON.stringify({
          code: "ASK_REVISION_REQUIRED",
          error: "expected_edited_at is required",
        }),
        contentType: "application/json",
        status: 400,
      })
    );

    // The two taps of the row above, and nothing typed: with no draft to keep the question
    // here, the answer itself is what holds it.
    const block = pane.locator(`[data-dispatch-ask-block="${DECISION_BLOCK}"]`);
    await expect(block).toContainText(DECISION_QUESTION);
    await pane.getByRole("button", { name: "Skip to the answer" }).click();
    const card = block.locator("article[data-testid^=ask-]");
    await card.getByRole("radio", { exact: true, name: "Ledger first" }).click();
    await card.getByRole("button", { exact: true, name: "Answer" }).click();

    // The refusal is in the card that wrote it, on the question it was written to, and the
    // reader can send the same answer again from there. The selection never moved on, and the
    // row the optimistic removal took is listed again - the server still has the question open.
    await expect(card.getByRole("alert")).toContainText("Could not save your answer.");
    await expect(card.getByRole("alert").getByRole("button", { name: "Retry" })).toBeVisible();
    await expect(block).toContainText(DECISION_QUESTION);
    await expect(page).toHaveURL(inboxAt(seed.decisionAskId));
    await expect(list.locator(`[data-inbox-row="${seed.decisionAskId}"]`)).toHaveCount(1);
    await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", seed.decisionAskId);
    await expect
      .poll(async () => (await getInbox()).some((row) => row.id === seed.decisionAskId))
      .toBe(true);
  } finally {
    await alice.close();
  }
});

test("Enter puts the focus in the selected decision block's answer field", async ({ browser }) => {
  const seed = await seedInbox();
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.setViewportSize({ height: 900, width: 1440 });
    const pane = inboxPane(page);
    await page.goto(INBOX);
    await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", seed.decisionAskId);
    const card = pane
      .locator(`[data-dispatch-ask-block="${DECISION_BLOCK}"]`)
      .locator("article[data-testid^=ask-]");
    const answerBox = card.locator("[data-ask-answer]");
    await expect(answerBox).toBeVisible();
    await expect(answerBox).not.toBeFocused();

    // One Enter, the key the Inbox offers for answering the selected question: the reader is in
    // the answer field, which stands in place. A field without the focus leaves every later
    // keystroke to the Inbox's own keys - `j` walks the list while the reader believes they are
    // writing an answer.
    await page.keyboard.press("Enter");
    await expect(answerBox).toBeFocused();

    // What the reader types then reaches the answer, and the selection stays where it was.
    await page.keyboard.type("Ledger first, for the lease.");
    await expect(card.locator("[data-ask-answer]")).toHaveValue("Ledger first, for the lease.");
    await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", seed.decisionAskId);
  } finally {
    await alice.close();
  }
});

// The row of dispatch://INFRA-299 on the Inbox: below the reading pane's width the row a reader
// opens is read in place of the list, its head carrying the question's priority picker, and while
// a pick there is live - held by Playwright's route control at least `PICK_HOLD_MS`
// (`holdIssuePatches`) - the head shows it over every answer of the Inbox's read, which a rename
// of the issue starts (`api/event-refresh.ts`: an Inbox row shows its issue's title). The row
// records every value its picker shows, at every animation frame (`watchShown`), from the pick
// until the save ends.
// SLOW(>=2s): a save held three seconds while the Inbox reads the issue's rows again.
test("picker keeps a pick on screen: the priority on an Inbox row, over a read that answers while its save is out", async ({
  browser,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({ project: "CORE", title: "Priority under a held save" });
  await patchIssue(issue.key, { priority: 3 });
  const ask = await createAsk(
    issue.key,
    { options: [{ label: "Yes" }, { label: "No" }], question: "Ship it behind a flag?" },
    session
  );
  const renamed = "Priority under a held save, renamed while it is out";
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.setViewportSize({ height: 800, width: 1100 });
    const shown = await watchShown(page, `Priority of ${issue.key}`);
    const held = await holdIssuePatches(page, issue.key);
    const reads = logReads(page, inboxRead);
    await page.goto(INBOX);
    await selectRow(page, ask.id);
    const picker = listTrigger(page, `Priority of ${issue.key}`);
    await expect(picker).toHaveAccessibleName(`Priority of ${issue.key} P3`);

    await pickFromList(picker, "P1");
    await expect.poll(() => shown.values.at(-1)).toBe("P1");
    const fromPick = shown.values.length - 1;
    await expect.poll(() => held.sent.length).toBe(1);
    // A rename of the issue, straight to the server: its live event has the Inbox read the
    // issue's rows again, and the answer, carrying P3, lands while the pick's save is held.
    const renamedAt = Date.now();
    await patchIssue(issue.key, { title: renamed });
    // The head of the open row shows the new title; the list under it is hidden.
    await expect(inboxPane(page).getByText(renamed).first()).toBeVisible();
    held.release();
    await savesEnded(page, held);

    expectReadWhileHeld(reads, held, renamedAt);

    expect(shown.values.slice(fromPick), "every value the row showed from the pick on").toEqual([
      "P1",
    ]);
    expect(await getIssue(issue.key)).toMatchObject({ priority: 1 });
    await expect(picker).toHaveAccessibleName(`Priority of ${issue.key} P1`);
  } finally {
    await alice.close();
  }
});

// SLOW(>=2s): two questions seeded, a held refusal delivered after a selection change, and a retry read back.
test("a priority pick from the column head that Dispatch refuses after the reader selects the next row still shows its refusal", async ({
  browser,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const nextQuestion = "Should the flag default to off?";
  const nextIssue = await createIssue({ project: "CORE", title: "Flag default" });
  const nextAsk = await createAsk(nextIssue.key, { question: nextQuestion }, session);
  const issue = await createIssue({ project: "CORE", title: "Flag rollout" });
  await patchIssue(issue.key, { priority: 3 });
  // The newer question comes first, irrespective of the priority the reader picks.
  const ask = await createAsk(issue.key, { question: "Should we roll out the flag?" }, session);
  const reason = "The rollout priority could not be saved.";
  const release = Promise.withResolvers<void>();
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.setViewportSize({ height: 900, width: 1440 });
    const path = `/api/v1/issues/${issue.key}`;
    let firstPatch: unknown;
    await page.route(`**${path}`, async (route) => {
      const request = route.request();
      if (request.method() !== "PATCH" || firstPatch !== undefined) return route.fallback();
      firstPatch = request.postDataJSON();
      await release.promise;
      await route.fulfill({ json: { code: "ISSUE_INPUT", error: reason }, status: 422 });
    });

    await page.goto(`${INBOX}&group=none&sort=newest`);
    await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", ask.id);
    const head = await headControls(page);
    const picker = listTrigger(head, `Priority of ${issue.key}`);
    await expect(picker).toHaveAccessibleName(`Priority of ${issue.key} P3`);
    await pickFromList(picker, "P1");
    await page.mouse.move(0, 0);
    await expect.poll(() => firstPatch).toMatchObject({ priority: 1 });

    // The pick leaves the focus on the list's trigger, where a typed `j` searches the list. The
    // focus goes back to the row still selected, which a click on it would also select again, and
    // `j` moves the selection.
    await selectedRow(page).focus();
    await page.keyboard.press("j");
    await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", nextAsk.id);
    await expect(listTrigger(head, `Priority of ${nextIssue.key}`)).toBeVisible();
    await expect(inboxPane(page).getByText(nextQuestion, { exact: true })).toBeVisible();
    await expect(picker).toHaveCount(0);

    const refusal = answerTo(page, "PATCH", path);
    release.resolve();
    expect((await refusal).status()).toBe(422);

    // The refusal belongs to the pick that went out, not to the question now in the column.
    await expect(page.getByText(reason)).toBeVisible();
    const failed = pendingWrites(page).getByRole("listitem").filter({ hasText: reason });
    await expect(failed).toContainText(`${issue.key} set to P1`);
    await failed.getByRole("button", { exact: true, name: "Retry" }).click();
    await expect.poll(async () => (await getIssue(issue.key)).priority).toBe(1);
    await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", nextAsk.id);
  } finally {
    release.resolve();
    await alice.close();
  }
});

// The same pick, refused while its question is still in the column: the head shows the refusal,
// and the reader then selects the next row. The control goes with its question, so the refusal
// must stay where the reader can see it after the control closes, as it does for a refusal that
// lands after the selection moved.
// SLOW(>=2s): two questions seeded, a refusal shown in the head, a selection change and a retry read back.
test("a priority pick from the column head that Dispatch refuses before the reader selects the next row still shows its refusal after the selection moves", async ({
  browser,
}) => {
  await createProject({ key: "CORE", name: "Core" });
  const nextIssue = await createIssue({ project: "CORE", title: "Flag default" });
  const nextAsk = await createAsk(
    nextIssue.key,
    { question: "Should the flag default to off?" },
    session
  );
  const issue = await createIssue({ project: "CORE", title: "Flag rollout" });
  await patchIssue(issue.key, { priority: 3 });
  // The newer question comes first, irrespective of the priority the reader picks.
  const ask = await createAsk(issue.key, { question: "Should we roll out the flag?" }, session);
  const reason = "The rollout priority could not be saved.";
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.setViewportSize({ height: 900, width: 1440 });
    const path = `/api/v1/issues/${issue.key}`;
    let refused = false;
    await page.route(`**${path}`, (route) => {
      if (route.request().method() !== "PATCH" || refused) return route.fallback();
      refused = true;
      return route.fulfill({ json: { code: "ISSUE_INPUT", error: reason }, status: 422 });
    });

    await page.goto(`${INBOX}&group=none&sort=newest`);
    await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", ask.id);
    const head = await headControls(page);
    const refusal = answerTo(page, "PATCH", path);
    await pickFromList(listTrigger(head, `Priority of ${issue.key}`), "P1");
    await page.mouse.move(0, 0);
    expect((await refusal).status()).toBe(422);
    await expect(head.getByText(`Could not update the priority of ${issue.key}.`)).toBeVisible();

    // Back on the selected row, as above: the trigger keeps the focus after the pick.
    await selectedRow(page).focus();
    await page.keyboard.press("j");
    await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", nextAsk.id);
    await expect(listTrigger(head, `Priority of ${issue.key}`)).toHaveCount(0);
    expect((await getIssue(issue.key)).priority).toBe(3);

    // The refused pick is still on the page once its control has left the head.
    const failed = pendingWrites(page).getByRole("listitem").filter({ hasText: reason });
    await expect(failed).toContainText(`${issue.key} set to P1`);
    await failed.getByRole("button", { exact: true, name: "Retry" }).click();
    await expect.poll(async () => (await getIssue(issue.key)).priority).toBe(1);
    await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", nextAsk.id);
  } finally {
    await alice.close();
  }
});

// The head's Open page opens the document a question is about, at the section the column is
// opened at: a decision block's document at the heading above the block, or at the block where no
// heading stands above it; an approval request's document at its top; the quoted document at the
// quote's block; the issue for a question in no document; a project document's question opens that
// document at its section.
// The Reply thread of a decision block opens its document at the section once the column shows
// that document, and `o` follows it there.
// SLOW(>=2s): three documents and eight questions seeded, then four pages opened from the column
// and walked back.
test("Open page opens the document of the question, at its section, for each kind of question and for the Reply thread of a decision block", async ({
  browser,
}) => {
  // The eight `href` reads are soft, so on a tree without this change each one that fails there
  // waits out the whole expect timeout (15 s, `e2e/expect-timeout.ts`) and the row still reaches
  // item 8: six of them outlast a row's default limit.
  test.setTimeout(180_000);
  const seed = await seedOpenPage();

  // 1. What decides the row's scope, before the Inbox opens. Question 1 has the shape the server
  // sends for a decision block in an issue's second document, and its Inbox row names no project
  // document; items 1 to 7 each wait on alice, question 6 because it was handed to her. The seed
  // waits until item 8 is her Reply thread.
  const first = (await getAsk(seed.talkDecision)).ask;
  expect(
    {
      anchor: first.anchor,
      artifact_id: first.artifact_id,
      block_artifact: {
        primary: first.block_artifact?.primary,
        slug: first.block_artifact?.slug,
      },
      block_id: first.block_id,
      kind: first.kind,
    },
    "question 1 is a decision block in the issue's second document"
  ).toEqual({
    anchor: null,
    artifact_id: null,
    block_artifact: { primary: false, slug: "talk-md" },
    block_id: OPEN_TALK_DECISION,
    kind: "question",
  });
  const questions = [
    seed.talkDecision,
    seed.specDecision,
    seed.approval,
    seed.quoted,
    seed.plain,
    seed.runbookDecision,
    seed.beforeHeading,
  ];
  const inbox = await getInbox();
  expect(
    inbox.find((row) => row.id === seed.talkDecision),
    "question 1's Inbox row names no project document"
  ).not.toHaveProperty("document");
  expect(
    questions.map((id) => {
      const row = inbox.find((listed) => listed.id === id);
      return { id, waiting_on: row?.waiting_on, waiting_on_person: row?.waiting_on_person };
    }),
    "items 1 to 7 each wait on alice"
  ).toEqual(questions.map((id) => ({ id, waiting_on: "human", waiting_on_person: "alice" })));
  expect((await getAsk(seed.runbookDecision)).ask.asked_of, "question 6 is handed to alice").toBe(
    "alice"
  );

  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.setViewportSize({ height: 900, width: 1440 });
    const pane = inboxPane(page);
    const openPage = pane.getByRole("link", { name: "Open page" });
    const showsTalk = () => expect(pane).toContainText(OPEN_TALK_HEADING);
    const issue = `/issues/${seed.issueKey}`;
    const talk = `${issue}/artifacts/${seed.talkSlug}`;
    const talkSection = `#b-${seed.headings.talk}`;
    const talkDecision = { fragment: talkSection, path: talk, row: seed.talkDecision };
    const specDecision = {
      fragment: `#b-${seed.headings.spec}`,
      path: `${issue}/spec`,
      row: seed.specDecision,
    };
    const approval = { fragment: "", path: talk, row: seed.approval };
    const thread = { fragment: talkSection, path: talk, row: seed.answeredThread };
    const items = [
      { ...talkDecision, shows: showsTalk },
      { ...specDecision, shows: () => expect(pane).toContainText(OPEN_SPEC_HEADING) },
      {
        ...approval,
        shows: () =>
          expect(
            pane.getByRole("region", { name: `Document version ${seed.approvalVersion}` })
          ).toContainText(OPEN_TALK_HEADING),
      },
      {
        fragment: `#b-${seed.quotedBlockId}`,
        path: talk,
        row: seed.quoted,
        shows: () => expect(pane.getByTestId(`ask-${seed.quoted}`)).toBeVisible(),
      },
      {
        fragment: "",
        path: issue,
        row: seed.plain,
        shows: () => expect(pane.getByTestId(`ask-${seed.plain}`)).toBeVisible(),
      },
      {
        fragment: `#b-${seed.headings.runbook}`,
        path: `/projects/${OPEN_PROJECT}/documents/${seed.runbookSlug}`,
        row: seed.runbookDecision,
        shows: () => expect(pane).toContainText(OPEN_RUNBOOK_HEADING),
      },
      // No heading stands above this block, so the page opens at the block itself.
      // `blockFragment` leaves letters, digits and `-` bare, so its id is its own fragment.
      {
        fragment: `#b-${OPEN_BEFORE_HEADING}`,
        path: talk,
        row: seed.beforeHeading,
        shows: showsTalk,
      },
      { ...thread, shows: showsTalk },
    ];

    // 2. Each item as the column draws it: the row selected, the column showing the question's
    // document or card, and Open page at that document's section. The read retries until the
    // editor has drawn the block and the address moves from the block to its heading.
    for (const [index, item] of items.entries()) {
      if (index === 0) {
        await page.goto(inboxAt(item.row));
      } else {
        await navigateInApp(page, inboxAt(item.row));
      }
      await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", item.row);
      await item.shows();
      await expect
        .soft(openPage, `item ${index + 1}'s Open page`)
        .toHaveAttribute("href", `${item.path}${item.fragment}`);
    }

    // 3. Four of them opened from the column: the link lands on that address, and the page there
    // is the question's document.
    for (const [item, holds, lacks] of [
      [talkDecision, OPEN_TALK_HEADING, OPEN_SPEC_HEADING],
      [specDecision, OPEN_SPEC_HEADING, OPEN_TALK_HEADING],
      [approval, OPEN_TALK_HEADING, OPEN_SPEC_HEADING],
      [thread, OPEN_TALK_HEADING, OPEN_SPEC_HEADING],
    ] as const) {
      const address = `${item.path}${item.fragment}`;
      await navigateInApp(page, inboxAt(item.row));
      await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", item.row);
      await expect(openPage).toHaveAttribute("href", address);
      await openPage.click();
      await expect(page).toHaveURL(address);
      await expect(documentEditor(page)).toContainText(holds);
      await expect(documentEditor(page)).not.toContainText(lacks);
      await page.goBack();
      await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", item.row);
    }

    // 4. `o` follows a thread row's Open page, so on item 8 it opens the same address.
    await selectRow(page, thread.row);
    await page.mouse.move(0, 0);
    await expect(openPage).toHaveAttribute("href", `${thread.path}${thread.fragment}`);
    await page.locator("body").focus();
    await page.keyboard.press("o");
    await expect(page).toHaveURL(`${thread.path}${thread.fragment}`);
  } finally {
    await alice.close();
  }
});

// Below 1280 px the Inbox lists short rows and reads the row a reader opens in place of the list
// (INFRA-5200), in the column's own pane: what the column offers beside the list, the view offers
// at a phone's width. This row presses the controls of the old narrow card no other phone row does.
// SLOW(>=2s): six questions seeded, then a decision block answered, an approval stepped through
// and approved, another's changes requested and a question handed on, each read back from the
// server.
test("on a phone the reading view answers a decision block, steps and approves an approval, requests changes on another and hands a question on @phone @phone-only", async ({
  browser,
}) => {
  const seed = await seedInbox();
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    const pane = inboxPane(page);
    await page.goto(INBOX);
    await expect(inboxList(page).locator("[data-inbox-row]")).toHaveCount(6);
    await expect(pane).toHaveCount(0);
    await assertPageFits(page);

    // A decision block opens as its document; Skip to the answer, under the view's More, brings
    // the block into the view, and two taps answer it.
    await selectRow(page, seed.decisionAskId);
    const block = pane.locator(`[data-dispatch-ask-block="${DECISION_BLOCK}"]`);
    await expect(block).toContainText(DECISION_QUESTION);
    await (await headControls(page)).getByRole("button", { name: "Skip to the answer" }).click();
    await expect(block).toBeInViewport();
    const card = block.locator("article[data-testid^=ask-]");
    await card.getByRole("radio", { exact: true, name: "Ledger first" }).click();
    await card.getByRole("button", { exact: true, name: "Answer" }).click();
    await expect
      .poll(async () => (await getInbox()).some((row) => row.id === seed.decisionAskId))
      .toBe(false);

    // The view reads the next row, the request to approve version 4: Next change steps to its
    // first changed block, and Approve approves the version it shows.
    await expect(page.locator(`[data-inbox-reading-row="${seed.approvalAskId}"]`)).toBeVisible();
    await expect(pane.getByRole("region", { name: "Document version 4" })).toBeVisible();
    await expect(pane.locator(".dispatch-change-block")).toHaveCount(CHANGED_BLOCKS);
    await (await headControls(page))
      .getByRole("button", { exact: true, name: "Next change" })
      .click();
    await expect(pane.locator(".dispatch-change-block").first()).toBeInViewport();
    await assertPageFits(page);
    // Next change closed More, which lies over the item: Approve is under it again.
    await (await headControls(page)).getByRole("button", { exact: true, name: "Approve" }).click();
    await expect
      .poll(async () => (await getArtifact(seed.approvalArtifactId, { login: "alice" })).approval)
      .toMatchObject({ state: "approved", version: 4 });

    // Request changes on the first request asks for a reason, and sends it.
    await selectRow(page, seed.firstApprovalAskId);
    await (await headControls(page))
      .getByRole("button", { exact: true, name: "Request changes" })
      .click();
    const reason = page.getByRole("dialog", { name: "Request changes" });
    await reason.getByLabel("Reason").fill("Name the rollback path.");
    await reason.getByRole("button", { exact: true, name: "Request changes" }).click();
    await expect(reason).toHaveCount(0);
    await expect
      .poll(
        async () =>
          (await getArtifact(seed.firstApprovalArtifactId, { login: "alice" })).approval?.state
      )
      .toBe("changes_requested");

    // A question's card in the view hands it on, as the card in its row did: Hand this question
    // to… in its split button's menu, and the person in the picker it opens.
    await selectRow(page, seed.plainAskId);
    await handTo(pane.getByTestId(`ask-${seed.plainAskId}`), "bob");
    await expect
      .poll(async () => (await getAsk(seed.plainAskId, { login: "alice" })).ask.waiting_on_person)
      .toBe("bob");
    await assertPageFits(page);
  } finally {
    await alice.close();
  }
});

/** The opened item's box under the request's question and its replies, which holds the request's
 *  state and the document (`FloorHeld`, `[data-approval-held]`), outside More's controls. */
function approvalItem(page: Page): Locator {
  return readingView(page).locator("[data-approval-held]");
}

/** Reads drawn text, excluding text hidden whole. Only the strip may ellipsize a label. */
function readDrawnText(
  element: Element,
  { allowEllipsis, width }: { allowEllipsis: boolean; width: number }
): { text: string; cutText: string | null; right: number } {
  const edge = element.getBoundingClientRect().right;
  const drawn: string[] = [];
  let canvas: CanvasRenderingContext2D | null = null;
  const range = document.createRange();
  const walker = document.createTreeWalker(element, NodeFilter.SHOW_TEXT);
  for (let node = walker.nextNode(); node !== null; node = walker.nextNode()) {
    const text = node.textContent?.trim() ?? "";
    const holder = node.parentElement;
    if (text === "" || holder === null || holder.closest(".sr-only") !== null) continue;
    const holderStyle = getComputedStyle(holder);
    if (holderStyle.visibility !== "visible") continue;
    const holderBounds = holder.getBoundingClientRect();

    let left = 0;
    let right = width;
    let top = Number.NEGATIVE_INFINITY;
    let bottom = Number.POSITIVE_INFINITY;
    for (let box = holder.parentElement; box !== null; box = box.parentElement) {
      const { overflowX, overflowY } = getComputedStyle(box);
      if (overflowX !== "visible" || overflowY !== "visible") {
        const bounds = box.getBoundingClientRect();
        if (overflowX !== "visible") {
          left = Math.max(left, bounds.left);
          right = Math.min(right, bounds.right);
        }
        if (overflowY !== "visible") {
          top = Math.max(top, bounds.top);
          bottom = Math.min(bottom, bounds.bottom);
        }
      }
    }

    // A line outside the clipping box draws nothing even if its holder has room horizontally.
    range.selectNodeContents(node);
    const clipsX = holderStyle.overflowX !== "visible";
    const clipsY = holderStyle.overflowY !== "visible";
    const rects = [...range.getClientRects()].map((rect) => ({
      left: clipsX ? Math.max(rect.left, holderBounds.left) : rect.left,
      right: clipsX ? Math.min(rect.right, holderBounds.right) : rect.right,
      top: clipsY ? Math.max(rect.top, holderBounds.top) : rect.top,
      bottom: clipsY ? Math.min(rect.bottom, holderBounds.bottom) : rect.bottom,
    }));
    const visible = rects.filter(
      (rect) =>
        Math.min(rect.right, right) - Math.max(rect.left, left) > 0.5 &&
        Math.min(rect.bottom, bottom) - Math.max(rect.top, top) > 0.5
    );
    if (visible.length === 0) continue;

    const cut = { text: drawn.join(" "), cutText: text, right: edge };
    if (
      visible.length !== rects.length ||
      visible.some(
        (rect) =>
          rect.left < left - 0.5 ||
          rect.right > right + 0.5 ||
          rect.top < top - 0.5 ||
          rect.bottom > bottom + 0.5
      ) ||
      (clipsY && holder.scrollHeight > holder.clientHeight + 0.5)
    ) {
      return cut;
    }
    if (clipsX && holder.scrollWidth > holder.clientWidth + 0.5) {
      if (!allowEllipsis || holderStyle.textOverflow !== "ellipsis") return cut;
      canvas ??= document.createElement("canvas").getContext("2d");
      if (canvas === null) throw new Error("could not measure the strip's text");
      canvas.font = holderStyle.font;
      const [firstLetter] = text;
      if (holder.clientWidth < canvas.measureText(`${firstLetter}…`).width) return cut;
    } else {
      drawn.push(text);
    }
  }
  return { text: drawn.join(" "), cutText: null, right: edge };
}

/** Reads whether the strip shows the key's first three characters and an ellipsis if it truncates. */
function readStripKey(bar: Element): { headCut: boolean; ellipsisFits: boolean } {
  const title = bar.querySelector("[data-inbox-reading-title]");
  if (title === null) throw new Error("the strip lost its title");
  const key = document.createTreeWalker(title, NodeFilter.SHOW_TEXT).nextNode();
  const holder = key?.parentElement;
  if (key === null || holder == null) throw new Error("the strip's title draws no key");

  let clipRight = Number.POSITIVE_INFINITY;
  for (let box: Element | null = holder; box !== null && box !== bar; box = box.parentElement) {
    if (getComputedStyle(box).overflowX !== "visible") {
      clipRight = Math.min(clipRight, box.getBoundingClientRect().right);
    }
  }
  const range = document.createRange();
  range.setStart(key, 0);
  range.setEnd(key, 3);
  const head = range.getBoundingClientRect();
  const style = getComputedStyle(holder);
  const headCut =
    head.width === 0 || head.right > clipRight + 0.5 || style.visibility !== "visible";
  if (holder.scrollWidth <= holder.clientWidth + 0.5) return { headCut, ellipsisFits: true };
  if (style.textOverflow !== "ellipsis") return { headCut, ellipsisFits: false };

  const canvas = document.createElement("canvas").getContext("2d");
  if (canvas === null) throw new Error("could not measure the key's ellipsis");
  canvas.font = style.font;
  return {
    headCut,
    ellipsisFits: holder.clientWidth - head.width >= canvas.measureText("…").width,
  };
}

// The chip sits under the question and opens the document's reviews. At 320 px the strip fits
// More and keeps the key's first three characters and an ellipsis without cutting a letter.
// SLOW(>=2s): a project, its issue with a spec, and one approval request are seeded.
test("on a phone an approval of one document draws its chip in the item, which opens the document's reviews @phone @phone-only", async ({
  browser,
}) => {
  const project = "SOLODOCS";
  await createProject({ key: project, name: "Single-document approval" });
  const issue = await createIssue({
    project,
    spec: "# Spec\n\nOne document to approve.\n",
    title: "One document under one request",
  });
  expect(issue.key, "the seeded key is not ten characters long").toHaveLength(10);
  const spec = issue.primary_artifact_id;
  const askId = withOpenedAsk(await requestApproval(spec, {}, session)).ask.id;
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    await page.setViewportSize({ height: 664, width: 390 });
    await page.goto(INBOX);
    await selectRow(page, askId);
    const strip = readingView(page).locator("[data-inbox-reading-bar]");
    const chip = approvalItem(page).locator('button[aria-haspopup="dialog"]');
    await expect(chip, "at 390 px the item has no approval chip under the question").toBeVisible();
    await expect(chip, "at 390 px the item's chip does not read Awaiting approval").toHaveText(
      "Awaiting approval"
    );
    await expect(
      strip.locator('button[aria-haspopup="dialog"]'),
      "at 390 px the strip holds an approval chip"
    ).toHaveCount(0);
    await expect(
      strip.locator("[data-request-awaits]"),
      "at 390 px the strip shows a waiting document"
    ).toHaveCount(0);

    await page.setViewportSize({ height: 664, width: 320 });
    const more = strip.locator("[data-inbox-more]");
    await expect(more, "at 320 px More is not visible in the strip").toBeVisible();
    const moreRight = await more.evaluate((button) => button.getBoundingClientRect().right);
    expect
      .soft(moreRight, "at 320 px the strip's More ends past the screen")
      .toBeLessThanOrEqual(320 + 0.5);
    const label = await strip.evaluate(readDrawnText, { allowEllipsis: true, width: 320 });
    expect
      .soft(label.cutText, `at 320 px the strip draws a cut letter: ${label.cutText}`)
      .toBeNull();
    const keyFit = await strip.evaluate(readStripKey);
    expect
      .soft(keyFit.headCut, "at 320 px the strip cuts the key's first three characters")
      .toBe(false);
    expect
      .soft(keyFit.ellipsisFits, "at 320 px the strip cuts the key without its ellipsis")
      .toBe(true);
    await chip.click();
    await expect(
      page.getByRole("dialog", { name: "Reviews" }),
      "the item's approval chip does not open the Reviews dialog"
    ).toBeVisible();
  } finally {
    await alice.close();
  }
});

// Either the spec or its Verification document can take a new version while the request is
// open. The Inbox draws each document with the version the request names and its own state,
// and Approve while either waits on the reader. Approve answers the request, as Dashboard's
// card does, at the revision drawn.

const PAIR_PROJECT = "PAIR";
const PAIR_SPEC = "# Paired spec\n\nThe spec text.\n";
const PAIR_VERIFICATION = "# Verification\n\nOne check.\n";

interface PairedRequest {
  readonly askId: string;
  readonly spec: string;
  readonly verification: string;
}

/** A new version of `artifactId`, written by the agent that asked: `find` becomes `with`. */
async function newVersion(artifactId: string, find: string, replacement: string): Promise<void> {
  await editArtifact(
    artifactId,
    { ops: [{ find, op: "replace", with: replacement }], summary: `${find} changed` },
    session
  );
}

/** An issue with a spec and a Verification document, and one request of both, opened by the
 *  agent at version 1 of each. With `changed` "verification", alice approved the spec before the
 *  request, and the Verification document then took version 2; with "spec", nobody approved
 *  anything, and the spec took version 2. The request has moved to the new version once this
 *  returns. */
async function seedPairedRequest(changed: "spec" | "verification"): Promise<PairedRequest> {
  await createProject({ key: PAIR_PROJECT, name: "Paired approval" });
  const issue = await createIssue({
    project: PAIR_PROJECT,
    spec: PAIR_SPEC,
    title: "Two documents under one request",
  });
  const spec = issue.primary_artifact_id;
  const verification = (
    await createIssueArtifact(issue.key, { content: PAIR_VERIFICATION, name: "verification.md" })
  ).artifact.id;
  if (changed === "verification") {
    await reviewArtifact(spec, { state: "approved" }, { login: "alice" });
  }
  const opened = withOpenedAsk(
    await requestApproval(spec, { include_verification: true }, session)
  );
  if (changed === "verification") {
    await newVersion(verification, "One check.", "One check, and a second.");
  } else {
    await newVersion(spec, "The spec text.", "The spec text, changed.");
  }
  const moved = changed === "spec" ? spec : verification;
  await expect
    .poll(async () =>
      (await getAsk(opened.ask.id, { login: "alice" })).ask.approval?.documents?.map(
        (document) => `${document.artifact_id === moved ? "moved" : "kept"} v${document.version}`
      )
    )
    .toEqual(changed === "spec" ? ["moved v2", "kept v1"] : ["kept v1", "moved v2"]);
  return { askId: opened.ask.id, spec, verification };
}

/** The head of the request's row: the column's at 1440 px, the reading view's More on a phone. */
async function pairedHead(page: Page, askId: string): Promise<Locator> {
  if (!isPhone(page)) {
    await page.setViewportSize({ height: 900, width: 1440 });
    await page.goto(inboxAt(askId));
    await expect(selectedRow(page)).toHaveAttribute("data-inbox-row", askId);
    return headControls(page);
  }
  await page.goto(INBOX);
  return askControls(page, askId);
}

/** The documents the head lists for the request, each as its line reads. */
function requestDocuments(head: Locator): Locator {
  return head.getByRole("list", { name: "Documents of this request" }).getByRole("listitem");
}

// The phone item names the waiting Verification under the question, while the strip fits More.
// The request can still be approved when its spec is already approved.
// SLOW(>=2s): a request of two documents seeded through five writes, then read and approved.
test("an approval whose Verification changed since its request is approved from the Inbox @phone", async ({
  browser,
}) => {
  const seed = await seedPairedRequest("verification");
  // The state the fault needs, read from the server before the page: the request open, its spec
  // approved, and its Verification document alone waiting, at its new version.
  const before = (await getAsk(seed.askId, { login: "alice" })).ask;
  expect(before.state).toBe("open");
  expect((await getArtifact(seed.spec, { login: "alice" })).approval).toMatchObject({
    state: "approved",
    version: 1,
  });
  expect((await getArtifact(seed.verification, { login: "alice" })).approval).toMatchObject({
    latest_version: 2,
    state: "awaiting",
  });
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    const sent = watchWrites(page, "POST", `/api/v1/asks/${seed.askId}/answer`);
    const head = await pairedHead(page, seed.askId);
    // Approve is available even though the spec is already approved.
    const approve = head.getByRole("button", { exact: true, name: "Approve" });
    await expect(approve).toBeVisible();
    await expect(requestDocuments(head)).toHaveText([
      "spec.md v1 · Approved",
      "verification.md v2 · Awaiting approval",
    ]);
    if (isPhone(page)) {
      const awaits = approvalItem(page).locator("[data-request-awaits]");
      await expect(
        awaits,
        "the phone item under the question does not name what awaits review"
      ).toHaveText("Verification v2 awaits you");
      await expect(awaits, "the waiting state has the wrong title").toHaveAttribute(
        "title",
        "Verification v2 awaits you"
      );
      const state = awaits.locator("xpath=..");
      await expect(state, "the phone item reads the request as approved").not.toContainText(
        "Approved"
      );
      const width = page.viewportSize()?.width;
      if (width === undefined) throw new Error("the phone row has no preset viewport width");
      const stateRight = await state.evaluate((box) => box.getBoundingClientRect().right);
      expect(
        stateRight,
        "the phone item's approval state ends past the screen"
      ).toBeLessThanOrEqual(width + 0.5);

      const strip = readingView(page).locator("[data-inbox-reading-bar]");
      await expect(
        strip.locator("[data-request-awaits]"),
        "the strip shows a waiting document"
      ).toHaveCount(0);
      await expect(
        strip.locator('button[aria-haspopup="dialog"]'),
        "the strip holds an approval chip"
      ).toHaveCount(0);
      await expect(strip, "the strip reads the request as approved").not.toContainText("Approved");
      const more = strip.locator("[data-inbox-more]");
      await expect(more, "the strip's More is not visible").toBeVisible();
      const moreRight = await more.evaluate((button) => button.getBoundingClientRect().right);
      expect(moreRight, "the strip's More ends past the screen").toBeLessThanOrEqual(width + 0.5);

      const specChip = head.locator('button[aria-haspopup="dialog"]');
      await expect(specChip, "More does not show the approved spec's chip").toHaveText(
        "Approved v1"
      );
      await specChip.click();
      const reviews = page.getByRole("dialog", { name: "Reviews" });
      await expect(reviews, "More's spec chip does not open the Reviews dialog").toBeVisible();
      await reviews.getByRole("button", { exact: true, name: "Close" }).click();
      await expect(reviews, "the Reviews dialog stays open after Close").toHaveCount(0);
    }
    await approve.click();
    await expect
      .poll(async () => (await getAsk(seed.askId, { login: "alice" })).ask.state)
      .toBe("answered");
    // One answer, at the revision the head drew, and a review of each document at the version
    // the head showed.
    expect(sent.map(({ input }) => input)).toEqual([
      { expected_edited_at: before.edited_at, selected: ["Approve"] },
    ]);
    expect((await getArtifact(seed.spec, { login: "alice" })).approval).toMatchObject({
      ask_id: seed.askId,
      state: "approved",
      version: 1,
    });
    expect((await getArtifact(seed.verification, { login: "alice" })).approval).toMatchObject({
      ask_id: seed.askId,
      state: "approved",
      version: 2,
    });
  } finally {
    await alice.close();
  }
});

const LONG_KEY_PROJECT = "INFRAXYZ";
// COMMS has the widest three-character prefix with an ellipsis among the project keys.
// "COM…" is 50.1 px wide in 600-weight 14 px Inter.
const WIDEST_REAL_KEY_PROJECT = "COMMS";
const WIDE_KEY_PROJECT = "WWWWWWWW";

const LONG_KEY_TITLE = "A key as long as the owner's";
// The second request's issue: another title, since Dispatch refuses a near-duplicate issue (409).
const SECOND_LONG_KEY_TITLE = "Ledger rotation under a second key";

/** Seeds a request whose spec is approved and whose Verification advances to the given version. */
async function seedLongKeyRequest(project: string, finalVersion: number, title: string) {
  const issue = await createIssue({
    project,
    spec: PAIR_SPEC,
    title,
  });
  const spec = issue.primary_artifact_id;
  const verification = (
    await createIssueArtifact(issue.key, { content: PAIR_VERIFICATION, name: "verification.md" })
  ).artifact.id;
  await reviewArtifact(spec, { state: "approved" }, { login: "alice" });
  const askId = withOpenedAsk(await requestApproval(spec, { include_verification: true }, session))
    .ask.id;
  let check = "One check.";
  for (let version = 2; version <= finalVersion; version += 1) {
    const next = `One check, round ${version}.`;
    await newVersion(verification, check, next);
    check = next;
  }
  await expect
    .poll(async () =>
      (await getAsk(askId, { login: "alice" })).ask.approval?.documents?.map(
        (document) => document.version
      )
    )
    .toEqual([1, finalVersion]);
  return { askId, key: issue.key, title, version: finalVersion };
}

// The item draws the waiting document's full name and version. The strip carries no approval
// state and keeps its controls on screen and its key readable and accessible, even at 320 px.
// SLOW(>=2s): four requests across three projects are seeded and each is read at three widths.
test("on a phone the item names a two-digit version whole and the strip keeps a key's first three characters @phone @phone-only", async ({
  browser,
}) => {
  await createProject({ key: LONG_KEY_PROJECT, name: "Long keys" });
  const v12 = await seedLongKeyRequest(LONG_KEY_PROJECT, 12, LONG_KEY_TITLE);
  const v2 = await seedLongKeyRequest(LONG_KEY_PROJECT, 2, SECOND_LONG_KEY_TITLE);
  expect(v12.key, "the version 12 request has the wrong ten-character key").toBe("INFRAXYZ-1");
  expect(v2.key, "the version 2 request has the wrong ten-character key").toBe("INFRAXYZ-2");

  await createProject({ key: WIDEST_REAL_KEY_PROJECT, name: "Communications" });
  const real = await seedLongKeyRequest(WIDEST_REAL_KEY_PROJECT, 12, "Review the release notice");
  expect(real.key, "the widest real project key is not COMMS-1").toBe("COMMS-1");

  await createProject({ key: WIDE_KEY_PROJECT, name: "Wide keys" });
  // Distinct titles let both plain issues be created before the request on the third issue.
  await createIssue({ project: WIDE_KEY_PROJECT, title: "Replace the build runner" });
  await createIssue({ project: WIDE_KEY_PROJECT, title: "Audit invoice totals" });
  const wide = await seedLongKeyRequest(WIDE_KEY_PROJECT, 12, "Check the retention policy");
  expect(wide.key, "the synthetic wide key is not WWWWWWWW-3").toBe("WWWWWWWW-3");
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    for (const { askId, key, title, version } of [v12, v2, real, wide]) {
      for (const width of [390, 360, 320]) {
        const caseLabel = `${key} at ${width} px with Verification v${version}`;
        await test.step(caseLabel, async () => {
          await page.setViewportSize({ height: 664, width });
          await page.goto(INBOX);
          await selectRow(page, askId);

          const awaits = approvalItem(page).locator("[data-request-awaits]");
          const shownText = `Verification v${version}`;
          const awaitsText = `${shownText} awaits you`;
          await expect(
            awaits,
            `${caseLabel}: the item names the wrong waiting document`
          ).toHaveText(awaitsText);
          await expect(
            awaits,
            `${caseLabel}: the waiting state has the wrong title`
          ).toHaveAttribute("title", awaitsText);
          const label = await awaits.evaluate(readDrawnText, { allowEllipsis: false, width });
          expect
            .soft(
              label.text,
              `${caseLabel}: the item does not draw the waiting name and version whole`
            )
            .toBe(shownText);
          expect
            .soft(label.right, `${caseLabel}: the waiting label ends past the screen`)
            .toBeLessThanOrEqual(width + 0.5);

          const strip = readingView(page).locator("[data-inbox-reading-bar]");
          await expect(
            strip.locator("[data-request-awaits]"),
            `${caseLabel}: the strip shows a waiting document`
          ).toHaveCount(0);
          await expect(
            strip.locator('button[aria-haspopup="dialog"]'),
            `${caseLabel}: the strip holds an approval chip`
          ).toHaveCount(0);
          await expect(
            strip,
            `${caseLabel}: the strip reads the request as approved`
          ).not.toContainText("Approved");
          const owner = strip.locator("[data-inbox-reading-title] a");
          await expect(
            owner,
            `${caseLabel}: the owner link title loses the whole key or title`
          ).toHaveAttribute("title", `${key} ${title}`);
          await expect(
            owner,
            `${caseLabel}: the owner link's accessible name loses the whole key or title`
          ).toHaveAccessibleName(new RegExp(`^${key}\\s?${title}$`));

          const fit = await strip.evaluate((bar, screen) => {
            const titleBox = bar.querySelector("[data-inbox-reading-title]");
            const previous = bar.querySelector("[data-inbox-previous]");
            if (titleBox === null || previous === null) {
              throw new Error("the strip lost its title or Previous control");
            }
            const controls = ["Back", "Previous", "Next", "More"].map((name) => {
              const control = bar.querySelector(`[data-inbox-${name.toLowerCase()}]`);
              if (control === null) throw new Error(`the strip lost its ${name} control`);
              const { left, right, width: controlWidth, height } = control.getBoundingClientRect();
              return {
                name,
                onScreen: controlWidth > 0 && height > 0 && left >= 0 && right <= screen + 0.5,
              };
            });
            let edge = 0;
            let overlap = false;
            for (const part of bar.children) {
              const rect = part.getBoundingClientRect();
              if (rect.width === 0 || rect.height === 0) continue;
              if (rect.left < edge - 0.5) overlap = true;
              edge = rect.right;
            }
            return {
              controls,
              overlap,
              titleRight: titleBox.getBoundingClientRect().right,
              previousLeft: previous.getBoundingClientRect().left,
            };
          }, width);
          fit.controls.forEach(({ name, onScreen }) => {
            expect
              .soft(onScreen, `${caseLabel}: the strip's ${name} is not inside the screen`)
              .toBe(true);
          });
          expect
            .soft(fit.titleRight, `${caseLabel}: the strip's title covers Previous`)
            .toBeLessThanOrEqual(fit.previousLeft + 0.5);
          expect.soft(fit.overlap, `${caseLabel}: parts of the strip overlap`).toBe(false);

          const stripText = await strip.evaluate(readDrawnText, { allowEllipsis: true, width });
          expect
            .soft(
              stripText.cutText,
              `${caseLabel}: the strip draws a cut letter: ${stripText.cutText}`
            )
            .toBeNull();
          const keyFit = await strip.evaluate(readStripKey);
          expect
            .soft(keyFit.headCut, `${caseLabel}: the strip cuts the key's first three characters`)
            .toBe(false);
          expect
            .soft(keyFit.ellipsisFits, `${caseLabel}: the strip cuts the key without its ellipsis`)
            .toBe(true);
        });
      }
    }
  } finally {
    await alice.close();
  }
});

// SLOW(>=2s): a request of two documents seeded through four writes, then read and approved.
test("an approval whose spec changed since its request is approved from the Inbox @phone", async ({
  browser,
}) => {
  const seed = await seedPairedRequest("spec");
  const before = (await getAsk(seed.askId, { login: "alice" })).ask;
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    const sent = watchWrites(page, "POST", `/api/v1/asks/${seed.askId}/answer`);
    const head = await pairedHead(page, seed.askId);
    await expect(requestDocuments(head)).toHaveText([
      "spec.md v2 · Awaiting approval",
      "verification.md v1 · Awaiting approval",
    ]);
    await head.getByRole("button", { exact: true, name: "Approve" }).click();
    await expect
      .poll(async () => (await getAsk(seed.askId, { login: "alice" })).ask.state)
      .toBe("answered");
    expect(sent.map(({ input }) => input)).toEqual([
      { expected_edited_at: before.edited_at, selected: ["Approve"] },
    ]);
    expect((await getArtifact(seed.spec, { login: "alice" })).approval).toMatchObject({
      ask_id: seed.askId,
      state: "approved",
      version: 2,
    });
    expect((await getArtifact(seed.verification, { login: "alice" })).approval).toMatchObject({
      ask_id: seed.askId,
      state: "approved",
      version: 1,
    });
  } finally {
    await alice.close();
  }
});

// SLOW(>=2s): a request of two documents seeded through five writes, and an answer refused.
test("a refused approval in the Inbox writes nothing more @phone", async ({ browser }) => {
  const seed = await seedPairedRequest("verification");
  const refusal = "Only the issue's assignee may approve this request.";
  const alice = await asUser(browser, "alice");
  try {
    const page = await alice.newPage();
    const sent = watchWrites(page, "POST", `/api/v1/asks/${seed.askId}/answer`);
    await page.route(`**/api/v1/asks/${seed.askId}/answer`, (route) =>
      route.fulfill({ json: { code: "FORBIDDEN", error: refusal }, status: 403 })
    );
    const head = await pairedHead(page, seed.askId);
    await head.getByRole("button", { exact: true, name: "Approve" }).click();
    await expect(page.getByRole("alert").filter({ hasText: refusal })).toBeVisible();
    // The refusal stays the one write: nothing tries the answer again on its own.
    await page.waitForTimeout(1000);
    expect(sent).toHaveLength(1);
    expect((await getAsk(seed.askId, { login: "alice" })).ask.state).toBe("open");
    expect((await getArtifact(seed.verification, { login: "alice" })).approval).toMatchObject({
      state: "awaiting",
    });
  } finally {
    await alice.close();
  }
});

// SLOW(>=2s): a request seeded through five writes, a sixth while the page holds its refresh,
// and the refresh released.
test("an approval whose document changed after the Inbox drew it stores no review @phone", async ({
  browser,
}) => {
  const seed = await seedPairedRequest("verification");
  const alice = await asUser(browser, "alice");
  const release = Promise.withResolvers<void>();
  try {
    const page = await alice.newPage();
    const sent = watchWrites(page, "POST", `/api/v1/asks/${seed.askId}/answer`);
    const head = await pairedHead(page, seed.askId);
    await expect(requestDocuments(head)).toHaveText([
      "spec.md v1 · Approved",
      "verification.md v2 · Awaiting approval",
    ]);
    // From here every read of the Inbox waits, so the head keeps the revision it drew while the
    // Verification document takes version 3 and the request moves to it.
    let held = 0;
    await page.route("**/api/v1/inbox", async (route) => {
      held += 1;
      await release.promise;
      await route.continue();
    });
    await newVersion(seed.verification, "a second.", "a second and a third.");
    await expect
      .poll(async () =>
        (await getAsk(seed.askId, { login: "alice" })).ask.approval?.documents?.map(
          (document) => document.version
        )
      )
      .toEqual([1, 3]);
    const answered = page.waitForResponse(
      (response) => new URL(response.url()).pathname === `/api/v1/asks/${seed.askId}/answer`
    );
    await head.getByRole("button", { exact: true, name: "Approve" }).click();
    const response = await answered;
    expect(response.status()).toBe(409);
    const refused: unknown = await response.json();
    expect(refused).toMatchObject({ code: "ASK_EDITED" });
    await expect(
      page.getByRole("alert").filter({ hasText: "a document of this request changed" })
    ).toBeVisible();
    expect(held).toBeGreaterThan(0);
    expect((await getAsk(seed.askId, { login: "alice" })).ask.state).toBe("open");
    expect((await getArtifact(seed.spec, { login: "alice" })).approval?.ask_id).not.toBe(
      seed.askId
    );
    expect((await getArtifact(seed.verification, { login: "alice" })).approval?.state).toBe(
      "awaiting"
    );

    // The Inbox read again holds the request at version 3, which the head offers anew.
    release.resolve();
    const again = isPhone(page) ? await headControls(page) : head;
    await expect(requestDocuments(again)).toHaveText([
      "spec.md v1 · Approved",
      "verification.md v3 · Awaiting approval",
    ]);
    await expect(again.getByRole("button", { exact: true, name: "Approve" })).toBeVisible();
    expect(sent).toHaveLength(1);
  } finally {
    release.resolve();
    await alice.close();
  }
});
