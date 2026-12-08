/** @stack real document editing over `/ws/doc`, with and without a second reader */

import { placeCaret } from "./editor";
import { devices, expect, type Page, test } from "./test";
import {
  endSelectionHold,
  expectStored,
  freshDocument,
  holdSelectionReads,
  keepDocumentView,
  labelAt,
  openAs,
  paragraph,
  readCarets,
} from "./unread-caret";

// A key the editor handles itself acts where the browser shows the caret, also when the person
// pressed it right after keys that moved the caret and before the editor read that move
// (`unread-caret.ts` says how the rows hold the read back). ProseMirror handles Backspace and
// Enter at a paragraph's start itself; in the middle of a paragraph it leaves Backspace to the
// browser, whose own deletion acts at the browser's caret, and case C keeps that path as it is.
// On Android Chrome and on iOS, Enter is handled before ProseMirror's keydown read, and the editor
// reads the caret for it first (`caret-before-enter.ts` in `packages/proof-editor/src`); case F
// presses case B's keys in pages that Playwright's `Pixel 7` and `iPhone 14` make, each page
// first shown to pass prosemirror-view's own test for its platform.

const cases = [
  {
    name: "A",
    title:
      "End, ArrowLeft and Backspace from a paragraph's start delete the character before the caret",
    start: "before",
    quote: "abcdef",
    moves: ["End", "ArrowLeft"],
    moved: 5,
    key: "Backspace",
    stored: ["abcdef", "abcdf", "abcdef"],
  },
  {
    name: "B",
    title: "End, ArrowLeft and Enter from a paragraph's start split the paragraph at the caret",
    start: "before",
    quote: "abcdef",
    moves: ["End", "ArrowLeft"],
    moved: 5,
    key: "Enter",
    stored: ["abcdef", "abcde", "f", "abcdef"],
  },
  {
    name: "C",
    title: "ArrowLeft and Backspace in a paragraph's middle delete the character before the caret",
    start: "after",
    quote: "abcd",
    moves: ["ArrowLeft"],
    moved: 3,
    key: "Backspace",
    stored: ["abcdef", "abdef", "abcdef"],
  },
] as const;

/** Case B, which case F presses in a phone's page. */
const caseB = cases[1] satisfies { readonly name: "B" };

/** What prosemirror-view reads its platform from, as it loads (its `browser` module). */
interface Platform {
  userAgent: string;
  vendor: string;
}

/** The pages of case F, and the platform prosemirror-view's `browser` module reads in each: Android
 *  Chrome for the `Pixel 7`, and iOS, which it reads only beside Safari's vendor, for the
 *  `iPhone 14`. */
const phones = [
  {
    name: "Pixel 7",
    device: { descriptor: devices["Pixel 7"] },
    expectPlatform: ({ userAgent }: Platform) => {
      expect(userAgent, "the user agent of an Android").toMatch(/Android \d/);
      expect(userAgent, "the user agent of a Chrome").toMatch(/Chrome\/(\d+)/);
    },
  },
  {
    name: "iPhone 14",
    device: { descriptor: devices["iPhone 14"], vendor: "Apple Computer, Inc." },
    expectPlatform: ({ userAgent, vendor }: Platform) => {
      expect(vendor, "the vendor of a Safari").toMatch(/Apple Computer/);
      expect(userAgent, "the user agent of a mobile device").toMatch(/Mobile\/\w+/);
    },
  },
] as const;

/** Puts the first reader's caret where the case starts, holds the reading of `selectionchange`,
 *  presses the case's moves, asserts that the race stands, presses its key, and ends the hold. */
async function pressAfterUnreadMoves(page: Page, run: (typeof cases)[number]): Promise<void> {
  await placeCaret(page, run.start, run.quote, paragraph(page, 2));
  await keepDocumentView(page);
  await holdSelectionReads(page);
  for (const move of run.moves) await page.keyboard.press(move);
  // Before the last key: the browser's caret is where the moves put it, and ProseMirror's
  // selection is not there, or the row would not be in the window it is about.
  const carets = await readCarets(paragraph(page, 2));
  test.info().annotations.push({
    description: `case ${run.name}: ${JSON.stringify(carets)}`,
    type: "carets before the last key",
  });
  expect(carets.browser, "the browser's caret in paragraph 2").toBe(run.moved);
  expect(carets.proseMirror, "ProseMirror's selection is not the browser's").not.toBe(run.moved);
  await page.keyboard.press(run.key);
  await endSelectionHold(page);
}

for (const run of cases) {
  // SLOW(>=2s): a document opened in a signed-in editor, and the stored text read back once the
  // server holds the editor's edit.
  test(`${run.title}, before the editor read the moves (case ${run.name})`, async ({ browser }) => {
    const { artifactId, key } = await freshDocument();
    const alice = await openAs(browser, "alice", key);
    try {
      await pressAfterUnreadMoves(alice.page, run);
      await expectStored(alice.page, artifactId, run.stored);
    } finally {
      await alice.context.close();
    }
  });

  // SLOW(>=2s): two signed-in readers are two browser contexts with an editor each, and the row
  // waits for the second reader's caret in the first reader's page.
  test(`${run.title}, before the editor read the moves, with a second reader's caret in the paragraph (case ${run.name})`, async ({
    browser,
  }) => {
    const { artifactId, key } = await freshDocument();
    const [alice, bob] = await Promise.all([
      openAs(browser, "alice", key),
      openAs(browser, "bob", key),
    ]);
    try {
      await placeCaret(bob.page, "after", "abc", paragraph(bob.page, 2));
      await expect.poll(() => labelAt(alice.page, 2, "bob")).toBe(3);
      await pressAfterUnreadMoves(alice.page, run);
      await expectStored(alice.page, artifactId, run.stored);
      // With no other edit, the first reader's caret leaves the paragraph's place where the second
      // reader's caret may stand, and the first context draws the second reader's caret label.
      await alice.page.keyboard.press("End");
      await expect.poll(() => labelAt(alice.page, 2, "bob")).not.toBeNull();
    } finally {
      await bob.context.close();
      await alice.context.close();
    }
  });
}

for (const phone of phones) {
  // SLOW(>=2s): a document opened in a signed-in editor, and the stored text read back once the
  // server holds the editor's edit.
  test(`${caseB.title}, before the editor read the moves, in a page Playwright makes for the ${phone.name} (case F)`, async ({
    browser,
  }) => {
    const { artifactId, key } = await freshDocument();
    const alice = await openAs(browser, "alice", key, phone.device);
    try {
      phone.expectPlatform(
        await alice.page.evaluate(() => ({
          userAgent: navigator.userAgent,
          vendor: navigator.vendor,
        }))
      );
      await pressAfterUnreadMoves(alice.page, caseB);
      await expectStored(alice.page, artifactId, caseB.stored);
    } finally {
      await alice.context.close();
    }
  });
}
