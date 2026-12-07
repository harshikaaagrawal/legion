/** @stack real
 * Dispatch stores the Markdown that the list keys leave in a document, a priority description and
 * an issue-page row, and serves that Markdown again when each editor reopens. */
import { fromMarkdown } from "mdast-util-from-markdown";

import { itemWords, type MarkdownNode } from "../web/src/__tests__/markdown-list-items";
import {
  createIssue,
  createPriority,
  createProject,
  getArtifact,
  getArtifactText,
  listPriorities,
} from "./api";
import { documentEditor, openSpec, placeCaretIn } from "./editor";
import { gotoIssue } from "./issue-page";
import { blockNode, expectOpeningLanded, focusRow } from "./issue-page-g";
import { withIssuePage } from "./issue-page-option";
import { type Item, listItems, openListSpec, selectionInEditor } from "./list-items";
import { expect, type Locator, test } from "./test";

/** The description Dispatch stores for the priority `id`, or "" while it stores none. */
async function storedDescription(id: string): Promise<string> {
  return (await listPriorities()).priorities?.find((row) => row.id === id)?.description ?? "";
}

for (const surface of ["document", "priority description", "issue-page row"] as const) {
  for (const kind of ["bullet", "numbered", "task"] as const) {
    // SLOW(>=2s): Drives the real editor, its undo managers and keyboard exit, then reads its saved Markdown.
    test(`${surface}: ${kind} subtree, boundary no-ops, empty item and native undo`, async ({
      page,
    }, info) => {
      const ordered = kind === "numbered";
      const task = kind === "task";
      const marker = ordered ? "10." : task ? "- [ ]" : "-";
      const child = ordered ? "1." : task ? "- [x]" : "-";
      const width = ordered ? 4 : 2;
      const indent = " ".repeat(width);
      const markdown = `${marker} Parent\n${indent}${child} Child\n${ordered ? "11." : marker} Target\n${indent}${child} Descendant\n${ordered ? "12." : marker} Tail\n\nPlain paragraph\n`;
      let editor: Locator;
      let row: Locator | undefined;
      let stored: () => Promise<string>;
      if (surface === "priority description") {
        const priority = await createPriority({
          description: markdown,
          owner: "alice",
          title: "List undo and exit",
        });
        await page.goto(`/priorities/${priority.id}`);
        editor = page.getByRole("textbox", { exact: true, name: "Description" });
        stored = () => storedDescription(priority.id);
      } else {
        await createProject({ key: "CORE", name: "Core" });
        const spec =
          surface === "document"
            ? markdown
            : `:::callout{#summary kind="note"}\nSummary.\n:::\n\n:::callout{#row-list kind="note"}\n${markdown}:::\n`;
        const issue = await createIssue({ project: "CORE", spec, title: "List undo and exit" });
        stored = async () => (await getArtifactText(issue.primary_artifact_id)).markdown;
        if (surface === "document") {
          await openSpec(page, issue.key, "Target");
          editor = documentEditor(page);
        } else {
          const { slug } = await getArtifact(issue.primary_artifact_id);
          await withIssuePage(page.context(), "alice");
          await gotoIssue(page, `/issues/${issue.key}/conversation`);
          await expectOpeningLanded(page);
          row = await focusRow(page, blockNode(slug, "row-list"));
          await page.keyboard.press("Enter");
          editor = row.getByRole("textbox", { name: "Document editor" });
        }
      }
      await expect(editor).toContainText("Target");
      const place = (text: string, offset = 3) =>
        placeCaretIn(editor, "after", text.slice(0, offset));
      const flat = await listItems(editor);
      await place("Target");
      const selection = await selectionInEditor(editor);
      await page.keyboard.press("Tab");
      const nested = await listItems(editor);
      expect(nested.find(([text]) => text === "Target")?.[1]).toBe("Parent");
      expect(nested.find(([text]) => text === "Descendant")?.[1]).toBe("Target");
      expect(await selectionInEditor(editor)).toEqual(selection);
      await page.keyboard.press("ControlOrMeta+z");
      expect(await listItems(editor)).toEqual(flat);
      await page.keyboard.press("Tab");
      await page.keyboard.press("Shift+Tab");
      expect(await listItems(editor)).toEqual(flat);
      await page.keyboard.press("ControlOrMeta+z");
      expect(await listItems(editor)).toEqual(nested);
      await page.keyboard.press("Shift+Tab");
      expect(await listItems(editor)).toEqual(flat);
      for (const [text, key] of [
        ["Parent", "Tab"],
        ["Target", "Shift+Tab"],
      ] as const) {
        await place(text);
        const before = await selectionInEditor(editor);
        await page.keyboard.press(key);
        await expect(editor).toBeFocused();
        expect(await listItems(editor)).toEqual(flat);
        expect(await selectionInEditor(editor)).toEqual(before);
      }
      await place("Tail", 4);
      await page.keyboard.press("Enter");
      await page.keyboard.press("Shift+Tab");
      // This synchronous list snapshot asserts the outdent result without choosing another test path.
      expect((await listItems(editor)).at(-1)?.slice(0, 2)).toEqual(["", null]);
      await expect(editor).not.toContainText("<br />");
      await expect(editor).toBeFocused();
      await page.keyboard.press("Tab");
      // This synchronous list snapshot asserts the indent result without choosing another test path.
      expect((await listItems(editor)).at(-1)?.slice(0, 2)).toEqual(["", "Tail"]);
      await expect(editor).toBeFocused();
      await page.keyboard.press("ControlOrMeta+z");
      // This synchronous list snapshot asserts the undo result without choosing another test path.
      expect((await listItems(editor)).at(-1)?.slice(0, 2)).toEqual(["", null]);
      await page.keyboard.press("ControlOrMeta+z");
      expect(await listItems(editor)).toEqual(flat);
      for (const key of ["Tab", "Shift+Tab"]) {
        await place("Plain paragraph");
        await page.keyboard.press(key);
        await expect(editor.and(page.locator(":focus"))).toHaveCount(0);
        if (row !== undefined) {
          await row.focus();
          await page.keyboard.press("Enter");
        }
        await expect(editor).toContainText("Target");
      }

      // Shift+Tab exits toward the row on the outline, and natively toward the previous control elsewhere.
      await place("Target");
      await page.keyboard.press("Control+m");
      await page.keyboard.press("Shift+Tab");
      await expect(editor.and(page.locator(":focus"))).toHaveCount(0);
      if (row !== undefined) {
        await expect(row).toBeFocused();
        await page.keyboard.press("Enter");
      }
      await expect(editor).toContainText("Target");
      await place("Target");
      await page.keyboard.press("Tab");
      const screenshot = info.outputPath(`${surface.replaceAll(" ", "-")}-${kind}.png`);
      await page.screenshot({ path: screenshot });
      await info.attach("List edit", { contentType: "image/png", path: screenshot });
      await editor.blur();
      await expect.poll(stored).toMatch(/^\s+(?:[-*+] (?:\[[ x]\] )?|\d+[.)] )Target/m);
    });
  }
}

// SLOW(>=2s): Drives a real document through Ctrl+M, another key, then Tab in a list item.
test("the keyboard exit arms only the next key in a document", async ({ page }) => {
  const editor = await openListSpec(page, "- Parent\n- Target\n", "Target");
  await placeCaretIn(editor, "after", "Target");
  await page.keyboard.press("Control+m");
  await page.keyboard.press("ArrowLeft");
  await page.keyboard.press("Tab");
  expect(await listItems(editor)).toEqual([
    ["Parent", null],
    ["Target", "Parent"],
  ]);
  await expect(editor).toBeFocused();
});

// SLOW(>=2s): Leaves a real priority description by the keyboard exit, then reads its saved Markdown.
// The new empty item stays an empty item: its saved line is the marker alone, never `<br />`.
test("the keyboard exit leaves a new empty item's text as it was", async ({ page }) => {
  const priority = await createPriority({
    description: "- Before\n- Target\n",
    owner: "alice",
    title: "Exit with an empty item",
  });
  await page.goto(`/priorities/${priority.id}`);
  const editor = page.getByRole("textbox", { exact: true, name: "Description" });
  await expect(editor).toContainText("Target");
  await placeCaretIn(editor, "after", "Target");
  await page.keyboard.press("Enter");
  await page.keyboard.press("Control+m");
  await page.keyboard.press("Shift+Tab");
  await expect(editor.and(page.locator(":focus"))).toHaveCount(0);
  const stored = () => storedDescription(priority.id);
  await expect.poll(stored).toMatch(/Target\n\S/);
  expect(await stored()).toMatch(/Target\n[-*+][ \t]*\n?$/);
  await expect(editor).not.toContainText("<br");
});

/** The list items CommonMark reads in `markdown`, as `listItems` reads an editor's: each item's
 *  own words, those of its first paragraph, and its parent item's. */
function markdownItems(markdown: string): Item[] {
  const items: Item[] = [];
  const walk = (node: MarkdownNode, parent: string | null) => {
    for (const child of node.children ?? []) {
      if (child.type !== "listItem") walk(child, parent);
      else {
        items.push([itemWords(child), parent]);
        walk(child, itemWords(child));
      }
    }
  };
  walk(fromMarkdown(markdown), null);
  return items;
}

// SLOW(>=2s): Saves a real priority description with a nested empty item, then reopens it.
// A tight list writes an item's words and its sublist on consecutive lines, where the bare marker
// of an empty item would read back as more of the words, or under `-` as a heading's underline.
test("a priority description reopens a nested empty item under its parent", async ({ page }) => {
  const priority = await createPriority({
    description: "- Parent\n",
    owner: "alice",
    title: "Nested empty item",
  });
  await page.goto(`/priorities/${priority.id}`);
  const editor = page.getByRole("textbox", { exact: true, name: "Description" });
  await expect(editor).toContainText("Parent");
  await placeCaretIn(editor, "after", "Parent");
  await page.keyboard.press("Enter");
  await page.keyboard.press("Tab");
  const nested: Item[] = [
    ["Parent", null],
    ["", "Parent"],
  ];
  expect(await listItems(editor)).toEqual(nested);
  await editor.blur();
  const stored = () => storedDescription(priority.id);
  // Once the description has saved, its stored Markdown reads back as the same two items.
  await expect.poll(async () => markdownItems(await stored())).toEqual(nested);
  await page.reload();
  await expect(editor).toContainText("Parent");
  expect(await listItems(editor)).toEqual(nested);
  await expect(editor.locator("h1, h2, h3, h4, h5, h6")).toHaveCount(0);
});

// SLOW(>=2s): Clears the words of a real priority description's parent item, saves and reopens it.
// The sub-item stays the child of the emptied item: the saved Markdown must not end that item
// with a blank line, after which CommonMark reads the sub-item as the next item of the outer list.
test("a priority description keeps a sub-item under its emptied parent", async ({ page }) => {
  const priority = await createPriority({
    description: "- A\n",
    owner: "alice",
    title: "Emptied parent",
  });
  await page.goto(`/priorities/${priority.id}`);
  const editor = page.getByRole("textbox", { exact: true, name: "Description" });
  await expect(editor).toContainText("A");
  await placeCaretIn(editor, "after", "A");
  await page.keyboard.press("Enter");
  await page.keyboard.type("B");
  await page.keyboard.press("Enter");
  await page.keyboard.press("Tab");
  await placeCaretIn(editor, "after", "B");
  await page.keyboard.press("Backspace");
  const emptied: Item[] = [
    ["A", null],
    ["", null],
    ["", ""],
  ];
  expect(await listItems(editor)).toEqual(emptied);
  await editor.blur();
  const stored = () => storedDescription(priority.id);
  await expect.poll(async () => markdownItems(await stored())).toEqual(emptied);
  await page.reload();
  await expect(editor).toContainText("A");
  expect(await listItems(editor)).toEqual(emptied);
});

for (const [kind, description] of [
  ["bullet", "- P\n"],
  ["numbered", "1. P\n"],
] as const) {
  // SLOW(>=2s): Tabs an item into a real priority description's emptied sub-item, saves and reopens it.
  // Tab nests the item in the sub-item before it, as `sinkListItem` does, though Backspace cleared
  // that sub-item's words; the saved Markdown must keep the item there, a sub-item of the empty one.
  test(`${kind} list: a priority description keeps a sub-item that Tab moves into an emptied sub-item`, async ({
    page,
  }) => {
    const priority = await createPriority({
      description,
      owner: "alice",
      title: "Tab into an emptied sub-item",
    });
    await page.goto(`/priorities/${priority.id}`);
    const editor = page.getByRole("textbox", { exact: true, name: "Description" });
    await expect(editor).toContainText("P");
    await placeCaretIn(editor, "after", "P");
    await page.keyboard.press("Enter");
    await page.keyboard.press("Tab");
    await page.keyboard.type("X");
    await page.keyboard.press("Enter");
    await page.keyboard.type("B");
    await placeCaretIn(editor, "after", "X");
    await page.keyboard.press("Backspace");
    await placeCaretIn(editor, "after", "B");
    await page.keyboard.press("Tab");
    const moved: Item[] = [
      ["P", null],
      ["", "P"],
      ["B", ""],
    ];
    // Each item's words and its parent's, as `markdownItems` reads them: no item numbers.
    expect((await listItems(editor)).map((item) => item.slice(0, 2))).toEqual(moved);
    await editor.blur();
    const stored = () => storedDescription(priority.id);
    // The description also saves 500 ms after typing stops, so its stored Markdown may hold an
    // earlier step first; once it has saved, it reads back as the same items.
    await expect.poll(async () => markdownItems(await stored())).toEqual(moved);
    await page.reload();
    await expect(editor).toContainText("B");
    expect((await listItems(editor)).map((item) => item.slice(0, 2))).toEqual(moved);
  });
}
