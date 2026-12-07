/** @stack real
 * Dispatch stores the document blocks seeded from Markdown, saves and reloads priority and
 * issue-page edits, and serves the stored reference inserted by the document picker. */
import { createIssue, createPriority, createProject, getArtifact, getArtifactText } from "./api";
import { documentEditor, openSpec, placeCaret, placeCaretAtEnd, selectEditorQuote } from "./editor";
import { gotoIssue } from "./issue-page";
import { blockNode, expectOpeningLanded, focusRow } from "./issue-page-g";
import { withIssuePage } from "./issue-page-option";
import { type Item, listItems, openListSpec, selectionInEditor } from "./list-items";
import { refPicker } from "./ref-picker";
import { expect, type Locator, test } from "./test";

const keys = ["Tab", "Shift+Tab"] as const;
const bullets = "- First item\n- **Second item**\n- Third item\n- Fourth item\n";
const numbers = "4. First item\n5. **Second item**\n6. Third item\n7. Fourth item\n";

const flatBullets: Item[] = [
  ["First item", null],
  ["Second item", null],
  ["Third item", null],
  ["Fourth item", null],
];
const flatNumbers: Item[] = [
  ["First item", null, 4],
  ["Second item", null, 5],
  ["Third item", null, 6],
  ["Fourth item", null, 7],
];

for (const [spec, expected, target] of [
  [bullets, flatBullets, "first bullet"],
  [bullets, flatBullets, "second bullet"],
  [numbers, flatNumbers, "second numbered item"],
  [bullets, flatBullets, "range of bullets"],
] as const) {
  test(`top-level items stay in their list: ${target}`, async ({ page }) => {
    const editor = await openListSpec(page, spec, "Fourth item");
    if (target === "range of bullets") await selectEditorQuote(page, "Second itemThird item");
    else await placeCaret(page, "after", target === "first bullet" ? "First item" : "Second item");
    await page.keyboard.press("Shift+Tab");
    expect.soft(await listItems(editor)).toEqual(expected);
    await expect(editor).toBeFocused();
  });
}

test("Tab does not indent the first bullet at a caret", async ({ page }) => {
  const editor = await openListSpec(page, bullets, "Fourth item");
  await placeCaret(page, "after", "First item");
  await page.keyboard.press("Tab");
  expect.soft(await listItems(editor)).toEqual(flatBullets);
  await expect.soft(editor).toBeFocused();
});

test("Tab skips the selected first bullet and indents the second", async ({ page }) => {
  const editor = await openListSpec(page, bullets, "Fourth item");
  await selectEditorQuote(page, "First itemSecond item");
  await page.keyboard.press("Tab");
  expect(await listItems(editor)).toEqual([
    ["First item", null],
    ["Second item", "First item"],
    ["Third item", null],
    ["Fourth item", null],
  ]);
  expect(await selectionInEditor(editor)).toEqual({
    anchor: ["First item", 0],
    focus: ["Second item", 11],
  });
  await expect(editor).toBeFocused();
});

test("Tab and Shift+Tab move list items selected from a plain paragraph", async ({ page }) => {
  const spec = "Keep this paragraph.\n\n- First item\n- Second item\n";
  const editor = await openListSpec(page, spec, "Second item");
  const paragraph = editor.locator(":scope > p", { hasText: "Keep this paragraph." });
  const selection = { anchor: ["Keep this paragraph.", 0], focus: ["Second item", 11] };
  await selectEditorQuote(page, "Keep this paragraph.First itemSecond item");
  for (const key of keys) {
    await page.keyboard.press(key);
    expect(await listItems(editor)).toEqual([
      ["First item", null],
      ["Second item", key === "Tab" ? "First item" : null],
    ]);
    expect(await selectionInEditor(editor)).toEqual(selection);
    await expect(paragraph).toHaveText("Keep this paragraph.");
    await expect(editor).toBeFocused();
  }
});

test("Tab indents eligible items in both lists after Select All", async ({ page }) => {
  const spec = [
    "- Alpha\n  - Child one\n  - Child two\n- Bravo\n  - Bravo child",
    "Between the lists.",
    "4. Charlie\n5. Delta\n",
  ].join("\n\n");
  const editor = await openListSpec(page, spec, "Delta");
  await placeCaret(page, "after", "Alpha");
  await page.keyboard.press("ControlOrMeta+a");
  await page.keyboard.press("Tab");
  expect(await listItems(editor)).toEqual([
    ["Alpha", null],
    ["Child one", "Alpha"],
    ["Child two", "Child one"],
    ["Bravo", "Alpha"],
    ["Bravo child", "Bravo"],
    ["Charlie", null, 4],
    ["Delta", "Charlie", 1],
  ]);
  await expect(editor.locator(":scope > p", { hasText: "Between the lists." })).toHaveText(
    "Between the lists."
  );
  const selection = await editor.evaluate(() => window.getSelection()?.toString() ?? "");
  expect(selection.replace(/\s+/g, " ").trim()).toBe(
    "Alpha Child one Child two Bravo Bravo child Between the lists. Charlie Delta"
  );
  await expect(editor).toBeFocused();
});

for (const [title, tag, spec, flat, oneNested, severalNested] of [
  [
    "bullet items move one level",
    "ul",
    bullets,
    flatBullets,
    [
      ["First item", null],
      ["Second item", "First item"],
      ["Third item", null],
      ["Fourth item", null],
    ],
    [
      ["First item", null],
      ["Second item", "First item"],
      ["Third item", "First item"],
      ["Fourth item", null],
    ],
  ],
  [
    "numbered items renumber without gaps after Tab",
    "ol",
    numbers,
    flatNumbers,
    [
      ["First item", null, 4],
      ["Second item", "First item", 1],
      ["Third item", null, 5],
      ["Fourth item", null, 6],
    ],
    [
      ["First item", null, 4],
      ["Second item", "First item", 1],
      ["Third item", "First item", 2],
      ["Fourth item", null, 5],
    ],
  ],
] as const) {
  test(title, async ({ page }) => {
    const editor = await openListSpec(page, spec, "Fourth item");
    const paragraph = editor.locator("li > p", { hasText: "Second item" });
    await expect(paragraph).toHaveAttribute("data-block-id", /\S/);
    const id = (await paragraph.getAttribute("data-block-id")) as string;

    for (const byRange of [false, true]) {
      await test.step(byRange ? "several selected siblings" : "one item", async () => {
        if (byRange) await selectEditorQuote(page, "Second itemThird item");
        else await placeCaret(page, "after", "Second item");
        const selection = {
          anchor: ["Second item", byRange ? 0 : 11],
          focus: byRange ? ["Third item", 10] : ["Second item", 11],
        };
        expect(await selectionInEditor(editor)).toEqual(selection);

        await page.keyboard.press("Tab");
        expect(await listItems(editor)).toEqual(byRange ? severalNested : oneNested);
        await expect.soft(editor.locator(`:scope > ${tag}`)).toHaveCount(1);
        expect.soft(await selectionInEditor(editor), "Tab keeps both endpoints").toEqual(selection);
        await expect.soft(paragraph).toHaveAttribute("data-block-id", id);
        await expect.soft(paragraph.locator("strong")).toHaveText("Second item");
        await expect.soft(editor).toBeFocused();

        await page.keyboard.press("Shift+Tab");
        expect.soft(await listItems(editor), "the selected items move back out").toEqual(flat);
        await expect.soft(editor.locator(`:scope > ${tag}`)).toHaveCount(1);
        expect
          .soft(await selectionInEditor(editor), "Shift+Tab keeps both endpoints")
          .toEqual(selection);
        await expect.soft(paragraph).toHaveAttribute("data-block-id", id);
        await expect.soft(paragraph.locator("strong")).toHaveText("Second item");
        await expect(editor).toBeFocused();
      });
    }
  });
}

test("a continuation paragraph indents its own list item", async ({ page }) => {
  const spec = "- First item\n- Second item\n\n  More about the second item.\n";
  const editor = await openListSpec(page, spec, "More about the second item.");
  await placeCaret(page, "after", "More about the second item.");
  await page.keyboard.press("Tab");
  expect(await listItems(editor)).toEqual([
    ["First item", null],
    ["Second item", "First item"],
  ]);
  await expect(editor.locator("li li > p")).toHaveText([
    "Second item",
    "More about the second item.",
  ]);
});

test("Tab continues a numbered sublist despite different outer numbers", async ({ page }) => {
  const spec = "4. First item\n   1. Already nested\n5. Join me\n6. Last item\n";
  const editor = await openListSpec(page, spec, "Last item");
  await placeCaret(page, "after", "Join me");
  await page.keyboard.press("Tab");
  expect(await listItems(editor)).toEqual([
    ["First item", null, 4],
    ["Already nested", "First item", 1],
    ["Join me", "First item", 2],
    ["Last item", null, 5],
  ]);
  await expect(editor.locator(":scope > ol")).toHaveCount(1);
  await expect(editor.locator("li > ol")).toHaveCount(1);
});

for (const [label, spec, expected] of [
  [
    "first nested bullet",
    "- First item\n  - Lift me\n  - Stay nested\n- Last item\n",
    [
      ["First item", null],
      ["Lift me", null],
      ["Stay nested", "Lift me"],
      ["Last item", null],
    ],
  ],
  [
    "middle nested bullet",
    "- First item\n  - First nested\n  - Lift me\n  - Stay nested\n- Last item\n",
    [
      ["First item", null],
      ["First nested", "First item"],
      ["Lift me", null],
      ["Stay nested", "Lift me"],
      ["Last item", null],
    ],
  ],
  [
    "numbered item under a bullet",
    "- First item\n\n  7. Lift me\n  8. Stay nested\n\n- Last item\n",
    [
      ["First item", null],
      ["Lift me", null],
      ["Stay nested", "Lift me", 1],
      ["Last item", null],
    ],
  ],
] as const) {
  test(`Shift+Tab keeps later siblings under the outdented item: ${label}`, async ({ page }) => {
    const editor = await openListSpec(page, spec, "Last item");
    await placeCaret(page, "after", "Lift me");
    await page.keyboard.press("Shift+Tab");
    expect(await listItems(editor)).toEqual(expected);
  });
}

for (const [title, tag, block, text] of [
  [
    "Shift+Tab leaves a following paragraph at its original depth",
    "p",
    "**Paragraph after**",
    "Paragraph after",
  ],
  ["Shift+Tab outdents before a following quote", "blockquote", "> **Quote after**", "Quote after"],
] as const) {
  test(title, async ({ page }) => {
    const spec = `4. Parent\n   1. Before\n   2. Lift me\n   3. Later\n\n   ${block}\n\n5. Tail\n`;
    const editor = await openListSpec(page, spec, "Tail");
    const outerItems = editor.locator(":scope > ol > li");
    const afterNestedList = `:scope > ol + ${tag}:last-child`;
    const originalFollowing = outerItems.first().locator(afterNestedList);
    await expect(originalFollowing).toHaveAttribute("data-block-id", /\S/);
    const id = (await originalFollowing.getAttribute("data-block-id")) as string;

    await placeCaret(page, "after", "Lift me");
    await page.keyboard.press("Shift+Tab");
    expect(await listItems(editor)).toEqual([
      ["Parent", null, 4],
      ["Before", "Parent", 1],
      ["Lift me", null, 5],
      ["Later", "Lift me", 1],
      ["Tail", null, 6],
    ]);
    await expect(editor.locator(":scope > ol")).toHaveCount(1);
    expect(await selectionInEditor(editor)).toEqual({
      anchor: ["Lift me", 7],
      focus: ["Lift me", 7],
    });
    const following = outerItems.nth(1).locator(afterNestedList);
    await expect(following).toHaveAttribute("data-block-id", id);
    await expect(following).toHaveText(text);
    await expect(following.locator("strong")).toHaveText(text);
  });
}

test("Shift+Tab outdents a selection across a continuation paragraph", async ({ page }) => {
  const spec = "- Parent\n  - One\n  - Two\n\n  Between\n\n  - Three\n";
  const editor = await openListSpec(page, spec, "Three");
  const outerItems = editor.locator(":scope > ul > li");
  await expect(outerItems.first().locator(":scope > ul + p + ul")).toHaveCount(1);
  await selectEditorQuote(page, "TwoBetweenThree");
  const selection = { anchor: ["Two", 0], focus: ["Three", 5] };
  expect(await selectionInEditor(editor)).toEqual(selection);

  await page.keyboard.press("Shift+Tab");

  expect(await listItems(editor)).toEqual([
    ["Parent", null],
    ["One", "Parent"],
    ["Two", null],
    ["Three", null],
  ]);
  await expect(outerItems.nth(1).locator(":scope > p")).toHaveText(["Two", "Between"]);
  expect(await selectionInEditor(editor)).toEqual(selection);
  await expect(editor).toBeFocused();
});

// A selection can run from an item into an item of another depth: a parent and its children, or
// a nested item and the next top-level item. Each selected item moves one level, where it can.
for (const [label, key, spec, quote, expected] of [
  [
    "Tab from a top-level item into a child of the next",
    "Tab",
    "- Alpha\n- Bravo\n- Charlie\n  - Child\n- Delta\n",
    "BravoCharlieChild",
    [
      ["Alpha", null],
      ["Bravo", "Alpha"],
      ["Charlie", "Alpha"],
      ["Child", "Charlie"],
      ["Delta", null],
    ],
  ],
  [
    "Shift+Tab from a nested item into a child of the next",
    "Shift+Tab",
    "- Alpha\n  - Bravo\n  - Charlie\n    - Child\n- Delta\n",
    "BravoCharlieChild",
    [
      ["Alpha", null],
      ["Bravo", null],
      ["Charlie", null],
      ["Child", "Charlie"],
      ["Delta", null],
    ],
  ],
  [
    "Shift+Tab over a whole list with one nested item",
    "Shift+Tab",
    "- Alpha\n  - Bravo\n- Charlie\n",
    "AlphaBravoCharlie",
    [
      ["Alpha", null],
      ["Bravo", null],
      ["Charlie", null],
    ],
  ],
  [
    "Tab from a first nested item into the next top-level item",
    "Tab",
    "- Alpha\n- Bravo\n  - Nested\n- Charlie\n",
    "NestedCharlie",
    [
      ["Alpha", null],
      ["Bravo", null],
      ["Nested", "Bravo"],
      ["Charlie", "Bravo"],
    ],
  ],
] as const) {
  test(`items selected at different depths each move one level: ${label}`, async ({ page }) => {
    const editor = await openListSpec(page, spec, expected[expected.length - 1][0]);
    await selectEditorQuote(page, quote);
    await page.keyboard.press(key);
    expect(await listItems(editor)).toEqual(expected);
    await expect(editor).toBeFocused();
  });
}

// ControlOrMeta+A selects the whole editor, which ProseMirror holds as an AllSelection rather than
// a text selection. In an editor that holds one list, every item is selected, and each one moves
// one level where it can.
for (const surface of ["document", "priority description"] as const) {
  test(`select all and Shift+Tab outdent each nested item: ${surface}`, async ({ page }) => {
    const markdown = "- Alpha\n  - Bravo\n- Charlie\n";
    let editor: Locator;
    if (surface === "document") {
      editor = await openListSpec(page, markdown, "Charlie");
      await placeCaret(page, "after", "Alpha");
    } else {
      const priority = await createPriority({
        description: markdown,
        owner: "alice",
        title: "Priority select all",
      });
      await page.goto(`/priorities/${priority.id}`);
      editor = page.getByRole("textbox", { exact: true, name: "Description" });
      await expect(editor).toContainText("Charlie");
      await placeCaretAtEnd(editor);
    }
    await page.keyboard.press("ControlOrMeta+a");
    expect(await page.evaluate(() => window.getSelection()?.toString() ?? "")).toMatch(
      /^Alpha\s+Bravo\s+Charlie$/
    );
    await page.keyboard.press("Shift+Tab");
    expect(await listItems(editor)).toEqual([
      ["Alpha", null],
      ["Bravo", null],
      ["Charlie", null],
    ]);
    await expect(editor).toBeFocused();
  });
}

// A new item made with Enter is empty, so a selection that starts or ends in it holds none of its
// text. It is still a selected item, and Tab moves it with the other selected item.
for (const [edge, expected] of [
  [
    "start",
    [
      ["Alpha", null],
      ["Bravo", null],
      ["", "Bravo"],
      ["Charlie", "Bravo"],
    ],
  ],
  [
    "end",
    [
      ["Alpha", null],
      ["Bravo", null],
      ["Charlie", "Bravo"],
      ["", "Bravo"],
    ],
  ],
] as const) {
  test(`Tab moves a new empty item at the ${edge} of a selection`, async ({ page }) => {
    const editor = await openListSpec(page, "- Alpha\n- Bravo\n- Charlie\n", "Charlie");
    await placeCaret(page, "after", edge === "start" ? "Bravo" : "Charlie");
    await page.keyboard.press("Enter");
    await page.keyboard.press(edge === "start" ? "Shift+ArrowDown" : "Shift+ArrowUp");
    await page.keyboard.press(edge === "start" ? "Shift+End" : "Shift+Home");
    expect(await page.evaluate(() => window.getSelection()?.toString().trim() ?? "")).toBe(
      "Charlie"
    );
    await page.keyboard.press("Tab");
    expect(await listItems(editor)).toEqual(expected);
    await expect(editor).toBeFocused();
  });
}

const nestedTable =
  "- First item\n- Second item\n\n  | Left header | Right header |\n  |---|---|\n  | Left cell | Right cell |\n";
for (const [text, key, next] of [
  ["Left header", "Tab", "Right header"],
  ["Right cell", "Shift+Tab", "Left cell"],
  ["Right cell", "Tab", null],
  ["Left header", "Shift+Tab", null],
] as const) {
  test(`table keys do not change list nesting: ${key} in ${text}`, async ({ page }) => {
    const editor = await openListSpec(page, nestedTable, text);
    await placeCaret(page, "after", text);
    await page.keyboard.press(key);
    expect.soft(await listItems(editor)).toEqual(flatBullets.slice(0, 2));
    await expect
      .soft(editor.locator("th, td"))
      .toHaveText(["Left header", "Right header", "Left cell", "Right cell"]);
    if (next === null) await expect(editor).not.toBeFocused();
    else {
      await expect(editor).toBeFocused();
      const cell = await page.evaluate(
        () => window.getSelection()?.anchorNode?.parentElement?.closest("th, td")?.textContent
      );
      expect(cell).toBe(next);
    }
  });
}

for (const [label, markdown, selector, text] of [
  ["heading", "## Inner heading\n", "h2", "Inner heading"],
  ["quote", "> Quoted text\n", "blockquote", "Quoted text"],
  ["code block", "```text\ncode text\n```\n", "pre", "code text"],
] as const) {
  for (const key of keys) {
    const title = `nested non-list blocks do not change list nesting: ${key} in a ${label}`;
    test(title, async ({ page }) => {
      const child = markdown.trimEnd().replace(/^/gm, "  ");
      const editor = await openListSpec(page, `- First item\n- Second item\n\n${child}\n`, text);
      await placeCaret(page, "after", text);
      await page.keyboard.press(key);
      expect.soft(await listItems(editor)).toEqual(flatBullets.slice(0, 2));
      await expect.soft(editor.locator("li").nth(1).locator(selector)).toContainText(text);
      await expect(editor).not.toBeFocused();
    });
  }
}

test("plain blocks move focus and list boundaries keep focus", async ({ page }) => {
  const spec = [
    "- Fourth item",
    "Plain paragraph",
    "4. Ordered item",
    "# Plain heading",
    "> Quoted text",
    "```text\ncode text\n```",
  ].join("\n\n");
  const editor = await openListSpec(page, spec, "code text");
  const paragraph = editor.locator(":scope > p", { hasText: "Plain paragraph" });
  for (const key of keys) {
    for (const [block, text] of [
      [paragraph, "Plain paragraph"],
      [editor.locator("h1"), "Plain heading"],
      [editor.locator("blockquote"), "Quoted text"],
      [editor.locator("pre"), "code text"],
    ] as const) {
      await placeCaret(page, "after", text);
      await page.keyboard.press(key);
      await expect.soft(block, key).toHaveText(text);
      await expect.soft(editor, key).not.toBeFocused();
    }

    // Both selected items are the first and only items in their lists.
    await selectEditorQuote(page, "Fourth itemPlain paragraphOrdered item");
    await page.keyboard.press(key);
    expect.soft(await listItems(editor), key).toEqual([
      ["Fourth item", null],
      ["Ordered item", null, 4],
    ]);
    await expect.soft(paragraph, key).toHaveText("Plain paragraph");
    await expect.soft(editor, key).toBeFocused();
  }
});

test("Tab indents an eligible item in a text selection across lists", async ({ page }) => {
  const spec = `${bullets}\nPlain paragraph\n\n4. Ordered item\n`;
  const editor = await openListSpec(page, spec, "Ordered item");
  await selectEditorQuote(page, "Fourth itemPlain paragraphOrdered item");
  await page.keyboard.press("Tab");
  expect(await listItems(editor)).toEqual([
    ...flatBullets.slice(0, 3),
    ["Fourth item", "Third item"],
    ["Ordered item", null, 4],
  ]);
  expect(await selectionInEditor(editor)).toEqual({
    anchor: ["Fourth item", 0],
    focus: ["Ordered item", 12],
  });
  await expect(editor.locator(":scope > p", { hasText: "Plain paragraph" })).toHaveText(
    "Plain paragraph"
  );
  await expect(editor).toBeFocused();
});

for (const [key, option] of [
  ["Tab", "Second option"],
  ["Shift+Tab", "First option"],
] as const) {
  test(`decision options stay options: ${key}`, async ({ page }) => {
    const spec = ":::ask{#release}\nRelease path?\n\n- First option\n- Second option\n:::\n";
    const editor = await openListSpec(page, spec, option);
    const decision = editor.locator('[data-proof-block-type="ask"]');
    await placeCaret(page, "after", option);
    await page.keyboard.press(key);
    expect.soft(await listItems(decision)).toEqual([
      ["First option", null],
      ["Second option", null],
    ]);
    await expect.soft(decision.locator("li li")).toHaveCount(0);
    await expect(editor).not.toBeFocused();
  });
}

test("Tab reads the new caret before indenting", async ({ page }) => {
  const editor = await openListSpec(page, bullets, "Fourth item");
  await placeCaret(page, "after", "Second item");
  await editor.evaluate((root) => {
    const third = root.querySelectorAll(":scope > ul > li > p")[2]?.firstChild;
    const selection = window.getSelection();
    if (!third || !selection) throw new Error("Missing third item or browser selection");
    // Keep the caret move and Tab in one browser task, before the native selectionchange.
    selection.collapse(third, third.textContent?.length ?? 0);
    root.dispatchEvent(
      new KeyboardEvent("keydown", { bubbles: true, cancelable: true, key: "Tab" })
    );
  });
  expect(await listItems(editor)).toEqual([
    ["First item", null],
    ["Second item", null],
    ["Third item", "Second item"],
    ["Fourth item", null],
  ]);
});

for (const [title, level, hasChild, afterTab] of [
  ["Tab stops at the document nesting limit: at level 50", 50, false, 50],
  ["Tab stops at the document nesting limit: with descendants already at level 50", 49, true, 49],
  ["Tab indents a list item from level 49 to level 50", 49, false, 50],
] as const) {
  test(title, async ({ page }) => {
    const indent = "  ".repeat(level - 1);
    const ancestors = Array.from(
      { length: level - 1 },
      (_, index) => `${"  ".repeat(index)}- Ancestor ${index + 1}\n`
    );
    const deepest = hasChild ? `${indent}  - Deepest child\n` : "";
    const spec = `${ancestors.join("")}${indent}- Before target\n${indent}- Target item\n${deepest}`;
    const editor = await openListSpec(page, spec, "Target item");
    const depth = () =>
      editor.getByText("Target item", { exact: true }).evaluate((paragraph) => {
        let count = 0;
        for (let parent = paragraph.parentElement; parent; parent = parent.parentElement) {
          if (parent.tagName === "LI") count++;
        }
        return count;
      });
    expect(await depth()).toBe(level);
    if (deepest) await expect(editor).toContainText("Deepest child");
    await placeCaret(page, "after", "Target item");
    await page.keyboard.press("Tab");
    expect(await depth()).toBe(afterTab);
  });
}

test("priority description keeps its top-level list item", async ({ page }) => {
  const priority = await createPriority({
    description: "- First item\n- **Second item**\n",
    owner: "alice",
    title: "Priority indentation",
  });
  await page.goto(`/priorities/${priority.id}`);
  const editor = page.getByRole("textbox", { exact: true, name: "Description" });
  await expect(editor).toContainText("Second item");
  await placeCaretAtEnd(editor);
  await page.keyboard.press("Tab");
  expect.soft(await listItems(editor)).toEqual([
    ["First item", null],
    ["Second item", "First item"],
  ]);
  await expect.soft(editor.locator("li li strong")).toHaveText("Second item");
  await page.keyboard.press("Shift+Tab");
  expect.soft(await listItems(editor)).toEqual(flatBullets.slice(0, 2));
  await expect.soft(editor.locator(":scope > ul > li strong")).toHaveText("Second item");
  await page.keyboard.press("Shift+Tab");
  expect.soft(await listItems(editor)).toEqual(flatBullets.slice(0, 2));
  await expect(editor).toBeFocused();
  await editor.getByText("First item", { exact: true }).click();
  await page.keyboard.press("Tab");
  expect(await listItems(editor)).toEqual(flatBullets.slice(0, 2));
});

test("a priority description saves and reopens a renumbered sublist", async ({ page }) => {
  const priority = await createPriority({
    description: "4. First item\n5. **Second item**\n6. Third item\n",
    owner: "alice",
    title: "Numbered priority description",
  });
  await page.goto(`/priorities/${priority.id}`);
  const editor = page.getByRole("textbox", { exact: true, name: "Description" });
  await expect(editor).toContainText("Third item");
  await placeCaretAtEnd(editor);
  await page.keyboard.press("Shift+Home");
  await page.keyboard.press("Shift+ArrowUp");
  const saved = page.waitForResponse(
    (answer) =>
      answer.request().method() === "PATCH" &&
      answer.url().endsWith(`/api/v1/priorities/${priority.id}`)
  );
  await page.keyboard.press("Tab");
  const nested: Item[] = [
    ["First item", null, 4],
    ["Second item", "First item", 1],
    ["Third item", "First item", 2],
  ];
  expect(await listItems(editor)).toEqual(nested);
  await editor.blur();
  const response = await saved;
  expect(response.ok()).toBe(true);
  expect(await response.json()).toMatchObject({
    description: expect.stringMatching(/\n +1[.)] \*\*Second item\*\*/),
  });
  await page.reload();
  await expect(editor).toContainText("Second item");
  expect(await listItems(editor)).toEqual(nested);
  await expect(editor.locator("li > ol")).toHaveCount(1);
  await expect(editor.locator("strong")).toHaveText("Second item");
  await placeCaretAtEnd(editor);
  await page.keyboard.press("Shift+Home");
  await page.keyboard.press("Shift+ArrowUp");
  await page.keyboard.press("Shift+Tab");
  expect(await listItems(editor)).toEqual(flatNumbers.slice(0, 3));
  await expect(editor.locator(":scope > ol")).toHaveCount(1);
  await expect(editor.locator("strong")).toHaveText("Second item");
});

for (const [kind, first, second, nested] of [
  [
    "bullet",
    ["First row item", null],
    ["Second row item", null],
    ["Second row item", "First row item"],
  ],
  [
    "numbered",
    ["First row item", null, 4],
    ["Second row item", null, 5],
    ["Second row item", "First row item", 1],
  ],
] satisfies [string, Item, Item, Item][]) {
  // SLOW(>=2s): Opens the live row editor, drives the keys, then reopens it to read the list.
  test(`the issue-page row editor keeps a top-level ${kind} item in its list`, async ({ page }) => {
    await createProject({ key: "CORE", name: "Core" });
    const issue = await createIssue({
      project: "CORE",
      title: "A note row with a list",
      spec: [
        ':::callout{#summary kind="note"}',
        "Issue summary.",
        ":::",
        "",
        ':::callout{#row-list kind="note"}',
        "List in the note.",
        "",
        `${first[2] === undefined ? "-" : `${first[2]}.`} ${first[0]}`,
        `${second[2] === undefined ? "-" : `${second[2]}.`} **${second[0]}**`,
        ":::",
        "",
      ].join("\n"),
    });
    const { slug } = await getArtifact(issue.primary_artifact_id);
    await withIssuePage(page.context(), "alice");
    await gotoIssue(page, `/issues/${issue.key}/conversation`);
    await expectOpeningLanded(page);
    const row = await focusRow(page, blockNode(slug, "row-list"));
    const editor = row.getByRole("textbox", { name: "Document editor" });
    const note = editor.locator('[data-block-id="row-list"]');

    await page.keyboard.press("Enter");
    await expect(editor).toBeFocused();
    await placeCaret(page, "after", second[0], note);
    await page.keyboard.press("Tab");
    expect(await listItems(note)).toEqual([first, nested]);
    await expect(note.locator("strong")).toHaveText(second[0]);
    await expect(editor).toBeFocused();
    await page.keyboard.press("Shift+Tab");
    expect(await listItems(note)).toEqual([first, second]);
    await expect(editor).toBeFocused();

    await page.keyboard.press("Shift+Tab");
    await expect(editor).toBeFocused();
    expect(await listItems(note)).toEqual([first, second]);
    await expect(note.locator("strong")).toHaveText(second[0]);
  });
}

test("the document reference picker takes Tab before list indent", async ({ page }) => {
  await createProject({ key: "CORE", name: "Core" });
  const candidate = await createIssue({ project: "CORE", title: "Reference destination" });
  const host = await createIssue({
    project: "CORE",
    spec: bullets,
    title: "List with a reference",
  });
  await openSpec(page, host.key, "Fourth item");
  await placeCaret(page, "after", "Second item");
  await page.keyboard.type(` #${candidate.key}`);
  await expect(
    refPicker(page).getByRole("option", { name: /Reference destination/ })
  ).toBeVisible();
  await page.keyboard.press("Tab");
  const editor = documentEditor(page);
  await expect(refPicker(page)).toHaveCount(0);
  await expect
    .poll(async () => (await getArtifactText(host.primary_artifact_id)).markdown, {
      timeout: 15_000,
    })
    .toContain(`dispatch://${candidate.key}`);
  await expect(editor.locator("li li")).toHaveCount(0);
  await expect(editor).toBeFocused();
});
