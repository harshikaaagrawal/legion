/** @stack real the browser's editor syncs the document the server's live room holds (`/ws/doc`),
 *  and the stored text and versions a write would change are the server's */
import { fixture } from "../web/src/__tests__/pmdoc-fixtures";
import {
  createIssue,
  createPriority,
  createProject,
  editArtifact,
  getArtifactText,
  getArtifactVersion,
  latestVersion,
  listPriorities,
} from "./api";
import { documentEditor, openSpec, placeCaret } from "./editor";
import { engineTables } from "./read-back";
import { expect, type Locator, type Page, test } from "./test";
import { asUser } from "./users";

// A table with a header row alone reads, in Go's parse and in the headless engine, as that row and
// a body row of no cells, which prosemirror-tables' `fixTables` fills with a cell for each column.
// Neither opening a document nor another writer's change is an edit of this reader's: the live
// editor repairs no table on its first sync (`packages/proof-editor/src/progressive-build.ts`) or
// on a change it applies from the Yjs document (`src/table-editing.ts`), so neither writes a
// version from the reader's editor, and the reader's first edit inside the table still repairs
// it. The first describe opens such a document; the second sends such a table, as an agent's
// write through the API, to a document the reader has open; the third presses the keys, and makes
// the drag, that would take a cell from the unrepaired table's empty body row, whose slots no cell
// fills. The table is the one fixture table's `table-header-only`, which
// `packages/proof-editor/tests/live-headless-parity.test.ts` loads in the real editor without a
// browser in each of those ways, and presses the same keys in. The fourth drags across a table
// with a short body row, which only a priority's description holds unrepaired.

const entry = fixture("table-header-only");

/** A document of paragraphs alone, which an open writes nothing to: no heading takes an id. */
const paragraphs = fixture("paragraphs");

/** Seeds an issue of the project CORE whose spec is `spec`, and answers it. */
async function seedSpec(spec: string, title: string) {
  await createProject({ key: "CORE", name: "Core" });
  return createIssue({ project: "CORE", spec, title });
}

/** Seeds the corpus's header-only table with the corpus's paragraphs after it, appended by an
 *  agent through the API so that a block follows the table, and answers the issue, its
 *  document's id, the stored text and version, and the stored text after the table. */
async function seedTableThenParagraphs() {
  const issue = await seedSpec(entry.markdown, "Header-only table before paragraphs");
  const id = issue.primary_artifact_id;
  await editArtifact(
    id,
    { ops: [{ after: "end", markdown: paragraphs.markdown, op: "insert" }] },
    { as: "agent" }
  );
  const stored = (await getArtifactText(id)).markdown;
  const version = await latestVersion(id);
  expect(
    stored.startsWith(entry.markdown),
    `the stored document does not start with the corpus's table: ${JSON.stringify(stored)}`
  ).toBe(true);
  expect(
    stored.split("\n").filter((line) => /^\|(?:[ \t]*\|)+[ \t]*$/.test(line)),
    "the stored table holds a body row of empty cells, so it is not a header row alone"
  ).toEqual([]);
  const afterTheTable = stored.slice(entry.markdown.length);
  expect(afterTheTable, "no paragraph follows the stored table").toContain(
    paragraphs.reading.paragraphs[1].text
  );
  return { afterTheTable, id, issue, stored, version };
}

/** The stored document `id` as a reader of its table sees it: the tables the headless engine reads
 *  in its text, each row's cells by their text (`read-back.ts`), and whether the text still ends
 *  with `afterTheTable`, the paragraphs after the table. */
async function storedTableAndParagraphs(id: string, afterTheTable: string) {
  const stored = (await getArtifactText(id)).markdown;
  return { paragraphsKept: stored.endsWith(afterTheTable), tables: engineTables(stored) };
}

/** Drags the mouse, in steps, from the middle of the cell of `editor` holding `from` to the middle
 *  of the cell holding `to`, as a reader drags across a table. */
async function dragAcrossCells(page: Page, editor: Locator, from: string, to: string) {
  const middle = async (text: string) => {
    const cell = editor.locator("th, td").filter({ hasText: new RegExp(`^${text}$`) });
    await expect(cell, `the editor draws no one cell holding ${text}`).toHaveCount(1);
    await expect(cell, `the cell holding ${text} is not drawn`).toBeVisible();
    // The wait above drew the cell, and a drawn element has a box, so its box is there.
    const box = await cell.boundingBox();
    if (box === null) throw new Error(`the cell holding ${text} has no layout`);
    return { x: box.x + box.width / 2, y: box.y + box.height / 2 };
  };
  const start = await middle(from);
  const end = await middle(to);
  await page.mouse.move(start.x, start.y);
  await page.mouse.down();
  await page.mouse.move(end.x, end.y, { steps: 10 });
  await page.mouse.up();
}

test.describe("opening a document whose table has a header row alone", () => {
  // SLOW(>=2s): about 9 s in an issue pod's Chromium runs: two opens of the live document, a 5 s
  // absence window in which the first open must write nothing, a keystroke, and the poll of the
  // stored text until the server holds the repaired table.
  test("writes no version at the open, and the reader's first edit inside it still repairs the table", async ({
    browser,
  }) => {
    const issue = await seedSpec(entry.markdown, "Header-only table");
    const id = issue.primary_artifact_id;
    const text = (await getArtifactText(id)).markdown;
    const version = await latestVersion(id);
    expect(text, "the server stored the corpus document otherwise than its bytes").toBe(
      entry.markdown
    );

    const opened = await asUser(browser, "alice");
    try {
      const page = await opened.newPage();
      await openSpec(page, issue.key, "h1");
      // An absence window, in which the open must write nothing: a repair the open made is written
      // within a task of the open, and the room settles it 250 ms after its last update, so five
      // seconds hold both with room to spare on a loaded machine.
      await page.waitForTimeout(5_000);
    } finally {
      await opened.close();
    }

    expect(
      (await getArtifactText(id)).markdown,
      "opening the document changed its stored text"
    ).toBe(text);
    expect(await latestVersion(id), "opening the document wrote a version").toBe(version);

    // The same document opened again: the first edit inside the table gives its empty body row a
    // cell for each column, which the server writes as a row of empty cells under the header the
    // reader typed in.
    const editing = await asUser(browser, "alice");
    try {
      const page = await editing.newPage();
      await openSpec(page, issue.key, "h1");
      await placeCaret(page, "after", "h1");
      await page.keyboard.type("x");
      await expect
        .poll(async () => (await getArtifactText(id)).markdown)
        .toBe("| h1x | h2 |\n| --- | --- |\n|  |  |\n");
    } finally {
      await editing.close();
    }
  });
});

test.describe("another writer's change that brings a table with a header row alone to an open document", () => {
  // SLOW(>=2s): the row holds the open document through a 5 s absence window after the other
  // writer's change, in which the open editor must write nothing, on top of the open itself.
  test("writes no version from the open editor and leaves the stored text as that change made it", async ({
    browser,
  }) => {
    const issue = await seedSpec(paragraphs.markdown, "Paragraphs");
    const id = issue.primary_artifact_id;

    const context = await asUser(browser, "alice");
    let written: { text: string; version: number };
    try {
      const page = await context.newPage();
      await openSpec(page, issue.key, paragraphs.reading.paragraphs[1].text);
      const before = await latestVersion(id);
      // An agent appends the table through the API, a writer with no live editor, which writes
      // its version inside the request.
      await editArtifact(
        id,
        { ops: [{ after: "end", markdown: entry.markdown, op: "insert" }] },
        { as: "agent" }
      );
      const version = await latestVersion(id);
      expect(version, "the other writer's change wrote no version of its own").toBe(before + 1);
      written = { text: (await getArtifactVersion(id, version)).markdown, version };
      expect(
        written.text.endsWith(entry.markdown),
        `the other writer's version does not end with the corpus's table, a header row alone with no body row under it: ${JSON.stringify(written.text)}`
      ).toBe(true);
      // The change has reached the open editor once its table is drawn there.
      await expect(documentEditor(page).locator("table")).toHaveCount(1);
      // A reader's caret move, a transaction that is no edit. The binding writes a repair the
      // editor made of a remote change only at the editor's next transaction, so this move is
      // what would carry such a repair to the room.
      await placeCaret(page, "after", paragraphs.reading.paragraphs[1].text);
      // An absence window, in which the open editor must write nothing: a repair the caret move
      // carried reaches the room within a task, and the room settles it 250 ms after its last
      // update, so five seconds hold both with room to spare on a loaded machine.
      await page.waitForTimeout(5_000);
    } finally {
      await context.close();
    }

    expect(
      (await getArtifactText(id)).markdown,
      "the open editor changed the stored text the other writer's change made"
    ).toBe(written.text);
    expect(await latestVersion(id), "the open editor wrote a version").toBe(written.version);
  });
});

test.describe("the arrow keys and a drag in a table with a header row alone that an open editor holds unrepaired", () => {
  // Under `h1` the table's grid holds a slot no cell fills, which prosemirror-tables'
  // Shift+ArrowDown would take for a cell, selecting the whole header row with it. The editor
  // answers that key itself (`packages/proof-editor/src/table-editing.ts`): Shift+ArrowDown
  // selects `h1` alone and writes nothing, and the edit after it changes `h1` alone, keeps `h2`
  // and both columns, and repairs the table.
  for (const { does, edit, cells } of [
    {
      cells: [
        ["", "h2"],
        ["", ""],
      ],
      does: "Backspace empties that cell alone",
      edit: (page: Page) => page.keyboard.press("Backspace"),
    },
    {
      cells: [
        ["y", "h2"],
        ["", ""],
      ],
      does: "a typed character replaces that cell's text alone",
      edit: (page: Page) => page.keyboard.type("y"),
    },
  ]) {
    // SLOW(>=2s): one open of the live document, a 1 s absence window in which the caret move and
    // the arrow key must write nothing, the edit, and the poll of the stored text until the
    // server holds the edited table.
    test(`Shift+ArrowDown from h1 selects that cell alone and writes no version, and ${does}`, async ({
      browser,
    }) => {
      const { afterTheTable, id, issue, stored, version } = await seedTableThenParagraphs();

      const context = await asUser(browser, "alice");
      try {
        const page = await context.newPage();
        await openSpec(page, issue.key, "h1");
        await placeCaret(page, "after", "h1");
        await page.keyboard.press("Shift+ArrowDown");
        await expect(
          documentEditor(page).locator(".selectedCell"),
          "Shift+ArrowDown selected another thing than the one header cell"
        ).toHaveCount(1);
        // An absence window, in which the caret move and the arrow key must write nothing: the
        // room settles a version 250 ms after its last update, so a version either of them wrote
        // would land inside this second.
        await page.waitForTimeout(1_000);
        expect(
          await latestVersion(id),
          "the caret move or the arrow key, neither of them an edit, wrote a version"
        ).toBe(version);
        expect(
          (await getArtifactText(id)).markdown,
          "the caret move or the arrow key changed the stored text"
        ).toBe(stored);

        await edit(page);

        // Both columns and `h2` as they were, the edit in `h1` alone, the body row the repair
        // filled, and every paragraph after the table.
        await expect
          .poll(() => storedTableAndParagraphs(id, afterTheTable))
          .toEqual({ paragraphsKept: true, tables: [cells] });
      } finally {
        await context.close();
      }
    });
  }

  // A drag from `h1` to `h2` selects the two cells of the header row, a rectangle that spans no
  // slot of the empty body row, and writes nothing; Backspace empties those two cells alone, keeps
  // both columns and the paragraphs after the table, and repairs the table.
  // SLOW(>=2s): one open of the live document, a mouse drag, a 1 s absence window in which the
  // drag must write nothing, Backspace, and the poll of the stored text until the server holds
  // the edited table.
  test("a drag from h1 to h2 selects those two cells alone and writes no version, and Backspace empties them alone", async ({
    browser,
  }) => {
    const { afterTheTable, id, issue, stored, version } = await seedTableThenParagraphs();

    const context = await asUser(browser, "alice");
    try {
      const page = await context.newPage();
      await openSpec(page, issue.key, "h1");
      const editor = documentEditor(page);
      await dragAcrossCells(page, editor, "h1", "h2");
      await expect(
        editor.locator(".selectedCell"),
        "the drag selected other cells than h1 and h2"
      ).toHaveCount(2);
      // An absence window, in which the drag must write nothing: the room settles a version 250 ms
      // after its last update, so a version a repair the drag made would land inside this second.
      await page.waitForTimeout(1_000);
      expect(await latestVersion(id), "the drag, which is no edit, wrote a version").toBe(version);
      expect((await getArtifactText(id)).markdown, "the drag changed the stored text").toBe(stored);

      await page.keyboard.press("Backspace");

      await expect
        .poll(() => storedTableAndParagraphs(id, afterTheTable))
        .toEqual({
          paragraphsKept: true,
          tables: [
            [
              ["", ""],
              ["", ""],
            ],
          ],
        });
    } finally {
      await context.close();
    }
  });
});

// Go's parse pads a short row, so no stored document and no corpus file can hold the two tables
// below; a priority's description editor loads its text with `setMarkdown`, which keeps the row
// as written, unrepaired until a first edit of the table.
const SHORT_ROW = "| h1 | h2 |\n| --- | --- |\n| x |\n| a | b |\n";
const SHORT_ROW_AFTER_A_FULL_ROW = "| h1 | h2 |\n| --- | --- |\n| a | b |\n| x |\n| c | d |\n";

/** The number of cells `editor` draws in each row of its tables. */
function cellsPerRow(editor: Locator): Promise<number[]> {
  return editor
    .locator("tr")
    .evaluateAll((rows) => rows.map((row) => row.querySelectorAll("th, td").length));
}

test.describe("a drag across a short row of a table in a priority's description, which its editor holds unrepaired", () => {
  // The slot after `x` is no cell's, and a drag whose rectangle spans it selects the cells it
  // spans alone (`patches/prosemirror-tables@1.8.5.patch`, `TableMap.cellsInRect`), not the table's
  // whole first row with them; Backspace then empties those two cells, keeps every other cell in
  // its column, and repairs the table.
  for (const { description, drawn, from, kept, name, to } of [
    {
      description: SHORT_ROW,
      drawn: [2, 1, 2],
      from: "h2",
      kept: [
        ["h1", ""],
        ["x", ""],
        ["a", ""],
      ],
      name: "a short row",
      to: "b",
    },
    {
      description: SHORT_ROW_AFTER_A_FULL_ROW,
      drawn: [2, 2, 1, 2],
      from: "b",
      kept: [
        ["h1", "h2"],
        ["a", ""],
        ["x", ""],
        ["c", ""],
      ],
      name: "a short row after a full row",
      to: "d",
    },
  ]) {
    // SLOW(>=2s): one open of a priority's page, a mouse drag, a 1 s absence window in which the
    // drag must write nothing, Backspace and a blur, and the poll of the stored description until
    // the server holds the edited table.
    test(`a drag from ${from} to ${to} across ${name} selects those two cells alone and writes nothing, and Backspace empties them alone`, async ({
      browser,
    }) => {
      const priority = await createPriority({
        description,
        owner: "alice",
        title: `Table with ${name}`,
      });
      const storedDescription = async () =>
        (await listPriorities()).priorities?.find((row) => row.id === priority.id)?.description;
      const stored = await storedDescription();

      const context = await asUser(browser, "alice");
      try {
        const page = await context.newPage();
        await page.setViewportSize({ height: 900, width: 1440 });
        await page.goto(`/priorities/${priority.id}`);
        const editor = page.getByRole("textbox", { exact: true, name: "Description" });
        await expect
          .poll(() => cellsPerRow(editor), "the editor does not draw the short row unrepaired")
          .toEqual(drawn);
        await dragAcrossCells(page, editor, from, to);
        await expect(
          editor.locator(".selectedCell"),
          `the drag selected other cells than ${from} and ${to}`
        ).toHaveCount(2);
        // An absence window, in which the drag must write nothing: the editor writes the
        // description 500 ms after its last change (`SAVE_AFTER_MS`), so a repair the drag made
        // would reach the server inside this second.
        await page.waitForTimeout(1_000);
        expect(await storedDescription(), "the drag, which is no edit, wrote the description").toBe(
          stored
        );

        await page.keyboard.press("Backspace");
        await editor.blur();

        // Both columns, the two dragged cells emptied, every other cell with its text in its
        // column, and the cell the repair gives the short row after `x`.
        await expect
          .poll(async () => engineTables((await storedDescription()) ?? ""))
          .toEqual([kept]);
      } finally {
        await context.close();
      }
    });
  }
});
