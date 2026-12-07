/**
 * The dependency patches the root `package.json` names (`patchedDependencies`). Each one Bun
 * applies only to the version its key names, so a key whose version the lockfile no longer
 * resolves is a patch that applies to nothing, silently. And each patch of the editor or of its
 * markdown parsers changes behaviour this package relies on, so `docs/upstream.md` lists it with
 * the test file whose rows fail without it: a patch no row holds can be lost at the next upgrade
 * and nothing reports it. The last four rows are those of the two table patches:
 * `@milkdown/preset-gfm`'s two hunks and `prosemirror-tables`' two.
 */

import { expect, test } from "bun:test";
import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { DOMParser, DOMSerializer } from "@milkdown/kit/prose/model";
import { EditorState, type Transaction } from "@milkdown/kit/prose/state";
import { CellSelection, fixTables } from "@milkdown/kit/prose/tables";
import { createHeadlessProof } from "../src/lib-headless.js";
import { withDomWindow } from "./dom-window";
import { withMarksEditor } from "./marks-editor";
import { pasteHtml, placeCaret, tableRows, withHTMLElementGlobal } from "./paste";

// Resolved from this file, never from `process.cwd()`: the suite runs from the package root, and
// CI may run it from anywhere else.
const packageDir = join(import.meta.dir, "..");
const repoRoot = join(packageDir, "..", "..");

/** The packages whose patches change neither the editor nor its parsers. */
const NON_EDITOR_PACKAGES = ["nats", "playwright", "@assistant-ui/react", "@biomejs/biome"];

function patchKeys(): string[] {
  const manifest = JSON.parse(readFileSync(join(repoRoot, "package.json"), "utf8")) as {
    patchedDependencies?: Record<string, string>;
  };
  const keys = Object.keys(manifest.patchedDependencies ?? {}).sort();
  if (keys.length === 0) {
    throw new Error("UNKNOWN: the root package.json names no patchedDependencies, so none is held");
  }
  return keys;
}

function escapeRegExp(text: string): string {
  return text.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}

/**
 * The table rows and bullets of a Markdown page, each as one string: a line starting with `|`,
 * or a list item with the indented lines that continue it.
 */
function rowsAndBullets(markdown: string): string[] {
  const units: string[] = [];
  let bullet: string[] | undefined;
  for (const line of markdown.split("\n")) {
    if (/^\s*([-*+]|\d+\.)\s/.test(line)) {
      bullet = [line];
      units.push("");
    } else if (bullet !== undefined && /^\s+\S/.test(line)) {
      bullet.push(line);
    } else {
      bullet = undefined;
      if (line.startsWith("|")) units.push(line);
      continue;
    }
    units[units.length - 1] = bullet.join("\n");
  }
  return units;
}

test("every patchedDependencies key in root package.json resolves in bun.lock packages", () => {
  const keys = patchKeys();
  const lock = Bun.JSONC.parse(readFileSync(join(repoRoot, "bun.lock"), "utf8")) as {
    packages: Record<string, unknown[]>;
  };
  const resolved = new Set(Object.values(lock.packages).map((entry) => entry[0]));
  const missing = keys.filter((key) => !resolved.has(key));
  expect(
    missing,
    `bun.lock's packages resolve no version these patchedDependencies keys name, so Bun applies their patches to nothing`
  ).toEqual([]);
});

test("every editor and parser patch in root package.json is listed in docs/upstream.md with named test rows", () => {
  // A key is `name@version`; the name of a scoped package holds an `@` of its own.
  const keys = patchKeys().filter(
    (key) => !NON_EDITOR_PACKAGES.includes(key.slice(0, key.lastIndexOf("@")))
  );
  const units = rowsAndBullets(readFileSync(join(packageDir, "docs", "upstream.md"), "utf8"));
  const problems: string[] = [];
  for (const key of keys) {
    const named = new RegExp(`(?<![\\w@/.-])${escapeRegExp(key)}(?![\\w-]|\\.\\d)`);
    const listing = units.filter((unit) => named.test(unit));
    if (listing.length === 0) {
      problems.push(`${key}: no table row or bullet of docs/upstream.md names it`);
      continue;
    }
    const paths = [
      ...new Set(
        listing.flatMap((unit) =>
          [...unit.matchAll(/(?<![\w./-])((?:src\/)?tests\/[\w./-]+?\.test\.ts)/g)].map(
            (match) => match[1]
          )
        )
      ),
    ];
    if (paths.length === 0) {
      problems.push(`${key}: the docs/upstream.md row naming it names no tests/….test.ts file`);
    }
    for (const path of paths.filter((path) => !existsSync(join(packageDir, path)))) {
      problems.push(`${key}: docs/upstream.md names ${path}, which does not exist`);
    }
  }
  expect(
    problems,
    `docs/upstream.md does not name the rows that hold ${problems.length} editor and parser patches`
  ).toEqual([]);
});

test("@milkdown/preset-gfm alignment uses data-proof-text-align without inline style and round-trips through DOMParser", async () => {
  const { parseMarkdown, schema } = await createHeadlessProof();
  const doc = parseMarkdown("| a | b |\n| ---: | --- |\n| c | d |\n");
  await withDomWindow((window) =>
    withHTMLElementGlobal(() => {
      const document = window.document as unknown as Document;
      const drawn = document.createElement("div");
      drawn.appendChild(
        DOMSerializer.fromSchema(schema).serializeFragment(doc.content, { document })
      );
      const header = drawn.querySelector("th");
      // An inline style is what a strict style-src policy refuses, so the alignment is a data
      // attribute the stylesheet reads.
      expect(header?.getAttribute("data-proof-text-align")).toBe("right");
      expect(header?.getAttribute("style")).toBeNull();

      const alignments: unknown[] = [];
      DOMParser.fromSchema(schema)
        .parse(drawn)
        .descendants((node) => {
          if (node.type.name === "table_header") alignments.push(node.attrs.alignment);
          return true;
        });
      expect(alignments).toEqual(["right", "left"]);
    })
  );
});

test("@milkdown/preset-gfm tablePasteRule preserves a pasted table whose last row is empty", async () => {
  await withMarksEditor("Intro end.\n", ({ view }) => {
    placeCaret(view, 1 + "Intro".length);
    withHTMLElementGlobal(() =>
      pasteHtml(view, "<table><tr><th>a</th><th>b</th></tr><tr></tr></table>", "a\tb")
    );

    // Counted in the last row, the empty one, the table has no columns, and the paste rule puts an
    // empty paragraph in its place.
    expect(tableRows(view.state.doc)[0]).toEqual(["table_header:a", "table_header:b"]);
  });
});

test("prosemirror-tables fixTables fills an empty table_header_row with table_header nodes in one pass", async () => {
  const { schema } = await createHeadlessProof();
  const { paragraph, table, table_cell, table_header_row, table_row } = schema.nodes;
  const cell = (text: string) => table_cell.create(null, paragraph.create(null, schema.text(text)));
  const state = EditorState.create({
    schema,
    doc: schema.topNodeType.create(
      null,
      table.create(null, [
        table_header_row.create(),
        table_row.create(null, [cell("a"), cell("b")]),
      ])
    ),
  });

  // One call, never the plugin's appendTransaction: without the patch, the body cells it puts in
  // the header row are fitted into a row of their own, the header row stays empty, and the plugin
  // calls it again, forever (tests/paste-matrix-cases.ts).
  let fixed: Transaction | undefined;
  expect(() => {
    fixed = fixTables(state);
  }).not.toThrow();
  expect(tableRows((fixed ? state.apply(fixed) : state).doc)).toEqual([
    ["table_header:", "table_header:"],
    ["table_cell:a", "table_cell:b"],
  ]);
});

test("prosemirror-tables cellsInRect skips a slot no cell fills, so a cell selection across a short row holds no row as a cell", async () => {
  // The headless engine reads the short row `| x |` as its one cell, so the grid's slot after `x`,
  // between `h2` and `b`, is no cell's, and the table's map holds it as 0.
  const { parseMarkdown } = await createHeadlessProof();
  const doc = parseMarkdown("| h1 | h2 |\n| --- | --- |\n| x |\n| a | b |\n");
  const cellBefore = (text: string) => {
    let at: number | undefined;
    doc.descendants((node, pos) => {
      const isCell = node.type.name === "table_cell" || node.type.name === "table_header";
      if (at === undefined && isCell && node.textContent === text) at = pos;
      return at === undefined;
    });
    if (at === undefined) throw new Error(`the table holds no cell ${text}`);
    return doc.resolve(at);
  };

  // The cell selection a drag from `h2` to `b` makes: the rectangle of the second column.
  const selection = new CellSelection(cellBefore("h2"), cellBefore("b"));
  const cells: string[] = [];
  selection.forEachCell((cell) => {
    cells.push(`${cell.type.name}:${cell.textContent}`);
  });
  // Without the patch the 0 reads as the cell at offset 0, which is the header row: `h1h2`.
  expect(cells).toEqual(["table_header:h2", "table_cell:b"]);
});
