import { expect, test } from "bun:test";
import type { Node as ProseMirrorNode } from "@milkdown/kit/prose/model";
import { TextSelection } from "@milkdown/kit/prose/state";
import { Transform } from "@milkdown/kit/prose/transform";

import { createHeadlessProof } from "../src/lib-headless";
import { withMarksEditor } from "./marks-editor";

type Json = { readonly attrs?: Readonly<Record<string, unknown>>; readonly content?: Json[] };
// The editor's Enter and Tab make tight lists.
const tight = ({ attrs, content, ...rest }: Json): Json => ({
  ...rest,
  ...(attrs === undefined
    ? {}
    : { attrs: "spread" in attrs ? { ...attrs, spread: false } : attrs }),
  ...(content === undefined ? {} : { content: content.map(tight) }),
});

/** A list item as a test compares it: its own words (its first paragraph's text, "" when it opens
 *  with none), its checked state, the kinds of its blocks, and its sub-items. */
interface Item {
  readonly words: string;
  readonly checked: boolean | null;
  readonly blocks: readonly string[];
  readonly items: readonly Item[];
}

/** The list items of `node` in document order, each holding its sub-items; a quote around a list
 *  adds no level. */
function itemTree(node: ProseMirrorNode): Item[] {
  const items: Item[] = [];
  node.forEach((child) => {
    if (child.type.name !== "list_item") {
      items.push(...itemTree(child));
      return;
    }
    const first = child.firstChild;
    items.push({
      words: first?.type.name === "paragraph" ? first.textContent : "",
      checked: child.attrs.checked as boolean | null,
      blocks: child.content.content.map((block) => block.type.name),
      items: itemTree(child),
    });
  });
  return items;
}

/** `doc` with `words` deleted from the task item they open, so that item holds an empty paragraph
 *  first, and the item tree that document must reopen with. */
function emptyTask(doc: ProseMirrorNode, words: string): readonly [ProseMirrorNode, Item[]] {
  let at = -1;
  doc.descendants((node, pos) => {
    if (node.isText && node.text === words) at = pos;
  });
  const item = doc.resolve(at).before(-1);
  const emptied = new Transform(doc).delete(at, at + words.length).doc;
  // No Markdown reads an empty task back as a task, so the item reopens as a plain item.
  return [emptied, itemTree(new Transform(emptied).setNodeAttribute(item, "checked", null).doc)];
}

for (const [markdown, emptyMarker] of [
  ["- Before\n- Target\n", /Target\n[-*+][ \t]*\n?$/],
  ["9. Before\n10. Target\n", /Target\n\d+\.[ \t]*\n?$/],
  // Native Enter creates a plain empty list item after a task.
  ["- [ ] Before\n- [ ] Target\n", /Target\n[-*+][ \t]*\n?$/],
] as const) {
  test(`an empty item survives serialization: ${JSON.stringify(markdown)}`, async () => {
    await withMarksEditor(
      markdown,
      async ({ handle, press, view }) => {
        let caret = 0;
        view.state.doc.descendants((node, pos) => {
          if (node.isText && node.text?.includes("Target"))
            caret = pos + node.text.indexOf("Target") + "Target".length;
        });
        view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, caret)));
        view.dom.focus();
        press("Enter");
        const saved = handle.getMarkdown();
        expect(saved).toMatch(emptyMarker);
        expect(saved).not.toContain("<br");
        const engine = await createHeadlessProof();
        const reopened = engine.parseMarkdown(saved);
        const list = reopened.firstChild;
        expect(list?.type.name).toMatch(/^(bullet|ordered)_list$/);
        expect(list?.lastChild?.firstChild?.content.size).toBe(0);
        expect(list?.lastChild?.textContent).toBe("");
        expect(engine.serializeMarkdown(reopened)).not.toContain("<br");
      },
      { proofMarks: false }
    );
  });
}

// A tight list writes an item's words and its sublist on consecutive lines. CommonMark lets no empty
// item interrupt a paragraph, so a nested empty item's bare marker there would read back as more of
// the parent's words, or under `-` as a setext underline that makes them a heading.
// A task's empty item writes no box, so it is a bare marker too.
for (const markdown of ["- Parent\n", "* Parent\n", "1. Parent\n", "- [ ] Parent\n"]) {
  test(`a nested empty item survives serialization: ${JSON.stringify(markdown)}`, async () => {
    const engine = await createHeadlessProof();
    const expectNestedEmptyItem = (saved: string) => {
      expect(saved).not.toContain("<br");
      const reopened = engine.parseMarkdown(saved);
      expect(reopened.childCount).toBe(1);
      expect(reopened.firstChild?.type.name).toMatch(/^(bullet|ordered)_list$/);
      expect(reopened.firstChild?.childCount).toBe(1);
      const parent = reopened.firstChild?.firstChild;
      expect(parent?.childCount).toBe(2);
      expect(parent?.firstChild?.type.name).toBe("paragraph");
      expect(parent?.firstChild?.textContent).toBe("Parent");
      const sublist = parent?.lastChild;
      expect(sublist?.type.name).toMatch(/^(bullet|ordered)_list$/);
      expect(sublist?.childCount).toBe(1);
      expect(sublist?.firstChild?.textContent).toBe("");
    };
    await withMarksEditor(
      markdown,
      ({ handle, press, view }) => {
        let caret = 0;
        view.state.doc.descendants((node, pos) => {
          if (node.isText && node.text === "Parent") caret = pos + node.text.length;
        });
        view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, caret)));
        view.dom.focus();
        press("Enter");
        press("Tab");
        // The live editor's writer, then the headless engine's.
        expectNestedEmptyItem(handle.getMarkdown());
        const doc = engine.schema.nodeFromJSON(view.state.doc.toJSON());
        expectNestedEmptyItem(engine.serializeMarkdown(doc));
      },
      { proofMarks: false }
    );
  });
}

for (const [markdown, written] of [
  ["- Parent\n  - Child\n", /^[-*+] Parent\n[ \t]+[-*+] Child\n$/],
  ["- Parent\n  1. Child\n", /^[-*+] Parent\n[ \t]+1\. Child\n$/],
] as const) {
  test(`a sublist that opens with words stays on the line after its parent's words: ${JSON.stringify(markdown)}`, async () => {
    const engine = await createHeadlessProof();
    const saved = engine.serializeMarkdown(engine.parseMarkdown(markdown));
    expect(saved).toMatch(written);
  });
}

// An ordered list starting past 1 interrupts no paragraph, so a tight item's words and such a
// sublist on consecutive lines would read back as one paragraph holding both.
test("an ordered sublist starting past 1 reads back under its parent's words", async () => {
  const engine = await createHeadlessProof();
  const read = engine.parseMarkdown("- Parent\n\n  2. Child\n");
  const doc = engine.schema.nodeFromJSON(tight(read.toJSON() as Json));
  const reopened = engine.parseMarkdown(engine.serializeMarkdown(doc));
  expect(itemTree(reopened)).toEqual(itemTree(doc));
  // The one fact `itemTree` leaves out: the sublist keeps its start number.
  expect(reopened.firstChild?.firstChild?.lastChild?.attrs.order).toBe(2);
});

// When Tab moves an item into an empty sub-item of an item with words, the sub-item holds an empty
// paragraph and then a sublist. The first eight rows are that shape as the Go renderer writes it:
// under words and under an empty item, in a bullet, an ordered, a task and a quoted list. In the
// next three rows, the empty sub-item's sublist opens with an empty item. In the next row, it is an
// ordered list starting at 2, which interrupts no paragraph. In the last two rows, a task item's
// words `X` are deleted after the parse, so the task holds an empty paragraph and then a sublist.
// Each writer must write the tight document so that it reopens with the same items at every level:
// each item keeps its blocks, and the parent's words do not change. A row whose empty sub-item
// writes its sublist's first line on its marker's line gives the exact Markdown both writers write
// (`written`): the form the Go renderer writes, with `*` for its `-` bullets.
const emptySubItemRows: readonly (readonly [
  markdown: string,
  written?: string,
  emptiedTask?: string,
])[] = [
  ["- P\n  - - B\n", "* P\n  * * B\n"],
  ["1. P\n   1. 1. B\n", "1. P\n   1. 1. B\n"],
  ["- [ ] P\n  - - B\n", "* [ ] P\n  * * B\n"],
  ["> - P\n>   - - B\n", "> * P\n>   * * B\n"],
  ["- A\n- - - B\n", "* A\n* * * B\n"],
  ["1. A\n2. 1. 1. B\n", "1. A\n2. 1. 1. B\n"],
  ["- [ ] A\n- - - B\n", "* [ ] A\n* * * B\n"],
  ["> - A\n> - - - B\n", "> * A\n> * * * B\n"],
  ["- P\n\n  -\n    -\n"],
  ["- P\n\n  -\n    1.\n"],
  ["- P\n\n  -\n    -\n      - B\n"],
  ["- P\n\n  -\n    2. B\n"],
  ["- [ ] P\n\n  - [ ] X\n\n    - B\n", "* [ ] P\n  * * B\n", "X"],
  ["- [ ] P\n- [ ] X\n\n  - B\n", "* [ ] P\n* * B\n", "X"],
];
for (const [markdown, written, emptied] of emptySubItemRows) {
  const deleted = emptied === undefined ? "" : ` with ${JSON.stringify(emptied)} deleted`;
  test(`what an empty sub-item holds reopens under it: ${JSON.stringify(markdown)}${deleted}`, async () => {
    const engine = await createHeadlessProof();
    const read = engine.schema.nodeFromJSON(tight(engine.parseMarkdown(markdown).toJSON() as Json));
    const [doc, items] =
      emptied === undefined ? ([read, itemTree(read)] as const) : emptyTask(read, emptied);
    // The headless engine's writer, then the live editor's.
    const saved = engine.serializeMarkdown(doc);
    if (written !== undefined) expect(saved).toBe(written);
    expect(itemTree(engine.parseMarkdown(saved))).toEqual(items);
    await withMarksEditor(
      "",
      ({ handle }) => {
        handle.setDocumentJSON(doc.toJSON());
        const live = handle.getMarkdown();
        if (written !== undefined) expect(live).toBe(written);
        expect(itemTree(engine.parseMarkdown(live))).toEqual(items);
      },
      { proofMarks: false }
    );
  });
}

// An empty sub-item that holds a code block is written with a bare marker line, the code block on
// the lines after it. A bare marker interrupts no paragraph, so that line reads back as more of the
// words `a`, and the empty sub-item is lost.
test("an empty sub-item that holds a code block is written with a bare marker line", async () => {
  const engine = await createHeadlessProof();
  const read = engine.parseMarkdown("* a\n  * ```\n    x\n    ```\n* b\n");
  expect(engine.serializeMarkdown(read)).toBe("* a\n  *\n    ```\n    x\n    ```\n* b\n");
});

// An empty item whose content starts on the next line holds its sublist there with no blank line:
// CommonMark lets a list item begin with at most one blank line, so `-` then a blank line ends the
// item, and the marker after it reads back as the next item of the outer list, not as its child.
for (const markdown of [
  "- A\n-\n  -\n",
  "- A\n-\n  1.\n",
  "-\n  -\n    -\n",
  "> - A\n> -\n>   -\n",
]) {
  test(`a sublist under an empty item stays nested: ${JSON.stringify(markdown)}`, async () => {
    const engine = await createHeadlessProof();
    // Node types and text alone: each parse draws new block ids.
    type Shape = { readonly type: string; readonly text?: string; readonly content?: Shape[] };
    const strip = ({ type, text, content }: Shape): Shape => ({
      type,
      ...(text === undefined ? {} : { text }),
      ...(content === undefined ? {} : { content: content.map(strip) }),
    });
    const shape = (doc: { toJSON(): unknown }) => JSON.stringify(strip(doc.toJSON() as Shape));
    const read = engine.parseMarkdown(markdown);
    const saved = engine.serializeMarkdown(read);
    expect(shape(engine.parseMarkdown(saved))).toBe(shape(read));
    await withMarksEditor(
      markdown,
      ({ handle }) => {
        expect(shape(engine.parseMarkdown(handle.getMarkdown()))).toBe(shape(read));
      },
      { proofMarks: false }
    );
  });
}

test("authored HTML inside a list is not stripped", async () => {
  await withMarksEditor("- Authored <br /> text\n- Target\n", ({ handle }) => {
    expect(handle.getMarkdown()).toContain("Authored <br /> text");
  });
});
