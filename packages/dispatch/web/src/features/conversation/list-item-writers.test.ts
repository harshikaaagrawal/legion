import { expect, test } from "bun:test";
import type { ProseMirrorNode } from "@legion/proof-editor/display";
import { createHeadlessProof } from "@legion/proof-editor/headless";
import { fromMarkdown } from "mdast-util-from-markdown";
import { gfmTaskListItemFromMarkdown } from "mdast-util-gfm-task-list-item";
import { gfmTaskListItem } from "micromark-extension-gfm-task-list-item";

import { itemWords, type MarkdownNode } from "../../__tests__/markdown-list-items";
import { listTabEdit } from "./textarea-list-tab";

/** List items in order, each with its own words (its first paragraph's text, "" when it opens with
 *  none) and its sub-items. */
type Tree = readonly (readonly [string, Tree])[];

/** A Proof document's JSON, as far as this test reads and changes it. */
interface Json {
  type: string;
  text?: string;
  content?: Json[];
}

const engine = createHeadlessProof();

/** The item tree CommonMark reads in `markdown`; a task's box is no words. */
function markdownTree(markdown: string): Tree {
  const items = (node: MarkdownNode): Tree =>
    (node.children ?? []).flatMap(
      (child): Tree =>
        child.type === "listItem" ? [[itemWords(child), items(child)]] : items(child)
    );
  return items(
    fromMarkdown(markdown, {
      extensions: [gfmTaskListItem()],
      mdastExtensions: [gfmTaskListItemFromMarkdown()],
    })
  );
}

/** The item tree of a Proof document; a task's box is an attribute, so no words either. */
function proofTree(node: ProseMirrorNode): Tree {
  const items: (readonly [string, Tree])[] = [];
  node.forEach((child) => {
    if (child.type.name !== "list_item") items.push(...proofTree(child));
    else {
      const first = child.firstChild;
      items.push([first?.type.name === "paragraph" ? first.textContent : "", proofTree(child)]);
    }
  });
  return items;
}

/** `tree` with the caret mark in its words replaced by `typed`. */
function typedTree(tree: Tree, typed: string): Tree {
  return tree.map(([words, items]) => [words.replaceAll("|", typed), typedTree(items, typed)]);
}

/** The last list item in document order: the deepest item at the document's end. */
function lastItem(node: Json): Json | undefined {
  for (const child of [...(node.content ?? [])].reverse()) {
    const item = lastItem(child);
    if (item !== undefined) return item;
  }
  return node.type === "list_item" ? node : undefined;
}

// Tab nests the item the caret ends, and each writing box keeps Markdown that CommonMark reads
// with that nesting: the textarea's text, and the Markdown the Proof engine writes for that
// document. The Proof editor must also reopen what it saved with the same nesting. A bare marker
// under words is no list item to CommonMark until something is typed in it, so the textarea's
// text is read after the person types `T` in the nested item. The Proof editor saves an empty
// item without that typing, so its half removes the `T` before it saves.
for (const [before, tree] of [
  ["- A\n- B|", [["A", [["B|", []]]]]],
  ["- A\n- |", [["A", [["|", []]]]]],
  [
    "- A\n-\n- B|",
    [
      ["A", []],
      ["", [["B|", []]]],
    ],
  ],
  [
    "- A\n-\n- |",
    [
      ["A", []],
      ["", [["|", []]]],
    ],
  ],
  ["1. A\n2. B|", [["A", [["B|", []]]]]],
  ["1. A\n2. |", [["A", [["|", []]]]]],
  [
    "1. A\n2.\n3. B|",
    [
      ["A", []],
      ["", [["B|", []]]],
    ],
  ],
  [
    "1. A\n2.\n3. |",
    [
      ["A", []],
      ["", [["|", []]]],
    ],
  ],
  ["- [ ] A\n- [ ] B|", [["A", [["B|", []]]]]],
  ["- [ ] A\n- |", [["A", [["|", []]]]]],
  [
    "- [ ] A\n-\n- [ ] B|",
    [
      ["A", []],
      ["", [["B|", []]]],
    ],
  ],
  [
    "- [ ] A\n-\n- |",
    [
      ["A", []],
      ["", [["|", []]]],
    ],
  ],
  ["> - A\n> - B|", [["A", [["B|", []]]]]],
  ["> - A\n> - |", [["A", [["|", []]]]]],
  [
    "> - A\n> -\n> - B|",
    [
      ["A", []],
      ["", [["B|", []]]],
    ],
  ],
  [
    "> - A\n> -\n> - |",
    [
      ["A", []],
      ["", [["|", []]]],
    ],
  ],
  ["-\n  -\n  - |", [["", [["", [["|", []]]]]]]],
] satisfies readonly (readonly [string, Tree])[]) {
  test(`the textarea's Tab nests the last item, and the Proof engine saves and reopens that nesting: ${JSON.stringify(before)}`, async () => {
    const caret = before.indexOf("|");
    const text = before.replaceAll("|", "");
    const edit = listTabEdit(text, caret, false);
    expect(edit).toBeDefined();
    if (edit === undefined) throw new Error("No list edit");
    const typed = `${text.slice(0, edit.start)}${edit.replacement}${text.slice(edit.end)}T`;
    expect(markdownTree(typed)).toEqual(typedTree(tree, "T"));

    const proof = await engine;
    const json = proof.parseMarkdown(typed).toJSON() as Json;
    const words = lastItem(json)?.content?.[0]?.content ?? [];
    const last = words.at(-1);
    expect(last?.text?.endsWith("T")).toBe(true);
    if (last?.text === undefined) throw new Error("No typed text");
    last.text = last.text.slice(0, -1);
    if (last.text === "") words.pop();
    const saved = proof.serializeMarkdown(proof.schema.nodeFromJSON(json));
    const untyped = typedTree(tree, "");
    expect(markdownTree(saved)).toEqual(untyped);
    expect(proofTree(proof.parseMarkdown(saved))).toEqual(untyped);
  });
}
