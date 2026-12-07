import { expect, setSystemTime, test } from "bun:test";
import type { Node } from "@milkdown/kit/prose/model";
import { TextSelection } from "@milkdown/kit/prose/state";
import type { EditorView } from "@milkdown/kit/prose/view";

import { pressKey, typeText, withMarksEditor } from "./marks-editor";
import { placeCaret } from "./paste";
import { type Room, SHARED_UNDO, withTwoEditors } from "./two-editors";

/** A numbered, a bullet and a task list, each with a nested item above `Target`. */
const LISTS = [
  "9. Parent\n   1. Child\n10. Target\n",
  "- Parent\n  - Child\n- Target\n",
  "- [ ] Parent\n  - [x] Child\n- [ ] Target\n",
];

for (const markdown of LISTS) {
  test(`one undo restores an imported list after each list key: ${JSON.stringify(markdown)}`, async () => {
    await withMarksEditor(
      "",
      ({ handle, press, view }) => {
        // Priority descriptions import their Markdown into an already constructed empty editor.
        handle.setMarkdown(markdown);
        let caret = 0;
        view.state.doc.descendants((node, pos) => {
          if (node.isText && node.text?.includes("Target"))
            caret = pos + node.text.indexOf("Target") + 3;
        });
        view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, caret)));
        view.dom.focus();
        const before = view.state.doc.toJSON();
        press("Tab");
        const nested = view.state.doc.toJSON();
        expect(nested).not.toEqual(before);
        press("Shift-Tab");
        expect(view.state.doc.toJSON()).toEqual(before);
        press("Mod-z");
        expect(view.state.doc.toJSON()).toEqual(nested);
        press("Mod-z");
        expect(view.state.doc.toJSON()).toEqual(before);
      },
      { proofMarks: false }
    );
  });
}

for (const markdown of LISTS) {
  test(`shared undo takes back one list key at a time: ${JSON.stringify(markdown)}`, async () => {
    await withMarksEditor(
      markdown,
      ({ press, view }) => {
        // A document's editor undoes through Yjs, whose manager groups edits made within its
        // capture timeout unless the list key closes the step (../src/shared-undo.ts).
        let caret = 0;
        view.state.doc.descendants((node, pos) => {
          if (node.isText && node.text?.includes("Target"))
            caret = pos + node.text.indexOf("Target") + 3;
        });
        view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, caret)));
        view.dom.focus();
        const before = view.state.doc.toJSON();
        press("Tab");
        const nested = view.state.doc.toJSON();
        expect(nested).not.toEqual(before);
        press("Mod-z");
        expect(view.state.doc.toJSON()).toEqual(before);
        press("Tab");
        press("Shift-Tab");
        expect(view.state.doc.toJSON()).toEqual(before);
        press("Mod-z");
        expect(view.state.doc.toJSON()).toEqual(nested);
        // The undo puts the caret back where the outdent found it, so the next key moves Target.
        expect(view.state.selection.$anchor.parent.textContent).toBe("Target");
        expect(view.state.selection.$anchor.parentOffset).toBe(3);
        press("Shift-Tab");
        expect(view.state.doc.toJSON()).toEqual(before);
      },
      { proofMarks: false, undo: "shared" }
    );
  });
}

test("Shift+Tab restarts an adopted ordered list and one undo restores the document", async () => {
  const markdown = "- First item\n\n  7. Before\n  8. Lift me\n  9. Stay nested\n\n- Last item\n";
  await withMarksEditor(
    "",
    ({ handle, press, view }) => {
      handle.setMarkdown(markdown);
      let caret = 0;
      view.state.doc.descendants((node, pos) => {
        if (node.isText && node.text?.includes("Lift me"))
          caret = pos + node.text.indexOf("Lift me") + 3;
      });
      view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, caret)));
      view.dom.focus();
      const before = view.state.doc.toJSON();
      press("Shift-Tab");

      const list = view.state.doc.firstChild;
      expect(list?.type.name).toBe("bullet_list");
      expect(list?.childCount).toBe(3);
      expect(list?.firstChild?.firstChild?.textContent).toBe("First item");
      const original = list?.firstChild?.lastChild;
      expect(original?.type.name).toBe("ordered_list");
      expect(original?.attrs.order).toBe(7);
      expect(original?.textContent).toBe("Before");
      const lifted = list?.child(1);
      expect(lifted?.firstChild?.textContent).toBe("Lift me");
      const adopted = lifted?.lastChild;
      expect(adopted?.type.name).toBe("ordered_list");
      expect(adopted?.attrs.order).toBe(1);
      expect(adopted?.textContent).toBe("Stay nested");
      expect(list?.lastChild?.textContent).toBe("Last item");
      expect(view.state.selection.$anchor.parent.textContent).toBe("Lift me");
      expect(view.state.selection.$anchor.parentOffset).toBe(3);
      expect(view.state.selection.empty).toBe(true);

      press("Mod-z");
      expect(view.state.doc.toJSON()).toEqual(before);
      expect(view.state.selection.from).toBe(caret);
      expect(view.state.selection.empty).toBe(true);
    },
    { proofMarks: false }
  );
});

/** A list item's words, and the words of the item it is nested under (null at the first level). */
type Item = [words: string, parent: string | null];

function itemsOf(doc: Node): Item[] {
  const items: Item[] = [];
  const walk = (node: Node, parent: string | null): void => {
    node.forEach((child) => {
      if (child.type.name === "list_item") {
        const words = child.firstChild?.textContent ?? "";
        items.push([words, parent]);
        walk(child, words);
      } else {
        walk(child, parent);
      }
    });
  };
  walk(doc, null);
  return items;
}

function placeAfter(view: EditorView, word: string): void {
  let caret = -1;
  view.state.doc.descendants((node, pos) => {
    if (node.isText && node.text === word) caret = pos + word.length;
  });
  view.dom.focus();
  placeCaret(view, caret);
}

/**
 * One shared Undo by the reader; the peer then shows the same items, and the reader's caret sits
 * at `caret`: the words of the paragraph that holds its anchor, and its offset in them.
 */
function undoTo(
  { alice, bob, sync }: Room,
  expected: Item[],
  caret: [words: string, offset: number]
): void {
  expect(pressKey(alice, "Mod-z").defaultPrevented).toBe(true);
  sync();
  for (const view of [alice, bob]) expect(itemsOf(view.state.doc)).toEqual(expected);
  const { $anchor } = alice.state.selection;
  expect([$anchor.parent.textContent, $anchor.parentOffset]).toEqual(caret);
}

for (const spaced of [false, true]) {
  test(`shared Undo reverses Tab and Shift-Tab one key at a time, pressed ${spaced ? "further apart than Yjs's capture time" : "at once"}`, async () => {
    const before: Item[] = [
      ["A", null],
      ["B", "A"],
      ["C", null],
      ["D", null],
    ];
    const nested: Item[] = [
      ["A", null],
      ["B", "A"],
      ["C", null],
      ["D", "C"],
    ];
    await withTwoEditors(
      "- A\n  - B\n- C\n- D\n",
      (room) => {
        const { alice } = room;
        placeAfter(alice, "D");
        expect(pressKey(alice, "Tab").defaultPrevented).toBe(true);
        expect(itemsOf(alice.state.doc)).toEqual(nested);
        // Yjs groups the reader's edits within 500 ms into one step unless something closes it.
        if (spaced) setSystemTime(Date.now() + 1000);
        try {
          expect(pressKey(alice, "Shift-Tab").defaultPrevented).toBe(true);
          expect(itemsOf(alice.state.doc)).toEqual(before);
          undoTo(room, nested, ["D", 1]);
          undoTo(room, before, ["D", 1]);
        } finally {
          setSystemTime();
        }
      },
      SHARED_UNDO
    );
  });
}

test("shared Undo reverses Tab pressed right after typing and keeps the typing", async () => {
  await withTwoEditors(
    "- A\n- B\n",
    (room) => {
      const { alice } = room;
      placeAfter(alice, "B");
      typeText(alice, "x");
      expect(pressKey(alice, "Tab").defaultPrevented).toBe(true);
      expect(itemsOf(alice.state.doc)).toEqual([
        ["A", null],
        ["Bx", "A"],
      ]);
      undoTo(
        room,
        [
          ["A", null],
          ["Bx", null],
        ],
        ["Bx", 2]
      );
      undoTo(
        room,
        [
          ["A", null],
          ["B", null],
        ],
        ["B", 1]
      );
    },
    SHARED_UNDO
  );
});

test("shared Undo reverses typing right after Tab before the Tab", async () => {
  await withTwoEditors(
    "- A\n- B\n",
    (room) => {
      const { alice } = room;
      placeAfter(alice, "B");
      expect(pressKey(alice, "Tab").defaultPrevented).toBe(true);
      typeText(alice, "x");
      expect(itemsOf(alice.state.doc)).toEqual([
        ["A", null],
        ["Bx", "A"],
      ]);
      undoTo(
        room,
        [
          ["A", null],
          ["B", "A"],
        ],
        ["B", 1]
      );
      undoTo(
        room,
        [
          ["A", null],
          ["B", null],
        ],
        ["B", 1]
      );
    },
    SHARED_UNDO
  );
});
