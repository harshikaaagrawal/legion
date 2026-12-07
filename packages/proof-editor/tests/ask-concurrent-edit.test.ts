/**
 * An ask two collaborators' concurrent edits leave off its `paragraph+ bullet_list?` rule (here
 * a second option list) stays in every editor and in the shared Yjs document, where y-prosemirror
 * used to delete it, with all its text, the moment its `createChecked` threw (sjawhar/legion#2433). Local
 * edits on it still hold to the rule, and every other check y-prosemirror relies on is as before.
 */

import { expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { pendingPictureAddress } from "@legion/contracts";
import { Fragment, type Node as ProseMirrorNode, Slice } from "@milkdown/kit/prose/model";
import { TextSelection, type Transaction } from "@milkdown/kit/prose/state";
import type { EditorView } from "@milkdown/kit/prose/view";
import * as Y from "yjs";
import { PENDING_PICTURE_SETTLE_META } from "../src/file-insertion";
import { BLOCK_ID_ATTR } from "../src/lib-headless.js";
import { serverBlockSchema as blockSchema, blocks } from "./block-schema-fixture";
import { typeText, withMarksEditor } from "./marks-editor";
import { SHARED_UNDO, withTwoEditors } from "./two-editors";

const ASK_DOC = "Intro\n\n:::ask{#a1}\nWhich one?\n\n- Option A\n- After\n:::\n";
/** Every word of `ASK_DOC` and of the list a collaborator adds to its ask. */
const WORDS = ["Intro", "Which one?", "Option A", "After", "Option B"];

function askOf(doc: ProseMirrorNode): ProseMirrorNode | undefined {
  let ask: ProseMirrorNode | undefined;
  doc.descendants((node) => {
    if (node.type.name === "ask") ask = node;
    return ask === undefined;
  });
  return ask;
}

function requireAsk(doc: ProseMirrorNode): ProseMirrorNode {
  const ask = askOf(doc);
  if (ask === undefined) throw new Error("the ask is gone");
  return ask;
}

function textblockStart(doc: ProseMirrorNode, text: string): number {
  let at = -1;
  doc.descendants((node, pos) => {
    if (at === -1 && node.isTextblock && node.textContent === text) at = pos + 1;
    return at === -1;
  });
  if (at === -1) throw new Error(`no text block reads ${JSON.stringify(text)}`);
  return at;
}

function yAskOf(ydoc: Y.Doc): Y.XmlElement | undefined {
  return ydoc
    .getXmlFragment("prosemirror")
    .toArray()
    .find(
      (child): child is Y.XmlElement => child instanceof Y.XmlElement && child.nodeName === "ask"
    );
}

function requireYAsk(ydoc: Y.Doc): Y.XmlElement {
  const ask = yAskOf(ydoc);
  if (ask === undefined) throw new Error("the Yjs document holds no ask");
  return ask;
}

function yAskChildren(ydoc: Y.Doc): string[] {
  return requireYAsk(ydoc)
    .toArray()
    .map((child) => (child instanceof Y.XmlElement ? child.nodeName : "#text"));
}

function peerOf(ydoc: Y.Doc): Y.Doc {
  const peer = new Y.Doc();
  Y.applyUpdate(peer, Y.encodeStateAsUpdate(ydoc));
  return peer;
}

function deliver(peer: Y.Doc, ydoc: Y.Doc): void {
  Y.applyUpdate(ydoc, Y.encodeStateAsUpdate(peer, Y.encodeStateVector(ydoc)));
}

function childElement(element: Y.XmlElement, index: number): Y.XmlElement {
  const child = element.get(index);
  if (!(child instanceof Y.XmlElement))
    throw new Error(`child ${index} of ${element.nodeName} is not an element`);
  return child;
}

/**
 * A one-item bullet list reading `text`, as y-prosemirror stores one: an element per node, each
 * carrying its node's attributes, copied from the ask's own list `template`, with a fresh block
 * id when `ids` and none otherwise.
 */
function yBulletList(template: Y.XmlElement, text: string, ids: boolean): Y.XmlElement {
  const copy = (source: Y.XmlElement, child: Y.XmlElement | Y.XmlText): Y.XmlElement => {
    const element = new Y.XmlElement(source.nodeName);
    for (const [key, value] of Object.entries(source.getAttributes())) {
      if (key !== BLOCK_ID_ATTR && value !== undefined) element.setAttribute(key, value);
    }
    if (ids) element.setAttribute(BLOCK_ID_ATTR, crypto.randomUUID());
    element.insert(0, [child]);
    return element;
  };
  const item = childElement(template, 0);
  const paragraph = childElement(item, 0);
  return copy(template, copy(item, copy(paragraph, new Y.XmlText(text))));
}

function peerAppendsList(ydoc: Y.Doc, ids: boolean, text = "Option B"): void {
  const peer = peerOf(ydoc);
  const ask = requireYAsk(peer);
  ask.insert(ask.length, [yBulletList(childElement(ask, 1), text, ids)]);
  deliver(peer, ydoc);
}

function expectEveryWord(view: EditorView, ydoc: Y.Doc): void {
  const yText = ydoc.getXmlFragment("prosemirror").toString();
  for (const word of WORDS) {
    expect(view.state.doc.textContent).toContain(word);
    expect(yText).toContain(word);
  }
}

function expectTwoListAsk(view: EditorView, ydoc: Y.Doc): ProseMirrorNode {
  const ask = requireAsk(view.state.doc);
  expect(blocks(ask)).toEqual([
    ["paragraph", "Which one?"],
    ["bullet_list", "Option AAfter"],
    ["bullet_list", "Option B"],
  ]);
  expect(yAskChildren(ydoc)).toEqual(["paragraph", "bullet_list", "bullet_list"]);
  expectEveryWord(view, ydoc);
  return ask;
}

test("an ask a collaborator gives a second option list survives in the view and in Yjs", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ view, ydoc }) => {
      expect(askOf(view.state.doc)).toBeDefined();
      peerAppendsList(ydoc, true);
      expectTwoListAsk(view, ydoc);
    },
    { blockSchema }
  );
});

// A deliberate behaviour change, not a test weakened to pass: the block-id plugin now stamps
// only inside the ranges a local edit changed, so a block a collaborator wrote - here a second
// option list with no block id - is left exactly as it arrived by an edit that never touched it.
// Its id is the collaborator's to mint or the server's to settle; this editor no longer writes
// one into the shared document on the strength of an edit elsewhere. What this file is about
// holds either way: the ask keeps both lists and every word, in the view and in Yjs.
test("a collaborator's second option list without block ids keeps none through a local edit elsewhere", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ view, ydoc }) => {
      peerAppendsList(ydoc, false);
      const before = expectTwoListAsk(view, ydoc);
      expect(before.child(2).attrs[BLOCK_ID_ATTR]).toBeFalsy();
      const introEnd = textblockStart(view.state.doc, "Intro") + "Intro".length;
      expect(() => view.dispatch(view.state.tr.insertText("!", introEnd))).not.toThrow();
      const ask = expectTwoListAsk(view, ydoc);
      expect(ask.child(2).attrs[BLOCK_ID_ATTR]).toBeFalsy();
      expect(childElement(requireYAsk(ydoc), 2).getAttribute(BLOCK_ID_ATTR)).toBeFalsy();
    },
    { blockSchema }
  );
});

test("edits on an ask holding two option lists keep every word and join the lists back into one", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ press, view, ydoc }) => {
      peerAppendsList(ydoc, true);
      expectTwoListAsk(view, ydoc);

      const questionEnd = textblockStart(view.state.doc, "Which one?") + "Which one?".length;
      view.dispatch(view.state.tr.insertText(" Pick", questionEnd));
      expect(blocks(requireAsk(view.state.doc))[0]).toEqual(["paragraph", "Which one? Pick"]);
      expectEveryWord(view, ydoc);

      const strong = view.state.schema.marks.strong;
      const from = textblockStart(view.state.doc, "Option A");
      const to = textblockStart(view.state.doc, "Option B") + "Option B".length;
      view.dispatch(view.state.tr.addMark(from, to, strong.create()));
      expect(view.state.doc.rangeHasMark(from, from + "Option A".length, strong)).toBe(true);
      expect(view.state.doc.rangeHasMark(to - "Option B".length, to, strong)).toBe(true);
      expectEveryWord(view, ydoc);

      const secondList = textblockStart(view.state.doc, "Option B");
      view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, secondList)));
      press("Backspace");
      const ask = requireAsk(view.state.doc);
      expect(blocks(ask)).toEqual([
        ["paragraph", "Which one? Pick"],
        ["bullet_list", "Option AAfterOption B"],
      ]);
      expect(ask.type.contentMatch.matchFragment(ask.content)?.validEnd).toBe(true);
      expect(yAskChildren(ydoc)).toEqual(["paragraph", "bullet_list"]);
      expectEveryWord(view, ydoc);
    },
    { blockSchema }
  );
});

test("Enter at the end of an option in an ask holding two option lists keeps every word", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ press, view, ydoc }) => {
      peerAppendsList(ydoc, true);
      const optionEnd = textblockStart(view.state.doc, "Option A") + "Option A".length;
      view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, optionEnd)));
      press("Enter");
      const ask = requireAsk(view.state.doc);
      expect(ask.childCount).toBe(3);
      expect(ask.child(1).childCount).toBe(3);
      expectEveryWord(view, ydoc);
    },
    { blockSchema }
  );
});

test("A19: menu keys take precedence in a two-list ask, then Enter splits a list item once", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ handle, press, view, ydoc }) => {
      peerAppendsList(ydoc, true);
      const optionEnd = textblockStart(view.state.doc, "Option A") + "Option A".length;
      view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, optionEnd)));
      press("Enter");
      expect(view.state.selection.$head.parent.content.size).toBe(0);
      view.focus();
      handle.setInsertHost({ receiveFiles() {} });
      typeText(view, "/");
      const box = view.dom.parentElement;
      const menu = box?.querySelector('[role="menu"]:not([hidden])');
      expect(menu?.textContent).toBe("Image");
      const picker = box?.querySelector<HTMLInputElement>('input[type="file"]');
      if (!picker) throw new Error("missing Image picker");
      let picks = 0;
      picker.click = () => {
        picks += 1;
      };
      const at = view.state.selection.from;
      const down = new window.KeyboardEvent("keydown", {
        key: "ArrowDown",
        cancelable: true,
      });
      expect(view.someProp("handleKeyDown", (handle) => handle(view, down))).toBe(true);
      expect(view.state.selection.from).toBe(at);
      press("Enter");
      expect(picks).toBe(1);
      expect(box?.querySelector('[role="menu"]:not([hidden])')).toBeNull();
      expect(requireAsk(view.state.doc).child(1).childCount).toBe(3);
      view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, optionEnd)));
      press("Enter");
      expect(requireAsk(view.state.doc).child(1).childCount).toBe(4);
      expectEveryWord(view, ydoc);
    },
    { blockSchema }
  );
});

test("an ask a collaborator empties of every block is still deleted", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ view, ydoc }) => {
      const peer = peerOf(ydoc);
      const ask = requireYAsk(peer);
      ask.delete(0, ask.length);
      deliver(peer, ydoc);
      expect(askOf(view.state.doc)).toBeUndefined();
      expect(yAskOf(ydoc)).toBeUndefined();
      expect(blocks(view.state.doc)).toEqual([["paragraph", "Intro"]]);
    },
    { blockSchema }
  );
});

test("a list a collaborator leaves holding a bare paragraph is still deleted", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ view, ydoc }) => {
      const peer = peerOf(ydoc);
      const paragraph = new Y.XmlElement("paragraph");
      paragraph.insert(0, [new Y.XmlText("Stray words")]);
      const list = new Y.XmlElement("bullet_list");
      list.insert(0, [paragraph]);
      peer.getXmlFragment("prosemirror").insert(1, [list]);
      deliver(peer, ydoc);
      expect(view.state.doc.textContent).not.toContain("Stray words");
      expect(ydoc.getXmlFragment("prosemirror").toString()).not.toContain("Stray words");
      expect(blocks(view.state.doc).map(([type]) => type)).toEqual(["paragraph", "ask"]);
    },
    { blockSchema }
  );
});

test("the server's block node types and the schema's typed blocks naming no parents are the live schema's block group", async () => {
  // The list pmdoc's isBlockNodeType embeds (packages/envoy/internal/dispatch/pmdoc/node.go).
  const serverBlockNodeTypes: string[] = JSON.parse(
    readFileSync(
      new URL("../../envoy/internal/dispatch/pmdoc/schema/block-node-types.json", import.meta.url),
      "utf8"
    )
  );
  await withMarksEditor(
    "",
    ({ view }) => {
      const blockGroup = Object.values(view.state.schema.nodes)
        .filter((type) => type.isInGroup("block"))
        .map((type) => type.name);
      // A typed block naming parents (a reading) is in no node group, on either side.
      const accepted = [
        ...serverBlockNodeTypes,
        ...blockSchema.types
          .filter((type) => (type.parents?.length ?? 0) === 0)
          .map((type) => type.name),
      ];
      expect(accepted.sort()).toEqual(blockGroup.sort());
    },
    { blockSchema }
  );
});

test("Enter at the end of a valid ask's question splits it as before", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ press, view }) => {
      const questionEnd = textblockStart(view.state.doc, "Which one?") + "Which one?".length;
      view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, questionEnd)));
      press("Enter");
      const ask = requireAsk(view.state.doc);
      expect(blocks(ask)).toEqual([
        ["paragraph", "Which one?"],
        ["paragraph", ""],
        ["bullet_list", "Option AAfter"],
      ]);
    },
    { blockSchema }
  );
});

test("Enter twice at the end of the second option list's option keeps the ask and every word", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ press, view, ydoc }) => {
      peerAppendsList(ydoc, true);
      const optionEnd = textblockStart(view.state.doc, "Option B") + "Option B".length;
      view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, optionEnd)));
      expect(() => press("Enter")).not.toThrow();
      expect(() => press("Enter")).not.toThrow();
      requireAsk(view.state.doc);
      expectEveryWord(view, ydoc);
    },
    { blockSchema }
  );
});

test("Backspace at the start of the first option in an ask holding two option lists keeps every word", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ press, view, ydoc }) => {
      peerAppendsList(ydoc, true);
      const optionStart = textblockStart(view.state.doc, "Option A");
      view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, optionStart)));
      expect(() => press("Backspace")).not.toThrow();
      expectEveryWord(view, ydoc);
    },
    { blockSchema }
  );
});

test("Backspace over a selection from the question into an option of a two-list ask keeps every word", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ press, view, ydoc }) => {
      peerAppendsList(ydoc, true);
      const from = textblockStart(view.state.doc, "Which one?") + "Which".length;
      const to = textblockStart(view.state.doc, "Option A") + "Opt".length;
      view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, from, to)));
      expect(() => press("Backspace")).not.toThrow();
      expectEveryWord(view, ydoc);
    },
    { blockSchema }
  );
});

/**
 * Cuts the selection as ProseMirror's cut listener does: every `handleDOMEvents.cut` first, then,
 * unless one takes the event, its own cut, which deletes the selection. Returns the event.
 */
function cutSelection(view: EditorView): ClipboardEvent {
  const cut = new window.ClipboardEvent("cut", { bubbles: true, cancelable: true });
  if (!view.someProp("handleDOMEvents", (handlers) => handlers.cut?.(view, cut))) {
    view.dispatch(view.state.tr.deleteSelection());
  }
  return cut;
}

test("typing over a selection from the question into an option of a two-list ask keeps every word", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ view, ydoc }) => {
      peerAppendsList(ydoc, true);
      const from = textblockStart(view.state.doc, "Which one?") + "Which".length;
      const to = textblockStart(view.state.doc, "Option A") + "Opt".length;
      view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, from, to)));
      expect(() => typeText(view, "x")).not.toThrow();
      expectTwoListAsk(view, ydoc);
    },
    { blockSchema }
  );
});

test("typing at a caret in a two-list ask inserts the text", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ view, ydoc }) => {
      peerAppendsList(ydoc, true);
      const optionEnd = textblockStart(view.state.doc, "Option B") + "Option B".length;
      view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, optionEnd)));
      typeText(view, "!");
      expect(blocks(requireAsk(view.state.doc))[2]).toEqual(["bullet_list", "Option B!"]);
      expectEveryWord(view, ydoc);
    },
    { blockSchema }
  );
});

// Settlement takes an ask's `state` off the live block once the fleet keeps the answer on the
// ask's node alone. The editor's schema gives that server attribute no
// default, so an edit inside the block - here a letter typed into its question - writes none back
// into the shared document, although y-prosemirror writes every attribute the editor's node holds.
test("an edit inside an ask block that holds no state leaves no state in Yjs", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ view, ydoc }) => {
      // The server's settlement, delivered as a collaborator's update: the block's state comes off.
      const peer = peerOf(ydoc);
      requireYAsk(peer).removeAttribute("state");
      deliver(peer, ydoc);
      expect(Object.keys(requireYAsk(ydoc).getAttributes())).not.toContain("state");
      const questionEnd = textblockStart(view.state.doc, "Which one?") + "Which one?".length;
      view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, questionEnd)));
      typeText(view, "!");
      expect(blocks(requireAsk(view.state.doc))[0]).toEqual(["paragraph", "Which one?!"]);
      // The letter reached the shared document (wrapped in the authorship mark it carries).
      expect(childElement(requireYAsk(ydoc), 0).toString()).toContain("!");
      expect(Object.keys(requireYAsk(ydoc).getAttributes())).not.toContain("state");
    },
    { blockSchema }
  );
});

test("cutting a selection from the question into an option of a two-list ask keeps every word", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ view, ydoc }) => {
      peerAppendsList(ydoc, true);
      const from = textblockStart(view.state.doc, "Which one?") + "Which".length;
      const to = textblockStart(view.state.doc, "Option A") + "Opt".length;
      view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, from, to)));
      let cut: Event | undefined;
      expect(() => {
        cut = cutSelection(view);
      }).not.toThrow();
      expect(cut?.defaultPrevented).toBe(true);
      expectTwoListAsk(view, ydoc);
    },
    { blockSchema }
  );
});

test("cutting a selection inside one block of a two-list ask deletes it", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ view, ydoc }) => {
      peerAppendsList(ydoc, true);
      const from = textblockStart(view.state.doc, "Which one?") + "Which".length;
      view.dispatch(
        view.state.tr.setSelection(TextSelection.create(view.state.doc, from, from + " one".length))
      );
      expect(cutSelection(view).defaultPrevented).toBe(false);
      expect(blocks(requireAsk(view.state.doc))[0]).toEqual(["paragraph", "Which?"]);
    },
    { blockSchema }
  );
});

/**
 * Offers a `beforeinput` of `inputType` (carrying `data`) to every `handleDOMEvents.beforeinput`,
 * as ProseMirror's listener does, and returns it; a browser applies its own edit to the DOM unless
 * one prevented it.
 */
function beforeInput(view: EditorView, inputType: string, data: string | null): InputEvent {
  const event = new window.InputEvent("beforeinput", { cancelable: true, data, inputType });
  view.someProp("handleDOMEvents", (handlers) => handlers.beforeinput?.(view, event));
  return event;
}

test("input without a keypress over a selection across blocks of a two-list ask is ProseMirror's own edit, not the browser's", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ view, ydoc }) => {
      peerAppendsList(ydoc, true);
      const from = textblockStart(view.state.doc, "Which one?") + "Which".length;
      // Into the first list, which keeps an item after it: ProseMirror's edit throws and is declined.
      const intoFirst = textblockStart(view.state.doc, "Option A") + "Opt".length;
      view.dispatch(
        view.state.tr.setSelection(TextSelection.create(view.state.doc, from, intoFirst))
      );
      expect(beforeInput(view, "insertText", "x").defaultPrevented).toBe(true);
      expectTwoListAsk(view, ydoc);

      const intoSecond = textblockStart(view.state.doc, "Option B") + "Opt".length;
      view.dispatch(
        view.state.tr.setSelection(TextSelection.create(view.state.doc, from, intoSecond))
      );
      expect(beforeInput(view, "deleteContentBackward", null).defaultPrevented).toBe(true);
      expect(blocks(requireAsk(view.state.doc))).toEqual([["paragraph", "Whichion B"]]);
    },
    { blockSchema }
  );
});

/**
 * Selects from after `Which` in the question to after `Opt` in the first list's first option of a
 * two-list ask, and returns a replace shaped like the one ProseMirror reads back from the DOM after
 * the browser edits that selection itself (`document.execCommand`, no `beforeinput`): it runs from
 * the selection's start to the end of the ask's content and leaves `Whichxion A` and the first
 * list's last option, so the second list, which the selection never touched, is dropped.
 */
function readBackReplace(view: EditorView): Transaction {
  const { doc, schema } = view.state;
  const from = textblockStart(doc, "Which one?") + "Which".length;
  const to = textblockStart(doc, "Option A") + "Opt".length;
  view.dispatch(view.state.tr.setSelection(TextSelection.create(doc, from, to)));
  let askEnd = -1;
  doc.descendants((node, pos) => {
    if (node.type.name === "ask") askEnd = pos + node.nodeSize - 1;
    return askEnd === -1;
  });
  const firstList = requireAsk(doc).child(1);
  const slice = new Slice(
    Fragment.from([
      schema.nodes.paragraph.create(null, schema.text("xion A")),
      firstList.copy(Fragment.from(firstList.lastChild)),
    ]),
    1,
    0
  );
  return view.state.tr.replace(from, askEnd, slice);
}

test("a replace read back from the DOM that drops a list the selection never touched in a two-list ask is refused", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ view, ydoc }) => {
      peerAppendsList(ydoc, true);
      const tr = readBackReplace(view);
      // The replace itself would apply: the ask's relaxed check accepts what it leaves.
      expect(blocks(requireAsk(tr.doc))).toEqual([
        ["paragraph", "Whichxion A"],
        ["bullet_list", "After"],
      ]);
      const before = view.state;
      let updates = 0;
      ydoc.on("update", () => updates++);
      expect(() => view.dispatch(tr)).not.toThrow();
      expect(view.state.doc).toBe(before.doc);
      expect(updates).toBe(0);
      expectTwoListAsk(view, ydoc);
    },
    { blockSchema }
  );
});

test("a replace read back from the DOM that drops a list whose text another block of a two-list ask holds is refused", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ view, ydoc }) => {
      peerAppendsList(ydoc, true, "After");
      const tr = readBackReplace(view);
      expect(blocks(requireAsk(tr.doc))).toEqual([
        ["paragraph", "Whichxion A"],
        ["bullet_list", "After"],
      ]);
      const before = view.state;
      let updates = 0;
      ydoc.on("update", () => updates++);
      expect(() => view.dispatch(tr)).not.toThrow();
      expect(view.state.doc).toBe(before.doc);
      expect(updates).toBe(0);
      expect(blocks(requireAsk(view.state.doc))).toEqual([
        ["paragraph", "Which one?"],
        ["bullet_list", "Option AAfter"],
        ["bullet_list", "After"],
      ]);
      expect(yAskChildren(ydoc)).toEqual(["paragraph", "bullet_list", "bullet_list"]);
    },
    { blockSchema }
  );
});

test("a whole-document replace and a Backspace joining the lists of a two-list ask still apply", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ handle, press, view, ydoc }) => {
      peerAppendsList(ydoc, true);
      // The selection the read-back row makes, so only the edits' own shape decides.
      readBackReplace(view);
      handle.setMarkdown("Intro\n\n:::ask{#a1}\nWhich one?\n\n- Option A\n:::\n");
      expect(blocks(requireAsk(view.state.doc))).toEqual([
        ["paragraph", "Which one?"],
        ["bullet_list", "Option A"],
      ]);
      expect(ydoc.getXmlFragment("prosemirror").toString()).not.toContain("Option B");

      peerAppendsList(ydoc, true);
      const secondList = textblockStart(view.state.doc, "Option B");
      view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, secondList)));
      press("Backspace");
      expect(blocks(requireAsk(view.state.doc))).toEqual([
        ["paragraph", "Which one?"],
        ["bullet_list", "Option AOption B"],
      ]);
      expect(yAskChildren(ydoc)).toEqual(["paragraph", "bullet_list"]);
    },
    { blockSchema }
  );
});

test("text inserted into an option of a two-list ask the selection does not touch applies", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ view, ydoc }) => {
      peerAppendsList(ydoc, true);
      const question = textblockStart(view.state.doc, "Which one?") + 2;
      view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, question)));
      view.dispatch(view.state.tr.insertText("x", textblockStart(view.state.doc, "Option B") + 3));
      expect(blocks(requireAsk(view.state.doc))[2]).toEqual(["bullet_list", "Optxion B"]);
      view.dispatch(view.state.tr.insertText("y", textblockStart(view.state.doc, "Optxion B")));
      expect(blocks(requireAsk(view.state.doc))).toEqual([
        ["paragraph", "Which one?"],
        ["bullet_list", "Option AAfter"],
        ["bullet_list", "yOptxion B"],
      ]);
      expect(ydoc.getXmlFragment("prosemirror").toString()).toContain("yOptxion B");
    },
    { blockSchema }
  );
});

test("deleting an image-only paragraph of a broken ask the selection does not touch is refused", async () => {
  await withMarksEditor(
    "Intro\n\n:::ask{#a1}\nWhich one?\n\n- Option A\n:::\n",
    ({ view, ydoc }) => {
      const peer = peerOf(ydoc);
      const paragraph = new Y.XmlElement("paragraph");
      paragraph.setAttribute(BLOCK_ID_ATTR, crypto.randomUUID());
      const image = new Y.XmlElement("image");
      image.setAttribute("src", "https://example.com/x.png");
      image.setAttribute("alt", "alt");
      paragraph.insert(0, [image]);
      const yAsk = requireYAsk(peer);
      yAsk.insert(yAsk.length, [paragraph]);
      deliver(peer, ydoc);
      const ask = requireAsk(view.state.doc);
      expect(ask.lastChild?.firstChild?.type.name).toBe("image");

      const question = textblockStart(view.state.doc, "Which one?") + 2;
      view.dispatch(
        view.state.tr.setSelection(TextSelection.create(view.state.doc, question, question + 3))
      );
      let askPos = -1;
      view.state.doc.descendants((node, pos) => {
        if (node === ask) askPos = pos;
        return askPos === -1;
      });
      const imageBlock = askPos + ask.nodeSize - 1 - (ask.lastChild?.nodeSize ?? 0);
      const before = view.state.doc;
      view.dispatch(view.state.tr.delete(imageBlock, askPos + ask.nodeSize - 1));
      expect(view.state.doc).toBe(before);
      expect(requireAsk(view.state.doc).lastChild?.firstChild?.type.name).toBe("image");
      expect(yAskChildren(ydoc)).toEqual(["paragraph", "bullet_list", "paragraph"]);
    },
    { blockSchema }
  );
});

test("P4b: a settlement cannot delete a stored image, another pending image or text from a broken ask", async () => {
  const pending = pendingPictureAddress("11111111-1111-1111-1111-111111111111");
  const other = pendingPictureAddress("22222222-2222-2222-2222-222222222222");
  const stored = "dispatch://EXAMPLE-1/artifact/shot-png@v1";
  await withTwoEditors(
    "Intro\n\n:::ask{#a1}\nWhich one?\n\n- Option A\n:::\n",
    ({ alice: view, aliceDoc: ydoc, server, sync }) => {
      const ask = requireYAsk(server);
      const paragraph = new Y.XmlElement("paragraph");
      paragraph.setAttribute(BLOCK_ID_ATTR, "33333333-3333-3333-3333-333333333333");
      const pictures = [pending, other, stored].map((src) => {
        const node = new Y.XmlElement("image");
        node.setAttribute("src", src);
        node.setAttribute("alt", "shot.png");
        return node;
      });
      paragraph.insert(0, [...pictures, new Y.XmlText("kept")]);
      ask.insert(ask.length, [paragraph]);
      sync();

      const before = view.state.doc;
      const sharedBefore = ydoc.getXmlFragment("prosemirror").toString();
      const positions: number[] = [];
      before.descendants((node, pos) => {
        if (node.type.name === "image" || node.text === "kept") positions.push(pos);
      });
      expect(positions).toHaveLength(4);
      const [first, ...unrelated] = positions;
      for (const at of unrelated) {
        view.dispatch(
          view.state.tr
            .delete(at, at + 1)
            .delete(first, first + 1)
            .setMeta(PENDING_PICTURE_SETTLE_META, pending)
        );
        expect(view.state.doc).toBe(before);
        expect(ydoc.getXmlFragment("prosemirror").toString()).toBe(sharedBefore);
      }
      view.dispatch(
        view.state.tr.delete(first, first + 1).setMeta(PENDING_PICTURE_SETTLE_META, pending)
      );
      expect(view.state.doc === before).toBe(false);
      expect(ydoc.getXmlFragment("prosemirror").toString()).not.toContain(pending);
    },
    { ...SHARED_UNDO, blockSchema }
  );
});

for (const [kind, refused] of [
  ["hr", true],
  ["paragraph", false],
] as const) {
  test(`deleting ${refused ? "a divider" : "an empty paragraph"} a peer put in a broken ask outside the selection ${refused ? "is refused" : "applies"}`, async () => {
    await withMarksEditor(
      "Intro\n\n:::ask{#a1}\nWhich one?\n\n- Option A\n:::\n",
      ({ view, ydoc }) => {
        // A collaborator adds a leaf divider (or an empty paragraph) after the options.
        const peer = peerOf(ydoc);
        const block = new Y.XmlElement(kind);
        block.setAttribute(BLOCK_ID_ATTR, crypto.randomUUID());
        const yAsk = requireYAsk(peer);
        yAsk.insert(yAsk.length, [block]);
        deliver(peer, ydoc);
        const ask = requireAsk(view.state.doc);
        expect(ask.lastChild?.type.name).toBe(kind);

        const question = textblockStart(view.state.doc, "Which one?") + 2;
        view.dispatch(
          view.state.tr.setSelection(TextSelection.create(view.state.doc, question, question + 3))
        );
        let askPos = -1;
        view.state.doc.descendants((node, pos) => {
          if (node === ask) askPos = pos;
          return askPos === -1;
        });
        const last = askPos + ask.nodeSize - 1 - (ask.lastChild?.nodeSize ?? 0);
        const before = view.state.doc;
        view.dispatch(view.state.tr.delete(last, askPos + ask.nodeSize - 1));
        if (refused) {
          expect(view.state.doc).toBe(before);
          expect(requireAsk(view.state.doc).lastChild?.type.name).toBe(kind);
          expect(yAskChildren(ydoc)).toEqual(["paragraph", "bullet_list", kind]);
        } else {
          expect(requireAsk(view.state.doc).childCount).toBe(2);
          expect(yAskChildren(ydoc)).toEqual(["paragraph", "bullet_list"]);
        }
      },
      { blockSchema }
    );
  });
}

for (const undo of ["local", "shared"] as const) {
  test(`undo and redo of a letter typed in the second option list apply with the selection in the question (${undo})`, async () => {
    await withMarksEditor(
      ASK_DOC,
      ({ depths, press, view, ydoc }) => {
        peerAppendsList(ydoc, true);
        const option = textblockStart(view.state.doc, "Option B") + "Option ".length;
        view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, option)));
        view.dispatch(view.state.tr.insertText("x"));
        expect(blocks(requireAsk(view.state.doc))[2]).toEqual(["bullet_list", "Option xB"]);

        const question = textblockStart(view.state.doc, "Which one?") + 2;
        view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, question)));
        press("Mod-z");
        expectTwoListAsk(view, ydoc);
        expect(ydoc.getXmlFragment("prosemirror").toString()).not.toContain("Option xB");
        if (undo === "shared") expect(depths()).toEqual({ history: 1, yjs: 0 });

        view.dispatch(view.state.tr.setSelection(TextSelection.create(view.state.doc, question)));
        press("Mod-Shift-z");
        expect(blocks(requireAsk(view.state.doc))[2]).toEqual(["bullet_list", "Option xB"]);
        expect(ydoc.getXmlFragment("prosemirror").toString()).toContain("Option xB");
      },
      { blockSchema, undo }
    );
  });
}

/** A reading reading `text`, as y-prosemirror stores one: its element holding one paragraph. */
function yReading(text: string): Y.XmlElement {
  const reading = new Y.XmlElement("reading");
  reading.setAttribute(BLOCK_ID_ATTR, crypto.randomUUID());
  const paragraph = new Y.XmlElement("paragraph");
  paragraph.setAttribute(BLOCK_ID_ATTR, crypto.randomUUID());
  paragraph.insert(0, [new Y.XmlText(text)]);
  reading.insert(0, [paragraph]);
  return reading;
}

test("an ask a collaborator closes with a reading keeps it, and keeps it when a paragraph lands after it", async () => {
  await withMarksEditor(
    ASK_DOC,
    ({ view, ydoc }) => {
      const peer = peerOf(ydoc);
      const ask = requireYAsk(peer);
      ask.insert(ask.length, [yReading("The agent reads it as A.")]);
      deliver(peer, ydoc);
      expect(blocks(requireAsk(view.state.doc))).toEqual([
        ["paragraph", "Which one?"],
        ["bullet_list", "Option AAfter"],
        ["reading", "The agent reads it as A."],
      ]);
      expect(yAskChildren(ydoc)).toEqual(["paragraph", "bullet_list", "reading"]);

      // A second collaborator's edit leaves a paragraph after the reading, which the ask's rule
      // refuses: the ask is built all the same, its reading in it, as the server keeps it.
      const second = peerOf(ydoc);
      const held = requireYAsk(second);
      const stray = new Y.XmlElement("paragraph");
      stray.insert(0, [new Y.XmlText("An afterthought.")]);
      held.insert(held.length, [stray]);
      deliver(second, ydoc);
      expect(blocks(requireAsk(view.state.doc)).map(([type]) => type)).toEqual([
        "paragraph",
        "bullet_list",
        "reading",
        "paragraph",
      ]);
      expect(yAskChildren(ydoc)).toEqual(["paragraph", "bullet_list", "reading", "paragraph"]);
      expect(view.state.doc.textContent).toContain("The agent reads it as A.");
    },
    { blockSchema }
  );
});

/** `Intro`, then a decision whose content is `We ship on Friday.` and which holds no reading. */
const DECISION_DOC = "Intro\n\n:::decision{#d1}\nWe ship on Friday.\n:::\n";

/** The decision's element in `ydoc`'s fragment, which must hold one. */
function requireYDecision(ydoc: Y.Doc): Y.XmlElement {
  const decision = ydoc
    .getXmlFragment("prosemirror")
    .toArray()
    .find(
      (child): child is Y.XmlElement =>
        child instanceof Y.XmlElement && child.nodeName === "decision"
    );
  if (decision === undefined) throw new Error("the Yjs document holds no decision");
  return decision;
}

test("a decision keeps its reading when a collaborator's paragraph lands after it at the same place", async () => {
  await withMarksEditor(
    DECISION_DOC,
    ({ view, ydoc }) => {
      // A person adds a paragraph at the end of the decision while an agent's write adds its first
      // reading there. Both insert at the same index, and Yjs orders concurrent inserts there by
      // client id, so the reading's lower id puts it first and leaves [paragraph, reading,
      // paragraph], which the decision's own rule refuses. y-prosemirror deletes from the shared
      // document every element it cannot build, so the decision must be built all the same.
      const agent = peerOf(ydoc);
      agent.clientID = 1;
      const person = peerOf(ydoc);
      person.clientID = 2;
      const atAgent = requireYDecision(agent);
      atAgent.insert(atAgent.length, [yReading("The agent reads it as Friday.")]);
      const atPerson = requireYDecision(person);
      const added = new Y.XmlElement("paragraph");
      added.insert(0, [new Y.XmlText("And we say so.")]);
      atPerson.insert(atPerson.length, [added]);
      deliver(agent, ydoc);
      deliver(person, ydoc);

      expect(
        requireYDecision(ydoc)
          .toArray()
          .map((child) => (child as Y.XmlElement).nodeName)
      ).toEqual(["paragraph", "reading", "paragraph"]);
      let decision: ProseMirrorNode | undefined;
      view.state.doc.descendants((node) => {
        if (node.type.name === "decision") decision = node;
        return decision === undefined;
      });
      expect(decision).toBeDefined();
      expect(blocks(decision as ProseMirrorNode)).toEqual([
        ["paragraph", "We ship on Friday."],
        ["reading", "The agent reads it as Friday."],
        ["paragraph", "And we say so."],
      ]);
      for (const words of [
        "We ship on Friday.",
        "The agent reads it as Friday.",
        "And we say so.",
      ]) {
        expect(ydoc.getXmlFragment("prosemirror").toString()).toContain(words);
      }
    },
    { blockSchema }
  );
});
