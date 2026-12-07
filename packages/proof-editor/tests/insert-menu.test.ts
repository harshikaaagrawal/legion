import { expect, spyOn, test } from "bun:test";
import { isPendingPictureAddress } from "@legion/contracts";
import { PICTURE_ACCEPT } from "@legion/contracts/dispatch-text-rules";
import { Plugin } from "@milkdown/kit/prose/state";
import type { EditorView } from "@milkdown/kit/prose/view";
import { yUndoPluginKey } from "y-prosemirror";
import type { FileInsertion } from "../src/lib";
import { blockIdOf } from "../src/lib-headless";
import { serverBlockSchema as blockSchema } from "./block-schema-fixture";
import { keyEvent, type MarksEditor, typeText, withMarksEditor } from "./marks-editor";
import { HOST, labels, menu } from "./menu-dom";
import { placeCaret } from "./paste";
import { placeInCell } from "./table-actions";
import { endOfParagraph, SHARED_UNDO, withTwoEditors } from "./two-editors";

const LINE = "Before\n\nBlank\n\nAfter";
const CELL = "Before\n\n| H |\n| --- |\n| Blank |\n| Other |";

function emptyLine(view: EditorView, at = endOfParagraph(view.state.doc, 1) - 5): void {
  view.dispatch(view.state.tr.delete(at, at + "Blank".length).setMeta("addToHistory", false));
  placeCaret(view, at);
}

function key(view: EditorView, key: string): boolean {
  const event = new window.KeyboardEvent("keydown", { key, bubbles: true, cancelable: true });
  return view.someProp("handleKeyDown", (handle) => handle(view, event)) === true;
}

function control(view: EditorView, name: string): HTMLButtonElement | null {
  return (
    view.dom.parentElement?.querySelector(`button[aria-label="${name}"]:not([hidden])`) ?? null
  );
}

function active(view: EditorView): string | null | undefined {
  return menu(view)?.querySelector('[role="menuitem"][data-active]')?.textContent;
}

function inEmptyLine(run: (editor: MarksEditor) => void | Promise<void>): Promise<void> {
  return withMarksEditor(
    LINE,
    (editor) => {
      emptyLine(editor.view);
      editor.view.focus();
      editor.handle.setInsertHost(HOST);
      return run(editor);
    },
    { undo: "shared" }
  );
}

function inEmptyCell(run: (editor: MarksEditor) => void): Promise<void> {
  return withMarksEditor(CELL, (editor) => {
    const { handle, view } = editor;
    placeInCell(view, 1, 0);
    emptyLine(view, view.state.selection.from);
    view.focus();
    handle.setInsertHost(HOST);
    run(editor);
  });
}

function chooser(view: EditorView): HTMLInputElement {
  const input = view.dom.parentElement?.querySelector<HTMLInputElement>('input[type="file"]');
  if (!input) throw new Error("no Image file input");
  return input;
}

test("A1: Insert uses the page gutter beside a focused empty paragraph", async () => {
  await inEmptyLine(({ view }) => {
    const button = control(view, "Insert");
    const box = view.dom.parentElement;
    if (!button || !box) throw new Error("missing Insert button or editor box");
    Object.defineProperty(button, "offsetWidth", { value: 28 });
    box.getBoundingClientRect = () => new window.DOMRect(40, 0, 300, 100);
    view.coordsAtPos = () => ({ left: 48, right: 48, top: 10, bottom: 30 });
    view.dispatch(view.state.tr);
    expect(button.style.left).toBe("-24px");
    expect(button.style.top).toBe("20px");
    expect(menu(view)).toBeNull();
  });
});

test("A1: Insert starts at the caret when a clipping ancestor leaves no room", async () => {
  await inEmptyLine(({ view }) => {
    const button = control(view, "Insert");
    const box = view.dom.parentElement;
    const clip = box?.parentElement;
    if (!button || !box || !clip) throw new Error("missing Insert button or its ancestors");
    Object.defineProperty(button, "offsetWidth", { value: 28 });
    box.getBoundingClientRect = () => new window.DOMRect(10, 0, 300, 100);
    clip.getBoundingClientRect = () => new window.DOMRect(15, 0, 300, 100);
    clip.style.overflowX = "hidden";
    Object.defineProperty(clip, "clientLeft", { value: 2 });
    view.coordsAtPos = () => ({ left: 48, right: 48, top: 10, bottom: 30 });
    view.dispatch(view.state.tr);
    expect(button.style.left).toBe("38px");
    expect(menu(view)).toBeNull();
  });
});

test("A2: an empty table cell shows Edit table instead of Insert", async () => {
  await inEmptyCell(({ view }) => {
    expect(control(view, "Edit table")).not.toBeNull();
    expect(control(view, "Insert")).toBeNull();
  });
});

test("A3: moving the caret into text or a code block hides Insert", async () => {
  await withMarksEditor(`${LINE}\n\n    x`, ({ handle, view }) => {
    emptyLine(view);
    view.focus();
    handle.setInsertHost(HOST);
    expect(control(view, "Insert")).not.toBeNull();
    placeCaret(view, 1);
    expect(control(view, "Insert")).toBeNull();
    placeCaret(view, endOfParagraph(view.state.doc, 3));
    expect(view.state.selection.$head.parent.type.name).toBe("code_block");
    expect(control(view, "Insert")).toBeNull();
  });
});

test("A4: the default has no host, and clearing a host turns Insert off again", async () => {
  await withMarksEditor(LINE, ({ handle, view }) => {
    emptyLine(view);
    view.focus();
    expect(control(view, "Insert")).toBeNull();
    typeText(view, "/");
    expect(control(view, "Insert")).toBeNull();
    expect(menu(view)).toBeNull();
    expect(view.state.doc.child(1).textContent).toBe("/");
    const at = view.state.selection.from;
    view.dispatch(view.state.tr.delete(at - 1, at));
    handle.setInsertHost(HOST);
    expect(control(view, "Insert")).not.toBeNull();
    handle.setInsertHost(null);
    expect(control(view, "Insert")).toBeNull();
  });
});

for (const access of ["comment", "read"] as const) {
  test(`A4b/P25: ${access} access hides Insert and refuses typing`, async () => {
    await inEmptyLine(({ handle, view }) => {
      expect(control(view, "Insert")).not.toBeNull();
      handle.setAccess(access);
      view.dom.dispatchEvent(new window.KeyboardEvent("keypress", { key: "/", charCode: 47 }));
      expect(control(view, "Insert")).toBeNull();
      expect(menu(view)).toBeNull();
      expect(view.state.doc.child(1).textContent).toBe("");
    });
  });
}

test("a host set at comment access shows Insert when edit access arrives", async () => {
  await withTwoEditors(
    LINE,
    ({ alice: view, aliceHandle: handle }) => {
      emptyLine(view);
      view.focus();
      handle.setAccess("comment");
      handle.setInsertHost(HOST);
      expect(control(view, "Insert")).toBeNull();
      handle.setAccess("edit");
      expect(control(view, "Insert")).not.toBeNull();
    },
    SHARED_UNDO
  );
});

test("a host kept when access changes to comment shows no Insert and takes no file", async () => {
  await withTwoEditors(
    LINE,
    ({ alice: view, aliceHandle: handle }) => {
      emptyLine(view);
      view.focus();
      let calls = 0;
      handle.setInsertHost({
        receiveFiles: () => {
          calls++;
        },
      });
      expect(control(view, "Insert")).not.toBeNull();
      handle.setAccess("comment");
      const before = view.state.doc;
      const clipboardData = new window.DataTransfer();
      clipboardData.items.add(new window.File(["png"], "shot.png", { type: "image/png" }));
      view.dispatchEvent(new window.ClipboardEvent("paste", { clipboardData, cancelable: true }));
      expect(control(view, "Insert")).toBeNull();
      expect(view.state.doc).toBe(before);
      expect(calls).toBe(0);
      handle.setAccess("edit");
      expect(control(view, "Insert")).not.toBeNull();
      view.dispatchEvent(new window.ClipboardEvent("paste", { clipboardData, cancelable: true }));
      expect(calls).toBe(1);
    },
    SHARED_UNDO
  );
});

test("A5: pressing Insert opens both items without moving focus or selection", async () => {
  await inEmptyLine(({ view }) => {
    const button = control(view, "Insert");
    expect(button).not.toBeNull();
    const before = view.state.selection;
    for (const type of ["pointerdown", "mousedown"]) {
      const down = new window.MouseEvent(type, { bubbles: true, cancelable: true });
      button?.dispatchEvent(down);
      expect(down.defaultPrevented).toBe(true);
    }
    button?.click();
    expect(labels(view)).toEqual(["Table", "Image"]);
    expect(view.hasFocus()).toBe(true);
    expect(view.state.selection.eq(before)).toBe(true);
  });
});

test("A6: typing slash into an empty paragraph opens both items", async () => {
  await inEmptyLine(({ view }) => {
    typeText(view, "/");
    expect(labels(view)).toEqual(["Table", "Image"]);
    expect(view.state.selection.$head.parentOffset).toBe(1);
  });
});

test("A7: slash opens on the empty line, not at the start of an existing line", async () => {
  await inEmptyLine(({ view }) => {
    typeText(view, "/");
    expect(labels(view)).toEqual(["Table", "Image"]);
    placeCaret(view, 1);
    typeText(view, "/");
    expect(menu(view)).toBeNull();
    expect(view.state.doc.firstChild?.textContent).toBe("/Before");
  });
});

test("A8: the query matches the start of an item's name regardless of case", async () => {
  await inEmptyLine(({ view }) => {
    typeText(view, "/");
    typeText(view, "T");
    typeText(view, "a");
    expect(labels(view)).toEqual(["Table"]);
  });
});

test("A9: an unmatched query closes the menu and leaves its text", async () => {
  await inEmptyLine(({ view }) => {
    typeText(view, "/");
    expect(labels(view)).toEqual(["Table", "Image"]);
    typeText(view, "z");
    typeText(view, "z");
    expect(menu(view)).toBeNull();
    expect(view.state.doc.child(1).textContent).toBe("/zz");
  });
});

test("A10: Escape leaves slash as text and the menu stays closed", async () => {
  await inEmptyLine(({ view }) => {
    typeText(view, "/");
    expect(key(view, "Escape")).toBe(true);
    expect(menu(view)).toBeNull();
    expect(view.state.doc.child(1).textContent).toBe("/");
    const at = view.state.selection.from;
    placeCaret(view, 1);
    placeCaret(view, at);
    expect(menu(view)).toBeNull();
  });
});

test("A11: arrows change only the active item", async () => {
  await inEmptyLine(({ view }) => {
    typeText(view, "/");
    const { doc, selection } = view.state;
    expect(active(view)).toBe("Table");
    expect(key(view, "ArrowDown")).toBe(true);
    expect(active(view)).toBe("Image");
    expect(key(view, "ArrowUp")).toBe(true);
    expect(active(view)).toBe("Table");
    expect(view.state.doc).toBe(doc);
    expect(view.state.selection.eq(selection)).toBe(true);
  });
});

test("A11b: the Image menu in a one-line cell takes ArrowDown and Enter before GFM", async () => {
  await inEmptyCell(({ view }) => {
    typeText(view, "/");
    expect(labels(view)).toEqual(["Image"]);
    const click = spyOn(chooser(view), "click");
    const before = view.state.selection.from;
    view.endOfTextblock = (dir) => dir === "down";
    expect(key(view, "ArrowDown")).toBe(true);
    expect(active(view)).toBe("Image");
    expect(view.state.selection.from).toBe(before);
    expect(key(view, "Enter")).toBe(true);
    expect(click).toHaveBeenCalledTimes(1);
    expect(view.state.selection.$head.node(-1).type.name).toBe("table_cell");
    expect(view.state.selection.from).toBe(before - 1);
  });
});

for (const gesture of ["Enter", "click"] as const) {
  test(`A12: ${gesture} inserts a table and one shared undo restores its trigger`, async () => {
    await inEmptyLine(({ press, view }) => {
      typeText(view, "/");
      typeText(view, "ta");
      expect(labels(view)).toEqual(["Table"]);
      expect(view.state.doc.child(1).textContent).toBe("/ta");
      if (gesture === "Enter") expect(key(view, "Enter")).toBe(true);
      else menu(view)?.querySelector<HTMLButtonElement>('[role="menuitem"]')?.click();
      expect(view.state.doc.child(1).type.name).toBe("table");
      expect(view.state.selection.$head.node(-1).type.name).toBe("table_header");
      expect(view.state.selection.$head.index(-2)).toBe(0);
      expect(view.state.selection.$head.parentOffset).toBe(0);
      press("Mod-z");
      expect(view.state.doc.child(1).type.name).toBe("paragraph");
      expect(view.state.doc.child(1).textContent).toBe("/ta");
    });
  });
}

test("A13: a table cell offers Image alone", async () => {
  await inEmptyCell(({ view }) => {
    typeText(view, "/");
    expect(labels(view)).toEqual(["Image"]);
  });
});

for (const [kind, items] of [
  ["requirement", ["Image"]],
  ["callout", ["Table", "Image"]],
] as const) {
  test(`${kind === "requirement" ? "A13" : "A14"}: slash in a ${kind} respects its schema`, async () => {
    await withMarksEditor(
      `Before\n\n:::${kind}{#x}\nBlank\n:::\n`,
      ({ handle, view }) => {
        expect(view.state.doc.child(1).type.name).toBe(kind);
        emptyLine(view, view.state.doc.child(0).nodeSize + 2);
        view.focus();
        handle.setInsertHost(HOST);
        typeText(view, "/");
        expect(labels(view)).toEqual([...items]);
      },
      { blockSchema }
    );
  });
}

test("A15/P26: Image removes its trigger, then inserts at the caret before calling the host", async () => {
  await withTwoEditors(
    LINE,
    ({ alice: view, aliceHandle: handle }) => {
      emptyLine(view);
      view.focus();
      const calls: (readonly FileInsertion[])[] = [];
      handle.setInsertHost({
        receiveFiles(insertions) {
          const paragraph = view.state.doc.child(1);
          expect(blockIdOf(paragraph)).toBe(line);
          expect(paragraph.childCount).toBe(1);
          const node = paragraph.child(0);
          expect(node.type.name).toBe("image");
          expect(isPendingPictureAddress(node.attrs.src)).toBe(true);
          expect(node.attrs).toEqual({
            src: insertions[0].picture.address,
            alt: file.name,
            title: "",
          });
          calls.push(insertions);
        },
      });
      typeText(view, "/");
      typeText(view, "im");
      expect(labels(view)).toEqual(["Image"]);
      const input = chooser(view);
      expect(input.hidden).toBe(true);
      expect(input.accept).toBe(PICTURE_ACCEPT);
      const file = new window.File(["GIF"], "test.gif", { type: "image/gif" });
      const depth = () => yUndoPluginKey.getState(view.state)?.undoManager.undoStack.length;
      const line = blockIdOf(view.state.doc.child(1));
      expect(line).not.toBeNull();
      const before = depth() ?? 0;
      const click = spyOn(input, "click").mockImplementation(() => {
        expect(view.state.doc.child(1).textContent).toBe("");
      });
      try {
        expect(key(view, "Enter")).toBe(true);
        expect(click).toHaveBeenCalledTimes(1);
        expect(depth()).toBe(before + 1);
        expect(calls).toEqual([]);
        const caret = view.state.selection.from;
        Object.defineProperty(input, "files", { value: [file] });
        input.dispatchEvent(new window.Event("change"));
        const node = view.state.doc.nodeAt(caret);
        expect(node?.type.name).toBe("image");
        expect(calls).toEqual([[{ file, picture: { address: node?.attrs.src, name: file.name } }]]);
        expect(depth()).toBe(before + 2);
        const undo = () => {
          const event = keyEvent("Mod-z");
          expect(view.someProp("handleKeyDown", (handle) => handle(view, event))).toBe(true);
        };
        undo();
        expect(view.state.doc.child(1).childCount).toBe(0);
        undo();
        expect(view.state.doc.child(1).textContent).toBe("/im");
      } finally {
        click.mockRestore();
      }
    },
    SHARED_UNDO
  );
});

test("A16: a pick cannot replace the paragraph left after a peer deleted its trigger", async () => {
  await withTwoEditors(LINE, ({ alice, aliceHandle, bob, sync }) => {
    emptyLine(alice);
    sync();
    alice.focus();
    aliceHandle.setInsertHost(HOST);
    typeText(alice, "/");
    const item = menu(alice)?.querySelector<HTMLButtonElement>('[role="menuitem"]');
    expect(item?.textContent).toBe("Table");
    const pos = bob.state.doc.child(0).nodeSize;
    bob.dispatch(bob.state.tr.delete(pos, pos + bob.state.doc.child(1).nodeSize));
    sync();
    const after = alice.state.doc;
    item?.click();
    expect(menu(alice)).toBeNull();
    expect(alice.state.doc).toBe(after);
    expect(after.textContent).toBe("BeforeAfter");
  });
});

test("A17: after Escape the reference picker receives the @ trigger", async () => {
  await inEmptyLine(({ handle, view }) => {
    const carets: string[] = [];
    handle.setReferencePicker({
      onCaret: (caret) => {
        if (caret) carets.push(caret.text);
      },
      pressKey: () => false,
    });
    typeText(view, "/");
    expect(key(view, "Escape")).toBe(true);
    typeText(view, " @");
    expect(carets.at(-1)).toBe("/ @");
    expect(menu(view)).toBeNull();
  });
});

test("A18: Tab and Shift-Tab reach the existing key bindings", async () => {
  await inEmptyLine(({ view }) => {
    const tabs: boolean[] = [];
    const binding = new Plugin({
      props: {
        handleKeyDown(_view, event) {
          if (event.key !== "Tab") return false;
          tabs.push(event.shiftKey);
          return true;
        },
      },
    });
    view.updateState(view.state.reconfigure({ plugins: [binding, ...view.state.plugins] }));
    typeText(view, "/");
    expect(labels(view)).toEqual(["Table", "Image"]);
    expect(key(view, "Tab")).toBe(true);
    const shiftTab = new window.KeyboardEvent("keydown", {
      key: "Tab",
      shiftKey: true,
      cancelable: true,
    });
    expect(view.someProp("handleKeyDown", (handle) => handle(view, shiftTab))).toBe(true);
    expect(tabs).toEqual([false, true]);
    placeCaret(view, 1);
    expect(menu(view)).toBeNull();
  });
});
