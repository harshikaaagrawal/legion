import { expect, test } from "bun:test";
import { isPendingPictureAddress, pictureCaption } from "@legion/contracts";
import type { Node } from "@milkdown/kit/prose/model";
import { NodeSelection, TextSelection } from "@milkdown/kit/prose/state";
import type { EditorView } from "@milkdown/kit/prose/view";
import { yDocToProsemirrorJSON, yUndoPluginKey } from "y-prosemirror";
import * as Y from "yjs";
import type { FileInsertion, PendingPicture, ProofEditorHandle } from "../src/lib";
import { serverBlockSchema } from "./block-schema-fixture";
import { pressKey } from "./marks-editor";
import { pasteHtml, placeCaret, withDomGlobals } from "./paste";
import { endOfParagraph, SHARED_UNDO, withTwoEditors } from "./two-editors";

const STORED = "dispatch://EXAMPLE-1/artifact/shot-png@v1";
const REFERENCE = "dispatch://EXAMPLE-1/artifact/file";
const PICTURE = `![caption from the composer](${STORED})`;
const WORD = "catXhat";
const GAP = 7;

function png(name = "shot.png"): File {
  return new window.File(["png"], name, { type: "image/png" });
}

function paste(view: EditorView, files: readonly File[], html = "", text = ""): ClipboardEvent {
  const clipboardData = new window.DataTransfer();
  for (const file of files) clipboardData.items.add(file);
  if (html) clipboardData.setData("text/html", html);
  if (text) clipboardData.setData("text/plain", text);
  const event = new window.ClipboardEvent("paste", { clipboardData, cancelable: true });
  view.dispatchEvent(event);
  return event;
}

function drag(
  view: EditorView,
  type: "dragstart" | "drop",
  dataTransfer: DataTransfer,
  clientY = 0
): DragEvent {
  const event = new window.DragEvent(type, { cancelable: true });
  // happy-dom's DragEvent does not supply the browser's drag payload and coordinates.
  Object.defineProperties(event, {
    dataTransfer: { value: dataTransfer },
    clientX: { value: 0 },
    clientY: { value: clientY },
  });
  view.dispatchEvent(event);
  return event;
}

function dropFiles(view: EditorView, at: number, files: readonly File[]): DragEvent {
  view.posAtCoords = () => ({ pos: at, inside: -1 });
  const data = new window.DataTransfer();
  for (const file of files) data.items.add(file);
  return drag(view, "drop", data);
}

function openChoice(view: EditorView): HTMLInputElement {
  view.focus();
  const box = view.dom.parentElement;
  const button = box?.querySelector<HTMLButtonElement>('button[aria-label="Insert"]:not([hidden])');
  if (!button) throw new Error("missing Insert button");
  button.click();
  const image = Array.from(
    box?.querySelectorAll<HTMLButtonElement>('[role="menuitem"]') ?? []
  ).find((item) => item.textContent === "Image");
  const chooser = box?.querySelector<HTMLInputElement>('input[type="file"]');
  if (!image || !chooser) throw new Error("missing Image item or its file input");
  image.click();
  return chooser;
}

function choose(input: HTMLInputElement, files: readonly File[]): void {
  Object.defineProperty(input, "files", { configurable: true, value: files });
  input.dispatchEvent(new window.Event("change"));
}

function images(doc: Node) {
  const found: { pos: number; node: Node }[] = [];
  doc.descendants((node, pos) => {
    if (node.type.name === "image") found.push({ node, pos });
  });
  return found;
}

function attrs(doc: Node) {
  return images(doc).map(({ node }) => node.attrs);
}

function pendingAttrs({ address, name }: PendingPicture) {
  return { src: address, alt: name, title: "" };
}

function host(handle: ProofEditorHandle) {
  const calls: (readonly FileInsertion[])[] = [];
  handle.setInsertHost({
    receiveFiles(insertions) {
      expect(attrs(handle.view.state.doc).slice(-insertions.length)).toEqual(
        insertions.map(({ picture }) => pendingAttrs(picture))
      );
      for (const { file, picture } of insertions) {
        expect(isPendingPictureAddress(picture.address)).toBe(true);
        expect(picture.name).toBe(file.name);
      }
      calls.push(insertions);
    },
  });
  return calls;
}

function start(handle: ProofEditorHandle, file = png(), at = GAP) {
  const calls = host(handle);
  placeCaret(handle.view, at);
  expect(paste(handle.view, [file]).defaultPrevented).toBe(true);
  expect(calls).toHaveLength(1);
  return { calls, picture: calls[0][0].picture };
}

function key(view: EditorView, chord: Parameters<typeof pressKey>[1]): void {
  expect(pressKey(view, chord).defaultPrevented).toBe(true);
}

function expectGap(doc: Node, picture: PendingPicture, block = 0, before = "catXha", after = "t") {
  const children = doc.child(block).children;
  expect(children.map((node) => (node.isText ? node.text : node.type.name))).toEqual([
    before,
    "image",
    after,
  ]);
  expect(children[1].attrs).toEqual(pendingAttrs(picture));
}

const PICTURE_ENTRIES = [
  {
    name: "paste",
    enter: (view: EditorView, pos: number, file: File) => {
      placeCaret(view, pos);
      paste(view, [file]);
    },
  },
  {
    name: "drop",
    enter: (view: EditorView, pos: number, file: File) => {
      dropFiles(view, pos, [file]);
    },
  },
  {
    name: "file choice",
    enter: (view: EditorView, pos: number, file: File) => {
      placeCaret(view, pos);
      choose(openChoice(view), [file]);
    },
  },
] as const;

for (const { name, enter } of PICTURE_ENTRIES) {
  test(`I4/P25: ${name} inserts before the host is called and takes no file without edit access`, async () => {
    await withTwoEditors(
      WORD,
      ({ alice, aliceHandle, bob, sync }) => {
        alice.dispatch(alice.state.tr.delete(1, GAP + 1).setMeta("addToHistory", false));
        const calls = host(aliceHandle);
        const file = png();
        // Leave a choice open while access is lost so its change handler sees the same file too.
        placeCaret(alice, 1);
        const input = name === "file choice" ? openChoice(alice) : undefined;
        aliceHandle.setAccess("comment");
        const before = alice.state.doc;
        if (input) choose(input, [file]);
        else enter(alice, 1, file);
        expect(alice.state.doc).toBe(before);
        expect(calls).toHaveLength(0);
        aliceHandle.setAccess("edit");
        enter(alice, 1, file);
        expect(calls).toHaveLength(1);
        expect(calls[0].map(({ file }) => file)).toEqual([file]);
        expect(attrs(alice.state.doc)).toEqual(
          calls[0].map(({ picture }) => pendingAttrs(picture))
        );
        sync();
        expect(attrs(bob.state.doc)).toEqual(attrs(alice.state.doc));
      },
      SHARED_UNDO
    );
  });
}

test("P1: the pending PNG stands at ha|t in both editors before settlement", async () => {
  await withTwoEditors(
    WORD,
    ({ alice, aliceHandle, bob, sync }) => {
      const { picture } = start(aliceHandle);
      expectGap(alice.state.doc, picture);
      // The Markdown serializer may escape the colon when the UUID starts like a directive.
      const markdown = aliceHandle.getMarkdown().replace("pending-upload\\:", "pending-upload:");
      expect(markdown).toContain(`ha![shot.png](${picture.address})t`);
      expect(markdown).not.toContain("dispatch://");
      sync();
      expectGap(bob.state.doc, picture);
    },
    SHARED_UNDO
  );
});

test("P2: settlement follows the node after a peer's split and rewrite", async () => {
  await withTwoEditors(
    WORD,
    ({ alice, aliceHandle, bob, sync }) => {
      const { picture } = start(aliceHandle);
      sync();
      bob.dispatch(bob.state.tr.setSelection(TextSelection.create(bob.state.doc, 1, 5)));
      withDomGlobals(["HTMLElement"], () => pasteHtml(bob, "<p>bat</p><p>X</p>"));
      sync();
      alice.dispatch(alice.state.tr.insertText("Z", 1, 1));
      expect(aliceHandle.resolvePendingPicture(picture.address, PICTURE)).toBe(true);
      sync();
      for (const view of [alice, bob]) {
        expect(view.state.doc.child(0).textContent).toBe("Zbat");
        expectGap(view.state.doc, { ...picture, address: STORED }, 1, "Xha");
      }
      expect(aliceHandle.getMarkdown()).not.toMatch(/pending-upload\\?:/);
    },
    SHARED_UNDO
  );
});

test("P4: refusal removes every copy in the same document change", async () => {
  await withTwoEditors(
    `${WORD}\n\nOther`,
    ({ alice, aliceHandle, bob, sync }) => {
      const { picture } = start(aliceHandle);
      alice.dispatch(
        alice.state.tr.insert(endOfParagraph(alice.state.doc, 1), images(alice.state.doc)[0].node)
      );
      const sizes: number[] = [];
      const dispatch = alice.dispatch;
      alice.dispatch = (tr) => {
        if (tr.docChanged) sizes.push(images(tr.doc).length);
        dispatch(tr);
      };
      expect(aliceHandle.removePendingPicture(picture.address)).toBeDefined();
      expect(sizes).toEqual([0]);
      expect(aliceHandle.getMarkdown()).toBe(`${WORD}\n\nOther\n`);
      sync();
      expect(attrs(bob.state.doc)).toEqual([]);
    },
    SHARED_UNDO
  );
});

for (const outcome of ["refusal and Retry", "PDF settlement"] as const) {
  test(`P4b: ${outcome} changes only the pending picture of a broken ask`, async () => {
    const source = "Intro\n\n:::ask{#a1}\nWhich one?\n\n- Option A\n:::\n";
    await withTwoEditors(
      source,
      ({ alice, aliceHandle, bob, server, sync }) => {
        const at = alice.state.doc.child(0).nodeSize + 2 + "Which ".length;
        const { picture } = start(aliceHandle, png(), at);
        sync();
        // A peer adds a paragraph after the list, which the ask's content rule does not allow.
        const ask = server.getXmlFragment("prosemirror").get(1);
        if (!(ask instanceof Y.XmlElement)) throw new Error("missing Yjs ask");
        const paragraph = new Y.XmlElement("paragraph");
        paragraph.setAttribute("blockId", "8d9523d5-ade0-4a87-9822-8bde6f977901");
        paragraph.insert(0, [new Y.XmlText("Peer paragraph")]);
        ask.insert(ask.length, [paragraph]);
        sync();
        placeCaret(alice, 1);
        const others = alice.state.doc
          .child(1)
          .children.slice(1)
          .map((node) => node.toJSON());
        expect(others).toHaveLength(2);
        const check = (expected: Record<string, string>[], question: string) => {
          for (const doc of [
            alice.state.doc,
            bob.state.doc,
            alice.state.schema.nodeFromJSON(yDocToProsemirrorJSON(server)),
          ]) {
            expect(attrs(doc)).toEqual(expected);
            expect(doc.child(1).child(0).textContent).toBe(question);
            expect(
              doc
                .child(1)
                .children.slice(1)
                .map((node) => node.toJSON())
            ).toEqual(others);
          }
        };
        if (outcome === "PDF settlement") {
          expect(aliceHandle.resolvePendingPicture(picture.address, REFERENCE)).toBe(true);
          sync();
          check([], `Which ${REFERENCE} one?`);
        } else {
          const place = aliceHandle.removePendingPicture(picture.address);
          expect(place).toBeDefined();
          sync();
          check([], "Which one?");
          if (!place) throw new Error("missing Retry place");
          expect(aliceHandle.insertPendingPicture(place, picture)).toBe(true);
          sync();
          check([pendingAttrs(picture)], "Which one?");
          expect(images(alice.state.doc)[0].pos).toBe(at);
        }
      },
      { ...SHARED_UNDO, blockSchema: serverBlockSchema }
    );
  });
}

test("P5: Retry puts the same address back before t, and settlement leaves one stored picture", async () => {
  await withTwoEditors(
    WORD,
    ({ alice, aliceHandle }) => {
      const { calls, picture } = start(aliceHandle);
      const place = aliceHandle.removePendingPicture(picture.address);
      if (!place) throw new Error("missing Retry place");
      expect(aliceHandle.insertPendingPicture(JSON.parse(JSON.stringify(place)), picture)).toBe(
        true
      );
      expectGap(alice.state.doc, picture);
      expect(aliceHandle.resolvePendingPicture(picture.address, PICTURE)).toBe(true);
      expectGap(alice.state.doc, { ...picture, address: STORED });
      expect(calls).toHaveLength(1);
    },
    SHARED_UNDO
  );
});

for (const reason of ["the text was collected", "the editor no longer takes edits"] as const) {
  test(`P6: Retry puts nothing in when ${reason}`, async () => {
    await withTwoEditors(
      `${WORD}\n\nOther`,
      ({ alice, aliceHandle, bob, sync }) => {
        const { calls, picture } = start(aliceHandle);
        const place = aliceHandle.removePendingPicture(picture.address);
        if (!place) throw new Error("missing Retry place");
        if (reason === "the text was collected") {
          sync();
          bob.dispatch(bob.state.tr.delete(0, bob.state.doc.child(0).nodeSize));
          sync();
          expect(alice.state.doc.textContent).toBe("Other");
        } else aliceHandle.setAccess("comment");
        const before = alice.state.doc;
        expect(aliceHandle.insertPendingPicture(place, picture)).toBe(false);
        expect(alice.state.doc).toBe(before);
        expect(calls).toHaveLength(1);
      },
      SHARED_UNDO
    );
  });
}

test("P9c: removal with no answer adds no undo step or reference", async () => {
  await withTwoEditors(
    WORD,
    ({ alice, aliceHandle, bob, sync }) => {
      const { calls, picture } = start(aliceHandle);
      const manager = yUndoPluginKey.getState(alice.state)?.undoManager;
      expect(manager?.undoStack).toHaveLength(1);
      expect(aliceHandle.removePendingPicture(picture.address)).toBeDefined();
      expect(manager?.undoStack).toHaveLength(1);
      sync();
      for (const view of [alice, bob]) {
        expect(view.state.doc.textContent).toBe(WORD);
        expect(attrs(view.state.doc)).toEqual([]);
      }
      expect(calls).toHaveLength(1);
    },
    SHARED_UNDO
  );
});

test("P10: a peer deletes the pending picture before settlement, and nothing comes back", async () => {
  await withTwoEditors(
    WORD,
    ({ alice, aliceHandle, bob, sync }) => {
      const { picture } = start(aliceHandle);
      sync();
      const { node, pos } = images(bob.state.doc)[0];
      bob.dispatch(bob.state.tr.delete(pos, pos + node.nodeSize));
      sync();
      const before = alice.state.doc;
      expect(aliceHandle.resolvePendingPicture(picture.address, PICTURE)).toBe(false);
      expect(aliceHandle.removePendingPicture(picture.address)).toBeUndefined();
      expect(alice.state.doc).toBe(before);
      expect(attrs(before)).toEqual([]);
    },
    SHARED_UNDO
  );
});

for (const lands of ["before undo", "after undo"] as const) {
  test(`${lands === "before undo" ? "P13" : "P12/P14"}: settlement ${lands} and redo restores the right address`, async () => {
    await withTwoEditors(
      WORD,
      ({ alice, aliceHandle, bob, sync }) => {
        const { calls, picture } = start(aliceHandle);
        if (lands === "before undo")
          expect(aliceHandle.resolvePendingPicture(picture.address, PICTURE)).toBe(true);
        sync();
        key(alice, "Mod-z");
        sync();
        for (const view of [alice, bob]) {
          expect(attrs(view.state.doc)).toEqual([]);
          expect(view.state.doc.textContent).toBe(WORD);
        }
        if (lands === "after undo")
          expect(aliceHandle.resolvePendingPicture(picture.address, PICTURE)).toBe(false);
        key(alice, "Mod-Shift-z");
        sync();
        for (const view of [alice, bob]) {
          expectGap(
            view.state.doc,
            lands === "before undo" ? { ...picture, address: STORED } : picture
          );
        }
        expect(calls).toHaveLength(1);
      },
      SHARED_UNDO
    );
  });
}

test("P15: typing before and after the picture is two different undo steps", async () => {
  await withTwoEditors(
    WORD,
    ({ alice, aliceHandle }) => {
      alice.dispatch(alice.state.tr.insertText("X", 1, 1));
      const { picture } = start(aliceHandle, png(), GAP + 1);
      const end = endOfParagraph(alice.state.doc, 0);
      alice.dispatch(alice.state.tr.insertText("Y", end, end));
      key(alice, "Mod-z");
      expectGap(alice.state.doc, picture, 0, "XcatXha");
      key(alice, "Mod-z");
      expect(attrs(alice.state.doc)).toEqual([]);
      expect(alice.state.doc.textContent).toBe(`X${WORD}`);
      key(alice, "Mod-z");
      expect(alice.state.doc.textContent).toBe(WORD);
    },
    SHARED_UNDO
  );
});

test("P16: a copied pending image and the moved original both settle in both editors", async () => {
  await withTwoEditors(
    `${WORD}\n\nCopy\n\nMove`,
    ({ alice, aliceHandle, bob, bobHandle, sync }) => {
      const { calls, picture } = start(aliceHandle);
      const peerCalls = host(bobHandle);
      sync();
      const original = images(bob.state.doc)[0];
      bob.dispatch(bob.state.tr.setSelection(NodeSelection.create(bob.state.doc, original.pos)));
      const clipboardData = new window.DataTransfer();
      bob.dom.dispatchEvent(new window.ClipboardEvent("copy", { clipboardData, cancelable: true }));
      const html = clipboardData.getData("text/html");
      expect(html).toContain(picture.address);
      placeCaret(bob, endOfParagraph(bob.state.doc, 1));
      withDomGlobals(["HTMLElement"], () =>
        paste(bob, [], html, clipboardData.getData("text/plain"))
      );
      expect(attrs(bob.state.doc)[1].title).toBe(picture.name);
      const tr = bob.state.tr.delete(original.pos, original.pos + original.node.nodeSize);
      bob.dispatch(tr.insert(endOfParagraph(tr.doc, 2), original.node));
      sync();
      expect(aliceHandle.resolvePendingPicture(picture.address, PICTURE)).toBe(true);
      sync();
      for (const view of [alice, bob]) {
        expect(view.state.doc.child(0).textContent).toBe(WORD);
        expect(view.state.doc.child(0).childCount).toBe(1);
        for (const index of [1, 2]) {
          expect(view.state.doc.child(index).lastChild?.attrs).toEqual({
            src: STORED,
            alt: picture.name,
            title: "",
          });
        }
        expect(images(view.state.doc)).toHaveLength(2);
      }
      expect(aliceHandle.getMarkdown().split(`![${picture.name}](${STORED})`)).toHaveLength(3);
      expect(calls).toHaveLength(1);
      expect(peerCalls).toHaveLength(0);
    },
    SHARED_UNDO
  );
});

test("P17: equal file names have separate addresses and settle or retry independently", async () => {
  await withTwoEditors(
    WORD,
    ({ alice, aliceHandle }) => {
      const calls = host(aliceHandle);
      const files = [png(), png()];
      placeCaret(alice, GAP);
      paste(alice, files);
      expect(calls).toHaveLength(1);
      expect(calls[0][0].file).toBe(files[0]);
      expect(calls[0][1].file).toBe(files[1]);
      const [{ picture: first }, { picture: second }] = calls[0];
      expect(first.address).not.toBe(second.address);
      expect(attrs(alice.state.doc)).toEqual([pendingAttrs(first), pendingAttrs(second)]);
      expect(aliceHandle.resolvePendingPicture(second.address, PICTURE)).toBe(true);
      const place = aliceHandle.removePendingPicture(first.address);
      if (!place) throw new Error("missing Retry place");
      expect(attrs(alice.state.doc)).toEqual([pendingAttrs({ ...second, address: STORED })]);
      expect(aliceHandle.insertPendingPicture(place, first)).toBe(true);
      expect(attrs(alice.state.doc)).toEqual([
        pendingAttrs(first),
        pendingAttrs({ ...second, address: STORED }),
      ]);
      const firstStored = STORED.replace("@v1", "@v2");
      expect(aliceHandle.resolvePendingPicture(first.address, `![shot.png](${firstStored})`)).toBe(
        true
      );
      expect(attrs(alice.state.doc)).toEqual([
        pendingAttrs({ ...first, address: firstStored }),
        pendingAttrs({ ...second, address: STORED }),
      ]);
    },
    SHARED_UNDO
  );
});

for (const type of ["application/pdf", "image/svg+xml", ""] as const) {
  test(`P18: ${type || "an empty file type"} becomes a bare reference separated from nearby words`, async () => {
    await withTwoEditors(
      WORD,
      ({ alice, aliceHandle }) => {
        const { picture } = start(aliceHandle, new window.File(["file"], "file", { type }));
        expect(aliceHandle.resolvePendingPicture(picture.address, REFERENCE)).toBe(true);
        expect(attrs(alice.state.doc)).toEqual([]);
        expect(alice.state.doc.textContent).toBe(`catXha ${REFERENCE} t`);
        expect(aliceHandle.getMarkdown().trim()).toBe(`catXha ${REFERENCE} t`);
      },
      SHARED_UNDO
    );
  });
}

test("P24: settlement after edit access is lost does not write the stored address", async () => {
  await withTwoEditors(
    WORD,
    ({ alice, aliceHandle }) => {
      const { picture } = start(aliceHandle);
      aliceHandle.setAccess("comment");
      const before = alice.state.doc;
      expect(aliceHandle.resolvePendingPicture(picture.address, PICTURE)).toBe(false);
      expect(aliceHandle.removePendingPicture(picture.address)).toBeUndefined();
      expect(alice.state.doc).toBe(before);
      expectGap(before, picture);
    },
    SHARED_UNDO
  );
});

test("P26: choosing a GIF in the empty line inserts there before the host call and then settles", async () => {
  await withTwoEditors(
    "Before\n\nBlank\n\nAfter",
    ({ alice, aliceHandle }) => {
      const at = endOfParagraph(alice.state.doc, 1) - "Blank".length;
      alice.dispatch(alice.state.tr.delete(at, at + "Blank".length));
      placeCaret(alice, at);
      const calls = host(aliceHandle);
      const input = openChoice(alice);
      expect(calls).toHaveLength(0);
      expect(images(alice.state.doc)).toHaveLength(0);
      const file = new window.File(["gif"], "shot.gif", { type: "image/gif" });
      choose(input, [file]);
      expect(calls).toHaveLength(1);
      expect(calls[0].map(({ file }) => file)).toEqual([file]);
      const [{ picture }] = calls[0];
      expect(images(alice.state.doc)[0].pos).toBe(at);
      expect(aliceHandle.resolvePendingPicture(picture.address, PICTURE)).toBe(true);
      expect(attrs(alice.state.doc)).toEqual([pendingAttrs({ ...picture, address: STORED })]);
    },
    SHARED_UNDO
  );
});

test("P27: cancel changes nothing and choosing the same file again is a new change", async () => {
  await withTwoEditors(
    WORD,
    ({ alice, aliceHandle }) => {
      alice.dispatch(alice.state.tr.delete(1, GAP + 1));
      const calls = host(aliceHandle);
      placeCaret(alice, 1);
      const input = openChoice(alice);
      const before = alice.state.doc;
      choose(input, []);
      expect(alice.state.doc).toBe(before);
      expect(calls).toHaveLength(0);
      const file = png();
      choose(openChoice(alice), [file]);
      expect(calls).toHaveLength(1);
      const [{ picture }] = calls[0];
      expect(aliceHandle.removePendingPicture(picture.address)).toBeDefined();
      placeCaret(alice, 1);
      // happy-dom has no native picker. Observe the value reset at the next click, which lets a
      // browser deliver another change for the same file.
      const picked = "C:\\fakepath\\shot.png";
      let value = picked;
      Object.defineProperty(input, "value", {
        configurable: true,
        get: () => value,
        set: (next: string) => {
          value = next;
        },
      });
      expect(openChoice(alice)).toBe(input);
      expect(value).toBe("");
      choose(input, [file]);
      expect(calls).toHaveLength(2);
      expect(calls[1].map(({ file }) => file)).toEqual([file]);
      expect(calls[1][0].picture.address).not.toBe(picture.address);
    },
    SHARED_UNDO
  );
});

for (const edit of ["types in the line", "deletes the line"] as const) {
  test(`P28: the file choice is declined when a peer ${edit}`, async () => {
    await withTwoEditors(
      "Blank\n\nOther",
      ({ alice, aliceHandle, bob, sync }) => {
        alice.dispatch(alice.state.tr.delete(1, 6));
        sync();
        placeCaret(alice, 1);
        const calls = host(aliceHandle);
        const input = openChoice(alice);
        if (edit === "types in the line") bob.dispatch(bob.state.tr.insertText("Peer", 1, 1));
        else bob.dispatch(bob.state.tr.delete(0, 2).delete(1, 6));
        sync();
        placeCaret(alice, 1);
        const before = alice.state.doc;
        choose(input, [png()]);
        expect(calls).toHaveLength(0);
        expect(alice.state.doc).toBe(before);
        // A fresh pick of this line still works.
        if (edit === "types in the line") alice.dispatch(alice.state.tr.delete(1, 5));
        placeCaret(alice, 1);
        choose(openChoice(alice), [png()]);
        expect(calls).toHaveLength(1);
      },
      SHARED_UNDO
    );
  });
}

test("P29: a JPEG drop uses the drop point even with the caret in code", async () => {
  await withTwoEditors(
    "```\ncode\n```\n\nleft right",
    ({ alice, aliceHandle }) => {
      placeCaret(alice, 1);
      expect(alice.state.selection.$head.parent.type.name).toBe("code_block");
      const calls = host(aliceHandle);
      const at = endOfParagraph(alice.state.doc, 1) - "right".length;
      const jpeg = new window.File(["jpeg"], "shot.jpg", { type: "image/jpeg" });
      expect(dropFiles(alice, at, [jpeg]).defaultPrevented).toBe(true);
      expect(calls).toHaveLength(1);
      const [{ picture }] = calls[0];
      expectGap(alice.state.doc, picture, 1, "left ", "right");
    },
    SHARED_UNDO
  );
});

test("P30: dragging the document's own image moves it once without calling the host", async () => {
  await withTwoEditors(
    "Before\n\nOther",
    ({ alice, aliceHandle, bob, sync }) => {
      const { calls, picture } = start(aliceHandle, png(), endOfParagraph(alice.state.doc, 0));
      expect(aliceHandle.resolvePendingPicture(picture.address, PICTURE)).toBe(true);
      sync();
      expect(alice.state.doc.toString()).toBe(
        'doc(paragraph("Before", image), paragraph("Other"))'
      );
      const image = images(alice.state.doc)[0];
      alice.dispatch(alice.state.tr.setSelection(NodeSelection.create(alice.state.doc, image.pos)));
      alice.posAtCoords = () => ({ pos: image.pos, inside: image.pos });
      const dataTransfer = new window.DataTransfer();
      drag(alice, "dragstart", dataTransfer);
      expect(alice.dragging).not.toBeNull();
      dataTransfer.items.add(png());
      // The editor's drop indicator uses block edges from DOM geometry, not posAtCoords.
      const first = alice.nodeDOM(0) as HTMLElement;
      const other = alice.nodeDOM(alice.state.doc.child(0).nodeSize) as HTMLElement;
      first.getBoundingClientRect = () => new window.DOMRect(0, 0, 100, 20);
      other.getBoundingClientRect = () => new window.DOMRect(0, 30, 100, 20);
      const at = endOfParagraph(alice.state.doc, 1);
      alice.posAtCoords = () => ({ pos: at, inside: -1 });
      expect(drag(alice, "drop", dataTransfer, 50).defaultPrevented).toBe(true);
      sync();
      for (const view of [alice, bob]) {
        expect(images(view.state.doc)).toHaveLength(1);
        expect(view.state.doc.child(0).textContent).toBe("Before");
        expect(view.state.doc.child(0).childCount).toBe(1);
        expect(view.state.doc.child(1).textContent).toBe("Other");
        expect(view.state.doc.child(2).firstChild?.attrs.src).toBe(STORED);
      }
      expect(calls).toHaveLength(1);
    },
    SHARED_UNDO
  );
});

test("P31: files take precedence over ordinary HTML and plain text still pastes normally", async () => {
  await withTwoEditors(
    WORD,
    ({ alice, aliceHandle }) => {
      const calls = host(aliceHandle);
      placeCaret(alice, GAP);
      expect(
        paste(alice, [png()], "<p>Clipboard HTML must not appear.</p>", "Not pasted")
          .defaultPrevented
      ).toBe(true);
      expect(calls).toHaveLength(1);
      expectGap(alice.state.doc, calls[0][0].picture);
      placeCaret(alice, endOfParagraph(alice.state.doc, 0));
      withDomGlobals(["HTMLElement"], () => paste(alice, [], "", "plain text"));
      expect(alice.state.doc.textContent).toBe(`${WORD}plain text`);
      expect(calls).toHaveLength(1);
    },
    SHARED_UNDO
  );
});

test("office paste: a PNG beside an HTML table pastes the cells without uploading", async () => {
  await withTwoEditors(
    "Before\n\nBlank\n\nAfter",
    ({ alice, aliceHandle, bob, sync }) => {
      const calls = host(aliceHandle);
      const at = endOfParagraph(alice.state.doc, 1) - "Blank".length;
      alice.dispatch(
        alice.state.tr.setSelection(TextSelection.create(alice.state.doc, at, at + "Blank".length))
      );
      withDomGlobals(["HTMLElement", "CSSStyleRule"], () =>
        paste(
          alice,
          [png()],
          "<table><tr><td>A1</td><td>B1</td></tr><tr><td>A2</td><td>B2</td></tr></table>"
        )
      );
      const table = alice.state.doc.children.find((node) => node.type.name === "table");
      expect(table?.children.map((row) => row.children.map((cell) => cell.textContent))).toEqual([
        ["A1", "B1"],
        ["A2", "B2"],
      ]);
      expect(alice.state.doc.textContent).toBe("BeforeA1B1A2B2After");
      expect(images(alice.state.doc)).toHaveLength(0);
      expect(calls).toHaveLength(0);
      sync();
      expect(bob.state.doc.toJSON()).toEqual(alice.state.doc.toJSON());
    },
    SHARED_UNDO
  );
});

test("office paste: a PNG beside Office body text pastes the text without uploading", async () => {
  await withTwoEditors(
    WORD,
    ({ alice, aliceHandle, bob, sync }) => {
      const calls = host(aliceHandle);
      placeCaret(alice, GAP);
      withDomGlobals(["HTMLElement", "CSSStyleRule"], () =>
        paste(
          alice,
          [png()],
          `<html xmlns:o="urn:schemas-microsoft-com:office:office"><head>
            <meta name="Generator" content="Microsoft Word">
          </head><body><p class="MsoNormal">Office paragraph.</p></body></html>`
        )
      );
      expect(alice.state.doc.textContent).toBe("catXhaOffice paragraph.t");
      expect(images(alice.state.doc)).toHaveLength(0);
      expect(calls).toHaveLength(0);
      sync();
      expect(bob.state.doc.toJSON()).toEqual(alice.state.doc.toJSON());
    },
    SHARED_UNDO
  );
});

test("office paste: image-only whitespace ignores Office header text and uploads the PNG", async () => {
  await withTwoEditors(
    WORD,
    ({ alice, aliceHandle, bob, sync }) => {
      const calls = host(aliceHandle);
      const file = png();
      placeCaret(alice, GAP);
      expect(
        paste(
          alice,
          [file],
          `<html xmlns:o="urn:schemas-microsoft-com:office:office"><head>
            <title>Office clipboard metadata</title>
            <meta name="Generator" content="Microsoft Word">
            <style>p.MsoNormal { margin: 0; }</style>
          </head><body> \n<p class="MsoNormal">&nbsp;<img src="file:///clipboard.png"> \t</p>\n </body></html>`
        ).defaultPrevented
      ).toBe(true);
      expect(calls).toHaveLength(1);
      const [{ picture }] = calls[0];
      expect(calls[0][0].file).toBe(file);
      expectGap(alice.state.doc, picture);
      expect(aliceHandle.resolvePendingPicture(picture.address, PICTURE)).toBe(true);
      expectGap(alice.state.doc, { ...picture, address: STORED });
      expect(alice.state.doc.textContent).toBe(WORD);
      sync();
      expect(bob.state.doc.toJSON()).toEqual(alice.state.doc.toJSON());
    },
    SHARED_UNDO
  );
});

test("P32: paste keeps the selected text and inserts at the selection's end", async () => {
  await withTwoEditors(
    WORD,
    ({ alice, aliceHandle }) => {
      const calls = host(aliceHandle);
      alice.dispatch(alice.state.tr.setSelection(TextSelection.create(alice.state.doc, GAP, 1)));
      paste(alice, [png()]);
      expect(calls).toHaveLength(1);
      expectGap(alice.state.doc, calls[0][0].picture);
    },
    SHARED_UNDO
  );
});

test("P34: paste creates a pending UUID without crypto.randomUUID", async () => {
  await withTwoEditors(
    WORD,
    ({ alice, aliceHandle }) => {
      const own = Object.getOwnPropertyDescriptor(crypto, "randomUUID");
      Object.defineProperty(crypto, "randomUUID", { configurable: true, value: undefined });
      try {
        const { picture } = start(aliceHandle);
        expect(isPendingPictureAddress(picture.address)).toBe(true);
        expectGap(alice.state.doc, picture);
      } finally {
        if (own) Object.defineProperty(crypto, "randomUUID", own);
        else Reflect.deleteProperty(crypto, "randomUUID");
      }
    },
    SHARED_UNDO
  );
});

test("P35: settlement preserves the exact file name instead of the parsed caption", async () => {
  await withTwoEditors(
    WORD,
    ({ alice, aliceHandle }) => {
      const name = "a&amp;b [x]\\y  z.png";
      const { picture } = start(aliceHandle, png(name));
      expect(
        aliceHandle.resolvePendingPicture(picture.address, `![${pictureCaption(name)}](${STORED})`)
      ).toBe(true);
      expectGap(alice.state.doc, { address: STORED, name });
    },
    SHARED_UNDO
  );
});

test("settlement, removal and Retry keep a destroyed editor unchanged", async () => {
  await withTwoEditors(
    WORD,
    async ({ aliceHandle, server, sync }) => {
      const { picture } = start(aliceHandle);
      const place = aliceHandle.removePendingPicture(picture.address);
      if (!place) throw new Error("missing Retry place");
      expect(aliceHandle.insertPendingPicture(place, picture)).toBe(true);
      sync();
      const before = server.getXmlFragment("prosemirror").toString();
      await aliceHandle.destroy();
      expect(aliceHandle.resolvePendingPicture(picture.address, PICTURE)).toBe(false);
      expect(aliceHandle.removePendingPicture(picture.address)).toBeUndefined();
      expect(aliceHandle.insertPendingPicture(place, picture)).toBe(false);
      sync();
      expect(server.getXmlFragment("prosemirror").toString()).toBe(before);
    },
    SHARED_UNDO
  );
});
