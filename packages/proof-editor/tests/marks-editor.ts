import { undoDepth } from "@milkdown/kit/prose/history";
import type { EditorView } from "@milkdown/kit/prose/view";
import { prosemirrorToYXmlFragment, yUndoPluginKey } from "y-prosemirror";
import * as Y from "yjs";
import {
  type CreateProofEditorOptions,
  createProofEditor,
  type ProofEditorHandle,
} from "../src/lib";
import { createHeadlessProof } from "../src/lib-headless.js";
import { withDomWindow } from "./dom-window";
import { withDomGlobals } from "./paste";

/**
 * The keydown each chord `press` sends, as a browser reports it. A browser reports Shift+Z as key
 * "Z" with key code 90; prosemirror-keymap finds "Mod-Shift-z" through the key code. An arrow
 * keeps its key name with Shift held, as prosemirror-tables' keymap reads it ("Shift-ArrowDown").
 */
const KEYS = {
  "Mod-z": { key: "z", keyCode: 90, ctrlKey: true, shiftKey: false },
  "Mod-Shift-z": { key: "Z", keyCode: 90, ctrlKey: true, shiftKey: true },
  "Mod-y": { key: "y", keyCode: 89, ctrlKey: true, shiftKey: false },
  Backspace: { key: "Backspace", keyCode: 8, ctrlKey: false, shiftKey: false },
  Enter: { key: "Enter", keyCode: 13, ctrlKey: false, shiftKey: false },
  Tab: { key: "Tab", keyCode: 9, ctrlKey: false, shiftKey: false },
  "Shift-Tab": { key: "Tab", keyCode: 9, ctrlKey: false, shiftKey: true },
  ArrowDown: { key: "ArrowDown", keyCode: 40, ctrlKey: false, shiftKey: false },
  "Shift-ArrowDown": { key: "ArrowDown", keyCode: 40, ctrlKey: false, shiftKey: true },
  ArrowUp: { key: "ArrowUp", keyCode: 38, ctrlKey: false, shiftKey: false },
  "Shift-ArrowUp": { key: "ArrowUp", keyCode: 38, ctrlKey: false, shiftKey: true },
  "Shift-ArrowRight": { key: "ArrowRight", keyCode: 39, ctrlKey: false, shiftKey: true },
} as const;

export function keyEvent(chord: keyof typeof KEYS): KeyboardEvent {
  return new window.KeyboardEvent("keydown", {
    bubbles: true,
    cancelable: true,
    ...KEYS[chord],
  });
}

export function pressKey(view: EditorView, chord: keyof typeof KEYS): KeyboardEvent {
  const event = keyEvent(chord);
  // The checkbox plugin checks the browser's global constructor during DOM dispatch.
  withDomGlobals(["KeyboardEvent"], () => view.dispatchEvent(event));
  return event;
}

/**
 * Types `text` over the selection as ProseMirror's keypress listener does: every
 * `handleTextInput` first, then its own `insertText` over the selection when none takes it.
 * happy-dom does not deliver a synthetic keypress to that listener, so the harness makes the calls
 * itself.
 */
export function typeText(view: EditorView, text: string): void {
  const { from, to } = view.state.selection;
  const deflt = () => view.state.tr.insertText(text);
  if (!view.someProp("handleTextInput", (handle) => handle(view, from, to, text, deflt))) {
    view.dispatch(deflt());
  }
}

export interface MarksEditor {
  readonly handle: ProofEditorHandle;
  readonly view: EditorView;
  /** Offers the key to the view and its plugins as a reader's keydown reaches them (each
   *  `handleDOMEvents.keydown`, then `handleKeyDown`). Mod+Z takes ProseMirror history first in
   *  local mode; in shared mode it takes Yjs first, falling back to ProseMirror on an empty
   *  stack. */
  press(chord: keyof typeof KEYS): void;
  depths(): { history: number; yjs: number };
  readonly ydoc: Y.Doc;
}

/**
 * Runs `run` against the editor `createProofEditor` builds - Milkdown's presets, the collab
 * binding with both undo managers, and every plugin of the stack - in happy-dom, configured as
 * Dispatch's margin configures it, over `seed`: a string is parsed (with `options.blockSchema`
 * when given) into a new Y.Doc, and a Y.Doc is used as its caller seeded it. `options` adds to or
 * overrides that configuration (an `onMarkAction`, `access`, a `blockSchema`). The real stack
 * matters: plugins such as commonmark's hard-break mark cleaner append transactions after a mark
 * write, and only the whole stack shows what reaches each undo manager.
 */
export async function withMarksEditor(
  seed: string | Y.Doc,
  run: (editor: MarksEditor) => void | Promise<void>,
  options: Partial<Omit<CreateProofEditorOptions, "ydoc">> = {}
): Promise<void> {
  let ydoc: Y.Doc;
  if (typeof seed === "string") {
    ydoc = new Y.Doc();
    const { parseMarkdown } = await createHeadlessProof({ blockSchema: options.blockSchema });
    prosemirrorToYXmlFragment(parseMarkdown(seed), ydoc.getXmlFragment("prosemirror"));
  } else {
    ydoc = seed;
  }
  await withDomWindow(async (window) => {
    const root = window.document.body.appendChild(window.document.createElement("div"));
    const handle = await createProofEditor(root as unknown as HTMLElement, {
      heatMapMode: "hidden",
      onMarkClick: () => {},
      onMarkHover: () => {},
      user: { color: "#0369a1", name: "alice" },
      ydoc,
      ...options,
    });
    const { view } = handle;
    try {
      await run({
        depths: () => ({
          history: undoDepth(view.state),
          yjs: yUndoPluginKey.getState(view.state)?.undoManager.undoStack.length ?? -1,
        }),
        handle,
        press: (chord) => {
          const event = keyEvent(chord);
          // What ProseMirror's own keydown listener does with the event (prosemirror-view's
          // `dispatchEvent`): it offers the event to each plugin's handleDOMEvents.keydown, and
          // only when none of them takes it, by returning true or preventing its default, does
          // its keydown handler offer it to every plugin's handleKeyDown in order. The editor's
          // tableKeyboardPlugin takes Backspace there first: on a row selection it deletes the
          // selected rows. happy-dom does not deliver a synthetic keydown to that listener, so the
          // harness makes the calls itself. The task checkboxes' and the link card's keydown
          // handlers ask whether the event is a `KeyboardEvent`, a global a browser has and Bun
          // does not, so for the press that global is the window's.
          withDomGlobals(["KeyboardEvent"], () => {
            const taken = view.someProp("handleDOMEvents", (handlers) =>
              handlers.keydown ? handlers.keydown(view, event) || event.defaultPrevented : false
            );
            if (!taken) {
              view.someProp("handleKeyDown", (handleKeyDown) => handleKeyDown(view, event));
            }
          });
        },
        view,
        ydoc,
      });
    } finally {
      // The editor's own teardown runs after its view's, and its plugins' teardown needs the DOM.
      await handle.destroy();
    }
  });
}
