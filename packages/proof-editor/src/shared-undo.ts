import { $prose } from "@milkdown/kit/utils";
import { closeHistory, isHistoryTransaction } from "@milkdown/prose/history";
import { keydownHandler } from "@milkdown/prose/keymap";
import { type EditorState, Plugin, PluginKey, type Transaction } from "@milkdown/prose/state";
import type { EditorView } from "@milkdown/prose/view";
import {
  defaultDeleteFilter,
  defaultProtectedNodes,
  redo,
  undo,
  ySyncPluginKey,
  yUndoPluginKey,
} from "y-prosemirror";
import * as Y from "yjs";

function runSharedUndo(state: EditorState, action: "undo" | "redo"): boolean {
  const manager: Y.UndoManager | undefined = yUndoPluginKey.getState(state)?.undoManager;
  const stack = action === "undo" ? manager?.undoStack : manager?.redoStack;
  if (!manager || !stack?.length) return false;
  if (action === "redo") {
    redo(state);
    return true;
  }
  // y-prosemirror puts the caret where a step saved it before its edit, read from
  // `beforeTransactionSelection`, which its `stack-item-popped` listener sets. Yjs emits that
  // event only after the undo has redrawn the editor, which then keeps the caret from before the
  // undo: on another item, or another offset, once the undo removes the item that held it. So set
  // it as the undo's observers start, from the step Yjs applied: it skips a step a peer's edits
  // left with nothing to undo. Not a node selection: it can name a node a peer has deleted, which
  // the restore then fails to select, so the undo keeps the caret it maps. A redo step saves no
  // caret from before its edit, so a redo keeps the caret it maps too.
  const binding = ySyncPluginKey.getState(state)?.binding;
  const handOver = (transaction: Y.Transaction) => {
    const saved = transaction.origin === manager ? manager.currStackItem?.meta.get(binding) : null;
    if (saved?.type === "text" || saved?.type === "all") binding.beforeTransactionSelection = saved;
  };
  manager.doc.on("beforeObserverCalls", handOver);
  try {
    undo(state);
  } finally {
    manager.doc.off("beforeObserverCalls", handOver);
  }
  return true;
}

const sharedKeys = keydownHandler({
  "Mod-z": (state) => runSharedUndo(state, "undo"),
  "Mod-Shift-z": (state) => runSharedUndo(state, "redo"),
  "Mod-y": (state) => runSharedUndo(state, "redo"),
});

export function sharedUndoKeyDown(view: EditorView, event: KeyboardEvent): boolean {
  return view.editable && sharedKeys(view, event);
}

export function sharedUndoBeforeInput(view: EditorView, event: InputEvent): boolean {
  if (!view.editable) return false;
  const action =
    event.inputType === "historyUndo" ? "undo" : event.inputType === "historyRedo" ? "redo" : null;
  if (action === null || !runSharedUndo(view.state, action)) return false;
  event.preventDefault();
  return true;
}

const { destroy: destroyUndoListeners } = Object.getPrototypeOf(Y.UndoManager.prototype) as {
  destroy(this: Y.UndoManager): void;
};

export class EditorUndoManager extends Y.UndoManager {
  closeStep(): void {
    super.stopCapturing();
  }

  override stopCapturing(): void {
    // y-prosemirror also calls this for non-history writes such as each heading-id update.
    // They must not split consecutive typing. Keep Yjs's own boundary during undo or redo.
    if (this.undoing || this.redoing) super.stopCapturing();
  }

  override destroy(): void {
    // Reconfiguring plugins replaces the yUndo plugin view, not its state. Clear the departing
    // view's stack listeners without detaching the manager from the document.
    destroyUndoListeners.call(this);
  }

  release(): void {
    super.destroy();
  }
}

export function createEditorUndoManager(fragment: Y.XmlFragment): EditorUndoManager {
  return new EditorUndoManager(fragment, {
    trackedOrigins: new Set([ySyncPluginKey]),
    deleteFilter: (item) => defaultDeleteFilter(item, defaultProtectedNodes),
    captureTransaction: (tr) => tr.meta.get("addToHistory") !== false,
  });
}

/** Close the Yjs typing group without dispatching an editor transaction. */
export function closeSharedUndoStep(view: EditorView): void {
  const manager: Y.UndoManager | undefined = yUndoPluginKey.getState(view.state)?.undoManager;
  if (manager instanceof EditorUndoManager) manager.closeStep();
}

/** Close the typing group in both histories, before or after a discrete editor action. */
export function separateUndoStep(view: EditorView): void {
  view.dispatch(closeHistory(view.state.tr));
  closeSharedUndoStep(view);
}

/** Record the action apart from typing on either side of it in both histories. */
export function dispatchAsOwnUndoStep(view: EditorView, tr: Transaction): void {
  closeSharedUndoStep(view);
  view.dispatch(closeHistory(tr));
  separateUndoStep(view);
}

const batchMarker = new PluginKey("sharedUndoBatch");

// y-prosemirror reads addToHistory from only the last transaction in a batch. An appended
// non-history write (such as stamping a split paragraph's block id) must not hide a local edit.
// A no-step marker makes the batch recordable in Yjs without adding a ProseMirror history step.
export const sharedUndoBatchPlugin = $prose(
  () =>
    new Plugin({
      key: batchMarker,
      appendTransaction(transactions, _oldState, state) {
        const last = transactions.at(-1);
        if (!last || last.getMeta(batchMarker) || last.getMeta("addToHistory") !== false) return;
        const root = last.getMeta("appendedTransaction") as Transaction | undefined;
        if (
          !root?.docChanged ||
          root.getMeta("addToHistory") === false ||
          root.getMeta(ySyncPluginKey) !== undefined ||
          isHistoryTransaction(root)
        ) {
          return;
        }
        return state.tr.setMeta(batchMarker, true);
      },
    })
);
