import type { Node as ProseMirrorNode, Schema } from "@milkdown/kit/prose/model";
import { Plugin, PluginKey, type Transaction } from "@milkdown/kit/prose/state";
import { Mapping } from "@milkdown/kit/prose/transform";
import type { EditorView } from "@milkdown/kit/prose/view";
import { $prose } from "@milkdown/kit/utils";
import { isTheDocumentsOwn } from "./progressive-build";
import { promotedHeader } from "./table-commands";
import { eachChangedTable, isADocumentLoad } from "./table-editing";

/** Let the live Yjs reader construct an incomplete table instead of deleting its Yjs element.
 *  Leave the content match, used by local editing commands, unchanged. */
export function relaxTableContentCheck(schema: Schema): void {
  const { table, table_header_row, table_row } = schema.nodes;
  if (!table) return;
  table.validContent = (content) => {
    for (let i = 0; i < content.childCount; ++i) {
      const row = content.child(i);
      if (row.type !== table_row && !(i === 0 && row.type === table_header_row)) return false;
      if (!table.allowsMarks(row.marks)) return false;
    }
    return true;
  };
}

function changedTables(
  before: ProseMirrorNode,
  doc: ProseMirrorNode,
  transactions: readonly Transaction[]
) {
  const tables = new Map<number, ProseMirrorNode>();
  const read = (from: number, to: number) => {
    doc.nodesBetween(from, to, (node, pos) => {
      if (node.type.name !== "table") return true;
      tables.set(pos, node);
      return false;
    });
  };
  if (transactions.some(isTheDocumentsOwn)) {
    // y-prosemirror replaces the entire document even when the peer changed one cell, so the step
    // maps would cover every table; `eachChangedTable` reads only the tables the change changed.
    eachChangedTable(before, doc, (table, pos) => {
      tables.set(pos, table);
      return true;
    });
  } else {
    const mapping = new Mapping();
    for (const tr of transactions) mapping.appendMapping(tr.mapping);
    for (const [i, map] of mapping.maps.entries()) {
      const after = mapping.slice(i + 1);
      map.forEach((_oldFrom, _oldTo, from, to) => {
        read(after.map(from, -1), after.map(to, 1));
      });
    }
  }
  return tables;
}

const repairKey = new PluginKey<boolean>("dispatch-table-repair");

export const tableRepairPlugin = $prose(() => {
  let view: EditorView | undefined;
  let queued = false;
  const flush = () => {
    if (queued || !view?.editable || !repairKey.getState(view.state)) return;
    queued = true;
    queueMicrotask(() => {
      queued = false;
      if (!view || view.isDestroyed || !view.editable || !repairKey.getState(view.state)) return;
      // The remote dispatch has left the y-prosemirror mutex. This update gives its
      // sync view a chance to write the already-repaired document back to Yjs.
      view.dispatch(view.state.tr.setMeta(repairKey, false).setMeta("addToHistory", false));
    });
  };
  return new Plugin<boolean>({
    key: repairKey,
    state: {
      init: () => false,
      apply(tr, pending) {
        return tr.getMeta(repairKey) ?? pending;
      },
    },
    view(current) {
      view = current;
      flush();
      return {
        update: flush,
        destroy() {
          view = undefined;
        },
      };
    },
    appendTransaction(transactions, oldState, state) {
      if (!view?.editable || oldState.doc === state.doc) return;
      // A load is not an edit: a table it brings, such as a header row alone, waits for the
      // reader's first edit of it to be repaired, as ./table-editing.ts's repair waits.
      if (transactions.some(isADocumentLoad)) return;
      const remote = transactions.some((tr) =>
        isTheDocumentsOwn(tr.getMeta("appendedTransaction") ?? tr)
      );
      const { paragraph, table_cell, table_header_row, table_row } = state.schema.nodes;
      let repair: Transaction | undefined;
      for (const [pos, table] of changedTables(oldState.doc, state.doc, transactions)) {
        const first = table.firstChild;
        if (!first) {
          repair ??= state.tr;
          const at = repair.mapping.map(pos);
          const $at = repair.doc.resolve(at);
          const index = $at.index();
          if ($at.parent.canReplace(index, index + 1)) repair.delete(at, at + table.nodeSize);
          else repair.replaceWith(at, at + table.nodeSize, paragraph.create());
        } else if (first.type === table_header_row) {
          // A zero-column table is GFM's tableEditing's to remove, which it does in this same
          // batch for a table the batch changed.
          if (table.childCount > 1 || first.childCount === 0) continue;
          const empty = paragraph.create();
          const cells = first.children.map((cell) =>
            table_cell.create({ alignment: cell.attrs.alignment }, empty)
          );
          repair ??= state.tr;
          repair.insert(
            repair.mapping.map(pos + table.nodeSize - 1),
            table_row.create(null, cells)
          );
        } else {
          repair ??= state.tr;
          const at = repair.mapping.map(pos + 1);
          repair.replaceWith(at, at + first.nodeSize, promotedHeader(first));
        }
      }
      const peerRepair =
        remote &&
        (repair !== undefined ||
          transactions.some((tr) => tr.docChanged && !isTheDocumentsOwn(tr)));
      if (peerRepair && !repairKey.getState(state)) {
        repair ??= state.tr;
        repair.setMeta(repairKey, true);
      }
      return repair?.setMeta("addToHistory", false);
    },
  });
});
