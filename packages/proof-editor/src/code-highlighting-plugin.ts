import type { Node as ProseMirrorNode } from "@milkdown/kit/prose/model";
import { Plugin, PluginKey } from "@milkdown/kit/prose/state";
import { Decoration, DecorationSet, type EditorView } from "@milkdown/kit/prose/view";
import { $prose } from "@milkdown/kit/utils";
import type { CodeHighlighter, CodeToken } from "./code-highlighting";
import { canReadTheCaret, readThePage } from "./progressive-build";

const key = new PluginKey<DecorationSet>("code-highlighting");

/** Colour is view state, never a mark, a document attribute or a Yjs update. */
export function codeHighlightingPlugin(highlightCode?: CodeHighlighter) {
  // Immutable, unchanged blocks retain their tokens without another host request.
  const tokens = new WeakMap<ProseMirrorNode, readonly CodeToken[]>();
  function decorations(doc: ProseMirrorNode, mapped: DecorationSet): DecorationSet {
    const spans: Decoration[] = [];
    doc.descendants((node, position) => {
      if (node.type.name !== "code_block") return;
      const language = node.attrs.language;
      if (typeof language !== "string" || language.length === 0) return false;
      const cached = tokens.get(node);
      if (cached === undefined) {
        const from = position + 1;
        const to = from + node.content.size;
        for (const span of mapped.find(from, to)) {
          if (span.from >= from && span.to <= to && span.spec.language === language)
            spans.push(span);
        }
      } else {
        for (const token of cached) {
          spans.push(
            Decoration.inline(
              position + 1 + token.from,
              position + 1 + token.to,
              { class: "proof-code-token", style: token.style },
              { inclusiveStart: true, inclusiveEnd: true, language }
            )
          );
        }
      }
      return false;
    });
    return DecorationSet.create(doc, spans);
  }

  return $prose(
    () =>
      new Plugin<DecorationSet>({
        key,
        state: {
          init: () => DecorationSet.empty,
          apply(transaction, previous) {
            return transaction.docChanged || transaction.getMeta(key)
              ? decorations(transaction.doc, previous.map(transaction.mapping, transaction.doc))
              : previous;
          },
        },
        props: { decorations: (state) => key.getState(state) },
        view(view) {
          const pending = new Map<ProseMirrorNode, { cancel: () => void }>();
          let destroyed = false;
          let redrawQueued = false;
          // The redraw has ProseMirror write the editor's selection over the page's, so it first
          // reads a caret move the page holds unread (`readThePage`), where `canReadTheCaret`
          // allows, and then writes the caret the page already shows.
          function redraw(): void {
            if (redrawQueued) return;
            redrawQueued = true;
            // A host cache can answer during a view update. Read and dispatch only after it returns.
            queueMicrotask(() => {
              redrawQueued = false;
              if (destroyed || view.isDestroyed) return;
              if (canReadTheCaret(view)) readThePage(view);
              view.dispatch(view.state.tr.setMeta(key, true).setMeta("addToHistory", false));
            });
          }
          function highlightDocument(view: EditorView): void {
            if (highlightCode === undefined) return;
            const blocks = new Set<ProseMirrorNode>();
            view.state.doc.descendants((node) => {
              if (node.type.name !== "code_block") return;
              if (typeof node.attrs.language === "string" && node.attrs.language.length > 0)
                blocks.add(node);
              return false;
            });
            for (const [node, request] of pending) {
              if (blocks.has(node)) continue;
              pending.delete(node);
              request.cancel();
            }
            for (const node of blocks) {
              if (tokens.has(node) || pending.has(node)) continue;
              const request = { cancel: () => {} };
              pending.set(node, request);
              request.cancel = highlightCode(node.textContent, node.attrs.language, (answer) => {
                if (destroyed || pending.get(node) !== request) return;
                pending.delete(node);
                // Failed nodes have no retained request and can retry on a later document pass.
                if (answer === undefined) return;
                tokens.set(node, answer);
                redraw();
              });
            }
          }
          highlightDocument(view);
          return {
            update(view, previous) {
              if (view.state.doc !== previous.doc) highlightDocument(view);
            },
            destroy() {
              destroyed = true;
              for (const request of pending.values()) request.cancel();
              pending.clear();
            },
          };
        },
      })
  );
}
