// Define in a document: the reader selects words of a
// document and presses Define on the selection bar, `d`, or the editor's own chord; what the
// words mean there is drawn beside them (`DefinePopover`). The live document and a past version
// both offer it, wherever they are drawn, for a document of an issue and of a project alike.
import { type ReactNode, type RefObject, useCallback, useRef, useState } from "react";

import type { Artifact, Ask } from "../../api/types";
import type { DefinitionPlace } from "../inbox/ask-rewrite";
import { DefinePopover, type SelectedWords, selectedWordsIn } from "../inbox/DefinePopover";
import type { KeyBinding } from "../shell/keymap";
import type { EditorHandle } from "./editor";

/** Where words of `artifact` stand: the document itself, by its id, which Dispatch reads at its
 *  latest version. Only a document has words to define: a file, an image and an agent
 *  conversation's upload offer no Define, as `POST /api/v1/definitions` refuses them. */
export function documentPlace(
  artifact: Pick<Artifact, "id" | "kind" | "session_id"> | undefined
): DefinitionPlace | undefined {
  if (artifact === undefined || artifact.kind !== "doc" || artifact.session_id !== null) {
    return undefined;
  }
  return { document: artifact.id };
}

/** The decision block enclosing `node` inside `root`, if any. */
function enclosingAskFrame(node: Node, root: HTMLElement): HTMLElement | undefined {
  const element = node instanceof Element ? node : node.parentElement;
  const frame = element?.closest<HTMLElement>('[data-proof-block-type="ask"][data-block-id]');
  return frame != null && root.contains(frame) ? frame : undefined;
}

/** The decision block the whole selection lies inside, by its block id, or undefined when the
 *  selection starts outside a block or runs past it into the document. */
function selectedBlock(root: HTMLElement | null): string | undefined {
  const selection = window.getSelection();
  if (root === null || selection === null || selection.rangeCount === 0) return undefined;
  const range = selection.getRangeAt(0);
  const start = enclosingAskFrame(range.startContainer, root);
  if (start === undefined) return undefined;
  if (enclosingAskFrame(range.endContainer, root) !== start) return undefined;
  return start.getAttribute("data-block-id") ?? undefined;
}

/**
 * The editor's `onDefine` for the document drawn under `root`, and the answer it opens. Words in
 * one of the document's decision blocks are words of its ask (`asks`, by `block_id`), which get
 * an ask's definition, the asking agent's answer with it; every other word is the document's.
 * Both name the version `place` names, the saved version the page draws, so Dispatch reads the
 * document and a block's question and options as the reader reads them. `retryKey` is the key
 * that defines here, which a failed definition names. `define` is one function for the view's
 * life, since the editor is built with it: it reads `place` and `asks` as they stand when it is
 * pressed.
 */
export function useDocumentDefine(
  root: RefObject<HTMLElement | null>,
  place: DefinitionPlace | undefined,
  asks: readonly Pick<Ask, "block_id" | "id">[],
  retryKey: string
): { define: () => void; popover: ReactNode } {
  const [shown, setShown] = useState<
    { readonly place: DefinitionPlace; readonly words: SelectedWords } | undefined
  >(undefined);
  const latest = useRef({ asks, place });
  latest.current = { asks, place };
  const define = useCallback(() => {
    const selected = selectedWordsIn(root.current);
    const { asks: current, place: where } = latest.current;
    if (selected === null || where === undefined) return;
    const block = selectedBlock(root.current);
    const ask = block === undefined ? undefined : current.find((one) => one.block_id === block);
    const { version } = where;
    setShown({
      place:
        ask === undefined
          ? where
          : version === undefined
            ? { ask_id: ask.id }
            : { ask_id: ask.id, version },
      words: selected,
    });
  }, [root]);
  return {
    define,
    popover:
      shown === undefined ? null : (
        <DefinePopover
          column={shown.words.column}
          onClose={() => setShown(undefined)}
          place={shown.place}
          range={shown.words.range}
          rect={shown.words.rect}
          retryKey={retryKey}
          words={shown.words.words}
        />
      ),
  };
}

/** `d`, on the Define button's own path (`defineSelection`), while words of the document drawn
 *  under `root` are selected and no text field has the focus. */
export function defineKey(
  root: RefObject<HTMLElement | null>,
  editor: () => EditorHandle | undefined
): KeyBinding {
  return {
    effect: "moves nothing",
    id: "define-selection",
    keys: "d",
    label: "Define selected words",
    // The palette's own field takes the selection, so a row of it would define nothing.
    palette: false,
    run: () => editor()?.defineSelection(),
    when: () => editor() !== undefined && selectedWordsIn(root.current) !== null,
  };
}
