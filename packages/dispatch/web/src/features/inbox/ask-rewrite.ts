// Rewrite and Define: what a read carries of a rewrite - the `rewrite` every
// read of an ask declares in `@legion/contracts` - which wording a card shows of a
// rewritten ask, and where the words a reader defines stand. The routes themselves are the typed
// client's (`api.rewriteAsk`, `api.defineWords`, `api.getDefinition`).
import type { TextRewrite, TextWording } from "../../api/types";
import { compareTimestamps } from "../../lib/timestamps";

/**
 * The wording a rewritten text shows while its badge shows the original: the read's `original`,
 * where the rewrite is in place (`rewritten`) and the reader asked for it (`shown`). A rewrite
 * that runs or failed left the text as it was, so it has no other wording to show.
 */
export function originalWording(
  rewrite: Pick<TextRewrite, "original" | "state"> | undefined,
  shown: boolean
): TextWording | undefined {
  return shown && rewrite?.state === "rewritten" ? rewrite.original : undefined;
}

/** An option of a rewritten ask as `original`, the wording its agent wrote, holds it: its label,
 *  which a rewrite never changes, with the description the agent wrote, or none. */
export function originalOption(
  option: { readonly label: string },
  original: TextWording
): { description?: string; label: string } {
  const before = original.options?.find((one) => one.label === option.label);
  return before?.description === undefined
    ? { label: option.label }
    : { description: before.description, label: option.label };
}

/** The newer of two readings of one text's rewrite, by when each was started, written or failed
 *  (`at`): a press's own answer and the read that is refreshed behind it. Of two at one instant,
 *  the read's is the later reading. */
export function newerRewrite(
  answer: TextRewrite | undefined,
  read: TextRewrite | undefined
): TextRewrite | undefined {
  if (answer === undefined) return read;
  if (read === undefined) return answer;
  return compareTimestamps(read.at, answer.at) >= 0 ? read : answer;
}

/** Where the words a reader selected stand, as `POST /api/v1/definitions` names it: in an ask,
 *  a decision block's included (`ask_id`), or in a document of an issue or a project, by its id
 *  (`document`). `version` is the saved version of the document the page draws (`VersionView`),
 *  at which Dispatch reads the document, and a decision block's question and options; the live
 *  document names none, and is read at its latest version. */
export type DefinitionPlace = ({ readonly ask_id: string } | { readonly document: string }) & {
  readonly version?: number;
};
