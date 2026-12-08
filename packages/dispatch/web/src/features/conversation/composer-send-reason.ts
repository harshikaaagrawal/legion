import { ApiError } from "../../api/client";
import { postDeletion } from "../refs/post-marks";
import { ownWords } from "../threads/quote-reply";
import { SendStoppedError } from "../writes/keyed-write";
import type { ComposerKind, ReplyListing, ReplyParent, ReplyTarget } from "./composer-model";
import { COMPOSER_WORDS, type ComposerWords, DISCARD_DRAFT_LABEL } from "./composer-words";
import {
  addressWords,
  commandWithoutTextRefusal,
  type DeliveryPlan,
  type SentDraft,
  type SentRequest,
} from "./send-request";
import type { OfferedDraft } from "./useKeptDrafts";

/** Where a reply to a deleted post goes instead. The issue page's host says both in one line. */
const DELETED_REPLY_WAY = "Press Cancel reply to send it as a message that answers none.";

/**
 * Why Send refuses a draft it is not busy with, or undefined when it would take it: an empty
 * draft, and a delivery command with nothing after it - `/btw ` alone, where the box holds text
 * and Send is still dead. A save or an upload in flight names itself on the button instead. The
 * words are `refusals`, the host's or the composer's own (`COMPOSER_WORDS`).
 */
function draftRefusal(
  kind: ComposerKind,
  body: string,
  replacement: string,
  outbound: DeliveryPlan,
  refusals: ComposerWords["refusals"]
): string | undefined {
  if (kind === "suggestion") {
    return replacement.trim() === "" ? "Type the replacement text first." : undefined;
  }
  // A quote (`> ` lines, Quote reply's) is the words the reply answers, not the reader's own.
  if (ownWords(body).trim() === "") {
    return kind === "ask" ? refusals.emptyQuestion : refusals.empty;
  }
  return kind === "comment"
    ? commandWithoutTextRefusal(outbound, refusals.afterCommand)
    : undefined;
}

/** A post its author deleted takes no reply (`409 POST_DELETED`). Cancel lets the draft go from
 *  the composer's own address instead, except in a standing reply box, which has no Cancel. */
export function resolveDeletedReply(
  replyTo: Pick<ReplyTarget, "parentKind"> | null,
  replyParent: ReplyParent | undefined,
  answersDeletedReply: ComposerWords["deletedReply"] | undefined,
  standing: boolean
): string | undefined {
  if (replyTo === null || postDeletion(replyParent) === null) return undefined;
  const { parentKind } = replyTo;
  if (answersDeletedReply !== undefined) return answersDeletedReply[parentKind];
  return COMPOSER_WORDS.deletedReply[parentKind] + (standing ? "" : ` ${DELETED_REPLY_WAY}`);
}

/** The words of Send's refusal of a draft kept for another address than the box shows, in its
 *  host's words (`OutlineAnswers`): an address, around `addressWords`; a reply whose post is
 *  gone, by its kind and what became of it; or a reply whose post stands. */
export interface ElsewhereWords {
  readonly address: { readonly after: string; readonly before: string };
  readonly gone: Readonly<
    Record<ReplyTarget["parentKind"], Readonly<Record<Exclude<ReplyListing, "standing">, string>>>
  >;
  readonly reply: string;
}

/** Why Send refuses a draft kept for another address. */
export function elsewhereReasonOf(
  elsewhere: string | undefined,
  held: SentRequest | undefined,
  listingOf: (reply: ReplyTarget) => ReplyListing,
  words: ElsewhereWords | undefined
): string | undefined {
  if (elsewhere === undefined || held === undefined || words === undefined) return elsewhere;
  if (held.replyTo === null) {
    return `${words.address.before}${addressWords(held, "for")}${words.address.after}`;
  }
  const listing = listingOf(held.replyTo);
  return listing === "standing" ? words.reply : words.gone[held.replyTo.parentKind][listing];
}

interface SubmitReasonInput {
  readonly refusedKind: boolean;
  readonly deletedReply: string | undefined;
  readonly elsewhereReason: string | undefined;
  readonly changed: SentDraft | undefined;
  readonly offered: OfferedDraft | undefined;
  readonly kind: ComposerKind;
  readonly body: string;
  readonly replacement: string;
  /** Why the host refuses the comment it prepared from the draft: the `refusal` of what
   *  `HostDraft.prepareComment` returns (MentionComposer.tsx). */
  readonly preparedRefusal: string | null | undefined;
  readonly refusalWords: ComposerWords["refusals"];
}

/** Why Send refuses the draft, or undefined when it would take it; `outbound` is what Send would
 *  put on the wire (`resolveOutbound`). */
export function resolveSubmitReason(
  outbound: DeliveryPlan,
  {
    refusedKind,
    deletedReply,
    elsewhereReason,
    changed,
    offered,
    kind,
    body,
    replacement,
    preparedRefusal,
    refusalWords,
  }: SubmitReasonInput
): string | undefined {
  if (refusedKind) return "This issue is closed. Reopen it to send.";
  return (
    deletedReply ??
    elsewhereReason ??
    (changed === undefined ? undefined : refusalWords.editChanged) ??
    (offered === undefined ? undefined : "Use your draft or discard it before you send.") ??
    preparedRefusal ??
    draftRefusal(kind, body, replacement, outbound, refusalWords)
  );
}

/** The issue page shows these reasons before the reader attempts to send. */
export function resolveOutlineReason(
  outlined: boolean,
  deletedReply: string | undefined,
  elsewhereReason: string | undefined
): string | undefined {
  return outlined ? (deletedReply ?? elsewhereReason) : undefined;
}

export function sendRetry(
  refusal: Error | undefined,
  statementTwiceText: string | undefined,
  canSubmit: boolean,
  send: () => void
) {
  // A comment on a statement Dispatch refused because the statement's words stand twice in its
  // document: the host's words for it (`OutlineLook.statementTwice`), and no Retry, which would
  // send the same words to the same refusal.
  const statementTwice =
    refusal instanceof ApiError && refusal.status === 409 && refusal.code === "TARGET_AMBIGUOUS"
      ? statementTwiceText
      : undefined;
  // Retry sends the draft as it stands, so it asks what Send asks of it.
  const retry = canSubmit && statementTwice === undefined ? send : undefined;
  return { statementTwice, retry };
}

export function composerDiscardLabel(
  refusedKind: boolean,
  elsewhere: string | undefined,
  deletedReply: string | undefined,
  refusal: Error | undefined,
  inline: boolean,
  label: string | undefined
): string | undefined {
  // A closed kind, a send written elsewhere, or a deleted reply can only be discarded. A stopped
  // send and an inline reply also offer Discard; Cancel reply on its own would keep the draft.
  const showDiscard =
    refusedKind ||
    elsewhere !== undefined ||
    deletedReply !== undefined ||
    refusal instanceof SendStoppedError ||
    inline;
  return showDiscard ? (label ?? DISCARD_DRAFT_LABEL) : undefined;
}
