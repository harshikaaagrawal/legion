import {
  type DispatchWriting,
  type DispatchWritingBox,
  dispatchWritingBox,
} from "@legion/contracts/dispatch-writing-boxes";
import type { MutationKey } from "@tanstack/react-query";
import {
  type ComponentProps,
  type KeyboardEvent,
  type MouseEvent,
  type ReactElement,
  type ReactNode,
  type Ref,
  type RefObject,
  type SubmitEvent,
  useCallback,
  useEffect,
  useId,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";

import {
  ApiError,
  apiErrorMessage,
  isAnchorMissing,
  isCapExceeded,
  isDecisionBlockInBody,
} from "../../api/client";
import type { Agent, AskUrgency } from "../../api/types";
import { heldPress, useHeldThroughAnswer } from "../../components/held-press";
import { QueryError } from "../../components/QueryError";
import { RefusableButton } from "../../components/RefusableButton";
import { inputMethodKey } from "../../hooks/inputMethodKey";
import { submitOnModifiedEnter } from "../../hooks/submitOnModifiedEnter";
import { useFootInset } from "../../hooks/useFootInset";
import { beginNamedPress, registerNamedWrite } from "../../lib/browser-timings";
import { TIMING_ACTION, TIMING_MARK } from "../../lib/timing-contract";
import { usePressCapture } from "../../lib/usePressCapture";
import {
  dangerHoverBorder,
  hoverToDangerText,
  pageComposer,
  pageComposerControl,
  pageFailedText,
  quoteAccentBorder,
  quoteBodyText,
} from "../../theme/classes";
import {
  borderStrong,
  calloutWarningBg,
  calloutWarningBorder,
  calloutWarningText,
  dangerText,
  primaryButtonBg,
  secondaryButtonText,
  textSecondaryOnSurface,
} from "../../theme/shell-classes";
import {
  type DraftUpload,
  DraftUploadStatus,
  uploadErrorMessage,
} from "../artifacts/ArtifactUpload";
import { INBOX_NOT_REFRESHED } from "../inbox/inbox-read-back";
import { useInboxComposerHold, useSendFormRef } from "../inbox/own-send-landing";
import { useComposerRegistry } from "../margin/margin-context";
import { type AgentText, useAgentText } from "../refs/AgentName";
import { type MentionOption, mentionOptions } from "../refs/party-options";
import { type DraftParties, draftParties } from "../refs/party-references";
import { postDeletion } from "../refs/post-marks";
import type { RefPickerWords } from "../refs/ref-picker";
import { textSourceOf } from "../refs/text-references";
import {
  useFieldTextarea,
  useQuoteIntake,
  useQuotePlacement,
  withQuote,
} from "../threads/quote-reply";
import {
  retriesUnderItsKey,
  SendExpiredError,
  SendInterruptedError,
  SendStoppedError,
} from "../writes/keyed-write";
import { endedStopped, stoppedNote } from "../writes/useKeyedWrite";
import { KEY_HOURS } from "../writes/write-words";
import { type FollowedBlocks, followEdit } from "./block-spans";
import type { AgentNames } from "./CachedAuthor";
import { ComposerAskSettings } from "./ComposerAskSettings";
import { ComposerDeliveryNotices } from "./ComposerDeliveryNotices";
import { ComposerFoot } from "./ComposerFoot";
import { ComposerForm } from "./ComposerForm";
import { ComposerHeader } from "./ComposerHeader";
import {
  ComposerGoneStatementOffers,
  ComposerKeptOffers,
  splitKeptAway,
} from "./ComposerKeptDrafts";
import { ComposerReplyRow } from "./ComposerReplyRow";
import { ComposerOutlineUploadStatus, ComposerSendState } from "./ComposerSendState";
import {
  oneOrMany,
  resolveOutbound,
  resolveOutboundDelivery,
  resolvePlainDelivery,
  targetNameOf,
} from "./composer-delivery";
import {
  type AskOptionDraft,
  type Draft,
  openingSeeds,
  type SeededMention,
  seededDraft,
  seedHostedDraft,
  withoutOpeningSeeds,
} from "./composer-draft";
import { createHeldSend, heldThroughAnswer } from "./composer-held-send";
import {
  composerBodyLabel,
  composerFieldsetClass,
  composerFootInsetActive,
  composerFormPresentation,
  composerNamesOf,
  composerOwnLabel,
  composerPickerScope,
  composerPillsDraft,
  composerReadsAgents,
  composerSendBusy,
  composerTitle,
  composerTones,
  composerWords,
  composerWrites,
  isComposerDormant,
  isRefusedKind,
  type TONES,
} from "./composer-look";
import type {
  AnchorRefusal,
  ComposerAnchor,
  ComposerKind,
  ComposerOwner,
  DraftIntake,
  ListedReplies,
  ReplyListing,
  ReplyParent,
  ReplyTarget,
} from "./composer-model";
import { composeRequest, sentRequestOf } from "./composer-request";
import {
  composerDiscardLabel,
  type ElsewhereWords,
  elsewhereReasonOf,
  resolveDeletedReply,
  resolveOutlineReason,
  resolveSubmitReason,
  sendRetry,
} from "./composer-send-reason";
import { COMPOSER_WORDS, type ComposerWords } from "./composer-words";
import { draftSource, useDraftPills } from "./draft-pills";
import { sendOnEnter } from "./held-composer";
import type { GoneReplyWords, KeptReplyWords } from "./KeptReply";
import { MentionField, type MentionFieldChange, type MentionFieldHandle } from "./MentionField";
import { OutlineKindChips } from "./OutlineKindChips";
import { OutlineTargetLine } from "./OutlineTargetLine";
import { ReplyQuote } from "./ReplyQuote";
import {
  type Address,
  addressWords,
  heldSeeds,
  type SaveCommentEdit,
  SendMovedError,
  type SentDraft,
  type SentRequest,
  type StatementAnchor,
  unedited,
} from "./send-request";
import { useUnsentDrafts } from "./unsent-drafts";
import { useAgents } from "./useAgents";
import { useComposerEscape } from "./useComposerEscape";
import { useComposerFocus } from "./useComposerFocus";
import { createDiscard, useComposerMoves } from "./useComposerMoves";
import { useComposerSend } from "./useComposerSend";
import { askOptionRows, useAppendToField, useDraftFields } from "./useDraftFields";
import { type DraftHomes, useDraftHomes } from "./useDraftHomes";
import { useEditBlocks } from "./useEditBlocks";
import { type MountDraft, mountDraft, type OfferedDraft, useKeptDrafts } from "./useKeptDrafts";
import { usePressedReason } from "./usePressedReason";
import { useReplyPrefill } from "./useReplyPrefill";

/** Whether Send takes the draft now: nothing refuses it (`draftRefusal`, the one rule for what an
 *  empty draft is) and no save or upload it waits on is in flight. */
export function canSubmitComposer(
  refusal: string | undefined,
  isSaving: boolean,
  pendingUploads: number
): boolean {
  return refusal === undefined && !isSaving && pendingUploads === 0;
}

/** The question Close and Escape raise over a draft the reader has not sent, with Discard and
 *  Keep. The composer asks it over its own draft, and the Inbox's compose dialog over the message
 *  it keeps, so both ask in the same words. */
export function DiscardDraftPrompt({
  onDiscard,
  onKeep,
}: {
  onDiscard: () => void;
  onKeep: () => void;
}): ReactNode {
  return (
    <div
      className={`flex items-center gap-3 rounded-lg border p-2 text-sm ${calloutWarningBorder} ${calloutWarningBg} ${calloutWarningText}`}
      role="alert"
    >
      <span>Discard draft?</span>
      <button className="font-semibold underline" onClick={onDiscard} type="button">
        Discard
      </button>
      <button className="underline" onClick={onKeep} type="button">
        Keep
      </button>
    </div>
  );
}

/** `Discard draft?` over the composer's own draft, while Close or Escape asks it (`closeOrAsk`). */
function ComposerDiscardQuestion({
  confirming,
  onDiscard,
  onKeep,
}: {
  readonly confirming: boolean;
  readonly onDiscard: () => void;
  readonly onKeep: () => void;
}): ReactNode {
  return confirming ? <DiscardDraftPrompt onDiscard={onDiscard} onKeep={onKeep} /> : null;
}

/** While Send refuses, the line under it says why - on screen, for a reader with no pointer to
 *  hover it - and once the draft can go, how to send it. */
function ComposerSendHint({
  footId,
  footTone,
  submitReason,
}: {
  readonly footId: string;
  readonly footTone: string;
  readonly submitReason: string | undefined;
}): ReactNode {
  return (
    <p className={`text-xs ${footTone}`} id={footId}>
      {submitReason ?? "Ctrl/Cmd+Enter to send · Enter for a new line"}
    </p>
  );
}

/** What the composer shows for `refusal`: the host's own words, where it has some about the mark
 *  this send names - the margin's, when the server refused the send for a mark it cannot see and
 *  the margin could not write that mark again - else the words of a refusal written for the
 *  reader (the server's missing anchor, a send they stopped, a text past a bound Dispatch holds
 *  it to, a text holding a decision block), else the page's wording around what went wrong
 *  (`COMPOSER_WORDS.refused`). */
function refusalMessage(
  refusal: Error,
  anchor: ComposerAnchor | undefined,
  anchorRefusal: AnchorRefusal | undefined
): string {
  const anchorMissing = isAnchorMissing(refusal);
  if (anchorMissing && anchorRefusal !== undefined && anchorRefusal.markId === anchor?.mark_id) {
    return anchorRefusal.text;
  }
  return anchorMissing ||
    refusal instanceof SendStoppedError ||
    isCapExceeded(refusal) ||
    isDecisionBlockInBody(refusal)
    ? refusal.message
    : `${COMPOSER_WORDS.refused.before}${apiErrorMessage(refusal, COMPOSER_WORDS.refused.unanswered)}`;
}

/** The refusals of a send that the issue page's box says in a sentence of its own, by Dispatch's
 *  code (`OutlineAnswers.refused`). A comment on a statement whose words stand twice in its
 *  document (`TARGET_AMBIGUOUS`) is said apart, with no Retry (`OutlineLook.statementTwice`). */
export const OUTLINE_REFUSAL_CODES = [
  "ANCHOR_MISSING",
  "CAP_EXCEEDED",
  "DECISION_BLOCK_IN_BODY",
  "INVALID_INPUT",
  "ISSUE_CLOSED",
  "KEY_REUSED",
  "POST_DELETED",
] as const;

/** A refusal of a send the issue page's box says in a sentence of its own. */
export type OutlineRefusalCode = (typeof OUTLINE_REFUSAL_CODES)[number];

/** The refusals of a file uploading into the draft that the issue page's box says in a sentence
 *  of its own: the document the upload replaces moved under it, or the upload named no version
 *  where Dispatch requires one. */
export type OutlineUploadRefusalCode = "PRECONDITION_FAILED" | "PRECONDITION_REQUIRED";

/** Words of a host's line in one form for one session and another for many. */
type OneOrMany = { readonly many: string; readonly one: string };

/**
 * What the issue page's box says in answer to the reader's act, in its host's words: each one
 * sentence, in place of what the composer and the parts it draws say on every other surface in
 * two or three, and in place of Dispatch's own words of a refusal, which the box never draws.
 * A sentence that names something - the sessions a notice is about, where a draft was written -
 * is drawn around that name as the composer draws its own.
 *
 * - `refusals`: why Send refuses the draft, drawn only once the reader presses Send or Enter;
 * - `deletedReply`: Send's refusal of a reply to a post deleted since, by its kind, which says
 *   where the draft goes instead;
 * - `late`: a send past its deadline;
 * - `delivery`: what a send to the sessions the draft names would do - the plain mode they take,
 *   no mode at all (`deaf`, by its cause: a list that holds nothing, `unlisted`, one that holds
 *   no mode this page knows, `unknown`, or some of each, `mixed`), or not the mode the draft asks
 *   for (`unsupported`, with the prefixed modes they would take `instead` said in the same
 *   sentence);
 * - `refused`: a send Dispatch refused, by its code, and `other` for any other code, a failure to
 *   reach Dispatch and a send it did not answer in time, each saying the words are kept;
 * - `stopped`: a send that ended without Dispatch's verdict - the reader stopped it
 *   (`unconfirmed`), a reload ended it (`interrupted`), each around how many hours Dispatch keeps
 *   a write's key (`KEY_HOURS`), its key is spent (`expired`), or the reader carried it to another
 *   address (`moved`, around where it went, in `addressWords`);
 * - `upload`: a file uploading into the draft that the reader stopped, as `stopped` says a send,
 *   its `unconfirmed` around those hours too, one Dispatch refused by its code, and `other` for
 *   any other end;
 * - `elsewhere`: Send's refusal of a refused draft written for another address than the box
 *   shows: an address (around `addressWords`), a reply whose post is gone, by its kind and what
 *   became of it, or a reply whose post stands;
 * - `keptReply`, `goneReply`, `changedEdit`: what a reply kept for another row, a reply whose post
 *   is gone, and an edit that waits beside a newer comment say (`KeptReply`, `GoneReply`,
 *   `KeptDraftOffers`).
 */
export interface OutlineAnswers {
  readonly changedEdit: string;
  readonly deletedReply: ComposerWords["deletedReply"];
  readonly delivery: {
    readonly deaf: {
      readonly mixed: string;
      readonly unknown: OneOrMany;
      readonly unlisted: OneOrMany;
    };
    readonly plain: ComposerWords["delivery"]["plain"];
    readonly unsupported: {
      readonly after: string;
      readonly before: OneOrMany;
      readonly instead: ComposerWords["delivery"]["unsupported"]["instead"];
    };
  };
  readonly elsewhere: ElsewhereWords;
  readonly goneReply: GoneReplyWords;
  readonly keptReply: KeptReplyWords;
  readonly late: string;
  readonly refusals: ComposerWords["refusals"];
  readonly refused: Readonly<Record<OutlineRefusalCode | "other", string>>;
  readonly stopped: {
    readonly expired: string;
    readonly interrupted: { readonly after: string; readonly before: string };
    readonly moved: { readonly after: string; readonly before: string };
    readonly unconfirmed: { readonly after: string; readonly before: string };
  };
  readonly upload: {
    readonly other: string;
    readonly refused: Readonly<Record<OutlineUploadRefusalCode, string>>;
    readonly stopped: {
      readonly expired: string;
      readonly unconfirmed: { readonly after: string; readonly before: string };
    };
  };
}

/** What the issue page's box is named by, in its host's words: the form, the field by what it
 *  writes, the list of who the write is delivered to, and the field's description, which says
 *  what the line's keys do. */
export interface OutlineNames {
  readonly description: string;
  readonly field: { readonly ask: string; readonly comment: string; readonly edit: string };
  readonly form: string;
  readonly targets: string;
}

/** Whether `code` is a refusal the issue page's box says in a sentence of its own. */
function isOutlineRefusalCode(code: string | undefined): code is OutlineRefusalCode {
  return OUTLINE_REFUSAL_CODES.some((known) => known === code);
}

/** What the issue page's box says of `refusal` in its host's words (`OutlineAnswers`): a send
 *  that ended without Dispatch's verdict by how it ended, a refusal by its code, and one sentence
 *  for every other end - never Dispatch's own words. A sentence that names how many hours
 *  Dispatch keeps a write's key is joined around them (`KEY_HOURS`), as `moved` is around where
 *  the send went. */
function outlineRefusalMessage(refusal: Error, answers: OutlineAnswers): string {
  if (refusal instanceof SendMovedError) {
    const { after, before } = answers.stopped.moved;
    return `${before}${addressWords(refusal.stopped, "to")}${after}`;
  }
  if (refusal instanceof SendExpiredError) return answers.stopped.expired;
  if (refusal instanceof SendInterruptedError) {
    const { after, before } = answers.stopped.interrupted;
    return `${before}${KEY_HOURS}${after}`;
  }
  if (refusal instanceof SendStoppedError) {
    const { after, before } = answers.stopped.unconfirmed;
    return `${before}${KEY_HOURS}${after}`;
  }
  if (refusal instanceof ApiError && isOutlineRefusalCode(refusal.code)) {
    return answers.refused[refusal.code];
  }
  return answers.refused.other;
}

/** What the issue page's box says of a file uploading into its draft that ended without landing,
 *  in its host's words (`OutlineAnswers.upload`): one the reader stopped, by whether a Retry
 *  still goes under its key, the hours Dispatch keeps a key joined into the sentence that names
 *  them; one Dispatch refused by a code the box has words for; and one sentence for every other
 *  end - never Dispatch's own words. */
function outlineUploadMessage(
  upload: Pick<DraftUpload<number>, "error" | "method">,
  words: OutlineAnswers["upload"]
): string {
  if (endedStopped(upload)) {
    if (!retriesUnderItsKey(upload.error)) return words.stopped.expired;
    const { after, before } = words.stopped.unconfirmed;
    return `${before}${KEY_HOURS}${after}`;
  }
  const { error } = upload;
  if (
    error instanceof ApiError &&
    (error.code === "PRECONDITION_FAILED" || error.code === "PRECONDITION_REQUIRED")
  ) {
    return words.refused[error.code];
  }
  return words.other;
}

/** What the issue page's box says after the titles of `sessions`, which advertise no delivery
 *  mode, in its host's words (`OutlineAnswers.delivery.deaf`): one sentence for why they take
 *  none - their lists hold nothing (`unlisted`), hold no mode this page knows (`unknown`), or
 *  some of each (`mixed`) - in place of the composer's warning and the sentence for each cause
 *  after it (`noDeliveryReasons`), which tells the causes apart by the same rule. */
function outlineDeafMessage(
  deaf: boolean,
  sessions: readonly { readonly capabilities: readonly string[] }[],
  words: OutlineAnswers["delivery"]["deaf"] | undefined
): string | undefined {
  if (!deaf || words === undefined) return;
  const listing = sessions.filter((session) => session.capabilities.length > 0);
  if (listing.length === 0) return words.unlisted[oneOrMany(sessions)];
  return listing.length === sessions.length ? words.unknown[oneOrMany(sessions)] : words.mixed;
}

/** One kind the issue page's line writes, as a chip before its Send, in the host's own words
 *  (`OutlineLook`). */
export interface OutlineKind {
  readonly kind: Exclude<ComposerKind, "suggestion">;
  readonly label: ReactNode;
}

/**
 * The composer as the issue page's one place to write, at the foot of its outline
 * (the prototype's `#composer`, whose look `theme/classes.ts`'s
 * `pageComposer` holds): one line, which Enter sends and Shift+Enter breaks, the kinds it writes
 * as chips before Send, and above the line the entry its target names, with the control that
 * ends the target. The host words every part of it, since the composer imports nothing of the
 * page's: its controls, what the composer itself says in answer to the reader's act - a
 * refusal, a delivery warning, a send past its deadline, each in one sentence (`answers`) - what
 * the parts it draws say (`answers`, `picker`), and the names the box is read
 * by (`names`). A part a host gives no words for says its own, as on every surface that draws
 * it. It is drawn in the page's colours. Why Send refuses the draft is drawn only once the
 * reader presses Send, or Enter on a draft that cannot go, on a line of its own. Its
 * draft follows the one rule every composer does (`useKeptDrafts`): a target the host sets - a
 * row's Reply, `r` on a statement, the issue's own Reply - keeps what the line holds for the
 * target it was written for, the issue's own included, and says so, and the line opens on the new
 * target with what that target keeps, or else the reply's mentions alone; a refusal stays with the
 * target it was written for. Only the line's own end of its target - the target line's control
 * and Escape (`end`) - carries the draft, its refusal with it, to the issue, taking out of it the
 * mentions the reply wrote there, where they still open the words as it wrote them.
 */
export interface OutlineLook {
  /** A statement of the issue's spec the line comments on, by the document, the statement's
   *  whole words and its row in the outline (`StatementAnchor`). The send carries the document
   *  and the words as the comment's anchor (`SentRequest.statement`), and the row stays the
   *  page's, for taking the reader back to it once the comment lands. It is part of the line's
   *  address, as a reply is, so what the line keeps it keeps for the statement
   *  (`AwayDraft.statement`). The line's `end` ends it, as it ends a reply. */
  readonly anchor?: StatementAnchor;
  /** The box's own answers to the reader's act, each one sentence (`OutlineAnswers`), in place of
   *  the composer's own words (`COMPOSER_WORDS`), of what the parts the composer draws say, and
   *  of Dispatch's own words of a refusal. With none, those. */
  readonly answers?: OutlineAnswers;
  /** The word of the control at the right of the target line, which ends the target (`end`). */
  readonly cancelReply: string;
  /** The word of the control beside a refusal that drops the draft the refusal handed back. */
  readonly discardDraft: string;
  /** The comment the host's edit line changes while this line waits under it, hidden and still
   *  mounted so that its draft stays the reader's: part of this line's address, as `edit` is part
   *  of the edit line's, so that a reason a press drew on this line goes when the edit opens
   *  (`pressedReason`). None while no edit is open, and on the edit line itself. */
  readonly editing?: { readonly id: string };
  /** What the target line's control and Escape do: the host ends the line's target - a reply, a
   *  statement, an edit - or, with none, leaves the line. The composer counts each as the reader's
   *  own move of its address, as Cancel reply is (`ownMoves`), so the draft goes with it. */
  readonly end: () => void;
  /** The mark the target line's control draws, which `cancelReply` names. */
  readonly endMark: string;
  /** What the line says, in its host's words, of a draft it keeps for the issue (`issue`) or for
   *  a statement (`statement`) while it shows another target, each naming the way back to it;
   *  one it keeps for another reply is said by `keptAwayLine`, in the host's `answers` where it
   *  gives them. The edit line keeps no draft for another target, and its host gives none. */
  readonly kept?: { readonly issue: string; readonly statement: string };
  /** The kinds the line writes; none while it has a target, which takes a comment, or while the
   *  issue is closed. */
  readonly kinds: readonly OutlineKind[];
  /** What the form, the field and the list of who the write is delivered to are named by, and
   *  what the field's description says of its keys, in the host's words (`OutlineNames`). With
   *  none, the composer's own names, and the field has no description. */
  readonly names?: OutlineNames;
  /** The words the reference picker in the line draws (`RefPickerWords`). With none, the
   *  picker's own. */
  readonly picker?: RefPickerWords;
  /** What the empty line says. */
  readonly placeholder: string;
  /** Retry's word, on the line's refusal of a send and of a file uploading into the draft alike
   *  (`OutlineRefusal`). */
  readonly retry: string;
  /** Send's word. */
  readonly send: string;
  /** What Send says while the send is out: the host's own busy word, as its other controls say
   *  theirs. */
  readonly sending: string;
  /** What the line says when Dispatch stored a file pasted or dropped into the draft and lost its
   *  answer (`409 KEY_COMMITTED`), so the file's reference could not be added to the draft: the
   *  host's own sentence, in place of the one `LandedWithoutAnswer` draws on other surfaces. */
  readonly uploadedUnanswered: string;
  /** What Send says while a file pasted or dropped into the draft is still uploading, and what
   *  the line says of that upload under the field. */
  readonly uploading: string;
  /** What the line says, in place of the server's words, when Dispatch refused a comment on a
   *  statement because the statement's words stand twice in its document (`409
   *  TARGET_AMBIGUOUS`). The server's words ask for an occurrence, which no control of the line
   *  sends, and the same words are refused again, so the line draws no Retry for it; the draft
   *  stays. */
  readonly statementTwice?: string;
  /** Which statements the host draws now (`drawn`), and what the line says, in its host's words,
   *  of a draft it keeps for one the host no longer draws - one a new version of its document
   *  took out or rewrote, so that a Reply on its row aims the line at other words. Such a draft
   *  has lost the way back its kept line names, so it is drawn beside the line with Discard my
   *  draft (`drop`) and, while the line writes on the issue with nothing of its own, Use it here
   *  (`take`) after `gone`, or after words saying Use it here waits for the line to be empty
   *  (`goneWaits`), as a reply kept for an entry the host no longer lists is (`listed`). With
   *  none, every statement is drawn. */
  readonly statements?: {
    readonly drawn: (statement: StatementAnchor) => boolean;
    readonly drop: string;
    readonly gone: string;
    readonly goneWaits: string;
    readonly take: string;
  };
  /** The entry the target names - the row a reply answers, the statement a comment is on, the
   *  comment an edit changes - drawn above the line while there is one. */
  readonly target?: ReactNode;
}

/** A press on a control of the issue page's box leaves the focus where it is, as a row's own
 *  controls do: on a phone the box's line takes its form from whether the box holds the focus
 *  (`pageComposer`'s `group-focus-within:`), so a press that moved the focus into the box would
 *  lay the line out again under the pointer and its click would land on nothing. The keyboard
 *  still reaches each control, and a press inside a dialog a control opens - drawn elsewhere in
 *  the document, whose events React hands to the control's own parents - is the dialog's. */
export function keepFocusOnPress(event: MouseEvent<HTMLElement>): void {
  if (event.target instanceof Node && event.currentTarget.contains(event.target)) {
    event.preventDefault();
  }
}

function isIssueComment(
  owner: ComposerOwner,
  kind: ComposerKind,
  edit: unknown,
  replyTo: SentRequest["replyTo"]
): owner is Extract<ComposerOwner, { kind: "issue" }> {
  return (
    owner.kind === "issue" &&
    kind === "comment" &&
    edit === undefined &&
    replyTo?.parentKind !== "message"
  );
}

const ISSUE_COMMENT_ACTION = {
  "data-dd-action-name": TIMING_ACTION.issueComment,
  "data-timing-submit": "",
};

/** A refusal on the line of the issue page's box, of a send or of a file uploading into the
 *  draft, in the page's colour, as `QueryError` draws one on every other surface, and its Retry,
 *  which `retryLabel` names (`OutlineLook.retry`), a 24 px target (R2), while a retry can get past
 *  the refusal (`onRetry`). A press anywhere on it leaves the focus where it is
 *  (`keepFocusOnPress`). */
function OutlineRefusal({
  message,
  onRetry,
  retryLabel,
  retrying,
}: {
  readonly message: string;
  /** Omitted for a refusal a retry cannot get past; no Retry is drawn then. */
  readonly onRetry?: () => void;
  readonly retryLabel: string;
  /** Holds Retry while the retried request is out (`heldPress`): it keeps the focus and its Tab
   *  stop, and a press of it sends nothing then. */
  readonly retrying: boolean;
}): ReactNode {
  return (
    <div
      className={`flex flex-wrap items-center gap-3 text-sm ${pageFailedText}`}
      onMouseDown={keepFocusOnPress}
      role="alert"
    >
      <p>{message}</p>
      {onRetry === undefined ? null : (
        <button
          className={`font-medium underline refused:cursor-not-allowed refused:opacity-50 ${pageComposerControl}`}
          {...heldPress(retrying, onRetry)}
          type="button"
        >
          {retryLabel}
        </button>
      )}
    </div>
  );
}

/** A draft its host keeps (`MentionComposerProps.hostDraft`): the body the field starts from, and
 *  where every body it holds is reported. */
export interface HostDraft {
  readonly starting: string;
  readonly onChange: (body: string) => void;
  /** Discards every send the host owns, not just the one in this editor. */
  readonly onDiscard: () => void;
  /** Prepares the Inbox's issue comment, including its required recipient and send refusal. */
  readonly prepareComment?: (body: string) => {
    body: string;
    parties: DraftParties;
    refusal: string | null;
  };
  /** Clears the host's discard prompt once the write starts. */
  readonly onSend?: () => void;
}

interface MentionComposerProps {
  readonly agents?: readonly Agent[];
  /** How the quote of the post a reply answers names its author: `live`, as everywhere, or
   *  `cache`, from the registry the cache already holds, which starts no agents read when the
   *  composer draws (`ReplyQuote`). */
  readonly agentNames?: AgentNames;
  readonly anchor?: ComposerAnchor;
  /** What the host says in place of the server's words when it refused this send for a mark the
   *  document no longer holds (`ANCHOR_MISSING`) and could not write that mark again: the margin's
   *  message, kept with the mark it answers, since the margin holds one such message for every
   *  compose and a kind switch moves this composer to another mark, which it says nothing about. */
  readonly anchorRefusal?: AnchorRefusal;
  /** Focuses the field once, on the first render this is true. A host that keeps the composer
   *  mounted out of sight - the margin's, under its collapsed sheet, its rail or the Pinned tab -
   *  passes it once the composer is on screen, since a field out of sight takes no focus. */
  readonly autoFocus?: boolean;
  /** Which box of the writing list this mount is: the composer draws the shared field, which
   *  reads that box's row for the write the composer is making (`DISPATCH_WRITING_BOXES`). The
   *  host names it, since one composer serves several boxes. */
  readonly box: DispatchWritingBox;
  /** The owner's issue is closed. A closed issue takes comments and message replies, so a comment
   *  composer shows and sends as ever; its Suggest and Ask kinds are hidden, since a closed issue
   *  refuses both. A suggestion or ask composer stays mounted, so a send of its own still out and
   *  its refusal keep their draft: it shows itself only while it holds one of them, with Send
   *  refused and Discard in place of Retry, and otherwise renders nothing. */
  readonly closed?: boolean;
  readonly docked?: boolean;
  /** The host offers no new message here - a decided suggestion's thread offers no reply - so the
   *  composer only finishes a send of its own: it shows itself while that send is out and for its
   *  refusal, with Send and Retry as ever, and otherwise renders nothing, its frame with it. */
  readonly finishing?: boolean;
  /** The box a host places the composer in - its border, padding and place on screen - which the
   *  composer draws around itself, so the box goes with it: a closed or finishing composer with
   *  nothing of its own to show renders neither. */
  readonly frame?: string;
  readonly edit?: { readonly body: string; readonly id: string };
  /** The Inbox's draft survives changes of recipients. The field uses `starting` on mount and
   *  reports its text without the address it seeded itself. No separate unsent draft is kept. */
  readonly hostDraft?: HostDraft;
  /** Arms the form's focus hand-off on a press (`armOnPress`). Send keeps that hand-off while
   *  it waits for an answer, unless it becomes late first. The field and Send stay held even
   *  then, until the reader stops trying or the server answers. */
  readonly heldSend?: boolean;
  /** Where the host hands this composer a draft the reader carried from another one with that
   *  composer's own control: the phone thread composer's Cancel reply, whose draft goes to the
   *  docked composer at the issue's own address (`usePhoneThread`'s `cancelReply`). */
  readonly intake?: Ref<DraftIntake>;
  /** The channel's own mentions: seeded at mount, again by every reset (a send, Discard), and
   *  into the live draft whenever they change (`seededDraft`). */
  readonly seedMentions?: readonly { readonly target: string; readonly title: string }[];
  readonly inline?: boolean;
  readonly kind?: ComposerKind;
  /** Which replies the host lists now, and whether each one's author deleted it
   *  (`ListedReplies`): a draft the composer keeps for another reply is said to be kept with that
   *  reply's Reply as its way back only while the host lists that reply standing, and is drawn
   *  itself beside the field once the host lists it no longer or lists it deleted, with Discard
   *  my draft, and Use it here at the owner's own address (`KeptDraftOffers`). A refusal held
   *  for a reply the composer has left says so too, in place of naming that reply's Reply
   *  (`useKeptDrafts`' `writtenElsewhere`). */
  readonly listed?: ListedReplies;
  /** Names the send and the target it is held for (`useComposerSend`): a composer that mounts
   *  under a name whose send is out, or was refused, shows that send and its draft, and a host
   *  can hold its own controls - a Reply, an issue picker - while it is out (`useSending`), from
   *  Send's own task on. That decides only what the reader sees: the request is frozen when Send
   *  starts (`SentRequest`), whatever those controls do. A composer with none names its sends
   *  after its own mount. */
  readonly mutationKey?: MutationKey;
  /** What the host says in the composer, as the composer says where an upload went, drawn as the
   *  host draws it: the Conversation's note that a phone thread reply the reader cancelled over
   *  this composer's own draft is kept, and how to go on with it, or that reply itself once its
   *  comment is no longer listed, or is deleted (`usePhoneThread`'s `parked`). */
  readonly notice?: ReactNode;
  /** Ends the reply, handed the draft the field holds as the reader ends it. Cancel reply drops
   *  nothing itself: an inline reply's draft stays under its send name - typed, as a standing
   *  box's does, and refused or stopped, in its held send - so the reply composer that mounts
   *  when the thread opens again shows it, and the host decides where the reader goes. */
  readonly onCancelReply?: (draft: SentDraft) => void;
  readonly onClose: () => void;
  /** Called with Dispatch's answer when the send succeeds, or `null` if there was no answer. */
  readonly onSent: (answer: unknown) => void;
  /** Draws the composer as the issue page's box at the foot of its outline (`OutlineLook`), in
   *  place of its own look. A send that lands then calls `onSent` alone, since the box stays
   *  where it is and its host places the focus, and Escape ends the target or leaves the box
   *  with the draft kept. With none, the composer draws as on every other surface. */
  readonly outline?: OutlineLook;
  readonly owner: ComposerOwner;
  /** How many times the reader has moved this composer's address with a control its host draws
   *  for it - an Agents row's issue picker - counted by the host in the press that makes the
   *  move. Such a move is the reader's own, as Cancel reply is, so the draft goes with it, and
   *  its refusal and the files pasted into it with the draft. A change of `owner` or `replyTo`
   *  that comes without a count is the host's move - another row, another thread, a Reply on a
   *  message - and what the composer holds stays with the address it was made for. */
  readonly ownMoves?: number;
  /** The palette the reply's quote, the body's box with its label, and the
   *  composer's muted lines draw in (`TONES`): `main`'s, unless the host hands the new issue
   *  page's, as Dashboard's thread items there do (dispatch://INFRA-3940 R13). */
  readonly palette?: keyof typeof TONES;
  readonly replyTo?: ReplyTarget | null;
  /** The post `replyTo` quotes, as the host's read of it stands now (`ReplyParent`), whose
   *  deletion and edit the quote marks. `replyTo` is a copy taken when Reply was pressed, which a
   *  held send and a kept draft keep in the tab across a reload (`held-sends.ts`,
   *  `unsent-drafts.ts`), so the quote gives its words only while this is here: absent - where
   *  the host's read has not answered, failed, or holds no such post - the quote names the
   *  author alone, and never gives the words of a post deleted since. */
  readonly replyParent?: ReplyParent;
  readonly saveEdit?: SaveCommentEdit;
  /** The reply target is this box's own standing address rather than a Reply the reader
   *  pressed: the Inbox reading column's thread box, which is the thread's permanent reply and
   *  is remounted whenever the column follows the selection onto another row. Taking a target
   *  normally takes the focus, so the reader can write at once; a standing box takes neither,
   *  since the reader's place is the list the column follows and the next `j` belongs to it. What
   *  the reader types into a standing box and does not send is its thread's, kept under the
   *  box's send name (`unsent-drafts.ts`), so the box drawn when the column comes back to the
   *  thread shows it again, and a newer message the host moves the box onto leaves it in the
   *  field rather than prefilling over it. Escape in its field leaves the draft there, since
   *  nothing ends that reply. */
  readonly standing?: boolean;
  /** The send of this composer's that the reader stopped, waiting aside since its host gave the
   *  composer a newer address that carries nothing - the margin's compose at other words of the
   *  document (`marginComposeKeptKey`) - as the host offers it with the presses that move it
   *  (`OfferedDraft`): the composer offers it beside its own draft, saying it may have been
   *  delivered, and Use my draft carries it here, still that send. */
  readonly stoppedAside?: OfferedDraft;
  /** Shows the Comment / Suggest / Ask switch and hands each pick to the host, which answers
   *  through `kind` - a selected document mark is the only surface where the kind can change, and
   *  its mark has to change with it (the margin retypes it) - or returns, in the reader's words,
   *  why it refused, which the composer shows under the switch. */
  readonly onKindChange?: (kind: ComposerKind) => string | undefined;
}

export function MentionComposer({
  agentNames = "live",
  agents: suppliedAgents,
  anchor,
  anchorRefusal,
  autoFocus = false,
  box,
  closed = false,
  docked = false,
  finishing = false,
  frame,
  edit,
  heldSend = false,
  hostDraft,
  seedMentions = [],
  inline = false,
  intake,
  kind = "comment",
  listed,
  mutationKey,
  notice,
  onCancelReply,
  onClose,
  onKindChange,
  onSent,
  outline,
  owner,
  ownMoves = 0,
  palette = "main",
  replyParent,
  replyTo = null,
  saveEdit,
  standing = false,
  stoppedAside,
}: MentionComposerProps): ReactNode {
  /** The statement the issue page's box comments on: part of the address the composer shows, as
   *  its reply is. */
  const statement = outline?.anchor;
  const hosted = hostDraft !== undefined;
  const composeAddress = useMemo<Address | undefined>(
    () => (hosted ? { anchor, edit, owner, replyTo, statement } : undefined),
    [anchor, edit, hosted, owner, replyTo, statement]
  );
  // This composer's send, held by its target rather than by this mount (`useComposerSend`): a
  // composer that mounts where a send is out, or was refused, shows that send and its draft.
  // `landed` and `replaceDraft` are declared below, and run only once a send settles.
  const outgoing = useComposerSend(mutationKey, {
    composeAddress,
    landed: (sent, answer) => landed(sent, answer),
    refused: (held) => replaceDraft(held.draft.draft),
  });
  const inInbox = outgoing.inboxThreadId !== undefined;
  const registerComposer = useComposerRegistry();
  const { composerName, keptName } = composerNamesOf(mutationKey, hosted);
  const unsent = useUnsentDrafts();
  // Only the mount reads it, so it is computed once rather than on every keystroke (`mountDraft`).
  // A host that keeps the draft gives the field its body, over a held send's draft too: a refused
  // or out send keeps its own request, and Send composes from the field as it stands. The mentions
  // it seeds there are kept with it (`hostSeeds`); every other mount seeds none of its own.
  const [initial] = useState<MountDraft & { readonly seeds: readonly SeededMention[] }>(() => {
    const mounted = mountDraft({
      anchor,
      composerName: keptName,
      edit,
      held: outgoing.held,
      inline,
      owner,
      replyTo,
      seedMentions,
      standing,
      statement,
      unsent,
    });
    return hostDraft === undefined
      ? { ...mounted, seeds: [] }
      : {
          ...mounted,
          ask: undefined,
          ...seedHostedDraft(hostDraft.starting, seedMentions[0]),
          replacement: "",
          taken: false,
        };
  });
  /** The body field and, for a suggestion, the replacement field, each reached through the
   *  handle it hands back: the text as the reader left it, and the focus. */
  const field = useRef<MentionFieldHandle | null>(null);
  const replacementField = useRef<MentionFieldHandle | null>(null);
  const [formRef, trackForm] = useSendFormRef();
  const frameRef = useRef<HTMLDivElement>(null);
  const lastFocusedField = useRef<HTMLElement | null>(null);
  const optionLabelFields = useRef<Array<MentionFieldHandle | null>>([]);
  const focusAddedOption = useRef(false);
  const previousBody = useRef(initial.body);
  const previousReply = useRef<string | undefined>(undefined);
  /** The body the last reply prefill put in the field, which a standing box tells the reader's
   *  own words from. */
  const prefilled = useRef<string | undefined>(undefined);
  // Whether the field took a draft - a held send's, or one kept under the send name or for the
  // address - which the reply prefill must not replace: at the mount, and as the composer
  // arrives at an address that keeps one (`shown` in `useKeptDrafts`).
  const mountedHeld = useRef(initial.taken);
  // The mentions the issue page's line wrote at the front of the draft of the reply it shows,
  // which a draft kept for that reply keeps and brings back, and which the reader's own end of the
  // reply takes back out of the draft it carries (`useKeptDrafts`' `seeds`). A mount over a held
  // reply takes the ones its send keeps (`SentRequest.seeds`), so an end takes out what the mount
  // that wrote them would have, and no link the reader wrote. A held send that answers no reply -
  // one the line let go of, its mentions taken out as it went - leaves none to take out. The
  // reader's own edit that leaves the draft no longer opening with one lets it go for good
  // (`onBodyChange`), so a link the reader writes in its place is theirs.
  const replySeeds = useRef<readonly SeededMention[]>(heldSeeds(outgoing.held?.request));
  const hostSeeds = useRef<readonly SeededMention[]>(initial.seeds);
  const [body, setBody] = useState(initial.body);
  // Every body the field holds goes to a host that keeps the draft itself (`hostDraft`).
  const reportBody = useRef(hostDraft?.onChange);
  reportBody.current = hostDraft?.onChange;
  useEffect(() => reportBody.current?.(withoutOpeningSeeds(body, hostSeeds.current)), [body]);
  const [replacement, setReplacement] = useState(initial.replacement);
  /** The edited comment's blocks as the field's edits moved them, while the blocks route has
   *  answered them; Save carries their ids (`carriedBlocks`). */
  const followedBlocks = useRef<FollowedBlocks | undefined>(undefined);
  /** Puts a whole draft in the field at once - its text and a suggestion's replacement, in step
   *  with the request that supplied them - where the reader did not type it, so their next edit
   *  is measured from here (`previousBody`). */
  const replaceDraft = useCallback((draft: Draft) => {
    setBody(draft.body);
    previousBody.current = draft.body;
    followedBlocks.current = followEdit(followedBlocks.current, draft.body, undefined, undefined);
    setReplacement(draft.replacement ?? "");
  }, []);
  /** A Quote reply's words (`threads/quote-reply.ts`), at the end of the draft, with the cursor on
   *  the empty line under them once the field holds them (`useQuotePlacement`). */
  const placeQuote = useQuotePlacement(useFieldTextarea(field), body);
  const insertQuote = useCallback(
    (blocks: readonly string[]) => {
      const quoted = withQuote(previousBody.current, blocks);
      if (quoted === null) return;
      previousBody.current = quoted.text;
      followedBlocks.current = followEdit(
        followedBlocks.current,
        quoted.text,
        undefined,
        undefined
      );
      setBody(quoted.text);
      placeQuote(quoted);
    },
    [placeQuote]
  );
  const [askOptions, setAskOptions] = useState<AskOptionDraft[]>(() => askOptionRows(initial.ask));
  const [multiple, setMultiple] = useState(initial.ask?.multiple === true);
  const [urgency, setUrgency] = useState<AskUrgency>(initial.ask?.urgency ?? "med");
  /** Puts an ask's options and settings in the fields that edit them, as a draft the reader takes
   *  into the field keeps them (`AwayDraft.ask`), the way the mount puts a kept draft's there. */
  const replaceAsk = useCallback((ask: SentRequest["ask"]) => {
    setAskOptions(askOptionRows(ask));
    setMultiple(ask.multiple);
    setUrgency(ask.urgency);
  }, []);
  const {
    addAskOption,
    clearDraft,
    closePicker,
    confirmingDiscard,
    dismissDiscardPrompt,
    onBodyChange,
    pickerOpen,
    readBody,
    readReplacement,
    setConfirmingDiscard,
    setPickerOpen,
    updateAskOption,
  } = useDraftFields({
    body,
    field,
    focusAddedOptionRef: focusAddedOption,
    followedBlocksRef: followedBlocks,
    hostSeedsRef: hostSeeds,
    hosted,
    owner,
    previousBodyRef: previousBody,
    replaceDraft,
    replacement,
    replacementField,
    replySeedsRef: replySeeds,
    seedMentions,
    setAskOptions,
    setBody,
  });
  // Why the last kind pick was refused, kept with the mark it answered: the composer stays mounted
  // when its mark changes - the margin writes it again after the server refused the send for it -
  // and a refusal about the old mark says nothing about the new one. A quote anchor (a closed
  // issue's document) has no mark.
  const [kindRefusal, setKindRefusal] = useState<KindRefusal>();
  const live = useAgents(composerReadsAgents(suppliedAgents, owner), pickerOpen);
  const agents = suppliedAgents ?? live.agents;
  const text = useAgentText();
  // Only for the delivery mode each addressed session advertises (`targetOptions`): the rows a
  // pick offers are the picker's own read (`useRefPicker`).
  const options = useMemo(() => mentionOptions(agents, text), [agents, text]);
  const compact = inline || edit !== undefined;
  /** Drawn as the issue page's box at the foot of its outline (`OutlineLook`). */
  const outlined = outline !== undefined;
  /** The issue page's box's own answers, each one sentence, where its host gives them: they say
   *  what the composer's own words (`COMPOSER_WORDS`) and the parts it draws would, and what
   *  Dispatch's refusal would. */
  const answers = outline?.answers;
  const { refusalWords, deliveryWords } = composerWords(answers);
  // The pills under the draft read it as a reader of the stored text will (`useDraftPills`),
  // with the record the write will have (`draftSource`).
  const pills = useDraftPills(
    composerPillsDraft(compact, outlined, body),
    draftSource(owner, replyTo, anchor)
  );

  // The seed belongs to the channel the host addresses. When it changes - an Agents row's issue
  // pick, or a reply that moves the message to another channel - the live draft takes the new
  // seed in place (`seededDraft`), the way a reply edits it: a remount would part the draft from
  // this composer's own send, its refusal and its uploads. A layout effect, so no frame shows the
  // old seed under the new channel; the reply prefill, a passive effect, still lands after it.
  const seedKey = useMemo(
    () => [owner.kind, ...seedMentions.map((mention) => mention.target)].join("\n"),
    [owner.kind, seedMentions]
  );
  const seededFor = useRef(seedKey);
  // biome-ignore lint/correctness/useExhaustiveDependencies: `seedKey` is the trigger; the draft, the seed and the owner are read as they stand at the change
  useLayoutEffect(() => {
    if (seededFor.current === seedKey) return;
    seededFor.current = seedKey;
    if (hostDraft === undefined) {
      replaceDraft({ body: seededDraft(seedMentions, body, owner) });
    } else {
      const seed = seedHostedDraft(withoutOpeningSeeds(body, hostSeeds.current), seedMentions[0]);
      hostSeeds.current = seed.seeds;
      replaceDraft({ body: seed.body });
    }
  }, [seedKey]);
  useEditBlocks(edit?.id, edit?.body, followedBlocks, previousBody);
  useComposerFocus(autoFocus, field, askOptions.length, optionLabelFields, focusAddedOption);
  /** Whether a send of this composer's holds its draft: out, or refused. */
  const holdsSend = outgoing.held !== undefined;
  useReplyPrefill({
    composerName,
    field,
    holdsSend,
    mountedHeldRef: mountedHeld,
    outlined,
    prefilledRef: prefilled,
    previousBody,
    previousReplyRef: previousReply,
    replaceDraft,
    replySeedsRef: replySeeds,
    replyTo,
    standing,
  });
  // After the reply prefill above, which a Quote reply that names a new reply runs in the same
  // commit: the quote goes at the end of what the prefill wrote.
  useQuoteIntake(composerName, insertQuote);

  const { refusal } = outgoing;
  const inboxReadHeld = inInbox && outgoing.readHeld;
  const sending = outgoing.sending || inboxReadHeld;
  // An Inbox reply's press, which the Inbox keeps from its answer until its list draws the read
  // that answer brought (`useInboxComposerHold`); undefined anywhere else.
  const inboxListHold = useInboxComposerHold(outgoing.inboxThreadId);
  // Inbox replies keep the captured press through their read, and on until the Inbox's list draws
  // it. Compose's focus hold ends when its send becomes late, without releasing its draft or
  // adding an Inbox read.
  useHeldThroughAnswer(
    (inInbox && (sending || inboxListHold !== undefined)) ||
      heldThroughAnswer(heldSend, outgoing.sending, outgoing.held),
    inInbox
      ? outgoing.held === undefined
        ? (inboxListHold ?? null)
        : (outgoing.held.focus ?? null)
      : undefined
  );
  const refusedKind = isRefusedKind(closed, kind);
  const { cancels, cancelReply, endTarget, closeOrAsk } = useComposerMoves({
    askOptions,
    body,
    confirmingDiscard,
    formRef,
    // These read the kept-draft result only when a control is pressed.
    hasOffer: () => offered !== undefined,
    host: hostDraft,
    hostSeedsRef: hostSeeds,
    keepNothing: () => keepNothing(),
    lastFocusedFieldRef: lastFocusedField,
    onCancelReply,
    onClose,
    outline,
    replacement,
    sendingNow: outgoing.sendingNow,
    setConfirmingDiscard,
  });
  // The Escape listener (`useComposerEscape`) reads the latest callbacks from these refs.
  const cancelReplyNow = useRef(cancelReply);
  cancelReplyNow.current = cancelReply;
  const endTargetNow = useRef(endTarget);
  endTargetNow.current = endTarget;
  const closeOrAskNow = useRef(closeOrAsk);
  closeOrAskNow.current = closeOrAsk;
  const appendToField = useAppendToField(setBody, previousBody);
  const homes = useDraftHomes(owner, edit !== undefined, appendToField);
  const { upload } = homes;
  /** The composer's own Discard as the latest render defines it (`discard`, below), which the
   *  host's handle on the field runs (`DraftIntake.drop`). */
  const discardNow = useRef(() => {});
  /** How the host lists the comment or message `reply` answers (`ListedReplies`), so a kept
   *  draft goes back by its Reply only while that post stands. */
  const listingOf = (reply: ReplyTarget): ReplyListing =>
    listed === undefined ? "standing" : (listed.get(reply.id) ?? "gone");
  const {
    awayTakes,
    changed,
    dropAway,
    dropChanged,
    dropOffered,
    elsewhere,
    forgetUnsent,
    goneAway,
    keepDraft,
    keepNothing,
    keptAway,
    offered,
    takeAway,
    takeChanged,
    takeOffered,
  } = useKeptDrafts({
    anchor,
    composerName: keptName,
    discard: discardNow,
    edit,
    field: { askOptions, body, multiple, replacement, urgency },
    homes,
    initial,
    inline,
    intake,
    kind,
    listingOf,
    mountedHeld,
    moves: ownMoves + cancels,
    outgoing,
    owner,
    replaceAsk,
    replaceDraft,
    replyTo,
    seedMentions,
    seeds: outlined ? replySeeds : undefined,
    standing,
    statement,
    stoppedAside,
    unsent,
  });
  // Closed to this kind or finishing, with no send out, no refusal to show and no draft offered
  // beside the field: nothing of this composer is on screen. A margin compose its closed issue
  // refuses stays while it offers a draft (`useMarginSheet`), and shows that draft until the
  // reader drops it.
  const dormant = isComposerDormant(refusedKind, finishing, sending, refusal, offered);
  useComposerEscape({
    formRef,
    dormant,
    outlined,
    replyTo,
    endTargetNow,
    cancelReplyNow,
    closeOrAskNow,
  });
  // A composer fixed at the foot of the screen - the docked one below `sm`, or one a host's frame
  // places there - is in the foot's page layer (`hooks/useFootInset.ts` lists the foot's layers
  // and the elements in each), and the hook holds its band, its box on the screen, so the floats
  // keep clear of its controls; a refusal's row grows it upward. One with neither lays out in the
  // page.
  useFootInset(
    frame === undefined ? formRef : frameRef,
    composerFootInsetActive(dormant, docked, frame !== undefined),
    "page"
  );
  // The margin sends a refused margin compose again itself, once it has written the mark it is
  // anchored to again (`reanchor` in margin-context.tsx), and that retry carries the draft the
  // store holds. The composer's own writes of it are a keystroke's wait behind what the reader has
  // typed (`keepDraft` in `useKeptDrafts`), so the margin asks for it first: this is what answers.
  // A composer with no name of its own holds no send another surface can send again, so it
  // registers nothing.
  // biome-ignore lint/correctness/useExhaustiveDependencies: the name's hash is its identity; the key array itself is rebuilt by some hosts on every render
  useEffect(() => {
    if (mutationKey === undefined) return;
    return registerComposer({ keepDraft, mutationKey });
  }, [composerName, registerComposer]);

  const prepareComment = (draft: string) => {
    if (hostDraft?.prepareComment === undefined) return undefined;
    const [seed] = openingSeeds(draft, hostSeeds.current);
    if (seed !== undefined) {
      // The editable address is inline. Send it on its own line so the prose can open a block.
      const prose = withoutOpeningSeeds(draft, hostSeeds.current);
      draft = prose === "" ? seed.text : `${seed.text}\n\n${prose}`;
    }
    return hostDraft.prepareComment(draft);
  };
  const preparedComment = prepareComment(body);
  /** Who this draft addresses, read from its own words (`draftParties`): the delivering
   *  parties, whose advertised modes the notices below are drawn from, and whether it names a
   *  party at all, which is what decides that a typed `/btw` is a command. */
  const preparedParties = preparedComment?.parties;
  const sendParties = useMemo(() => preparedParties ?? draftParties(body), [body, preparedParties]);
  const preparedBody = preparedComment?.body ?? body;
  const { targetOptions, plainMode } = resolvePlainDelivery(owner, replyTo, sendParties, options);
  /** The send as the composer's own state addresses and shapes it (`composeRequest`). */
  const composedRequest = (sentBody = body, sentReplacement = replacement) =>
    composeRequest(
      {
        anchor,
        askOptions,
        edit,
        kind,
        multiple,
        owner,
        plainDelivery: plainMode,
        replyTo,
        saveEdit,
        statement,
        urgency,
      },
      { body: sentBody, replacement: sentReplacement },
      followedBlocks.current,
      replySeeds.current
    );
  // The mode a send this composer holds - out, or refused - went in, where pressing Send or Retry
  // now would send that very request again: the live view picks a mode outright, and the message
  // goes in it, body and all, whichever surface shows it. Every warning below is about what
  // pressing Send sends, so it reads that mode rather than this composer's own; the first edit
  // makes the message this composer's, in the mode its own targets advertise.
  const held = outgoing.held?.request;
  const heldPicked =
    held?.pickedDelivery !== undefined && unedited(held, composedRequest(preparedBody))
      ? held.pickedDelivery
      : undefined;
  const delivery = { heldPicked, owner, parties: sendParties, plainMode, replyTo };
  const outbound = resolveOutbound(preparedBody, delivery);
  const { outboundMode, unsupportedOptions, unsupported, deaf, plainNotice, alternatives } =
    resolveOutboundDelivery(outbound, { ...delivery, body, targetOptions });
  const deletedReply = resolveDeletedReply(replyTo, replyParent, answers?.deletedReply, standing);
  // Where a refusal held for another address than the one shown was written for (`elsewhere`),
  // in the box's own sentence where its host gives one: the held send is that refusal.
  const elsewhereReason = elsewhereReasonOf(elsewhere, held, listingOf, answers?.elsewhere);
  const submitReason = resolveSubmitReason(outbound, {
    refusedKind,
    deletedReply,
    elsewhereReason,
    changed,
    offered,
    kind,
    body,
    replacement,
    preparedRefusal: preparedComment?.refusal,
    refusalWords,
  });
  const footId = useId();
  const canSubmit = canSubmitComposer(submitReason, sending, upload.pending);
  const outlineReason = resolveOutlineReason(outlined, deletedReply, elsewhereReason);
  const { pressedReason, pressedReasonId, refusedPress } = usePressedReason(
    { anchor, edit: edit ?? outline?.editing, owner, replyTo, statement },
    outlined,
    submitReason,
    outlineReason
  );
  const { heldFieldset, landed } = createHeldSend({
    clearDraft,
    inline,
    onClose,
    onSent,
    outgoing,
    outlined,
    sending,
  });
  const commentAction = isIssueComment(owner, kind, edit ?? outline?.editing, replyTo)
    ? ISSUE_COMMENT_ACTION
    : undefined;
  const submitPress = usePressCapture(commentAction !== undefined);
  /** Sends the draft as it stands, its whole request frozen here (`sentRequestOf`), so nothing
   *  done after this call can change where it goes. Until the server answers, one fieldset holds
   *  every control that could change or discard the draft; the held send covers that hold in this
   *  task before React draws the fieldset held. From here on the held send keeps the draft, so the
   *  unsent copy under the send name goes. A comment its host prepares goes as prepared, and not
   *  at all while the host refuses it; the field's own text is what a refusal gives back. */
  const send = (press: Event | undefined) => {
    const visible = readBody();
    const prepared = visible === body ? preparedComment : prepareComment(visible);
    if (prepared !== undefined && prepared.refusal !== null) return;
    outgoing.send(
      (refused) => {
        hostDraft?.onSend?.();
        dismissDiscardPrompt();
        closePicker();
        forgetUnsent();
        const request = sentRequestOf(
          hosted,
          refused,
          composedRequest(prepared?.body ?? visible, readReplacement())
        );
        if (
          isIssueComment(request.owner, request.kind, request.edit, request.replyTo) &&
          request.sendKey !== refused?.request.sendKey
        ) {
          registerNamedWrite(
            request.sendKey,
            beginNamedPress(TIMING_MARK.issueComment, press, request.owner.issueKey)
          );
        }
        return request;
      },
      prepared === undefined ? undefined : { body: visible, replacement }
    );
  };
  const submit = (event: SubmitEvent<HTMLFormElement>) => {
    const press = submitPress.take(event);
    event.preventDefault();
    if (canSubmit) send(press);
    // Enter on the issue page's line is a press of its Send (`sendOnEnter`).
    else refusedPress();
  };
  const discard = createDiscard({
    host: hostDraft,
    keepNothing,
    clearDraft,
    discardSend: outgoing.discard,
    dropChanged,
    dropOffered,
    dismissDiscardPrompt,
    onClose,
    sendingNow: outgoing.sendingNow,
  });
  discardNow.current = discard;
  const editing = edit !== undefined;
  const ownLabel = composerOwnLabel(editing, inline, kind);
  const bodyLabel = composerBodyLabel(ownLabel, editing, kind, outline?.names?.field);
  const title = composerTitle(editing, kind);
  const writes = composerWrites(editing, kind, owner, replyTo);
  const { pickerIssue, pickerProject } = composerPickerScope(owner);
  const { tones, mutedTone, quietTone, failedTone } = composerTones(palette, outlined);
  const discardPrompt = (
    <ComposerDiscardQuestion
      confirming={confirmingDiscard}
      onDiscard={discard}
      onKeep={() => {
        setConfirmingDiscard(false);
        lastFocusedField.current?.focus();
      }}
    />
  );
  const keptOffers = (
    <ComposerKeptOffers
      answers={answers}
      changed={changed}
      gone={goneAway}
      goneTakes={awayTakes}
      kind={kind}
      offered={offered}
      onDiscardChanged={discard}
      onDropGone={dropAway}
      onDropOffered={dropOffered}
      onTakeChanged={takeChanged}
      onTakeGone={takeAway}
      refusedKind={refusedKind}
      takeOffered={takeOffered}
    />
  );
  const statementLook = outline?.statements;
  const { goneStatements, keptWithLine } = splitKeptAway(keptAway, statementLook);
  const deliveryNotices = (
    <ComposerDeliveryNotices
      alternatives={alternatives}
      deaf={deaf}
      deafOutlineMessage={outlineDeafMessage(deaf, unsupportedOptions, answers?.delivery.deaf)}
      failedTone={failedTone}
      hasOutlineAnswers={answers !== undefined}
      mutedTone={mutedTone}
      outboundMode={outboundMode}
      plainMode={plainMode}
      plainNotice={plainNotice}
      unsupported={unsupported}
      unsupportedOptions={unsupportedOptions}
      words={deliveryWords}
    />
  );
  // An Inbox reply holds Send through the read after its send lands: the line says the message is
  // sent, and a read that does not settle says the Inbox was not refreshed.
  const inboxReadBack = inInbox ? (
    <>
      {inboxReadHeld && !outgoing.sending ? (
        <p className={`text-sm ${quietTone}`} role="status">
          Your message is sent.
        </p>
      ) : null}
      {outgoing.unsettled === undefined ? null : (
        <QueryError message={`${INBOX_NOT_REFRESHED} ${outgoing.unsettled}.`} />
      )}
    </>
  ) : null;
  const sendState = (
    <ComposerSendStateSection
      anchor={anchor}
      anchorRefusal={anchorRefusal}
      canSubmit={canSubmit}
      deletedReply={deletedReply}
      discard={discard}
      elsewhere={elsewhere}
      footId={footId}
      homes={homes}
      inline={inline}
      keptWithLine={keptWithLine}
      notice={notice}
      outline={outline}
      outlineReason={outlineReason}
      quietTone={quietTone}
      readBack={inboxReadBack}
      refusal={refusal}
      refusedKind={refusedKind}
      send={() => send(undefined)}
      sending={sending}
    />
  );
  const kindSwitch = (
    <ComposerKindSwitch
      anchor={anchor}
      closed={closed}
      editing={editing}
      kind={kind}
      kindRefusal={kindRefusal}
      onKindChange={onKindChange}
      owner={owner}
      setKindRefusal={setKindRefusal}
    />
  );
  // Send's busy word is for the send alone: an Inbox reply's read after it holds Send without it.
  const sendBusy = composerSendBusy(outgoing.sending, upload.pending, outline);
  const controls: SharedControls = {
    body,
    bodyLabel,
    box,
    changed,
    deliveryNotices,
    discardPrompt,
    field,
    footId,
    heldFieldset,
    homes,
    keptOffers,
    kind,
    offered,
    onBodyChange,
    pickerIssue,
    pickerProject,
    sendBusy,
    sendMark: commentAction,
    sending,
    sendState,
    setPickerOpen,
    writes,
  };
  // A composer closed to its kind, or a finishing one, stays mounted, keeping its draft, and shows
  // itself only for a send of its own that is out or that send's refusal; otherwise it renders
  // nothing, its frame with it.
  if (dormant) return null;
  // Keep this mount here: the reading-list test follows the reply's excerpt and tree to it.
  const replyQuote = !outlined && replyTo !== null && (
    <ReplyQuote
      agentNames={agentNames}
      author={replyTo.actor}
      className="min-w-0 flex-1"
      deleted={postDeletion(replyParent)}
      edited={replyParent?.edited_at}
      excerpt={replyParent === undefined ? "" : replyTo.excerpt}
      excerptTree={replyParent === undefined ? undefined : replyTo.excerptTree}
      palette={palette}
      source={textSourceOf(
        replyTo.parentKind,
        replyTo.id,
        owner.kind === "issue" ? owner.issueKey : undefined
      )}
      to={replyTo.to}
    />
  );
  const formPresentation = composerFormPresentation(
    outline,
    compact,
    docked,
    pickerOpen,
    outgoing.held,
    outgoing.stop,
    quietTone
  );
  return (
    <ComposerForm
      {...formPresentation}
      formRef={trackForm}
      frame={frame}
      frameRef={frameRef}
      // An Inbox reply keeps the captured press through the Inbox's read after its send, so it
      // arms the form's hand-off on a press as a held send does.
      heldSend={heldSend || inInbox}
      outlined={outlined}
      pressCapture={submitPress}
      submit={submit}
    >
      {outlined ? (
        <OutlineControls
          awayTakes={awayTakes}
          controls={controls}
          dropAway={dropAway}
          endTarget={endTarget}
          goneStatements={goneStatements}
          onKindChange={onKindChange}
          options={options}
          outline={outline}
          outlineReason={outlineReason}
          pickerOpen={pickerOpen}
          pressedReason={pressedReason}
          pressedReasonId={pressedReasonId}
          quietTone={quietTone}
          refusedPress={refusedPress}
          statementLook={statementLook}
          submitReason={submitReason}
          takeAway={takeAway}
          text={text}
        />
      ) : (
        <ComposerControls
          anchor={anchor}
          askFields={{
            addAskOption,
            askOptions,
            multiple,
            setAskOptions,
            setMultiple,
            setUrgency,
            updateAskOption,
            urgency,
          }}
          cancelReply={cancelReply}
          closeOrAsk={closeOrAsk}
          compact={compact}
          controls={controls}
          docked={docked}
          inline={inline}
          kindSwitch={kindSwitch}
          optionLabelFields={optionLabelFields}
          pills={pills}
          replacement={replacement}
          replacementField={replacementField}
          replyQuote={replyQuote}
          setConfirmingDiscard={setConfirmingDiscard}
          setReplacement={setReplacement}
          standing={standing}
          submitReason={submitReason}
          title={title}
          tones={tones}
        />
      )}
    </ComposerForm>
  );
}

function outlineUploadRefusal(outline: OutlineLook, homes: DraftHomes): string | undefined {
  const { pastedElsewhere, upload } = homes;
  if (pastedElsewhere !== undefined || !upload.isError) return;
  if (outline.answers !== undefined) return outlineUploadMessage(upload, outline.answers.upload);
  return (
    stoppedNote(upload, COMPOSER_WORDS.stoppedUpload.what, COMPOSER_WORDS.stoppedUpload.made) ??
    uploadErrorMessage(upload.error)
  );
}

function composerUploadStatus(
  outline: OutlineLook | undefined,
  homes: DraftHomes,
  quietTone: string
): ReactNode {
  const { upload, uploadOwner, pastedElsewhere } = homes;
  if (uploadOwner === undefined) return null;
  // An upload refused for another owner shows that owner's refusal without a Retry.
  if (outline === undefined) {
    return <DraftUploadStatus showRefusal={pastedElsewhere === undefined} upload={upload} />;
  }
  const outlineUploadError = outlineUploadRefusal(outline, homes);
  return (
    <ComposerOutlineUploadStatus
      madeUnanswered={upload.madeUnanswered !== null}
      pending={upload.pending > 0}
      quietTone={quietTone}
      refusal={
        outlineUploadError === undefined ? null : (
          <OutlineRefusal
            message={outlineUploadError}
            onRetry={upload.retry}
            retryLabel={outline.retry}
            retrying={upload.isPending}
          />
        )
      }
      uploadedUnanswered={outline.uploadedUnanswered}
      uploading={outline.uploading}
    />
  );
}

function ComposerSendStateSection({
  anchor,
  anchorRefusal,
  canSubmit,
  deletedReply,
  discard,
  elsewhere,
  footId,
  homes,
  inline,
  keptWithLine,
  notice,
  outline,
  outlineReason,
  quietTone,
  readBack,
  refusal,
  refusedKind,
  send,
  sending,
}: Pick<
  ComponentProps<typeof ComposerSendState>,
  "footId" | "keptWithLine" | "notice" | "outlineReason" | "quietTone" | "readBack"
> & {
  readonly anchor: ComposerAnchor | undefined;
  readonly anchorRefusal: AnchorRefusal | undefined;
  readonly canSubmit: boolean;
  readonly deletedReply: string | undefined;
  readonly discard: () => void;
  readonly elsewhere: string | undefined;
  readonly homes: DraftHomes;
  readonly inline: boolean;
  readonly outline: OutlineLook | undefined;
  readonly refusal: Error | undefined;
  readonly refusedKind: boolean;
  readonly sending: boolean;
  readonly send: () => void;
}): ReactNode {
  const answers = outline?.answers;
  const { statementTwice, retry } = sendRetry(refusal, outline?.statementTwice, canSubmit, send);
  const refusalText =
    refusal === undefined
      ? undefined
      : (statementTwice ??
        (answers === undefined
          ? refusalMessage(refusal, anchor, anchorRefusal)
          : outlineRefusalMessage(refusal, answers)));
  return (
    <ComposerSendState
      discardLabel={composerDiscardLabel(
        refusedKind,
        elsewhere,
        deletedReply,
        refusal,
        inline,
        outline?.discardDraft
      )}
      footId={footId}
      keepFocusOnPress={keepFocusOnPress}
      keptReplyWords={answers?.keptReply}
      keptWithLine={keptWithLine}
      landedElsewhere={homes.landedElsewhere}
      notice={notice}
      onDiscard={discard}
      outline={outline}
      outlineReason={outlineReason}
      pastedElsewhereRefusal={
        homes.pastedElsewhere === undefined ? null : outline === undefined ? (
          <QueryError message={homes.pastedElsewhere} />
        ) : (
          <OutlineRefusal
            message={homes.pastedElsewhere}
            retryLabel={outline.retry}
            retrying={false}
          />
        )
      }
      quietTone={quietTone}
      readBack={readBack}
      sendRefusal={
        refusalText === undefined ? null : outline === undefined ? (
          <QueryError message={refusalText} onRetry={retry} retrying={sending} />
        ) : (
          <OutlineRefusal
            message={refusalText}
            onRetry={retry}
            retryLabel={outline.retry}
            retrying={sending}
          />
        )
      }
      uploadStatus={composerUploadStatus(outline, homes, quietTone)}
    />
  );
}

interface SharedControls {
  readonly body: string;
  readonly bodyLabel: string;
  readonly box: DispatchWritingBox;
  readonly changed: SentDraft | undefined;
  readonly deliveryNotices: ReactNode;
  readonly discardPrompt: ReactNode;
  readonly field: RefObject<MentionFieldHandle | null>;
  readonly footId: string;
  readonly heldFieldset: ComponentProps<"fieldset">;
  readonly homes: DraftHomes;
  readonly keptOffers: ReactNode;
  readonly kind: ComposerKind;
  readonly offered: OfferedDraft | undefined;
  readonly onBodyChange: (change: MentionFieldChange) => void;
  readonly pickerIssue: string | undefined;
  readonly pickerProject: string | undefined;
  readonly sendBusy: string | undefined;
  /** The marks a timed issue comment's Send carries (`ISSUE_COMMENT_ACTION`), else none. */
  readonly sendMark: typeof ISSUE_COMMENT_ACTION | undefined;
  readonly sending: boolean;
  readonly sendState: ReactNode;
  readonly setPickerOpen: (open: boolean) => void;
  readonly writes: DispatchWriting;
}

// The issue page's line at the foot of its outline (`OutlineLook`): the entry its target names
// and the control that ends the target above it, then the line itself - the field, the kinds it
// writes and Send, in the order Tab reaches them - then whatever answers the reader's act. A
// question it writes takes the ask's defaults - no options, the middle urgency - as the
// prototype's Question chip does.
function OutlineControls({
  awayTakes,
  controls,
  dropAway,
  endTarget,
  goneStatements,
  onKindChange,
  options,
  outline,
  outlineReason,
  pickerOpen,
  pressedReason,
  pressedReasonId,
  quietTone,
  refusedPress,
  statementLook,
  submitReason,
  takeAway,
  text,
}: {
  readonly awayTakes: ComponentProps<typeof ComposerGoneStatementOffers>["goneTakes"];
  readonly controls: SharedControls;
  readonly dropAway: ComponentProps<typeof ComposerGoneStatementOffers>["onDrop"];
  readonly endTarget: () => void;
  readonly goneStatements: ComponentProps<typeof ComposerGoneStatementOffers>["goneStatements"];
  readonly onKindChange: MentionComposerProps["onKindChange"];
  readonly options: readonly MentionOption[];
  readonly outline: OutlineLook;
  readonly outlineReason: string | undefined;
  readonly pickerOpen: boolean;
  readonly pressedReason: string | undefined;
  readonly pressedReasonId: string;
  readonly quietTone: string;
  readonly refusedPress: () => void;
  readonly statementLook: OutlineLook["statements"];
  readonly submitReason: string | undefined;
  readonly takeAway: ComponentProps<typeof ComposerGoneStatementOffers>["onTake"];
  readonly text: Pick<AgentText, "sessionShown">;
}): ReactNode {
  const {
    body,
    bodyLabel,
    box,
    changed,
    field,
    homes,
    offered,
    onBodyChange,
    pickerIssue,
    pickerProject,
    sending,
    setPickerOpen,
    writes,
  } = controls;
  const { upload } = homes;
  const targetName = (target: string): string => targetNameOf(target, options, text.sessionShown);
  return (
    <fieldset className="flex min-w-0 flex-col gap-[3px] border-0 p-0" {...controls.heldFieldset}>
      {outline.target === undefined ? null : (
        // The target is part of the message's address, fixed once the send is out, so the held
        // fieldset holds its control with every other draft control.
        <OutlineTargetLine
          clearLabel={outline.cancelReply}
          keepFocusOnPress={keepFocusOnPress}
          mark={outline.endMark}
          onClear={endTarget}
        >
          {outline.target}
        </OutlineTargetLine>
      )}
      {controls.discardPrompt}
      {/* The line wraps only for what asks a row of its own: the open picker's list, and on a
          phone the kinds and Send under the field while it holds the caret. */}
      <div className={`${pageComposer.line} flex-wrap`}>
        <MentionField
          body={body}
          description={outline.names?.description}
          fieldRef={field}
          held={sending}
          issueKey={pickerIssue}
          label={bodyLabel}
          labelHidden
          look={pageComposer.field}
          onChange={onBodyChange}
          onDrop={homes.drop}
          onKeyDown={(event: KeyboardEvent<HTMLTextAreaElement>) =>
            // A draft whose file is still uploading sends nothing.
            sendOnEnter(event, pickerOpen, () => {
              if (upload.pending === 0) event.currentTarget.form?.requestSubmit();
            })
          }
          onPaste={homes.paste}
          onPickerOpenChange={setPickerOpen}
          pickerWords={outline.picker}
          placeholder={outline.placeholder}
          project={pickerProject}
          readOnly={changed !== undefined || offered !== undefined}
          targets={
            outline.names === undefined
              ? undefined
              : { label: outline.names.targets, nameOf: targetName }
          }
          writing={dispatchWritingBox(box, writes)}
        />
        {/* A press here leaves the focus where it is (`keepFocusOnPress`), so on a phone the
            line keeps its form under the pointer and the press lands where it was aimed. */}
        {/* biome-ignore lint/a11y/noStaticElementInteractions: nothing here is made interactive - the handler only keeps a press on the buttons inside from moving the focus, and each of them is its own control. */}
        <div className={pageComposer.controls} onMouseDown={keepFocusOnPress}>
          <OutlineKindChips
            kind={controls.kind}
            kinds={outline.kinds}
            onKindChange={onKindChange}
          />
          <RefusableButton
            busy={controls.sendBusy}
            look="page-send"
            onRefusedPress={refusedPress}
            refusal={submitReason ?? null}
            refusalShownBy={
              outlineReason !== undefined && submitReason === outlineReason
                ? controls.footId
                : pressedReasonId
            }
            type="submit"
            wordsMark={controls.sendMark}
          >
            {outline.send}
          </RefusableButton>
        </div>
      </div>
      {/* Why Send refuses, once the reader has pressed it (`pressedReason`), on a line Send names
          as its description: empty, and off screen, until that press. */}
      <p
        className={pressedReason === undefined ? "sr-only" : `text-sm ${quietTone}`}
        id={pressedReasonId}
        role="status"
      >
        {pressedReason}
      </p>
      {controls.keptOffers}
      <ComposerGoneStatementOffers
        goneStatements={goneStatements}
        goneTakes={awayTakes}
        onDrop={dropAway}
        onTake={takeAway}
        words={statementLook}
      />
      {controls.deliveryNotices}
      {controls.sendState}
    </fieldset>
  );
}

type KindRefusal = { markId: string | undefined; text: string };

function ComposerKindSwitch({
  anchor,
  closed,
  editing,
  kind,
  kindRefusal,
  onKindChange,
  owner,
  setKindRefusal,
}: {
  readonly anchor: ComposerAnchor | undefined;
  readonly closed: boolean;
  readonly editing: boolean;
  readonly kind: ComposerKind;
  readonly kindRefusal: KindRefusal | undefined;
  readonly onKindChange: MentionComposerProps["onKindChange"];
  readonly owner: ComposerOwner;
  readonly setKindRefusal: (refusal: KindRefusal | undefined) => void;
}): ReactNode {
  if (onKindChange === undefined || editing || owner.kind === "session" || closed) return null;
  return (
    <>
      <fieldset className="flex gap-1">
        <legend className="sr-only">Kind</legend>
        {(["comment", "suggestion", "ask"] as const).map((next) => (
          <button
            aria-pressed={kind === next}
            className={`min-h-11 rounded-lg px-3 text-sm ${kind === next ? primaryButtonBg : textSecondaryOnSurface}`}
            key={next}
            onClick={() => {
              const refused = onKindChange(next);
              setKindRefusal(
                refused === undefined || anchor === undefined
                  ? undefined
                  : { markId: anchor.mark_id, text: refused }
              );
            }}
            type="button"
          >
            {next === "comment" ? "Comment" : next === "suggestion" ? "Suggest" : "Ask"}
          </button>
        ))}
      </fieldset>
      {/* Why the kind did not change, where the reader pressed; a switch that takes clears it,
          and a newer anchor leaves it behind. */}
      {kindRefusal === undefined || kindRefusal.markId !== anchor?.mark_id ? null : (
        <p className={`text-sm ${dangerText}`} role="status">
          {/* not stored prose: the host's own words for why the kind did not change */}
          {kindRefusal.text}
        </p>
      )}
    </>
  );
}

/** An ask's options and settings as its fields edit them. */
interface AskFields {
  readonly addAskOption: () => void;
  readonly askOptions: readonly AskOptionDraft[];
  readonly multiple: boolean;
  readonly setAskOptions: (options: (current: AskOptionDraft[]) => AskOptionDraft[]) => void;
  readonly setMultiple: (multiple: boolean) => void;
  readonly setUrgency: (urgency: AskUrgency) => void;
  readonly updateAskOption: (index: number, field: "description" | "label", value: string) => void;
  readonly urgency: AskUrgency;
}

// The label ref writes into the composer's focus handles after each option mounts.
function renderComposerAskOptionRow(
  option: AskOptionDraft,
  index: number,
  optionLabelFields: RefObject<Array<MentionFieldHandle | null>>,
  controls: SharedControls,
  askFields: AskFields
): ReactNode {
  const { pickerIssue, pickerProject, sending } = controls;
  const { addAskOption, updateAskOption } = askFields;
  return (
    <div className="grid grid-cols-[minmax(0,1fr)_auto] gap-2" key={option.id}>
      <div className="space-y-2">
        <MentionField
          body={option.label}
          fieldRef={(handle) => {
            optionLabelFields.current[index] = handle;
          }}
          held={sending}
          inline
          issueKey={pickerIssue}
          label={`Option ${index + 1} label`}
          labelHidden
          onChange={(change) => updateAskOption(index, "label", change.body)}
          onKeyDown={(event) => {
            // With the picker open its own listener took this Enter and stopped it
            // before this ran: the key takes the row under it rather than adding an
            // option nobody asked for. The Enter that ends an input method's
            // composition commits the reader's words and adds no option either
            // (`inputMethodKey`).
            if (event.key === "Enter" && !inputMethodKey(event)) {
              event.preventDefault();
              addAskOption();
            }
          }}
          placeholder="Label"
          project={pickerProject}
          writing={dispatchWritingBox("ask-option-label", "ask")}
        />
        <MentionField
          body={option.description}
          held={sending}
          inline
          issueKey={pickerIssue}
          label={`Option ${index + 1} description`}
          labelHidden
          onChange={(change) => updateAskOption(index, "description", change.body)}
          placeholder="Description (optional)"
          project={pickerProject}
          writing={dispatchWritingBox("ask-option-description", "ask")}
        />
      </div>
      <button
        aria-label={`Remove option ${index + 1}`}
        className={`self-start rounded-lg border px-3 py-2 text-sm font-medium ${borderStrong} ${secondaryButtonText} ${dangerHoverBorder} ${hoverToDangerText}`}
        onClick={() =>
          askFields.setAskOptions((current) =>
            current.filter((_option, currentIndex) => currentIndex !== index)
          )
        }
        type="button"
      >
        Remove
      </button>
    </div>
  );
}

function ComposerControls({
  anchor,
  askFields,
  cancelReply,
  closeOrAsk,
  compact,
  controls,
  docked,
  inline,
  kindSwitch,
  optionLabelFields,
  pills,
  replacement,
  replacementField,
  replyQuote,
  setConfirmingDiscard,
  setReplacement,
  standing,
  submitReason,
  title,
  tones,
}: {
  readonly anchor: ComposerAnchor | undefined;
  readonly askFields: AskFields;
  readonly cancelReply: () => void;
  readonly closeOrAsk: () => void;
  readonly compact: boolean;
  readonly controls: SharedControls;
  readonly docked: boolean;
  readonly inline: boolean;
  readonly kindSwitch: ReactNode;
  readonly optionLabelFields: RefObject<Array<MentionFieldHandle | null>>;
  readonly pills: ComponentProps<typeof ComposerFoot>["pills"];
  readonly replacement: string;
  readonly replacementField: RefObject<MentionFieldHandle | null>;
  readonly replyQuote: ReactElement | false;
  readonly setConfirmingDiscard: (value: boolean) => void;
  readonly setReplacement: (value: string) => void;
  readonly standing: boolean;
  readonly submitReason: string | undefined;
  readonly title: string;
  readonly tones: (typeof TONES)[keyof typeof TONES];
}): ReactNode {
  const {
    body,
    bodyLabel,
    box,
    changed,
    field,
    homes,
    offered,
    onBodyChange,
    pickerIssue,
    pickerProject,
    sending,
    setPickerOpen,
    writes,
  } = controls;
  const { upload } = homes;
  return (
    <fieldset className={composerFieldsetClass(compact, docked)} {...controls.heldFieldset}>
      {compact || anchor === undefined ? null : (
        <ComposerHeader onClose={closeOrAsk} title={title} />
      )}
      <ComposerReplyRow
        cancelReply={cancelReply}
        footTone={tones.foot}
        replyQuote={replyQuote}
        sending={controls.sending}
        standing={standing}
      />
      {compact || anchor === undefined ? null : (
        <blockquote className={`border-l-2 pl-2 text-sm ${quoteAccentBorder} ${quoteBodyText}`}>
          {/* The document's own words, as they are: the reading list's `anchor-quote`. */}
          {anchor.quote}
        </blockquote>
      )}
      {kindSwitch}
      {controls.discardPrompt}
      {controls.kind === "suggestion" ? (
        <MentionField
          body={replacement}
          fieldRef={replacementField}
          held={sending}
          issueKey={pickerIssue}
          label="Replacement"
          onChange={(change) => {
            setReplacement(change.body);
            setConfirmingDiscard(false);
          }}
          onKeyDown={submitOnModifiedEnter}
          project={pickerProject}
          readOnly={offered !== undefined}
          writing={dispatchWritingBox("suggestion-replacement", "suggestion")}
        />
      ) : null}
      <MentionField
        body={body}
        fieldClassName={tones.field}
        fieldRef={field}
        held={sending}
        inline={inline}
        issueKey={pickerIssue}
        label={bodyLabel}
        labelClassName={tones.label}
        labelHidden={compact}
        onChange={onBodyChange}
        onDrop={homes.drop}
        onKeyDown={(event: KeyboardEvent<HTMLTextAreaElement>) =>
          submitOnModifiedEnter(event, { disabled: upload.pending > 0 })
        }
        onPaste={homes.paste}
        onPickerOpenChange={setPickerOpen}
        project={pickerProject}
        readOnly={changed !== undefined || offered !== undefined}
        writing={dispatchWritingBox(box, writes)}
      />
      {controls.keptOffers}
      {controls.deliveryNotices}
      {controls.kind === "ask" ? (
        <ComposerAskSettings
          disabled={controls.offered !== undefined}
          multiple={askFields.multiple}
          onAddOption={askFields.addAskOption}
          onMultipleChange={askFields.setMultiple}
          onUrgencyChange={askFields.setUrgency}
          sending={controls.sending}
          urgency={askFields.urgency}
        >
          {askFields.askOptions.map((option, index) =>
            renderComposerAskOptionRow(option, index, optionLabelFields, controls, askFields)
          )}
        </ComposerAskSettings>
      ) : null}
      <ComposerFoot
        compact={compact}
        footId={controls.footId}
        footTone={tones.foot}
        held={controls.sending}
        hint={
          <ComposerSendHint
            footId={controls.footId}
            footTone={tones.foot}
            submitReason={submitReason}
          />
        }
        pills={pills}
        sendBusy={controls.sendBusy}
        sendMark={controls.sendMark}
        submitReason={submitReason}
        title={title}
      >
        {controls.sendState}
      </ComposerFoot>
    </fieldset>
  );
}
