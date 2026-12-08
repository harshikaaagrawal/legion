import { type UseQueryResult, useQuery, useQueryClient } from "@tanstack/react-query";
import {
  type Dispatch,
  type FormEvent,
  type ReactNode,
  type SetStateAction,
  useCallback,
  useEffect,
  useRef,
  useState,
} from "react";

import {
  ApiError,
  apiErrorMessage,
  isSpecFormRefusal,
  type WriteBounds,
  type WriteMethod,
} from "../../api/client";
import { whoAmIQuery } from "../../api/queries";
import { replaceQueryData } from "../../api/query-client";
import { holdReadThrough } from "../../api/read-bound";
import type {
  AnswerAskInput,
  Ask,
  AskAnswer,
  AskAnswerWithTrees,
  AskEditWithTrees,
  AskRead,
  AskWithTrees,
  Comment,
  CreateCommentInput,
} from "../../api/types";
import { useHeldThroughAnswer } from "../../components/held-press";
import { useTooltips } from "../../components/tooltips";
import { type SubmitGuard, useSubmitGuard } from "../../hooks/useSubmitGuard";
import { beginNamedPress, type NamedPress, registerNamedWrite } from "../../lib/browser-timings";
import { TIMING_MARK } from "../../lib/timing-contract";
import { appendToDraft, type DraftUpload, useDraftUpload } from "../artifacts/ArtifactUpload";
import { ASK_FORM_WORDS } from "../ask-body/ask-body-words";
import type { AskAnswered } from "../ask-body/ask-writes";
import {
  type FormRefusalPress,
  pressOn,
  requestRefusalKey,
  requestVersions,
  setFormRefusal,
  takeFormRefusalFocus,
  takeFormRefusalReason,
  useFormRefusal,
  useRefusalSurface,
} from "../doc/form-refusals";
import { isViewer } from "../refs/actor";
import { ownWords } from "../threads/quote-reply";
import { stoppedNote } from "../writes/useKeyedWrite";
import { answerAskInput } from "./answer-ask";
import { setAnswerDraft, useAnswerDraft } from "./answer-drafts";
import { postAskComment } from "./ask-comment";
import type { AskPress } from "./ask-writes";
import { emptyDraftRefusal } from "./draft-store";
import { readInboxAfterSend } from "./inbox-read-back";
import {
  AskAnswerWritesContext,
  AskClarificationWritesContext,
  type OutstandingAnswerWrite,
  useOutstandingAnswerWrite,
} from "./outstanding-answers";
import { askSendReadKey, useInboxAskForm, useInboxSendHold } from "./own-send-landing";
import { invalidateOwnerReads, ownerListKeys } from "./owner-reads";
import { useQuestionLabel } from "./question-label";
import { isQuestionShapedAnswer } from "./question-shaped-answer";
import { useAskThreadRead } from "./useAskThreadRead";

interface UseAskAnswerFormOptions {
  ask: AskWithTrees;
  answer: (id: string, input: AnswerAskInput, bounds: WriteBounds) => Promise<Ask>;
  createReply: (
    issueKey: string,
    input: CreateCommentInput,
    bounds: WriteBounds
  ) => Promise<Comment>;
  getAskThread: (id: string) => Promise<AskRead>;
  /** Data the Inbox response already hydrated for this card's first render. */
  initialThread?: AskRead;
  /** Timestamp of the Inbox snapshot that supplied initialThread. */
  initialThreadUpdatedAt?: number;
  /** Called once the server has recorded the reader's answer from this card. */
  onAnswered?: AskAnswered;
  /** Opens the form for an answer the viewer may change, instead of its completion record. */
  initiallyChanging?: boolean;
  /** Whether the press that opened this card still gives its focus to the initial change. */
  takeInitialChangeFocus?: () => boolean;
  /** Whether the form reads the ask's thread (`GET /api/v1/asks/{id}`), which the card's thread,
   *  its recipients and its edit history draw, and which tells the form the ask changed or
   *  closed under the reader. Default `true`, as every card reads it; a caller that draws no
   *  thread and sends no such read turns it off, and the form then draws from the ask it is
   *  handed and the answers it records. */
  readThread?: boolean;
}

/** A failed answer, as the card shows it. */
interface AskAnswerFailure {
  message: string;
  /** False for a refusal the same answer never gets past. */
  retryable: boolean;
}

/** The next step of a form refusal on the card, once it has picked Request changes and filled the
 *  reason with what Dispatch wrote for the author. */
const CARD_FORM_NEXT_STEP = "To send these findings to the author, choose Answer.";

/**
 * The answer field after a refusal of the form (plan decision 14): Dispatch's reason for the
 * author, then one empty line and the note that the person typed, as it was. A field that holds no
 * note takes the reason alone, and one that already starts with the reason keeps its text.
 */
function withRefusalReason(reason: string, note: string): string {
  if (note.startsWith(reason)) return note;
  return note.trim() === "" ? reason : `${reason}\n\n${note}`;
}

/** One press of the answer: the ask it is of (`AskPress`), what it sends, its question as the
 *  label names it (`questionWords`), and where and for which version it was pressed, which a
 *  refusal of the form gives its focus back to (`pressOn`). */
interface AnswerPress extends AskPress {
  readonly inboxSend: boolean;
  readonly input: AnswerAskInput;
  readonly at: FormRefusalPress;
  readonly questionWords: string;
  timing?: NamedPress | undefined;
}

/** Whether a press changes an answer the server has already recorded, which its input names by
 *  that answer's time (`answerAskInput`). */
function changesAnswer({ input }: AnswerPress): boolean {
  return input.expected_answer_at !== undefined;
}

/** The versions a press of an answer to `ask` judges: each document the request names, at the
 *  version the request names (`requestVersions`). */
export function formRefusalVersionsOf(ask: Ask): string | undefined {
  return ask.approval === undefined
    ? undefined
    : requestVersions(ask.approval.documents, {
        artifact_id: ask.approval.artifact_id,
        version: ask.approval.version,
      });
}

/** One press of a question back: the ask it is of (`AskPress`), the text it posts, and its
 *  question as the label names it (`questionWords`). The text is frozen with the press, a
 *  mention the reader picked in it included. */
interface ClarificationPress extends AskPress {
  readonly questionWords: string;
  readonly text: string;
}

/** An ask's form, as `useAskAnswerForm` answers it: the state the ask body draws, and the read of
 *  the ask's thread that its card draws the thread, the recipients and the edit history from.
 *  Every state of the form lives as long as the form does, so a body drawn again for it - its
 *  form after its record, or its record after its form - draws what the one before it drew. */
export interface AskAnswerForm {
  readonly answerFailure: AskAnswerFailure | null;
  readonly answerPlaceholder: string;
  /** Every real answer, oldest first, from the thread read. */
  readonly answers: AskAnswerWithTrees[];
  readonly answerText: string;
  readonly askChanged: boolean;
  /** Why Answer (Save answer) refuses the draft as it stands, or null while it would take it:
   *  an approval whose choice demands a reason says so, and the rest is a draft nothing can send.
   *  Read from the form as a refusal found it while the form refuses
   *  (`refusedWhileOut`). */
  readonly answerRefusal: string | null;
  /** Whether the server write itself is out, not the read after it. */
  readonly answerWriting: boolean;
  readonly canChangeAnswer: boolean;
  readonly cancelChanging: () => void;
  readonly changing: boolean;
  /** Whether the choice a question-shaped answer offers is drawn, read as `answerRefusal` is. */
  readonly choiceShown: boolean;
  readonly clarification: OutstandingAnswerWrite<ClarificationPress>;
  /** Why Ask back refuses the draft as it stands: it posts what the box holds, and the box is
   *  empty. Read as `answerRefusal` is. */
  readonly clarificationRefusal: string | null;
  /** The settled ask whose record stands in place of the form, or null while the form is drawn. */
  readonly completed: AskWithTrees | null;
  /** The ask the form is drawn for: the thread read's once the question changed or the ask
   *  closed under the reader, else the one its caller handed. */
  readonly displayedAsk: AskWithTrees;
  readonly edits: AskEditWithTrees[];
  /** Dispatch's refusal of this form's Approve for the form of The Spec, kept for the ask. */
  readonly formRefusal: ApiError | null;
  readonly inInbox: boolean;
  readonly onFormAttached: (form: HTMLFormElement) => void;
  readonly isApproval: boolean;
  readonly mutation: OutstandingAnswerWrite<AnswerPress>;
  readonly otherSelected: boolean;
  /** The question's plain-text projection as a write's label names it (`useQuestionLabel`),
   *  read at the press: the ask body's Rewrite carries it, as the form's own writes do. */
  readonly questionLabel: () => string;
  /** Reads the names of the references the question's projection holds, for the labels of this
   *  form's writes; the card mounts it wherever it draws. */
  readonly questionReads: ReactNode;
  /** Whether the answer box stood for a reason the option picked needs at the body's last
   *  commit, so the box takes the focus as it comes to stand for one, and not again when a body
   *  is drawn again for the form. */
  readonly reasonFieldShownBefore: { current: boolean };
  readonly reasonRequired: boolean;
  /** Whether picking the option of this label makes the answer box stand for a reason. */
  readonly requiresReason: (label: string) => boolean;
  /** The refusal of every control of the form, as `true` for its `aria-disabled`; undefined
   *  while the form refuses nothing. */
  readonly refusedWhileOut: true | undefined;
  /** Whether the form refuses a press: a write of it is out, or, inside `NoTooltips`, the read of
   *  the thread after its landing is not yet drawn. */
  readonly refusing: boolean;
  readonly selectRealOption: (label: string) => void;
  readonly selected: string[];
  readonly sendAnswer: (text: string, event?: Event) => void;
  readonly sendClarification: () => void;
  readonly setAnswerText: Dispatch<SetStateAction<string>>;
  readonly setQuestionChoice: Dispatch<SetStateAction<boolean>>;
  readonly startChanging: () => void;
  readonly submit: (event: FormEvent<HTMLFormElement>, press?: Event) => void;
  readonly submitGuard: SubmitGuard;
  /** Whether the press that opened the change gives its focus to the newly drawn form. */
  readonly takeChangeFocus: () => boolean;
  /** Whether the press that the kept refusal answers gives its focus to this form, whose root is
   *  the one given: true once, and only for this form or a form drawn in its place. */
  readonly takeFormRefusalFocus: (root: Element | null) => boolean;
  readonly toggleOther: () => void;
  readonly threadQuery: UseQueryResult<AskRead, Error>;
  readonly unsettled: string | undefined;
  readonly unsentAnswer: string;
  /** The files pasted or dropped into the answer box, each uploaded and its text added to the
   *  answer of the ask it was pasted under. */
  readonly upload: DraftUpload<string>;
}

/**
 * The refusals the same answer is refused with again however often it is sent, and what the card
 * says for each: the ask was answered or closed elsewhere, its question changed (the card reloads
 * it, so the next answer is to the new wording), writing even its server state would leave the
 * document's live state past what the server can decode, or an approval of a document whose text
 * breaks the form of The Spec. For that one the card shows Dispatch's own words, which name each
 * text (`ApiError.refusal`), with its own next step: Dispatch's names Request changes, which the
 * card has already picked, so the card's names the press that is left (`CARD_FORM_NEXT_STEP`).
 * An answer the reader stopped may have been saved, and the card's Retry makes that very press
 * again (`retryLast`). Any other failure may pass on a retry. The Inbox's short row says the same
 * words of a refused answer (`AskShortRow`).
 */
export function answerFailure(answer: {
  readonly error: Error;
  readonly method: WriteMethod | undefined;
}): AskAnswerFailure {
  const stopped = stoppedNote(answer, "your answer", "saved");
  if (stopped !== undefined) {
    return { message: stopped, retryable: true };
  }
  const { error } = answer;
  if (error instanceof ApiError) {
    switch (error.code) {
      case "ASK_ANSWER_CHANGED":
        return {
          message: "The answer changed since you opened it; here is the current one.",
          retryable: false,
        };
      case "NOT_ANSWERER":
        return {
          message: "Only the person who answered can change this answer.",
          retryable: false,
        };
      case "ASK_APPROVAL_REVIEW":
        return {
          message: "An approval is a review; record a new review on the document.",
          retryable: false,
        };
      case "ASK_CLOSED":
        return {
          message: "This ask was already answered, so your answer was not saved.",
          retryable: false,
        };
      case "ASK_RESOLVED":
        return { message: "This ask was closed, so your answer was not saved.", retryable: false };
      case "ASK_EDITED":
        return {
          message: "Your answer was not saved, because the question changed.",
          retryable: false,
        };
      case "CAP_EXCEEDED":
        return {
          message: apiErrorMessage(
            error,
            "Your answer was not saved, because its document would be too large to load."
          ),
          retryable: false,
        };
      case "SPEC_FORM":
        // Dispatch sends `refusal` in every SPEC_FORM body (the OpenAPI document requires it).
        return { message: `${error.refusal}\n${CARD_FORM_NEXT_STEP}`, retryable: false };
    }
  }
  return { message: "Could not save your answer.", retryable: true };
}

/** What the card says of a question back the reader stopped, or that Dispatch refused: a stopped
 *  one may have been sent, and the card's Retry makes that very press again (`retryLast`). The
 *  Inbox's short row says the same words of it (`AskShortRow`). */
export function clarificationFailure(clarification: {
  readonly error: unknown;
  readonly method: WriteMethod | undefined;
}): string {
  return (
    stoppedNote(
      clarification,
      ASK_FORM_WORDS.stopped.clarification,
      ASK_FORM_WORDS.stopped.clarification_done
    ) ?? ASK_FORM_WORDS.clarification_failed
  );
}

export function useAskAnswerForm({
  answer,
  ask,
  createReply,
  getAskThread,
  initialThread,
  initialThreadUpdatedAt,
  initiallyChanging = false,
  onAnswered,
  readThread = true,
  takeInitialChangeFocus,
}: UseAskAnswerFormOptions): AskAnswerForm {
  const queryClient = useQueryClient();
  const { host: inboxHost, inInbox, onAttach: onFormAttached } = useInboxAskForm();
  // Inside an Inbox the Inbox holds the answer by ask (`AskAnswerWritesContext`): every card of
  // the ask reads that one write, through the read of the Inbox after an Inbox Send too
  // (`useInboxSendHold`).
  const inboxHold = useInboxSendHold(AskAnswerWritesContext, "answer", ask.id);
  const viewer = useQuery(whoAmIQuery()).data?.login;
  const [selected, setSelected] = useState<string[]>([]);
  const [otherSelected, setOtherSelected] = useState(false);
  const [questionChoice, setQuestionChoice] = useState(false);
  const [justAnswered, setJustAnswered] = useState<Ask | null>(null);
  const [askChanged, setAskChanged] = useState(false);
  const [changing, setChanging] = useState(false);
  // The form lives across the record being replaced by a new body, so it keeps the press's
  // focus until the new body has its controls.
  const changeFocus = useRef<(() => boolean) | undefined>(undefined);
  const takeChangeFocus = useCallback(() => {
    const take = changeFocus.current;
    changeFocus.current = undefined;
    return take?.() ?? false;
  }, []);
  // The reader's unsent answer - what they typed, a mention picked in it included - which
  // outlives this form: the ask's own Inbox row can leave under it (withdrawn, resolved, or
  // answered by somebody else), and the reading column then keeps the question with this text
  // under it rather than taking both off the screen.
  const [draftAnswer, setDraftAnswer] = useAnswerDraft(ask.id);
  // The text of a recorded answer the reader is changing. It is this form's own and never the
  // shared draft: an answer the server has recorded is not unsent text, so a change they cancel
  // or walk away from leaves nothing behind for another card to show them as one
  // (`unsentAnswer`) or for the reading column to hold the question by (`pane-selection.ts`,
  // `paneAsk`).
  // Cancelling is what puts the draft that stood before the change back in the box.
  const [changeAnswer, setChangeAnswer] = useState("");
  const answerText = changing ? changeAnswer : draftAnswer;
  const setAnswerText = changing ? setChangeAnswer : setDraftAnswer;
  const replacing = useRef<AskAnswer | undefined>(undefined);
  // A refusal of Approve for the form of The Spec belongs to the request, not to this card
  // (`doc/form-refusals.ts`): its document's header and each card of the request read it under one
  // key, and a host that draws the card again while the answer is out reads it back. It holds the
  // press it answers, with this card and the versions, which each press carries (`AnswerPress.at`),
  // so the focus goes back to this card and to no other place of the request. The key is the
  // request's own, which the header of each document the request names reads too.
  const formRefusalKey = requestRefusalKey(ask.id);
  const refusalSurface = useRefusalSurface();
  const takeRefusalFocus = useCallback(
    (root: Element | null) => takeFormRefusalFocus(formRefusalKey, refusalSurface, root),
    [formRefusalKey, refusalSurface]
  );
  const initialChangeConsumed = useRef(false);
  const submitGuard = useSubmitGuard();
  // The ask's thread, as every view of it on the page reads it (`useAskThreadRead`).
  const threadQuery = useAskThreadRead({
    ask,
    enabled: readThread,
    getAskThread,
    initialThread,
    initialThreadUpdatedAt,
  });
  const edits = threadQuery.data?.edits ?? [];
  const answers = threadQuery.data?.answers ?? [];
  // What a press does to the card goes to the press's own ask. Its callbacks run with the newest
  // render's values (`useKeyedWrite`), and a host may draw this form for one ask after another,
  // so the state they set - the answer the card shows, the form it closes, the choice it clears -
  // is set only while the form is drawn for the press's ask (`drawnFor`), and never on the ask
  // the card shows by then; the reads they refresh are the press's ask's either way. Text a press
  // addresses to its ask is this form's own while the form is drawn for that ask, and that ask's
  // draft once a host has drawn the form for another (`setAnswerDraft`), so the text a landing
  // clears, or an upload adds, is the press's ask's and never the one the card shows.
  const drawnFor = (press: AskPress) => press.ask.id === ask.id;
  const setAnswerTextOf = (askId: string, next: SetStateAction<string>) => {
    if (askId === ask.id) setAnswerText(next);
    else setAnswerDraft(askId, next);
  };
  // The question as the labels of this form's two writes read it: its plain-text projection,
  // the words the card draws (`useQuestionLabel`). A label is its press's ask's, so each press
  // carries the line as it reads at the press, while the form is drawn for that ask: a Retry
  // made once a host has drawn the form for the next one names the question it answers.
  const question = useQuestionLabel(ask);
  // The card says why an answer was refused, in the ask's own words, beside the draft it holds;
  // the shell's indicator shows the answer only while it is out. The row's removal from the
  // Inbox and its restore on a refusal are the decline's too, and are written once, beside the
  // Inbox's own hold on the row while the write is out (`outstanding-answers.ts`). Each press
  // carries the ask it answers: `retry()` runs the newest render's `write` and callbacks with the
  // press's own values (`useKeyedWrite`), and a host may draw this card for one ask after
  // another, so a Retry sends the stopped answer to its own ask under its key, and its landing
  // reads that ask again.
  const mutation = useOutstandingAnswerWrite(AskAnswerWritesContext, ask.id, {
    // A write's label is one line the Writes indicator reads as text, so it holds the question's
    // plain-text projection: the reading list's `write-label` (`DISPATCH_READING_SURFACES`).
    label: (press: AnswerPress) => `Answer to “${press.questionWords}”`,
    method: "POST",
    write: (press: AnswerPress, bounds) => {
      if (press.timing !== undefined) {
        registerNamedWrite(bounds.key, press.timing);
        delete press.timing;
      }
      return answer(press.ask.id, press.input, bounds);
    },
    // A change to an answer the server has already recorded leaves the Inbox alone: the ask has
    // no open row there to take out. An Inbox Send leaves its row for the read of the Inbox after
    // it, since Dispatch dismisses the thread for its writer as it records the answer.
    removesRow: (press) => !changesAnswer(press) && !press.inboxSend,
    refreshesUnanswered: (press) => press.inboxSend,
    onPress: (press) => {
      if (!press.inboxSend) return;
      if (!changesAnswer(press)) inboxHost?.onAskSendStart(press);
    },
    onError: (error, press) => {
      if (press.inboxSend) inboxHost?.onAskSendRefused(press);
      if (error instanceof ApiError && error.code === "ASK_EDITED") {
        if (drawnFor(press)) {
          setAskChanged(true);
          setSelected([]);
          setOtherSelected(false);
        }
        void queryClient.invalidateQueries({ queryKey: ["ask-thread", press.ask.id] });
      }
      if (
        error instanceof ApiError &&
        (error.code === "ASK_ANSWER_CHANGED" ||
          error.code === "NOT_ANSWERER" ||
          error.code === "ASK_APPROVAL_REVIEW")
      ) {
        // Each refusal meets the same change again, so the form it was sent from closes and the
        // card shows the thread's current answer, not one this card recorded earlier.
        void queryClient.invalidateQueries({ queryKey: ["ask-thread", press.ask.id] });
        if (drawnFor(press)) {
          replacing.current = undefined;
          setJustAnswered(null);
          setChanging(false);
        }
      }
      if (isSpecFormRefusal(error)) {
        // Dispatch refused the approval and wrote the reason a request for changes sends to the
        // author: the card picks Request changes with that reason (below, from the kept
        // refusal), and one more press sends it. The reason goes in the request's draft of the
        // press's ask before the refusal shows, so Answer is ready for the focus that the press
        // owes.
        const reason = error.changesReason ?? "";
        setAnswerTextOf(press.ask.id, (note) => withRefusalReason(reason, note));
        setFormRefusal(requestRefusalKey(press.ask.id), { error, press: press.at });
      }
    },
    onSettled: () => {
      submitGuard.release();
    },
    onSuccess: (updatedAsk, press, focus) => {
      setFormRefusal(requestRefusalKey(press.ask.id), undefined);
      const changed = changesAnswer(press);
      if (drawnFor(press)) {
        replacing.current = undefined;
        setChanging(false);
        // Answered either way; with no answer to give, the card reads the ask afresh instead of
        // showing the one Dispatch would have handed back.
        setJustAnswered(updatedAsk);
      }
      // The text is the recorded answer now, not an unsent draft: a later card for this ask
      // starts empty, and nothing offers to copy what the server already took.
      setAnswerTextOf(press.ask.id, "");
      if (changed || updatedAsk === null) {
        if (updatedAsk?.answer != null) {
          const changedAnswer = updatedAsk.answer;
          // Over any read of the thread still out, which was asked before the change and would
          // put back the answer it replaced (`replaceQueryData`).
          replaceQueryData<AskRead>(queryClient, ["ask-thread", press.ask.id], (current) =>
            current === undefined
              ? undefined
              : {
                  ...current,
                  answers: [...(current.answers ?? []), changedAnswer],
                  ask: updatedAsk,
                }
          );
        }
      }
      if (!press.inboxSend) {
        if (changed || updatedAsk === null) {
          void queryClient.invalidateQueries({ queryKey: ["ask-thread", press.ask.id] });
          void queryClient.invalidateQueries({ queryKey: ["me", "answers"] });
        }
        if (!changed) onAnswered?.(press.ask.id);
        invalidateOwnerReads(queryClient, press.ask);
        return;
      }
      const keys = ownerListKeys(press.ask);
      // An answer on an issue document can also change the decision block's stored content.
      const blockDocument = press.ask.block_artifact?.id;
      if (press.ask.issue_key !== null && blockDocument !== undefined) {
        keys.push(["artifact", blockDocument]);
      }
      if (changed || updatedAsk === null) {
        keys.push(["ask-thread", press.ask.id], ["me", "answers"]);
      }
      for (const queryKey of keys) void queryClient.invalidateQueries({ queryKey });
      const readBack = holdReadThrough(
        queryClient,
        askSendReadKey("answer", press.ask.id),
        readInboxAfterSend(queryClient),
        focus
      );
      if (!changed) {
        if (inboxHost === null) onAnswered?.(press.ask.id);
        else inboxHost.onAskSendLanded(press, readBack);
      }
      return readBack;
    },
  });
  // A question back carries its ask as an answer does, for the same reason, and inside an Inbox
  // the Inbox holds it by ask as it holds the answer, so its refusal outlives this card. It
  // leaves the ask's row in the Inbox's read: the turn it hands the asker is read afresh.
  const clarification = useOutstandingAnswerWrite(AskClarificationWritesContext, ask.id, {
    // The same line of the Writes indicator: `write-label` again (see above).
    label: (press: ClarificationPress) => `Question back on “${press.questionWords}”`,
    method: "POST",
    // The clarification is a comment, so a session the reader mentioned in its words is
    // delivered it; the words are frozen with the attempt.
    write: (press: ClarificationPress, bounds) =>
      postAskComment(press.ask, press.text, bounds, createReply),
    removesRow: () => false,
    onSettled: () => {
      submitGuard.release();
    },
    onSuccess: (_comment, press) => {
      setAnswerTextOf(press.ask.id, "");
      if (drawnFor(press)) setQuestionChoice(false);
      void queryClient.invalidateQueries({ queryKey: ["ask-thread", press.ask.id] });
      // A clarification hands the turn to the asker: every surface that renders this ask from
      // its owner's list (a decision block reads `["asks", key]`) must see the new `waiting_on`,
      // not just the Inbox.
      invalidateOwnerReads(queryClient, press.ask);
    },
  });

  // The thread read is the truth once the question changed under the draft, and once the ask
  // was answered or resolved elsewhere while this card still holds its open row (an Inbox row
  // kept in place while the reader is on it): the card then shows the recorded outcome.
  const threadAsk = threadQuery.data?.ask;
  const displayedAsk =
    threadAsk !== undefined && (askChanged || threadAsk.state !== "open") ? threadAsk : ask;
  const formRefusal = useFormRefusal(formRefusalKey, formRefusalVersionsOf(displayedAsk));
  // The kept refusal picks Request changes, in this card and in a card drawn after it: React's
  // pattern for state derived from a change, so the option is never unpicked for a frame.
  const [pickedFor, setPickedFor] = useState<ApiError | undefined>(undefined);
  if (formRefusal !== pickedFor) {
    setPickedFor(formRefusal);
    if (formRefusal !== undefined) setSelected(["Request changes"]);
  }
  // The kept refusal puts its reason before the note in the request's draft, once for each
  // refusal, also when the press was in the document's header or in another card.
  useEffect(() => {
    if (formRefusal === undefined || !takeFormRefusalReason(formRefusalKey)) return;
    const reason = formRefusal.changesReason ?? "";
    setAnswerText((note) => withRefusalReason(reason, note));
  }, [formRefusal, formRefusalKey, setAnswerText]);
  const recordedAsk = justAnswered ?? (displayedAsk.state === "open" ? null : displayedAsk);
  const canChangeAnswer =
    recordedAsk !== null &&
    recordedAsk.kind !== "approval" &&
    recordedAsk.state === "answered" &&
    recordedAsk.answer !== null &&
    isViewer({ id: recordedAsk.answer.user, kind: "user" }, viewer);
  const startChanging = (takeFocus?: () => boolean) => {
    if (!canChangeAnswer || recordedAsk?.answer === null || recordedAsk === null) return;
    changeFocus.current = takeFocus;
    const current = recordedAsk.answer;
    const realSelected = (current.selected ?? []).filter((label) =>
      (recordedAsk.options ?? []).some((option) => option.label === label)
    );
    replacing.current = current;
    mutation.reset();
    setSelected(realSelected);
    setOtherSelected(realSelected.length === 0 && current.text !== null && current.text !== "");
    // `changing` is still false this render, so the recorded text goes straight to the form's
    // own state rather than through `setAnswerText` into the shared draft.
    setChangeAnswer(current.text ?? "");
    setQuestionChoice(false);
    setChanging(true);
  };
  // Cancelling leaves the recorded answer where it was recorded: `answerText` falls back to the
  // draft that stood before the change, which is empty on a card the reader only read.
  const cancelChanging = () => {
    replacing.current = undefined;
    mutation.reset();
    setChanging(false);
  };
  // No dependency list on purpose: it runs after every render until the viewer and the recorded
  // answer have both resolved, then once (the ref is the guard), so `mode="change"` opens the form
  // as soon as the card knows the viewer may change the answer.
  useEffect(() => {
    if (!initiallyChanging || initialChangeConsumed.current) return;
    if (viewer === undefined || recordedAsk === null) return;
    initialChangeConsumed.current = true;
    if (canChangeAnswer) startChanging(takeInitialChangeFocus);
  });
  const hasOptions = (displayedAsk.options ?? []).length > 0;
  const isApproval = displayedAsk.kind === "approval";
  // Answer is held as the Inbox holds its answer (`useInboxSendHold`), and says "Answering…" only
  // while the write itself is out; outside an Inbox, while the form's own write is out.
  const answerPending = inboxHold?.pending ?? mutation.isPending;
  const answerWriting = inboxHold?.writing ?? mutation.isPending;
  // The hold keeps the hand-off of the press live as long, so a form that leaves with its row
  // hands the focus on as the press's doing (`causedByReader`).
  useHeldThroughAnswer(inInbox && mutation.variables?.ask.id === ask.id && answerPending);
  const isSubmitting = answerPending || clarification.isPending;
  // What the reader wrote in the box, which every check of it reads: their own lines, without a
  // quote's (`> ` lines, Quote reply's), which are the asker's words. A box holding a quote alone
  // holds no answer, no reason and no question back; what is sent is the whole box, quote and all.
  const trimmedAnswer = ownWords(answerText).trim();
  // The server rejects Request changes without text; the form says so instead of leaving the
  // submit button silently dead.
  const requiresReason = (label: string): boolean => isApproval && label === "Request changes";
  const reasonRequiredFor = selected.find(requiresReason);
  const reasonRequired = reasonRequiredFor !== undefined;
  // The four submit rules: an approval needs a choice (and a reason when the choice demands
  // one); free text needs text; "Other" needs text; options need a choice or a question typed.
  function canSubmitAnswer(): boolean {
    if (isApproval) {
      return selected.length > 0 && (!reasonRequired || trimmedAnswer !== "");
    }
    if (!hasOptions) {
      return trimmedAnswer !== "";
    }
    if (otherSelected) {
      return trimmedAnswer !== "";
    }
    return selected.length > 0 || isQuestionShapedAnswer(trimmedAnswer);
  }
  const canAnswer = canSubmitAnswer();
  const submitHint =
    reasonRequired && trimmedAnswer === ""
      ? `${ASK_FORM_WORDS.reason_hint} ${reasonRequiredFor}`
      : undefined;
  /** Why Answer refuses the draft as it stands, or null while it would take it. An approval
   *  whose choice demands a reason keeps its own words; the rest is a draft nothing can send. */
  const answerRefusal = submitHint ?? (canAnswer ? null : ASK_FORM_WORDS.refused.answer);
  /** Why Ask back refuses it: it posts what the box holds, and the box is empty. */
  const clarificationRefusal = emptyDraftRefusal(answerText);
  const answerPlaceholder = reasonRequired
    ? ASK_FORM_WORDS.placeholder.why
    : isApproval && selected.includes("Approve")
      ? ASK_FORM_WORDS.placeholder.note
      : selected.length > 0
        ? ASK_FORM_WORDS.placeholder.add_note
        : ASK_FORM_WORDS.placeholder.own_words;
  const sendAnswer = (text: string, event?: Event) => {
    if (answerRefusal !== null) return;
    submitGuard.guard(() => {
      // Each press is answered on its own: the refusal of the last one goes with it.
      setFormRefusal(formRefusalKey, undefined);
      const answerSelection = isApproval || hasOptions ? selected : [];
      mutation.mutate({
        ask,
        at: pressOn(refusalSurface, formRefusalVersionsOf(displayedAsk)),
        inboxSend: inInbox,
        input: answerAskInput(displayedAsk, answerSelection, text, replacing.current),
        questionWords: question.line(),
        timing: beginNamedPress(TIMING_MARK.askAnswer, event, displayedAsk.issue_key),
      });
    });
  };

  const selectRealOption = (label: string) => {
    setQuestionChoice(false);
    if (displayedAsk.multiple) {
      setSelected((current) =>
        current.includes(label)
          ? current.filter((currentLabel) => currentLabel !== label)
          : [...current, label]
      );
      return;
    }
    setSelected([label]);
    setOtherSelected(false);
  };

  const toggleOther = () => {
    setQuestionChoice(false);
    if (displayedAsk.multiple) {
      setOtherSelected((current) => {
        const next = !current;
        if (!next) {
          setAnswerText("");
        }
        return next;
      });
      return;
    }
    setSelected([]);
    setOtherSelected(true);
  };

  const submit = (event: FormEvent<HTMLFormElement>, press?: Event) => {
    event.preventDefault();
    // The buttons swallow their own refused clicks, but Ctrl/Cmd+Enter in the field submits the
    // form without passing through one, so the form owes the same refusal.
    if (answerRefusal !== null) return;
    if (
      !isApproval &&
      !otherSelected &&
      selected.length === 0 &&
      isQuestionShapedAnswer(trimmedAnswer)
    ) {
      setQuestionChoice(true);
      return;
    }
    sendAnswer(answerText, press);
  };
  const sendClarification = () => {
    if (clarificationRefusal !== null) return;
    const text = answerText.trim();
    submitGuard.guard(() => clarification.mutate({ ask, questionWords: question.line(), text }));
  };
  const completed = changing || inboxHold?.pending === true ? null : recordedAsk;
  // What the reader typed and no form will ever send: the question closed under them - withdrawn,
  // resolved, or answered by somebody else - while their answer was still a draft. The card keeps
  // it where they can read and copy it, since the box it was in has gone. Their own answer is not
  // this: it left as a draft the moment the server recorded it.
  const unsentAnswer = completed !== null && justAnswered === null ? answerText : "";
  const reasonFieldShownBefore = useRef(false);
  // A file's text joins the answer of the ask it was pasted or dropped under, which its press
  // carries (`useDraftUpload`, `setAnswerTextOf`); only text added to the field on screen puts its
  // question choice away.
  const upload = useDraftUpload((text: string, askId: string) => {
    setAnswerTextOf(askId, (current) => appendToDraft(current, text));
    if (askId === ask.id) setQuestionChoice(false);
  });
  const tooltips = useTooltips();
  // The form refuses itself from the press of an answer or a clarification until that write is
  // done with: while it is out, and inside `NoTooltips`, once it lands, until a read of the ask's
  // thread newer than the landing is drawn as well (`awaitingRead`). Until then the form on that
  // page is stale: after an answer that landed with no body to show, its options are still
  // picked, and Answer would send a second answer. A landing that starts no read of the thread
  // ends the refusal as it lands (a first answer that comes back with its body, whose record
  // replaces the form at once), and so does a read that fails, so the form never stays refused.
  // Outside `NoTooltips` the refusal ends as the write is done with. Each control it refuses - the
  // answer box, Answer (Save answer), Ask back, Ask back instead, Answer with it anyway, the
  // Cancel of a change, and the options with Other - is `aria-disabled` in place of `disabled` on
  // every page: the box is `readOnly`, and the options are refused by their group. `disabled`
  // drops the focus to the body in a browser; this way the control the reader pressed keeps it.
  // A press of any of them does nothing then, and neither does Ctrl+Enter, a paste or a drop in
  // the box, or the form's submit. Each is drawn from the form as it stood when the refusal began
  // (`held`): the landing empties the box and closes the choice a question-shaped answer offers,
  // and the control that would leave the page or say a new refusal with that - Ask back, its text
  // gone, or Ask back instead - stays on the page, refused as it was pressed. So the ask body's
  // hand-off of the focus moves none while the form refuses, and nothing holding the focus
  // leaves. The one move of the focus comes as the refusal ends: the form's hand-off, or Ask back
  // instead's, as it leaves the page; a focus the reader moved out of the form meanwhile stays
  // where they put it. An upload still out still disables a send, and a refusal of the draft
  // (`answerRefusal`, `clarificationRefusal`) refuses it with its reason.
  const waitsForRead = !tooltips;
  // The newest write of the form that has landed, by when it was sent: 0 while none has.
  const landedWrite = Math.max(
    !inInbox && mutation.isSuccess ? mutation.submittedAt : 0,
    clarification.isSuccess ? clarification.submittedAt : 0
  );
  // The landing is recorded while rendering, React's pattern for state derived from a change: an
  // effect would let one render between the landing and the record reach the screen, and a press
  // then would be taken. `readAfter` is when the thread read on the page at the landing was made;
  // the form waits for a newer one while the thread is being read. Outside `NoTooltips` nothing
  // waits, so nothing is recorded and the form renders as on `main`.
  const [landing, setLanding] = useState<{ readAfter: number | null; write: number }>({
    readAfter: null,
    write: landedWrite,
  });
  const landedNow = landedWrite > landing.write;
  let readAfter = landedNow ? threadQuery.dataUpdatedAt : landing.readAfter;
  const awaitingRead =
    waitsForRead &&
    readAfter !== null &&
    threadQuery.isFetching &&
    threadQuery.dataUpdatedAt <= readAfter;
  if (!awaitingRead) readAfter = null;
  if (waitsForRead && (landedNow || readAfter !== landing.readAfter)) {
    setLanding({ readAfter, write: Math.max(landedWrite, landing.write) });
  }
  // The one flag every refusal of the form reads.
  const refusing = isSubmitting || awaitingRead;
  const refusedWhileOut = refusing || undefined;
  // What a refused control is drawn from, recorded while rendering as the landing is, in the
  // first render that refuses: the press, before the landing empties the box.
  const formNow = { answerRefusal, choice: questionChoice, clarificationRefusal };
  const [heldForm, setHeldForm] = useState<typeof formNow | null>(null);
  const held = refusedWhileOut ? (heldForm ?? formNow) : null;
  if (held !== heldForm) setHeldForm(held);
  // What the refusing controls are drawn from: the press as the refusal found it while it
  // refuses, else the form now.
  const shown = held ?? formNow;
  // A refusal for the form is the request's that the press was of (`onError` keeps it there), so
  // the card shows it from what is kept for the request it shows, never from the write's last
  // error: a host may draw the card for another request while the answer is out, and that
  // request was not refused. Every other failure is the press's, with its Retry.
  const pressFailure =
    mutation.error === null || isSpecFormRefusal(mutation.error)
      ? null
      : answerFailure({ error: mutation.error, method: mutation.method });

  return {
    answerFailure:
      pressFailure ??
      (formRefusal === undefined ? null : answerFailure({ error: formRefusal, method: undefined })),
    answerPlaceholder,
    answerRefusal: shown.answerRefusal,
    answers,
    answerText,
    answerWriting,
    askChanged,
    canChangeAnswer,
    cancelChanging,
    changing,
    choiceShown: shown.choice,
    clarification,
    clarificationRefusal: shown.clarificationRefusal,
    completed,
    displayedAsk,
    edits,
    formRefusal: formRefusal ?? null,
    inInbox,
    isApproval,
    mutation,
    onFormAttached,
    otherSelected,
    questionLabel: question.line,
    questionReads: question.reads,
    reasonFieldShownBefore,
    reasonRequired,
    requiresReason,
    refusedWhileOut,
    refusing,
    selectRealOption,
    selected,
    sendAnswer,
    sendClarification,
    setAnswerText,
    setQuestionChoice,
    startChanging: () => startChanging(() => true),
    submitGuard,
    submit,
    takeChangeFocus,
    takeFormRefusalFocus: takeRefusalFocus,
    toggleOther,
    threadQuery,
    unsettled: inInbox ? inboxHold?.unsettled : undefined,
    unsentAnswer,
    upload,
  };
}
