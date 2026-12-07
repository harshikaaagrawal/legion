import { dispatchWritingBox } from "@legion/contracts/dispatch-writing-boxes";
import { type ReactNode, useCallback, useEffect, useLayoutEffect, useRef } from "react";

import type { DeclineAskInput, WriteBounds } from "../../api/client";
import type { Ask } from "../../api/types";
import { firstFocusableIn } from "../../components/focus-place";
import { QueryError } from "../../components/QueryError";
import { RefusableButton } from "../../components/RefusableButton";
import { Dot, KindBullet } from "../../components/RowMarks";
import { useTooltips } from "../../components/tooltips";
import { TIMING_ACTION } from "../../lib/timing-contract";
import { usePressCapture } from "../../lib/usePressCapture";
import {
  growingField,
  inlineWarningText,
  pageKindBullet,
  pageKindTag,
  pageStateText,
  primaryButtonDisabled,
  textPrimaryOnSurface,
} from "../../theme/classes";
import {
  linkHoverText,
  linkText,
  pageInkFill,
  pageInkText,
  pageLineBorder,
  pageMutedText,
  primaryButtonBg,
  primaryButtonEnabledHoverBg,
  secondaryButton,
  textSecondaryOnSurface,
} from "../../theme/shell-classes";
import type { AgentNames } from "../conversation/CachedAuthor";
import { MentionField, type MentionFieldHandle } from "../conversation/MentionField";
import { type AskAnswerActions, AskAnswerArea } from "../inbox/AskAnswerArea";
import { askDocumentProject, askUploadOwner, UnsentBox } from "../inbox/AskThread";
import type { OwnedAsk } from "../inbox/ask-name";
import { askTurnHolder } from "../inbox/ask-turn";
import { askUrgency } from "../inbox/ask-urgency";
import { handOffFocus, useAnswerFormFocus } from "../inbox/useAnswerFormFocus";
import { type AskAnswerForm, clarificationFailure } from "../inbox/useAskAnswerForm";
import { REF_PICKER_ASK_ANSWER_WORDS } from "../refs/ref-picker";
import type { DocumentOwner } from "../refs/routes";
import { textSourceOf } from "../refs/text-references";
import type { DwellRef } from "../shell/useDwell";
import { SendStoppedError, stoppedWriteNote } from "../writes/keyed-write";
import { AskAnchorHeader } from "./AskAnchorLink";
import { AskApprovalLink } from "./AskApprovalLink";
import { AskBlockLink } from "./AskBlockLink";
import { AskCompletionCard, type AskFrame, OrphanedAnchorNotice } from "./AskCompletionCard";
import { AskHandOn } from "./AskHandOn";
import { AskHeader } from "./AskHeader";
import { AskChoiceRow } from "./AskOptionRow";
import { AskAgent } from "./ask-agent";
import {
  ASK_APPROVAL_WORDS,
  ASK_CARD_WORDS,
  ASK_FORM_WORDS,
  ASK_LINE_WORDS,
} from "./ask-body-words";
import { type AskPalette, type AskTextRenderer, ownPart, type TextMarks } from "./ask-text";
import { DeclineControl } from "./DeclineControl";
import { EarlierApproval } from "./EarlierApproval";

/**
 * Each colour the body's own elements draw inside `NoTooltips`, the new issue page's, by the
 * role `main`'s colour has: the question is the ink, what a reader acts on the muted grey, what
 * qualifies it the quiet grey, a link the ink, and a question that changed under the reader the
 * page's warning, its waiting orange; Ask back instead is filled with the ink, as the page's one
 * filled control is, and Cancel is its header control's rule and muted words. What the body's
 * children draw is theirs: the first line (`AskHeader`), the answer box and the sends that refuse
 * with a reason (`AskAnswerArea`, `MentionField`, `RefusableButton`), the options, the earlier
 * approval, the anchor, Decline to answer and the record in the palette the host hands them
 * (`AskBodyProps.palette`), the unsent answer's box (`UnsentBox`) in its own, and the card's
 * frame is the card's own (`inbox/AskCard.tsx`).
 *
 * They stand in this table, not beside `main`'s classes, because `theme/text-on-background.test.ts`
 * pairs each text class with the nearest enclosing ground of the same file across both branches
 * of a ternary: a page colour written beside `main`'s would pair `main`'s words with the page's
 * paper and the page's words with `main`'s card. Each pair here is one `theme/classes.ts`
 * registers for the page.
 */
const ON_PAGE = {
  action: `${pageLineBorder} ${pageMutedText}`,
  filled: `${pageInkFill} refused:cursor-not-allowed refused:bg-page-hair refused:text-page-muted`,
  ink: pageInkText,
  link: pageInkText,
  muted: pageMutedText,
  warning: pageStateText.waiting,
} as const;

/** The names the body's sends know their refusals by, which the answer area is typed over: a
 *  misspelling is then a type error rather than a button whose on-screen reason goes missing
 *  (`inbox/AskAnswerArea.tsx`). */
type AnswerRefusalName = "answer" | "anyway" | "askBack";

export interface AskBodyProps {
  /** How the body names agents (`ask-agent.tsx`): `live` on today's surfaces and in the Inbox. */
  agentNames: AgentNames;
  /** The document whose earlier version an orphaned anchor's "View original text" opens. */
  artifactSlug?: string;
  /** The ask as the caller holds it. An Inbox row's carries its document and its issue's
   *  assignee, which no read of the ask does; what the body draws is the form's fresher
   *  `displayedAsk`. */
  ask: OwnedAsk;
  /** A session asker's name as a control of the caller's: the card's toggle of its copy
   *  handles. Without it the name is the agent alone. */
  askerControl?: (name: ReactNode) => ReactNode;
  decline: (id: string, input: DeclineAskInput, bounds: WriteBounds) => Promise<Ask>;
  /** Whether an approval ask's label also links its document and version
   *  (`AskCardProps.documentLink`). */
  documentLink: boolean;
  /** The ask's form, `useAskAnswerForm`'s answer: every state the body draws is its own. */
  form: AskAnswerForm;
  /** `block`: the body sits inside its decision block, which draws the question and the kind
   *  (`AskCardProps.frame`). */
  frame: AskFrame;
  /** The caller's thread read mark, placed on an answered record when its answer is the newest
   *  write the caller shows (`AskCompletionCard`). */
  markRecord?: DwellRef;
  /** The two marks of a host that divides its own words from an author's (`TextMarks`): with
   *  them each element of the open body that holds the body's own words - a label, a line, a
   *  control, the dot between two parts of a line - wears the mark of those words, which are the
   *  issue page's declared ones (`ask-body-words.ts`), and each value inside one - who asked,
   *  who it waits on, the document, a version, a date - the mark of a value, as the caller's
   *  renderer marks the ask's own texts. The mark stands on each such element and never on a
   *  box that holds several: a reader of the page takes each marked element's words whole, with
   *  its values taken out, and two controls in one marked box read as one word ("Answer" and
   *  "Ask back" as "answerask"). The shared answer box and a refusal under it are the box's and
   *  the server's words, so the form that holds them wears the mark of a value, and the options'
   *  name and each action in it the body's again. Dashboard hands them;
   *  no other host does, so every other surface draws the elements it always drew, with no mark. */
  marks?: TextMarks;
  /** Called once the server has recorded the reader's decline (`DeclineControl`). */
  onAnswered?: (id: string) => void;
  /** The project document that owns an ask whose read lacks `document`
   *  (`AskCardProps.owner`), where a file pasted into the answer goes. */
  owner?: DocumentOwner;
  /** The palette the body's children and its settled record draw in (`AskPalette`): the
   *  options, the earlier approval, the anchor's link and quote, Decline to answer and its
   *  dialog, and the record. The body's own elements take the page's colours inside
   *  `NoTooltips` whatever the host hands (`ON_PAGE`), so today's Dashboard, which is drawn
   *  there, keeps `main`'s children while the new page's Dashboard and Threads' opened record
   *  (`issue-page/threads/ThreadRecord.tsx`, through `DashboardAskBody`) hand `page` and draw
   *  every element of the body in the page's colours (dispatch://INFRA-3940 R13). The other
   *  hosts hand none, so every other surface draws the elements it always drew. */
  palette?: AskPalette;
  /** The caller's renderer of every text of the ask the body draws (R17, `AskText`): the
   *  question, the options' labels and descriptions, and in the record the answer, the earlier
   *  answers, the reason a question was closed and the question's earlier wordings. */
  renderText: AskTextRenderer;
  /** Whether the body draws the ask's urgency word ("Blocking", "High") beside its kind on the
   *  first line, where an urgency so high carries one (R17). Off, it draws none: the card's
   *  notch says it. */
  urgencyWord: boolean;
}

/**
 * The ask body (dispatch://INFRA-5702/spec#b-r-ask-body): an ask's question, options and answer
 * parts, which every surface draws an ask with, and the settled record in their place once the
 * ask is settled. Its root carries `data-ask-body`; a record carries it inside the element its
 * test id names (`AskCompletionCard`). The root that draws the ask to answer carries
 * `data-ask-answering` too, and a record's root does not: a page's single keys stay off an
 * ask's answering controls where no card stands around them, and keep working on a record's
 * (`inbox/ask-card.ts`).
 *
 * An open ask starts with a bullet in the question's colour, as `NodeRow.tsx` draws a question's
 * bullet, beside the body's own layout: a first line holding the kind's tag (in the colour
 * `NodeRow.tsx`'s `RowMargin` draws a question's tag in), who asked and when, the state label and
 * the copy control on a line of their own (`AskHeader`, the one header every place draws an ask's
 * fields through), the question's words under it across the row's whole width, and under the words
 * everything else the body draws. In a document's ask block the block's frame draws the question
 * and its kind, so the body draws neither, and no bullet; its first line keeps who asked and when.
 * The answer box always stands in place under the options, in the ask's one answer area
 * (`AskAnswerArea`).
 *
 * It sends no request of its own: it draws from the ask its caller hands it and the form
 * (`useAskAnswerForm`), and a control reads only when the reader presses it or reaches for it
 * (Show diff, Hand on). The caller draws what its surface alone draws - the card's frame, notch
 * and recipients, its copy handles, the edit history, the references and the thread - above the
 * body or below it, never between its parts.
 */
export function AskBody({
  agentNames,
  artifactSlug,
  ask,
  askerControl,
  decline,
  documentLink,
  form,
  frame,
  markRecord,
  marks,
  onAnswered,
  owner,
  palette = "main",
  renderText,
  urgencyWord,
}: AskBodyProps): ReactNode {
  // Every state the body draws is the form's, which lives as long as the form does: the card
  // draws one body for the form and another for its record, and each draws what the one before it
  // left. The body holds nothing of its own but its handles on the elements it draws.
  const {
    answerFailure,
    answerPlaceholder,
    answerRefusal,
    answers,
    answerText,
    askChanged,
    canChangeAnswer,
    cancelChanging,
    changing,
    choiceShown,
    clarification,
    clarificationRefusal,
    completed,
    displayedAsk,
    edits,
    formRefusal,
    isApproval,
    mutation,
    otherSelected,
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
    startChanging,
    submit,
    takeChangeFocus,
    takeFormRefusalFocus,
    toggleOther,
    submitGuard,
    threadQuery,
    unsentAnswer,
    upload,
  } = form;
  const inBlock = frame === "block";
  // Where a `#id` in the ask's own text resolves: the document the server scopes this ask to -
  // the one its block is on, the one it is anchored to, else its issue's spec (`refs.ScopeOf`).
  const source = textSourceOf("ask", displayedAsk.id, displayedAsk.issue_key);
  // The document the ask was asked on: the Inbox row's `document`, else the caller's `owner`.
  const askOwner = ask.document ?? owner;
  const uploadOwner = askUploadOwner(displayedAsk, askOwner);
  const uploading = upload.pending > 0;
  const answerFieldRef = useRef<MentionFieldHandle | null>(null);
  const answerPress = usePressCapture();
  // Picking Request changes moves the person straight to the field the server insists on. The
  // form keeps whether the field stood for a reason at the last commit
  // (`reasonFieldShownBefore`), so the field takes the focus as it comes to, and a body drawn
  // again for the form - after its record - moves none. Only the person's own pick moves the
  // focus, so the intent is recorded as the option is picked: a refusal of the form also picks
  // Request changes, in each card of the ask, and leaves the focus where the person pressed
  // (`useAnswerFormFocus`).
  const focusReasonOnShow = useRef(false);
  useEffect(() => {
    if (reasonRequired === reasonFieldShownBefore.current) return;
    reasonFieldShownBefore.current = reasonRequired;
    if (reasonRequired && focusReasonOnShow.current) {
      answerFieldRef.current?.textarea()?.focus();
    }
    focusReasonOnShow.current = false;
  }, [reasonRequired, reasonFieldShownBefore]);
  // Where the focus goes as the form changes under it: off a vanishing form or a control that
  // disables itself under the reader's focus, and back to the pressed control after a refusal of
  // the form (`useAnswerFormFocus`).
  const [formRef, trackForm] = useAnswerFormFocus({
    formRefusal,
    pending: mutation.isPending,
    takeFormRefusalFocus,
  });
  // The change form takes the press's focus once, after its controls enter the page.
  useLayoutEffect(() => {
    const node = formRef.current;
    if (changing && node !== null && takeChangeFocus()) {
      firstFocusableIn(node, () => true)?.focus();
    }
  }, [changing, formRef, takeChangeFocus]);
  const tooltips = useTooltips();
  // Ask back instead takes the focus as it is drawn, once: its callback is stable across renders,
  // as the form's callback ref (`useAnswerFormFocus`) is, so a re-render cannot take the focus
  // back from Answer with it anyway while its answer is out, or from another card of the same ask
  // whose box edits the shared draft. The choice leaves the page, and the button with it, once the
  // form stops refusing after the clarification lands; a focus the button still holds then goes
  // where the form's own hand-off puts it, not to the body.
  const focusAskBackInstead = useCallback(
    (button: HTMLButtonElement | null) => {
      if (button === null) return undefined;
      button.focus();
      return () => {
        const form = formRef.current;
        if (form !== null && document.activeElement === button) handOffFocus(form);
      };
    },
    [formRef]
  );
  const urgency = askUrgency(displayedAsk.urgency);
  // The urgency word a caller asked for stands beside the kind, where the card's notch would say
  // it: for an ask so urgent it carries one.
  const urgencyText =
    urgencyWord && (urgency === "blocking" || urgency === "high")
      ? ASK_LINE_WORDS.urgency[urgency]
      : undefined;
  const turnHolder = askTurnHolder(displayedAsk, (threadQuery.data?.replies ?? []).at(-1));

  // Inside `NoTooltips` the actions the body draws itself are the page's (`ON_PAGE`): Ask back
  // instead filled with the ink, and Cancel its header control's rule and muted words. Answer,
  // Answer with it anyway and Ask back are `RefusableButton`s, whose looks are that component's
  // on both sides.
  const filledLook = tooltips
    ? `${primaryButtonBg} ${primaryButtonEnabledHoverBg} ${primaryButtonDisabled}`
    : ON_PAGE.filled;
  const answerLabel = changing ? ASK_FORM_WORDS.save_answer : ASK_FORM_WORDS.answer;
  /** What Answer says while it is busy: this body's own send, or an upload the draft is waiting
   *  on, which keeps the label while the picture lands. */
  const answerBusy = mutation.isPending
    ? changing
      ? ASK_FORM_WORDS.saving
      : ASK_FORM_WORDS.answering
    : uploading
      ? answerLabel
      : undefined;
  // Each `RefusableButton` send refuses the draft as it stands with its reason, as its accessible
  // description and, once the reader presses it or its Ctrl/Cmd+Enter, on a line under the box.
  // Every one of them is held while the form refuses (`held={refusing}`), and its own send in
  // flight and an upload the draft is waiting on hold it by `busy`. Ask back instead is the
  // exception its own comment names.
  const answerActions = ({
    reasonId,
    refusedPress,
  }: AskAnswerActions<AnswerRefusalName>): ReactNode =>
    choiceShown ? (
      // The pair a question-shaped answer offers is two more sends of this body. Answer with it
      // anyway is held as its siblings are: while its own send is out it says "Answering…"
      // (`busy`), and a write of another send of the form, or a picture the draft is still
      // taking, keeps its label standing and takes the press away. Ask back instead is the body's
      // own button, which a picture still uploading disables; a write of the form holds it with
      // the focus kept (`aria-disabled`), on every page.
      <fieldset aria-label={ASK_FORM_WORDS.question_shaped} className="flex gap-2">
        <button
          aria-disabled={(refusedWhileOut === true && !uploading) || undefined}
          className={`min-h-11 rounded-lg px-3 py-2 text-sm font-semibold ${filledLook}`}
          disabled={uploading}
          onClick={() => {
            if (!refusing) sendClarification();
          }}
          ref={focusAskBackInstead}
          type="button"
          {...marks?.pageChrome}
        >
          {clarification.isPending ? ASK_FORM_WORDS.sending : ASK_FORM_WORDS.ask_back_instead}
        </button>
        <RefusableButton
          busy={
            mutation.isPending
              ? ASK_FORM_WORDS.answering
              : uploading
                ? ASK_FORM_WORDS.answer_anyway
                : undefined
          }
          held={refusing}
          look="secondary"
          onPress={() => sendAnswer(answerText, answerPress.take())}
          onRefusedPress={refusedPress.anyway}
          refusal={answerRefusal}
          refusalShownBy={reasonId.anyway}
          wordsMark={{
            ...marks?.pageChrome,
            "data-dd-action-name": TIMING_ACTION.askAnswer,
            "data-timing-submit": "",
          }}
        >
          {ASK_FORM_WORDS.answer_anyway}
        </RefusableButton>
      </fieldset>
    ) : (
      <div className="flex gap-2">
        <RefusableButton
          busy={answerBusy}
          className="min-h-11"
          held={refusing}
          onRefusedPress={refusedPress.answer}
          refusal={answerRefusal}
          refusalShownBy={reasonId.answer}
          type="submit"
          wordsMark={{
            ...marks?.pageChrome,
            "data-dd-action-name": TIMING_ACTION.askAnswer,
            "data-timing-submit": "",
          }}
        >
          {answerLabel}
        </RefusableButton>
        {changing ? (
          <button
            aria-disabled={refusedWhileOut}
            className={
              tooltips
                ? secondaryButton
                : `min-h-11 rounded-lg border px-3 py-2 text-sm font-medium ${ON_PAGE.action}`
            }
            onClick={() => {
              if (!refusing) cancelChanging();
            }}
            type="button"
            {...marks?.pageChrome}
          >
            {ASK_FORM_WORDS.cancel}
          </button>
        ) : (
          <RefusableButton
            busy={
              clarification.isPending
                ? ASK_FORM_WORDS.sending
                : uploading
                  ? ASK_FORM_WORDS.ask_back
                  : undefined
            }
            held={refusing}
            look="secondary"
            onPress={sendClarification}
            onRefusedPress={refusedPress.askBack}
            refusal={clarificationRefusal}
            refusalShownBy={reasonId.askBack}
            wordsMark={marks?.pageChrome}
          >
            {ASK_FORM_WORDS.ask_back}
          </RefusableButton>
        )}
      </div>
    );
  /** The body's half of the ask's one answer area (`inbox/AskAnswerArea.tsx`, which the reply box
   *  under an answered ask mounts too): the draft and the field's paste, drop and keys are the
   *  area's, and the box and these submits are the body's, because Answer, Save answer and Ask
   *  back all post through `useAskAnswerForm` rather than as a comment of the box's own, and the
   *  box is the ask's one row of the writing list. While the body refuses, the box is `readOnly`
   *  in place of `disabled`, and takes no paste, drop or Ctrl+Enter. The Inbox's Enter puts the
   *  caret in the box by its `data-ask-answer` (`askAnswer`), as its 1 to 9 find an option by
   *  `data-ask-option` (`Inbox.tsx`). The box grows with its text up to half the window
   *  (`growingField`), so a reason that Dispatch wrote after a form refusal shows whole and Answer
   *  stays on the screen. Below `xl` with a coarse pointer, under the touch floor, it is two of
   *  its lines tall at least, the area's `rows` as the reply box draws them, which `growingField`
   *  gives it. */
  const answerArea = (
    <AskAnswerArea
      actions={answerActions}
      draft={answerText}
      field={(props) => (
        <MentionField
          {...props}
          askAnswer={true}
          className={`font-normal ${growingField}`}
          fieldRef={answerFieldRef}
          issueKey={displayedAsk.issue_key ?? undefined}
          label={
            reasonRequired
              ? ASK_FORM_WORDS.reason_required
              : isApproval
                ? ASK_FORM_WORDS.reason_label
                : ASK_FORM_WORDS.your_answer
          }
          labelHidden={!reasonRequired}
          pickerWords={REF_PICKER_ASK_ANSWER_WORDS}
          placeholder={answerPlaceholder}
          project={askDocumentProject(displayedAsk, askOwner)}
          writing={dispatchWritingBox("ask-answer", "ask-answer")}
        />
      )}
      // Ctrl/Cmd+Enter submits the form, which is Answer's (Save answer's) send.
      keySends="answer"
      onDraftChange={(text) => {
        setAnswerText(text);
        setQuestionChoice(false);
      }}
      readOnly={refusedWhileOut === true}
      reasonMark={marks?.pageChrome}
      // Every name the body's buttons know, whichever pair is drawn: a reason that is null shows
      // no line, so the two the other pair uses cost the body nothing.
      refusals={
        choiceShown
          ? { answer: null, anyway: answerRefusal, askBack: null }
          : {
              answer: answerRefusal,
              anyway: null,
              askBack: changing ? null : clarificationRefusal,
            }
      }
      // An approval's reason, which its pick asked for, stands under the box while it holds.
      shownAtOnce={reasonRequired ? ["answer"] : []}
      upload={upload}
      uploadDraft={ask.id}
      uploadOwner={uploadOwner}
    />
  );

  if (completed !== null) {
    return (
      <>
        <AskCompletionCard
          agentNames={agentNames}
          answers={answers}
          artifactSlug={artifactSlug}
          ask={completed}
          documentLink={documentLink}
          edits={edits}
          frame={frame}
          markRef={markRecord}
          onChangeAnswer={canChangeAnswer ? startChanging : undefined}
          owner={askOwner}
          palette={palette}
          renderText={renderText}
        />
        {unsentAnswer === "" ? null : (
          <UnsentBox
            className="mt-3"
            testId="ask-unsent-answer"
            text={unsentAnswer}
            why={ASK_CARD_WORDS.unsent_answer}
          />
        )}
        {answerFailure === null ? null : (
          <QueryError
            message={
              // This branch offers no Retry: the question has closed, so an answer the reader
              // stopped is said with what the body shows in place of its form.
              mutation.error instanceof SendStoppedError
                ? stoppedWriteNote(
                    ASK_FORM_WORDS.stopped.answer,
                    ASK_FORM_WORDS.stopped.answer_done,
                    {
                      anew: ASK_FORM_WORDS.stopped.closed,
                    }
                  )
                : answerFailure.message
            }
          />
        )}
      </>
    );
  }

  // What leads the first line's end, before who asked and when (`AskHeader`'s first line): an
  // approval request's mark and the urgency word a caller asked for beside the kind, then the kind
  // in the colour `NodeRow.tsx`'s `RowMargin` draws a question's tag in. In a document's ask block
  // the block's frame draws the kind, so nothing leads. Each word of the body's on it, and each dot
  // between two parts, carries the mark of the body's words on its own element
  // (`AskBodyProps.marks`). The dot after the kind is who asked's, which draws it (`AskHeader`), so
  // a who asked that moves to a line of its own takes its dot with it.
  const dot = ownPart(marks, <Dot />);
  const lead = inBlock ? null : (
    <>
      {isApproval ? (
        <>
          <span className="shrink-0 font-semibold" {...marks?.pageChrome}>
            {ASK_APPROVAL_WORDS.requested}
          </span>
          {dot}
        </>
      ) : null}
      {urgencyText === undefined ? null : (
        <>
          <span className="shrink-0 font-semibold" {...marks?.pageChrome}>
            {urgencyText}
          </span>
          {dot}
        </>
      )}
      <span className={`shrink-0 font-semibold ${pageKindTag.question}`} {...marks?.pageChrome}>
        {ASK_LINE_WORDS.kind}
      </span>
    </>
  );
  const rest = (
    <>
      {/* The one header every place draws an ask's fields through: the kind, who asked and when,
          the state label and the copy control on the row's first line, and the question's words
          on the line under it, across the row's whole width (`basis-full`, `CardAskHeader`). */}
      <AskHeader
        agentNames={agentNames}
        ask={displayedAsk}
        control={askerControl}
        leading={lead}
        marks={marks}
        owner={askOwner}
        place="card"
      >
        {inBlock ? null : (
          <div
            className={`min-w-0 basis-full text-[15px] leading-relaxed font-medium ${tooltips ? textPrimaryOnSurface : ON_PAGE.ink}`}
            data-ask-card-words=""
          >
            {renderText({
              markdown: displayedAsk.question,
              source,
              surface: "ask-card-question",
              tree: displayedAsk.question_tree,
            })}
          </div>
        )}
      </AskHeader>
      {isApproval && documentLink ? (
        <p className={`mt-1 text-sm ${tooltips ? `${linkText} ${linkHoverText}` : ON_PAGE.link}`}>
          <AskApprovalLink ask={displayedAsk} marks={marks} />
        </p>
      ) : null}
      {/* A request to approve again names the approval it follows, under the question (the
          spec's own placement), with the diff from that version behind Show diff; a first
          request carries no earlier approval, and EarlierApproval renders nothing for it. */}
      {displayedAsk.approval === undefined ? null : (
        <EarlierApproval
          agentNames={agentNames}
          approval={displayedAsk.approval}
          marks={marks}
          palette={palette}
        />
      )}
      {/* Whose turn it is, the one part of the ask's provenance a reader acts on, on its own line
          under the question. An agent's name is what gives up width. */}
      {turnHolder === null ? null : (
        <p className={`mt-1.5 flex min-w-0 text-xs${tooltips ? " whitespace-nowrap" : ""}`}>
          <span
            className={`${turnHolder === "you" ? "shrink-0" : tooltips ? "min-w-0 truncate" : "min-w-0 [overflow-wrap:anywhere]"} font-semibold ${tooltips ? textSecondaryOnSurface : ON_PAGE.muted}`}
            data-testid={`turn-${displayedAsk.id}`}
            {...marks?.pageChrome}
          >
            {`${ASK_LINE_WORDS.waiting_on} `}
            {turnHolder === "you" ? (
              ASK_LINE_WORDS.you
            ) : (
              <AskAgent actor={turnHolder} agentNames={agentNames} inline marks={marks} />
            )}
          </span>
        </p>
      )}
      {/* Whose question it is now, and the one control that hands it to somebody else. An
          ask that is not open waits on nobody, so it has none: a body whose ask is answered,
          resolved or withdrawn draws its record instead, and the one case that reaches here
          is a reader changing the answer of a closed ask. The ask is the fresher read and
          the issue is the caller's own: only an Inbox row carries one, and the ask reads
          do not. */}
      {displayedAsk.state === "open" ? (
        <AskHandOn ask={displayedAsk} assignee={ask.issue?.assignee ?? null} marks={marks} />
      ) : null}
      {askChanged ? (
        <p
          className={`mt-3 text-sm font-medium ${tooltips ? inlineWarningText : ON_PAGE.warning}`}
          {...marks?.pageChrome}
        >
          {ASK_FORM_WORDS.changed}
        </p>
      ) : null}
      {/* The options, and under them the answer box, which always stands in place. */}
      <form
        className="mt-3 space-y-3"
        data-ask-answer-at={displayedAsk.answer?.at}
        data-ask-answer-form={displayedAsk.id}
        onClickCapture={answerPress.onClickCapture}
        onKeyDownCapture={answerPress.onKeyDownCapture}
        // While the body refuses a submit sends nothing: a press of Answer, or Enter in an
        // option, still reaches it then (`refusing`).
        onSubmit={(event) => {
          const press = answerPress.take(event);
          if (refusing) event.preventDefault();
          else submit(event, press);
        }}
        ref={trackForm}
        {...marks?.authorText}
      >
        {(displayedAsk.options ?? []).length === 0 ? null : (
          // While the body refuses, the options are refused by their group's `aria-disabled`,
          // which ARIA passes to each option in it: an option row puts no attribute of its own on
          // its input (`AskChoiceRow`).
          <fieldset aria-disabled={refusedWhileOut} className="min-w-0 space-y-2">
            <legend className="sr-only" {...marks?.pageChrome}>
              {ASK_FORM_WORDS.options}
            </legend>
            {(displayedAsk.options ?? []).map((option) => (
              <AskChoiceRow
                checked={selected.includes(option.label)}
                hotkey
                key={option.label}
                multiple={displayedAsk.multiple}
                name={`ask-${displayedAsk.id}`}
                onChange={() => {
                  if (refusing) return;
                  focusReasonOnShow.current = requiresReason(option.label);
                  selectRealOption(option.label);
                }}
                option={option}
                palette={palette}
                renderText={renderText}
                source={source}
              />
            ))}
            {isApproval ? null : (
              <AskChoiceRow
                checked={otherSelected}
                multiple={displayedAsk.multiple}
                name={`ask-${displayedAsk.id}`}
                onChange={() => {
                  if (!refusing) toggleOther();
                }}
                option={{ label: ASK_FORM_WORDS.other }}
                palette={palette}
                renderText={renderText}
                source={source}
              />
            )}
          </fieldset>
        )}
        {answerArea}
        {answerFailure === null ? null : (
          <QueryError
            message={answerFailure.message}
            onRetry={answerFailure.retryable ? () => submitGuard.retryLast(mutation) : undefined}
            retrying={mutation.isPending}
          />
        )}
        {clarification.error === null ? null : (
          <QueryError
            message={clarificationFailure(clarification)}
            onRetry={() => submitGuard.retryLast(clarification)}
            retrying={clarification.isPending}
          />
        )}
      </form>
      {/* The person's way out of a question they will not answer, under the form that answers
          it. An approval request draws none: it is answered with Approve or Request changes. */}
      {displayedAsk.state === "open" && displayedAsk.kind === "question" ? (
        <DeclineControl
          ask={displayedAsk}
          decline={decline}
          marks={marks}
          onDeclined={onAnswered}
          palette={palette}
        />
      ) : null}
    </>
  );

  // The root is the size container the first line reads (`AskHeader`). Every caller draws it
  // as a block as wide as the box it gives the body, so the inline-size containment a container
  // takes - its own content no longer widens it - takes no width from the body.
  return (
    <div className="@container/ask-body" data-ask-answering="" data-ask-body="">
      <AskAnchorHeader
        ask={displayedAsk}
        inBlock={inBlock}
        marks={marks}
        palette={palette}
        quoteSpacing="roomy"
        tone="surface"
      />
      <OrphanedAnchorNotice
        artifactSlug={artifactSlug}
        ask={displayedAsk}
        marks={marks}
        palette={palette}
      />
      {inBlock ||
      displayedAsk.block_id === undefined ||
      displayedAsk.block_id === null ||
      displayedAsk.block_artifact === undefined ? null : (
        <p
          className={`mt-2 text-sm ${tooltips ? `${linkText} ${linkHoverText}` : ON_PAGE.link}`}
          {...marks?.pageChrome}
        >
          <AskBlockLink ask={displayedAsk} />
        </p>
      )}
      {inBlock ? (
        rest
      ) : (
        // The bullet hangs left of the ask's first line, and everything under that line stands at
        // its left edge: an 18 px column, its 7 px dot centred on the first line. The line's words
        // are centred on the copy control's height (`--copy-box`, `AskHeader`), so the bullet's
        // 24 px box stands half of what that height leaves of it under the column's top.
        <div className="flex gap-x-2 [&>[data-ask-bullet]]:mt-[calc((var(--copy-box)_-_1.5rem)/2)]">
          <KindBullet colour={pageKindBullet.question} mark="data-ask-bullet" />
          <div className="min-w-0 flex-1">{rest}</div>
        </div>
      )}
    </div>
  );
}
