import { type ReactNode, type RefObject, useContext, useEffect, useRef, useState } from "react";

import type { DeclineAskInput, WriteBounds } from "../../api/client";
import type { Ask } from "../../api/types";
import { PeoplePicker } from "../../components/PeoplePicker";
import { SplitButton, type SplitButtonItem } from "../../components/SplitButton";
import { TIMING_ACTION } from "../../lib/timing-contract";
import type { MentionFieldHandle } from "../conversation/MentionField";
import type { AskCardActions } from "../inbox/ask-card-keys";
import { DefinePopover, type SelectedWords, selectedWordsIn } from "../inbox/DefinePopover";
import { askWaitingOnPerson } from "../inbox/list-row";
import type { AskAnswerForm } from "../inbox/useAskAnswerForm";
import { type AskHandOnWrite, AskHandOnWritesContext, useAskHandOn } from "../inbox/useAskHandOn";
import { stepAsideFromSelection } from "../threads/SelectedWordsBar";
import { ASK_FORM_WORDS, ASK_HAND_ON_WORDS, ASK_MENU_WORDS } from "./ask-body-words";
import type { AskPalette, TextMarks } from "./ask-text";
import { DeclineControl } from "./DeclineControl";
import type { AskRewrite } from "./useAskRewrite";

/** The card's split button and the actions its menu holds, as `useAskCardMenu` answers them. */
export interface AskCardMenu {
  /** What the card's keys press (`useAskCardScope`): null while the body draws no ask the reader
   *  can answer or change. */
  readonly actions: AskCardActions | null;
  /** The split button, under which Hand this question to… opens its picker. */
  readonly actionsRef: RefObject<HTMLDivElement | null>;
  /** Whether the answer box asks a question back rather than answering. */
  readonly askingBack: boolean;
  /** Returns the runner that opens Define on the words selected now, or undefined when Define
   *  does not take the selection (none selected, or words inside `AskAnchorHeader`'s
   *  `data-ask-anchor`). */
  readonly define: () => (() => void) | undefined;
  /** The hand-on write that Hand this question to… makes. */
  readonly handOn: AskHandOnWrite;
  /** What the menu opens over the card: Decline to answer's dialog, Hand this question to…'s
   *  picker, and Define. */
  readonly overlays: ReactNode;
  /** The open ask's action, Answer, or Ask back while the reader asks a question back, and the
   *  menu of the card's other actions, wired to `AskAnswerArea`'s refusal state. */
  readonly splitButton: (state: { onRefusedPress?: () => void; reasonId?: string }) => ReactNode;
  readonly stopAskingBack: () => boolean;
}

/**
 * The card's split button (`SplitButton`): Answer, and a menu of the card's other actions -
 * Rewrite, Ask back, Hand this question to…, Decline to answer and Define selected words - which
 * the card's keys press too (`inbox/ask-card-keys.ts`). The hook holds what those actions open:
 * the box asking back, the picker of the person to hand the question to and the hand-on it
 * makes, Decline to answer's dialog, and Define.
 */
export function useAskCardMenu({
  answerFieldRef,
  assignee,
  decline,
  form,
  formRef,
  marks,
  onDeclined,
  palette,
  rewriting,
  root,
  uploading,
}: {
  /** The answer box, which takes the focus as it starts asking back. */
  answerFieldRef: RefObject<MentionFieldHandle | null>;
  /** The assignee of the ask's own issue, whom the picker lists first. */
  assignee: string | null;
  /** Decline to answer's write (`DeclineControl`). */
  decline: (id: string, input: DeclineAskInput, bounds: WriteBounds) => Promise<Ask>;
  form: AskAnswerForm;
  /** The answer form, which the card's key sends. */
  formRef: RefObject<HTMLFormElement | null>;
  marks?: TextMarks;
  /** Called once the server has recorded the reader's decline. */
  onDeclined?: (id: string) => void;
  /** The palette Decline to answer's dialog draws in. */
  palette: AskPalette;
  rewriting: AskRewrite;
  /** The body's root while it draws an ask to answer: Define reads the words selected in it. */
  root: HTMLElement | null;
  /** Whether a file pasted or dropped into the answer box is still uploading. */
  uploading: boolean;
}): AskCardMenu {
  const {
    answerRefusal,
    answerWriting,
    changing,
    clarification,
    clarificationRefusal,
    displayedAsk,
    isApproval,
    refusedWhileOut,
    refusing,
    setQuestionChoice,
  } = form;
  const actionsRef = useRef<HTMLDivElement>(null);
  const [menuOpen, setMenuOpen] = useState(false);
  // Define reads the words selected when the menu opened: the menu's own focus may draw the
  // selection as inactive, and a press on an item must still find it.
  const [menuSelection, setMenuSelection] = useState<SelectedWords | null>(null);
  const [handOnOpen, setHandOnOpen] = useState(false);
  const [declineOpen, setDeclineOpen] = useState(false);
  const [askingBack, setAskingBack] = useState(false);
  const [definition, setDefinition] = useState<SelectedWords | null>(null);
  // The hand-on write of an open ask, which the menu's Hand this question to… makes. Inside an
  // Inbox it is the Inbox's write of the ask (`AskHandOnWritesContext`), as `AskHandOn`'s is: the
  // optimistic `waiting_on_person` takes the row out of the Inbox's own list as the write starts,
  // so the Inbox keeps the row where the reader saw it while the write is out, and the write and
  // its refusal outlive this card. Outside an Inbox it is the card's own (`useAskHandOn`), which
  // holds nothing, since no list there can drop the card.
  const ownHandOn = useAskHandOn(displayedAsk);
  const inboxHandOns = useContext(AskHandOnWritesContext);
  const handOn = inboxHandOns === undefined ? ownHandOn : inboxHandOns.of(displayedAsk);
  const isOpen = displayedAsk.state === "open";
  const declinable = isOpen && displayedAsk.kind === "question";
  const startAskBack = () => {
    setQuestionChoice(false);
    setAskingBack(true);
  };
  const stopAskingBack = () => {
    if (!askingBack) return false;
    setAskingBack(false);
    return true;
  };
  useEffect(() => {
    if (askingBack) answerFieldRef.current?.textarea()?.focus();
  }, [askingBack, answerFieldRef]);
  useEffect(() => {
    if (clarification.isSuccess) setAskingBack(false);
  }, [clarification.isSuccess]);
  // Whether the action sends a question back, read as the form's held values are (`held` in
  // `useAskAnswerForm`): while the form refuses, as the press found it, recorded while rendering
  // in the first render that refuses. A question back that lands turns the action back into
  // Answer, which stays refused rather than `disabled` until the form stops refusing.
  const [heldAskingBack, setHeldAskingBack] = useState<boolean | null>(null);
  const pressAskedBack = refusedWhileOut ? (heldAskingBack ?? askingBack) : null;
  if (pressAskedBack !== heldAskingBack) setHeldAskingBack(pressAskedBack);
  const sendsQuestionBack = pressAskedBack ?? askingBack;
  /** The words the reader selected in the body, outside any field: the card's `q` applies over
   *  them (`hasSelection`) and quotes them. */
  const wordsInCard = () => {
    const active = document.activeElement;
    if (
      (active instanceof HTMLTextAreaElement || active instanceof HTMLInputElement) &&
      active.type !== "radio" &&
      active.type !== "checkbox"
    ) {
      return null;
    }
    return selectedWordsIn(root);
  };
  /** Those words where Define takes them: none where the selection reaches into the anchor's
   *  quote or its document link (`AskAnchorHeader`), the words of the document the ask is
   *  anchored in, which Define is not offered over. */
  const selectionInCard = () => {
    const selected = wordsInCard();
    const anchor = root?.querySelector("[data-ask-anchor]");
    return selected !== null && anchor != null && selected.range.intersectsNode(anchor)
      ? null
      : selected;
  };
  const canDefine = () => selectionInCard() !== null;
  const openDefine = (picked: SelectedWords | null) => {
    if (picked === null) return false;
    setDefinition(picked);
    // The answer beside the words is the one thing drawn over them.
    stepAsideFromSelection();
    return true;
  };
  const define = () => openDefine(selectionInCard());
  const changeMenuOpen = (open: boolean) => {
    if (open) setMenuSelection(selectionInCard());
    setMenuOpen(open);
  };
  // While the reader changes a recorded answer the body takes Define, `w` and the save alone.
  const actions: AskCardActions | null =
    root === null || (!isOpen && !changing)
      ? null
      : {
          askBack: isOpen ? startAskBack : undefined,
          canDefine,
          decline: declinable ? () => setDeclineOpen(true) : undefined,
          define,
          handOn: isOpen ? () => setHandOnOpen(true) : undefined,
          hasSelection: () => wordsInCard() !== null,
          rewrite: isApproval || !isOpen ? undefined : rewriting.start,
          // An answer sent before a pasted picture lands would go without it, so the card's key
          // waits for the upload, as Answer and the answer box's own modified Enter do.
          send: () => {
            if (!uploading) formRef.current?.requestSubmit();
          },
          stopAskingBack,
          toggleOriginal: rewriting.toggleOriginal,
        };
  // The menu in the shortcut help's order: what the reader does with the question, the way out
  // of it, and last Define, which acts on words they select. An approval request is not
  // rewritten and cannot be declined.
  const menuGroups: SplitButtonItem[][] = !isOpen
    ? []
    : [
        [
          ...(isApproval
            ? []
            : [
                {
                  hotkey: "r",
                  id: "rewrite",
                  label: ASK_MENU_WORDS.rewrite,
                  refused: rewriting.running ? ASK_MENU_WORDS.rewrite_refused : undefined,
                  run: rewriting.start,
                },
              ]),
          askingBack
            ? {
                hotkey: "Esc",
                id: "ask-back",
                label: ASK_MENU_WORDS.answer_instead,
                run: stopAskingBack,
              }
            : { hotkey: "b", id: "ask-back", label: ASK_MENU_WORDS.ask_back, run: startAskBack },
          {
            hotkey: "a",
            id: "hand-on",
            label: ASK_MENU_WORDS.hand_on,
            run: () => setHandOnOpen(true),
          },
        ],
        declinable
          ? [
              {
                hotkey: "n",
                id: "decline",
                label: ASK_MENU_WORDS.decline,
                run: () => setDeclineOpen(true),
              },
            ]
          : [],
        [
          {
            hotkey: "d",
            id: "define",
            label: ASK_MENU_WORDS.define,
            refused: menuSelection === null ? ASK_MENU_WORDS.define_refused : undefined,
            run: () => openDefine(menuSelection),
          },
        ],
      ];
  const actionLabel = askingBack ? ASK_FORM_WORDS.ask_back : ASK_FORM_WORDS.answer;
  // Answer says "Answering…" only while the write itself is out, as the body's other sends do
  // (`answerWriting`, `useAskAnswerForm`): an Inbox's hold of the answer before its write keeps
  // the label standing.
  const actionBusy = askingBack
    ? clarification.isPending
      ? ASK_FORM_WORDS.sending
      : uploading
        ? ASK_FORM_WORDS.ask_back
        : undefined
    : refusing && answerWriting
      ? ASK_FORM_WORDS.answering
      : uploading
        ? ASK_FORM_WORDS.answer
        : undefined;
  const actionRefusal = sendsQuestionBack ? clarificationRefusal : answerRefusal;
  // The answer's press is the one the browser's timings name (`usePressCapture`); Ask back's is
  // a question back, which they do not time.
  const actionMark = askingBack
    ? undefined
    : { "data-dd-action-name": TIMING_ACTION.askAnswer, "data-timing-submit": "" };
  const splitButton = ({
    onRefusedPress,
    reasonId,
  }: {
    onRefusedPress?: () => void;
    reasonId?: string;
  }) => (
    <div className="inline-flex" ref={actionsRef}>
      <SplitButton
        action={actionLabel}
        actionBusy={actionBusy}
        actionHeld={refusing}
        actionMark={actionMark}
        actionRefusal={actionRefusal}
        actionRefusalShownBy={reasonId}
        groups={menuGroups}
        menuOpen={menuOpen}
        onActionRefusedPress={onRefusedPress}
        onMenuOpenChange={changeMenuOpen}
        wordsMark={marks?.pageChrome}
      />
    </div>
  );
  const overlays = (
    <>
      {/* The person's way out of a question they will not answer, which the menu and `n` open.
          An approval request has none: it is answered with Approve or Request changes. */}
      {declinable ? (
        <DeclineControl
          ask={displayedAsk}
          decline={decline}
          marks={marks}
          onDeclined={onDeclined}
          onOpenChange={setDeclineOpen}
          open={declineOpen}
          palette={palette}
        />
      ) : null}
      {handOnOpen ? (
        <PeoplePicker
          anchorRef={actionsRef}
          assignee={assignee}
          label={ASK_HAND_ON_WORDS.hand_to}
          onClose={() => setHandOnOpen(false)}
          onPick={handOn.submit}
          waitingOn={askWaitingOnPerson(displayedAsk) ?? ""}
        />
      ) : null}
      {definition === null ? null : (
        <DefinePopover
          column={definition.column}
          onClose={() => setDefinition(null)}
          place={{ ask_id: displayedAsk.id }}
          range={definition.range}
          rect={definition.rect}
          retryKey="d"
          words={definition.words}
        />
      )}
    </>
  );
  return {
    actions,
    actionsRef,
    askingBack,
    define: () => (canDefine() ? define : undefined),
    handOn,
    overlays,
    splitButton,
    stopAskingBack,
  };
}
