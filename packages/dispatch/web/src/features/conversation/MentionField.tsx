import type { DispatchWritingBoxRow } from "@legion/contracts";
import { cancelListTabExit } from "@legion/proof-editor/list-tab-exit";
import {
  type ClipboardEvent,
  type DragEvent,
  type KeyboardEvent,
  type ReactNode,
  type Ref,
  type SyntheticEvent,
  useCallback,
  useEffect,
  useId,
  useImperativeHandle,
  useLayoutEffect,
  useMemo,
  useRef,
  useState,
} from "react";

import { useTooltips } from "../../components/tooltips";
import { inputMethodKey } from "../../hooks/inputMethodKey";
import {
  focusBorder,
  pageHairBorder,
  pagePaperBg,
  textPrimaryOnSurface,
} from "../../theme/classes";
import {
  inputClasses,
  pageInkText,
  pageMutedText,
  textSecondaryOnSurface,
} from "../../theme/shell-classes";
import { draftParties } from "../refs/party-references";
import { RefPickerList } from "../refs/RefPickerList";
import { applyInsertion, type RefPickerInsertion, type RefPickerWords } from "../refs/ref-picker";
import { useRefPicker } from "../refs/useRefPicker";
import type { TextEditRange } from "./block-spans";
import { textareaListKey } from "./textarea-list-tab";

/** Default colours on the issue page inside `NoTooltips`. The picker keeps its own colours. */
const ON_PAGE = {
  field: `${pageHairBorder} ${pagePaperBg} ${pageInkText} placeholder:text-page-quiet ${focusBorder}`,
  label: pageMutedText,
  mentions: `${pageHairBorder} ${pageInkText}`,
} as const;

/** The parties a pick can name - the sessions the registry lists and the roles they hold - are
 *  `features/refs/party-options.ts`, not this file: the picker builds its agent and role rows
 *  from them, and this field hosts that picker, so holding them here would make the two modules
 *  import each other (`noImportCycles`). */

/** How tall a box drawn in a host's look grows before it scrolls inside itself: the issue page's
 *  line, as the prototype's `#ctext` does. */
const LOOK_LINE_MAX = 150;

/** Fits a box drawn in a host's look to what it holds, up to `LOOK_LINE_MAX`. */
function fitLookLine(node: HTMLTextAreaElement): void {
  node.style.height = "auto";
  node.style.height = `${Math.min(LOOK_LINE_MAX, node.scrollHeight)}px`;
}

/** One edit of the field: the text now, and the edit the browser named, which a host following
 *  block spans maps its spans through (`followEdit`). */
export interface MentionFieldChange {
  readonly body: string;
  readonly inputType?: string;
  readonly range?: TextEditRange;
}

/** What a host reaches the field it mounted by, through the `fieldRef` it passed. */
export interface MentionFieldHandle {
  /** Closes the picker, leaving the draft alone: a send does, since the words the picker stood
   *  over are on the wire. */
  readonly closePicker: () => void;
  /** The field's textarea as it stands, null while the field is unmounted. A host reads what the
   *  reader typed from here rather than from the value React last rendered - a keystroke can land
   *  between that render and a press of Send - and moves the focus into it. */
  readonly textarea: () => HTMLTextAreaElement | null;
}

/**
 * One textarea and the reference picker that `[[`, `@` and `#` open (`useRefPicker`).
 * The host owns the draft text and sends it. A pick writes a reference into that text,
 * which the field returns through `onChange`. The field holds only the caret and the picker.
 * Each host gets the same picker rules (`DISPATCH_WRITING_BOXES`).
 *
 * While the picker is open it owns the arrow keys, Enter, Tab and Escape, on a listener of the
 * field's own, and none of them reaches anything around the field: the Inbox binds the arrows
 * and Enter as its own hotkeys (`features/inbox/Inbox.tsx`), an ask's option field adds an
 * option on Enter, and a card or a dialog closes on Escape. With the picker closed every key is
 * the host's, as it always was.
 */
export function MentionField({
  askAnswer = false,
  askingBack = false,
  body,
  className,
  describedBy,
  description,
  disabled = false,
  fieldClassName,
  fieldRef,
  held = false,
  inline = false,
  issueKey,
  label,
  labelClassName,
  labelHidden = false,
  look,
  maxLength,
  onBlur,
  onChange,
  onDrop,
  onFocus,
  onKeyDown,
  onPaste,
  onPickerOpenChange,
  pickerWords,
  placeholder,
  project,
  readOnly = false,
  rows = 1,
  targets,
  writing,
}: {
  /** Whether this box is an ask's answer box, which writes `data-ask-answer` on the textarea:
   *  the one handle a host outside the draft reaches the box by, since the Inbox's answer keys
   *  find the selected ask's box by that attribute and move the focus into it
   *  (`features/inbox/Inbox.tsx`). */
  readonly askAnswer?: boolean;
  /** Whether an ask's answer box (`askAnswer`) holds a question back rather than an answer,
   *  written as `data-asking-back`: the Inbox's Escape and the card's own find a box asking back
   *  by it (`inbox/ask-card-keys.ts`'s `ASKING_BACK_SELECTOR`). */
  readonly askingBack?: boolean;
  readonly body: string;
  /** What this host's layout asks of the box itself, after the field's own classes: a height
   *  the host holds it to, or the text size its surface writes in. */
  readonly className?: string;
  /** Ids of the host's own text about this box, read out as its description: the count of what
   *  may still be written, where the host draws one. */
  readonly describedBy?: readonly string[];
  /** The words read out as the box's own description, where a host says in words of its own
   *  what the box's keys do: the issue page's box (`look`), which draws them off screen. */
  readonly description?: string;
  /** Takes no typing: a draft whose own send is out, which the host shows the reader rather than
   *  letting them write over what is already on the wire. The picker is shut with it. */
  readonly disabled?: boolean;
  /** What this host's look asks of the box's colours, in place of the field's own: the new
   *  issue page draws its boxes in its own colours inside `NoTooltips`. */
  readonly fieldClassName?: string;
  /** How the host reaches this field (`MentionFieldHandle`): a ref it holds, or, for a host
   *  with a field per row, a callback that files the handle under its row. */
  readonly fieldRef?: Ref<MentionFieldHandle | null>;
  /** Held while a write that holds the form this box is part of is out: `aria-disabled` and
   *  read-only (`heldField`), never disabled, so the box the reader submitted from keeps the
   *  focus. The picker is shut with it. */
  readonly held?: boolean;
  /** A one-line field that grows with what is typed, as a reply's does. */
  readonly inline?: boolean;
  /** The issue provides collaborators and the project for bare issue numbers.
   *  Every box can find a person who has signed in. */
  readonly issueKey?: string;
  /** The field's accessible name, shown above it unless `labelHidden`. */
  readonly label: string;
  /** What this host's layout asks of the label, in place of the field's own classes: the label
   *  is the box's one element in the host's flow, so a host that lays its boxes out itself - a
   *  grid row, a flex form - dresses this rather than the textarea. */
  readonly labelClassName?: string;
  readonly labelHidden?: boolean;
  /** The class the box takes in place of the field's own, where a host draws it as one line of a
   *  look of its own: the issue page's box at the foot of its outline (`pageComposer.field`). The
   *  box then grows with what is typed, to `LOOK_LINE_MAX`, scrolls inside itself past that, and
   *  shrinks back as the draft empties; the label draws no box of its own (`contents`, unless the
   *  host dresses it), so the box is an item of the host's line; the list of mention targets is
   *  off screen, and still read out; and an open picker takes a row of its own at the end of the
   *  host's line, which wraps for it. */
  readonly look?: string;
  /** The most the box takes, in the UTF-16 units the server counts, where the write has a bound
   *  a host says so at the box rather than leaving it to a refusal (the decline note's). */
  readonly maxLength?: number;
  /** Told when the reader leaves the box: a host that saves what was written as it is left (a
   *  priority's description, `PriorityDescription`). A pick is no leaving, since a row of the list
   *  keeps the focus here while it is clicked. */
  readonly onBlur?: () => void;
  readonly onChange: (change: MentionFieldChange) => void;
  readonly onDrop?: (event: DragEvent<HTMLTextAreaElement>) => void;
  /** Told when the reader comes into the box: a host that holds its own draft against the
   *  server's text while the reader is writing it. */
  readonly onFocus?: () => void;
  /** The host's own keys - a submit on Ctrl/Cmd+Enter, an ask option on Enter - which the keys
   *  an open picker owns never reach. */
  readonly onKeyDown?: (event: KeyboardEvent<HTMLTextAreaElement>) => void;
  readonly onPaste?: (event: ClipboardEvent<HTMLTextAreaElement>) => void;
  /** Told whenever the picker opens or closes: a host lifts itself over whatever it floats
   *  above while the list is showing. */
  readonly onPickerOpenChange?: (open: boolean) => void;
  /** The words the picker draws in this box (`RefPickerWords`), where the host has its own: the
   *  issue page's box, and the ask card's answer box (`REF_PICKER_ASK_ANSWER_WORDS`). With
   *  none, the picker's own. */
  readonly pickerWords?: RefPickerWords;
  /** What the empty box says it takes, where the host has words for it (an ask's answer box
   *  names what the picked option asks of the reader). */
  readonly placeholder?: string;
  /** The project whose components the picker offers, where the box names one of its own; a box
   *  on an issue needs none, the issue's key holding it. */
  readonly project?: string;
  /** Keeps its focus and its text but takes no typing: inside `NoTooltips`, a box whose write is
   *  out, which `disabled` would drop the focus from in a browser. The picker is shut with it,
   *  so a pick writes nothing into the box either. */
  readonly readOnly?: boolean;
  /** How tall the box starts, in lines. */
  readonly rows?: number;
  /** How the list of who this box's write is delivered to names itself and each of them, where
   *  the host has words of its own (the issue page's box): its accessible name, and each target
   *  by its name rather than its address. With none, the list is "Mention targets" and each
   *  target is its address. */
  readonly targets?: {
    readonly label: string;
    readonly nameOf: (target: string) => string;
  };
  /** This box's row of the writing list, for the write it is making now: whether a party picked
   *  in it is told (`delivers`). */
  readonly writing: DispatchWritingBoxRow;
}): ReactNode {
  const tooltips = useTooltips();
  const fieldLook =
    fieldClassName ?? (tooltips ? `${inputClasses(true)} ${textPrimaryOnSurface}` : ON_PAGE.field);
  const labelLook = tooltips ? textSecondaryOnSurface : ON_PAGE.label;
  const element = useRef<HTMLTextAreaElement | null>(null);
  /** Where the caret is, which is what the picker reads the open door from. It follows the
   *  box's own selection rather than the end of the text: a trigger typed in the middle of a
   *  sentence opens the picker there, and a pick replaces that stretch alone. It starts at the
   *  front because nothing has been typed yet: a draft the host seeded is not a trigger the
   *  reader is standing on. */
  const [caret, setCaret] = useState(0);
  /** The reader is in this box. A picker over a box nobody is writing in has nothing to pick
   *  for, and would read the seeded text of every other box on the page as a trigger. */
  const [focused, setFocused] = useState(false);
  /** The edit the browser named, read from its own `beforeinput`: its type and the range it
   *  replaces, which a host following block spans maps them through (`followEdit`). */
  const pendingTextEdit = useRef<{ inputType: string; range: TextEditRange } | undefined>(
    undefined
  );
  const listboxId = useId();
  const descriptionId = useId();
  const delivered = writing.delivers;
  const picker = useRefPicker({
    caret,
    delivers: delivered,
    enabled: !disabled && !readOnly && !held && focused,
    issueKey,
    project,
    text: body,
    words: pickerWords,
  });
  /** Who this box's write is delivered to, read from the text the reader can see
   *  (`draftParties`): a box whose write delivers nothing names nobody, whatever it cites. */
  const parties = useMemo(() => (delivered ? draftParties(body).targets : []), [body, delivered]);
  const { open } = picker;
  // The key handler and the handle below read the picker as it stands rather than as the render
  // that bound them saw it, so neither is bound again on a keystroke.
  const pickerNow = useRef(picker);
  pickerNow.current = picker;
  const closePicker = useCallback(() => {
    pickerNow.current.pressKey("Escape");
  }, []);
  useImperativeHandle(fieldRef, () => ({ closePicker, textarea: () => element.current }), [
    closePicker,
  ]);
  useEffect(() => {
    onPickerOpenChange?.(open);
  }, [onPickerOpenChange, open]);
  const pendingPick = useRef<{ readonly text: string; readonly caret: number } | undefined>(
    undefined
  );
  // Restore the caret after React writes the new value, before the reader can type again.
  useLayoutEffect(() => {
    const after = pendingPick.current;
    const node = element.current;
    if (after === undefined || node === null || body !== after.text) return;
    pendingPick.current = undefined;
    node.focus();
    node.setSelectionRange(after.caret, after.caret);
  }, [body]);
  /** A row taken: the picker says what to write and which stretch of the draft it replaces, and
   *  the field writes it. A party's pick writes the link that names it, which is what the body
   *  is read for; nothing is recorded beside the words. */
  const takePick = (insertion: RefPickerInsertion) => {
    const current = element.current?.value ?? body;
    const after = applyInsertion(current, insertion);
    pendingPick.current = after;
    setCaret(after.caret);
    onChange({ body: after.text });
  };
  const changed = (value: string, selectionStart: number | null) => {
    pendingPick.current = undefined;
    const pending = pendingTextEdit.current;
    pendingTextEdit.current = undefined;
    onChange({ body: value, inputType: pending?.inputType, range: pending?.range });
    setCaret(selectionStart ?? value.length);
  };
  /** The keys an open picker owns, and the list keys (`textareaListKey`) while the picker is
   *  closed, on a listener of the field's own. React's handlers run when the event reaches the
   *  root, by which time it has passed every host between - the Inbox's window-bound hotkeys, an
   *  ask option's Enter, a card's or a dialog's Escape - so stopping it there would stop nothing:
   *  only a listener on the field itself is in front of them. It is written on every render and
   *  read through a ref, so it sees the picker as it stands without being bound again. */
  const pickerKey = useRef<(event: globalThis.KeyboardEvent) => void>(() => {});
  pickerKey.current = (event) => {
    // A composition's keys are the input method's: it confirms, cancels or moves in its word.
    if (inputMethodKey(event)) return;
    if (!pickerNow.current.open) {
      const node = element.current;
      if (node !== null) textareaListKey(event, node);
      return;
    }
    // A modified Enter is not the picker's: Ctrl/Cmd+Enter is the host's submit and Shift+Enter
    // the reader's newline, picker or no picker.
    if (event.key === "Enter" && (event.ctrlKey || event.metaKey || event.altKey || event.shiftKey))
      return;
    const result = pickerNow.current.pressKey(event.key);
    // A key the picker ignores is the host's, as it always was: Enter with no row under it
    // types its newline or adds the ask option, and an arrow the list has no answer for moves
    // the caret.
    if (result.action === "ignored") return;
    event.preventDefault();
    event.stopPropagation();
    if (result.action === "took") takePick(result.insertion);
  };
  // The body field records each edit from the browser's own `beforeinput`: its type, which tells
  // `mapSpans` a cut or a paste, and the range it replaces. React's `onBeforeInput` is the
  // `textInput` event, which carries no type and which no deletion or cut fires.
  const bodyFieldRef = useCallback((node: HTMLTextAreaElement | null) => {
    element.current = node;
    if (node === null) return;
    const recordEdit = (input: InputEvent) => {
      let start = node.selectionStart;
      let end = node.selectionEnd;
      if (start === end && input.inputType === "deleteContentBackward")
        start = Math.max(0, start - 1);
      if (start === end && input.inputType === "deleteContentForward")
        end = Math.min(node.value.length, end + 1);
      pendingTextEdit.current = { inputType: input.inputType, range: { end, start } };
    };
    const pickerKeyDown = (event: globalThis.KeyboardEvent) => pickerKey.current(event);
    node.addEventListener("beforeinput", recordEdit);
    node.addEventListener("keydown", pickerKeyDown);
    return () => {
      cancelListTabExit(node);
      node.removeEventListener("beforeinput", recordEdit);
      node.removeEventListener("keydown", pickerKeyDown);
      element.current = null;
    };
  }, []);

  // A box in a host's look grows with what is typed and shrinks back once a send or a discard
  // empties it, so it is measured whenever the draft changes, the host's own writes included,
  // rather than on the reader's input alone; past `LOOK_LINE_MAX` it scrolls inside itself.
  // biome-ignore lint/correctness/useExhaustiveDependencies: the body is the trigger; the box is read as it stands
  useLayoutEffect(() => {
    const node = element.current;
    if (look === undefined || node === null) return;
    fitLookLine(node);
  }, [body, look]);
  // A fit holds for the width it was measured at: on a phone the issue page's line gives the box
  // its whole width while it holds the focus and shares it with Send once the focus leaves, so a
  // draft fitted while focused takes more lines after. The box is fitted again whenever its width
  // changes; the fit's own change of height leaves the width as it is, so it does not loop.
  useLayoutEffect(() => {
    const node = element.current;
    if (look === undefined || node === null || typeof ResizeObserver === "undefined") return;
    let width = node.clientWidth;
    const widths = new ResizeObserver(() => {
      if (node.clientWidth === width) return;
      width = node.clientWidth;
      fitLookLine(node);
    });
    widths.observe(node);
    return () => widths.disconnect();
  }, [look]);

  return (
    <>
      <label
        className={
          labelClassName ??
          (look === undefined ? `block text-sm font-medium ${labelLook}` : "contents")
        }
      >
        {labelHidden ? null : label}
        <textarea
          aria-activedescendant={picker.activeId}
          aria-controls={open ? listboxId : undefined}
          aria-describedby={
            [...(description === undefined ? [] : [descriptionId]), ...(describedBy ?? [])].join(
              " "
            ) || undefined
          }
          aria-disabled={held || undefined}
          aria-label={label}
          className={
            look === undefined
              ? `mt-1 block w-full rounded-lg border px-3 py-2 font-normal outline-none ${inline ? "min-h-11 resize-none" : "min-h-24"} ${fieldLook} ${className ?? ""}`
              : `${look} ${className ?? ""}`
          }
          disabled={disabled}
          maxLength={maxLength}
          onChange={(event) => changed(event.target.value, event.target.selectionStart)}
          onDrop={onDrop}
          onInput={
            inline && look === undefined
              ? (event: SyntheticEvent<HTMLTextAreaElement>) => {
                  event.currentTarget.style.height = "auto";
                  event.currentTarget.style.height = `${event.currentTarget.scrollHeight}px`;
                }
              : undefined
          }
          // The list closes with the box the reader leaves. A row of it keeps the focus here
          // while it is clicked (`RefPickerList` stops the mouse down), so a pick is no blur.
          onBlur={() => {
            setFocused(false);
            onBlur?.();
          }}
          onFocus={(event: SyntheticEvent<HTMLTextAreaElement>) => {
            setCaret(event.currentTarget.selectionStart);
            setFocused(true);
            onFocus?.();
          }}
          onKeyDown={onKeyDown}
          onPaste={onPaste}
          // Every caret move, not only an edit: the picker reads the door from the text around
          // the caret, so a reader who clicks or arrows back into a `[[` they typed earlier
          // opens it there, and one who moves into a written link's words opens nothing.
          onSelect={(event: SyntheticEvent<HTMLTextAreaElement>) =>
            setCaret(event.currentTarget.selectionStart)
          }
          placeholder={placeholder}
          readOnly={readOnly || held}
          ref={bodyFieldRef}
          rows={rows}
          value={body}
          {...(askAnswer ? { "data-ask-answer": "", "data-asking-back": askingBack } : {})}
        />
      </label>
      {parties.length === 0 ? null : (
        <ul
          aria-label={targets?.label ?? "Mention targets"}
          className={
            look === undefined
              ? `flex flex-wrap gap-2 text-xs ${tooltips ? textPrimaryOnSurface : ""}`
              : "sr-only"
          }
        >
          {parties.map((target) => (
            <li
              className={`rounded-full border px-2 py-1 ${tooltips ? "" : `max-w-full [overflow-wrap:anywhere] ${ON_PAGE.mentions}`}`}
              key={target}
            >
              {targets === undefined ? <code>{target}</code> : targets.nameOf(target)}
            </li>
          ))}
        </ul>
      )}
      {look === undefined ? (
        <RefPickerList id={listboxId} onTake={takePick} picker={picker} words={pickerWords} />
      ) : open ? (
        // The host's line is one row of its own controls, so the open list takes a row of its own
        // at the line's end, which the host's line wraps to. A flex item is no narrower than its
        // content's min-content width (`min-width: auto`), so the wrapper takes `min-w-0`: a picker
        // row's long label, cut to one line, would otherwise widen the page past a phone's screen.
        <div className="order-last min-w-0 basis-full">
          <RefPickerList id={listboxId} onTake={takePick} picker={picker} words={pickerWords} />
        </div>
      ) : null}
      {description === undefined ? null : (
        <p className="sr-only" id={descriptionId}>
          {description}
        </p>
      )}
    </>
  );
}
