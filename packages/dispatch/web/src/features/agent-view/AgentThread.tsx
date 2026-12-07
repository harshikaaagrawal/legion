import {
  ComposerPrimitive,
  MessagePrimitive,
  type MessageState,
  type ReasoningMessagePartComponent,
  type TextMessagePartComponent,
  ThreadPrimitive,
  type ToolCallMessagePartComponent,
  type Unstable_DirectiveFormatter,
  type Unstable_TriggerItem,
  type Unstable_TriggerMatcher,
  unstable_useTriggerPopoverScopeContext,
  useAui,
  useAuiState,
} from "@assistant-ui/react";
import type { AgentStreamCommand, MessageDeliveryMode } from "@legion/contracts";
import { armsListTabExit, cancelListTabExit } from "@legion/proof-editor/list-tab-exit";
import {
  createContext,
  type ReactNode,
  type RefObject,
  useCallback,
  useContext,
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
} from "react";

import { ChevronIcon } from "../../components/DisclosureToggle";
import { RefusableButton } from "../../components/RefusableButton";
import { ROW_MARKER } from "../../components/row-marker";
import { TruncatedText } from "../../components/TruncatedText";
import { useFootInset } from "../../hooks/useFootInset";
import { rumTracking } from "../../lib/rum";
import { TIMING_ACTION } from "../../lib/timing-contract";
import { usePressCapture } from "../../lib/usePressCapture";
import {
  cardHoverBorder,
  selectedCardBg,
  selectedCardBorder,
  textMutedOnCanvas,
  textOptionDescription,
  textPrimaryOnSurface,
} from "../../theme/classes";
import {
  borderDefault,
  calloutDangerBorder,
  card,
  dangerText,
  disclosureButtonText,
  inputClasses,
  linkHoverText,
  linkText,
  primaryButtonBg,
  primaryButtonHoverBg,
  secondaryButtonBorder,
  secondaryButtonHoverBorder,
  secondaryButtonText,
  surfaceBg,
  surfaceMutedBg,
  textMutedOnSurfaceMuted,
  textPrimaryOnCanvas,
  textSecondaryOnCanvas,
} from "../../theme/shell-classes";
import {
  appendToDraft,
  DraftUploadStatus,
  useDraftUploadWithCounter,
} from "../artifacts/ArtifactUpload";
import { deliveryMode, MODE_LABELS } from "../conversation/delivery";
import { PendingSendLabel, PendingSendStatus } from "../conversation/PendingSendTurn";
import { textareaListKey } from "../conversation/textarea-list-tab";
import type { SessionSends } from "../conversation/useSessionSends";
import { placeInView } from "../doc/readers-place";
import { AgentName } from "../refs/AgentName";
import { MarkdownBody } from "../refs/MarkdownBody";
import { DeletedBody, EditedMark } from "../refs/PostMarks";
import type { PostDeletion } from "../refs/post-marks";
import { ErrorBoundary } from "../shell/ErrorBoundary";
import { PHONE_VIEWPORT_QUERY, useMediaQuery } from "../shell/useDialog";
import { readDispatchMarks, turnKey } from "./dispatch-marks";
import { type AttachmentTarget, type LivePlace, useLiveViews } from "./live-views";
import { readNativeQuestion } from "./native-question";
import { type ReferenceKeys, ReferenceTriggers } from "./ReferenceTriggers";
import { BOX_WITH_KEYBOARD } from "./use-keyboard-overlay";
import { useLiveFollow } from "./use-live-follow";
import type { EarlierTurns, GapControl } from "./useAgentStream";
import { useFrameCoalesced } from "./useFrameCoalesced";

/**
 * The session's conversation, rendered with assistant-ui's primitives (MIT) over Dispatch's own
 * theme classes rather than the library's stock styles, so it reads as part of the dashboard.
 * The runtime is supplied by the page above; this file is presentation only.
 */

const preClasses = `mt-2 max-h-64 overflow-auto rounded-md p-2 text-xs whitespace-pre-wrap ${surfaceMutedBg} ${textMutedOnSurfaceMuted}`;
const composerIconButton = `flex min-h-11 min-w-11 shrink-0 items-center justify-center rounded-lg border ${secondaryButtonBorder} ${secondaryButtonText} ${secondaryButtonHoverBorder}`;

/** A tool call and, once it lands, its result. Folded by default: tool traffic is the bulk of a
 *  session's output and a viewer is usually reading the prose around it. */
const ToolCall: ToolCallMessagePartComponent = ({ toolName, argsText, result, isError }) => {
  const [expanded, setExpanded] = useState(false);
  const previewAsk = useAuiState(
    (state) =>
      toolName === "ask" && result === undefined && state.message.status?.type !== "running"
  );
  const question = useMemo(
    () => (previewAsk ? readNativeQuestion(argsText) : undefined),
    [previewAsk, argsText]
  );
  const failed = isError === true;
  const output = typeof result === "string" ? result : result === undefined ? "" : String(result);
  return (
    <div
      className={`my-1 rounded-lg border px-3 py-1 ${surfaceBg} ${failed ? calloutDangerBorder : borderDefault}`}
      data-testid="agent-tool-call"
    >
      {question === undefined ? null : (
        <div className="space-y-2 pt-2 pb-1" data-testid="agent-native-question">
          <p className="text-xs font-semibold">Question from the agent</p>
          <p className="whitespace-pre-wrap [overflow-wrap:anywhere]">{question}</p>
          <p className={`text-xs ${textSecondaryOnCanvas}`}>
            Reply in the message box with Delivery mode set to <strong>{MODE_LABELS.steer}</strong>.
            If this question stays here after your message is sent, the form is still open, and the
            agent reads your message only once the form is answered or closed where the session
            runs.
          </p>
        </div>
      )}
      <button
        aria-expanded={expanded}
        className={`flex min-h-8 w-full items-center gap-2 text-left text-xs ${textSecondaryOnCanvas}`}
        onClick={() => setExpanded((open) => !open)}
        type="button"
      >
        <span className="font-semibold">{toolName}</span>
        {failed ? <span className={dangerText}>failed</span> : null}
        {result === undefined ? (
          <span className={textMutedOnCanvas}>running…</span>
        ) : (
          <span className={textMutedOnCanvas}>done</span>
        )}
        <span className={`ml-auto ${disclosureButtonText}`}>
          <ChevronIcon expanded={expanded} />
        </span>
      </button>
      {expanded ? (
        <div className="pb-2">
          <pre className={preClasses}>{argsText === "" ? "(no arguments)" : argsText}</pre>
          {output === "" ? null : (
            <pre className={preClasses} data-testid="agent-tool-result">
              {output}
            </pre>
          )}
        </div>
      ) : null}
    </div>
  );
};

/** A text part of a turn the session wrote, rendered as Markdown - re-parsed as the streamed
 *  text grows, so a heading or a list formats the moment its syntax closes; until then the
 *  partial syntax reads as the literal characters, at the surrounding text's size. A single
 *  newline is a line break here (`softBreaks="line"`): a model's prose puts its lines on lines
 *  rather than hard-wrapping a paragraph, and the document reading (one paragraph, joined by
 *  spaces) made `First, check the config.\nThen, verify the credentials.` one run-on line. Each
 *  re-parse reads the whole turn so far (about 3.6 ms per KB), so the text is read once per
 *  animation frame (`useFrameCoalesced`) rather than once per delta: the publisher sends at most
 *  ten snapshots a second, and a frame is the most anyone can see anyway. A module constant, as
 *  `Reasoning` is: a component minted per render would remount every part. */
// No `source` here or on the reasoning below: why a session's own turn is no record is the
// reading list's `agent-turn-text` and `agent-turn-reasoning` (`DISPATCH_READING_SURFACES`).
const MarkdownText: TextMessagePartComponent = ({ text }) => {
  const markdown = useFrameCoalesced(text);
  return (
    <MarkdownBody
      elementTiming={rumTracking() && markdown.trim() !== "" ? "agent-live-content" : undefined}
      markdown={markdown}
      preservePaintedNodes
      softBreaks="line"
      surface="agent-turn-text"
    />
  );
};

const Reasoning: ReasoningMessagePartComponent = ({ text }) => {
  const markdown = useFrameCoalesced(text);
  return (
    <div className={`my-1 text-xs italic ${textMutedOnCanvas}`} data-testid="agent-reasoning">
      <MarkdownBody
        elementTiming={rumTracking() && markdown.trim() !== "" ? "agent-live-content" : undefined}
        markdown={markdown}
        preservePaintedNodes
        softBreaks="line"
        surface="agent-turn-reasoning"
      />
    </div>
  );
};

/**
 * The key this turn keeps across a rebuild of the transcript, which every rendered turn carries in
 * `data-message-id` so `useLiveFollow` can find the turn a reader was on. One selector returning
 * the string, for the `Object.is` reason `AssistantMessage` documents below.
 */
function useTurnKey(): string {
  return useAuiState((state) => turnKey(state.message.metadata.custom, state.message.id));
}

/**
 * The marks the turn's stored Dispatch message carries once its author corrected it. Three
 * selectors, each returning a string or the stored row's own actor, for the `Object.is` reason
 * `AssistantMessage` gives: a rebuild of the transcript writes a new mark object, and reading
 * the mark itself would re-render every turn on every store update.
 */
function useCorrection(): { deleted: PostDeletion | null; edited: string | undefined } {
  const at = useAuiState((state) => readDispatchMarks(state.message.metadata.custom).deleted?.at);
  const by = useAuiState((state) => readDispatchMarks(state.message.metadata.custom).deleted?.by);
  const edited = useAuiState((state) => readDispatchMarks(state.message.metadata.custom).edited);
  return { deleted: at === undefined ? null : { at, by: by ?? null }, edited };
}

/** A turn's own text, or the deleted line in its place once its author withdrew the Dispatch
 *  message behind it: what `PostBody` is for a surface that renders a body itself, for the three
 *  turns here whose text assistant-ui's own parts render. */
function CorrectedParts({ deleted }: { deleted: PostDeletion | null }): ReactNode {
  return deleted === null ? (
    <MessagePrimitive.Parts components={{ Text: MarkdownText }} />
  ) : (
    <DeletedBody deleted={deleted} />
  );
}

const SendControls = createContext<SessionSends | null>(null);

function LiveSendStatus({ rowKey }: { rowKey: string }): ReactNode {
  const sends = useContext(SendControls);
  if (sends === null) throw new Error("A held Send row needs SendControls");
  // The write can settle before the runtime publishes the updated marks for this row.
  const held = sends.pending.find((send) => send.rowKey === rowKey);
  return held === undefined ? null : <PendingSendStatus held={held} sends={sends} />;
}

export interface SendAgainControl {
  readonly pending: ReadonlySet<string>;
  readonly press: (body: string, turn: string, press?: Event) => void;
}

const SendAgainContext = createContext<(SendAgainControl & { held: boolean }) | null>(null);

function WithdrawnMark({ body, turn }: { body: string; turn: string }): ReactNode {
  const sendAgain = useContext(SendAgainContext);
  return (
    <div className={`mt-1 flex items-center gap-2 text-xs ${textSecondaryOnCanvas}`}>
      <span>Not run</span>
      {sendAgain === null || body === "" ? null : (
        <RefusableButton
          busy={sendAgain.pending.has(turn) ? "Send again" : undefined}
          held={sendAgain.held}
          look="secondary-compact"
          onPress={(event) => sendAgain.press(body, turn, event.nativeEvent)}
          refusal={null}
        >
          Send again
        </RefusableButton>
      )}
    </div>
  );
}

function UserMessage(): ReactNode {
  // A message someone other than the viewer sent the session, stored or taken as its own turn
  // (AgentRuntimeThread names them): it sits on the session's side of the thread with its author,
  // never styled as the viewer's own. Both are text a person or an agent wrote (a broadcast, a
  // targeted message, a reply), so both render as Markdown, as the session's own turns do.
  // Two selectors, for the reason `AssistantMessage` gives: the `author` mark is a new object on
  // every rebuild of the transcript (each streamed frame), but its `actor` is the stored message's
  // own author, which keeps its identity across frames, and its `issue` is a string.
  const actor = useAuiState(
    (state) => readDispatchMarks(state.message.metadata.custom).author?.actor
  );
  const issue = useAuiState(
    (state) => readDispatchMarks(state.message.metadata.custom).author?.issue
  );
  const { deleted, edited } = useCorrection();
  const turn = useTurnKey();
  const dispatchTurn = useAuiState(
    (state) => readDispatchMarks(state.message.metadata.custom).dispatchTurn
  );
  const heldSendRowKey = useAuiState(
    (state) => readDispatchMarks(state.message.metadata.custom).heldSendRowKey
  );
  const held = heldSendRowKey !== undefined;
  const testId = actor === undefined ? "agent-message-user" : "agent-message-other";
  const withdrawnBody = useAuiState(
    (state) => readDispatchMarks(state.message.metadata.custom).withdrawnBody
  );
  const withdrawn =
    withdrawnBody === undefined ? null : <WithdrawnMark body={withdrawnBody} turn={turn} />;
  // Attribution can arrive or disappear after the row is painted. Keep the body in the same
  // subtree, and change only the alignment, bubble style and byline.
  return (
    <div
      className={actor === undefined ? "mt-4 flex flex-col items-end gap-1" : "mt-4"}
      data-agent-turn={actor === undefined ? "user" : undefined}
      data-dispatch-turn={dispatchTurn}
      data-message-id={turn}
      // A held row is not yet saved, whatever stored message it names (`browser-timings.ts`).
      data-send-held={held ? "" : undefined}
      data-testid={held ? "agent-send-held" : testId}
      {...(held ? ROW_MARKER : {})}
    >
      <div
        className={`max-w-[80%] rounded-xl px-3 py-2 text-sm ${actor === undefined ? surfaceMutedBg : `border ${borderDefault}`} ${textPrimaryOnCanvas}${held ? " opacity-80" : ""}`}
      >
        {held ? <PendingSendLabel /> : null}
        {actor === undefined ? null : (
          <p className={`mb-1 text-xs font-semibold ${textSecondaryOnCanvas}`}>
            <AgentName actor={actor} inline />
            {issue === undefined ? null : ` · ${issue}`}
            <EditedMark at={edited} deleted={deleted} />
          </p>
        )}
        <CorrectedParts deleted={deleted} />
        {withdrawn}
      </div>
      {heldSendRowKey === undefined ? null : <LiveSendStatus rowKey={heldSendRowKey} />}
    </div>
  );
}

function AssistantMessage(): ReactNode {
  // Two selectors, not one combined object read: `useAuiState` compares a selector's return by
  // `Object.is` and documents that returning a new object literal (as reading both marks into one
  // object here would) re-renders on every store update rather than only when the selected slice
  // changes (@assistant-ui/store's useAuiState.d.ts).
  // A reply the session sent through Dispatch (AgentRuntimeThread marks it), not a streamed turn.
  const fromDispatch = useAuiState(
    (state) => readDispatchMarks(state.message.metadata.custom).dispatch === true
  );
  // The provider/model that produced this streamed turn (LEGION-548): absent for a reply sent
  // through Dispatch, and for a turn whose publishing host reported none.
  const model = useAuiState((state) => readDispatchMarks(state.message.metadata.custom).model);
  // Whether the session is still writing this turn: assistant-ui's own message status, which
  // `toThreadMessages` sets to `running` while a message streams and to `complete` once a frame
  // settles it. A third selector returning a boolean, for the `Object.is` reason above. A turn
  // that calls a tool shows the tool card's own `running…`; this is the mark every other turn
  // has, including one that writes nothing but prose.
  const running = useAuiState((state) => state.message.status?.type === "running");
  const { deleted, edited } = useCorrection();
  const turn = useTurnKey();
  if (fromDispatch) {
    return (
      <div
        className={`mt-4 rounded-xl border px-3 py-2 text-sm ${card} ${borderDefault} ${textPrimaryOnCanvas}`}
        data-message-id={turn}
        data-testid="agent-dispatch-reply"
      >
        <p className={`mb-1 text-xs font-semibold ${textSecondaryOnCanvas}`}>
          Reply via Dispatch
          <EditedMark at={edited} deleted={deleted} />
        </p>
        <CorrectedParts deleted={deleted} />
      </div>
    );
  }
  return (
    <div
      className={`mt-4 text-sm ${textPrimaryOnCanvas}`}
      data-agent-turn="assistant"
      data-message-id={turn}
      data-testid="agent-message-assistant"
    >
      {model === undefined ? null : (
        <p
          className={`mb-1 truncate text-xs ${textMutedOnCanvas}`}
          data-testid="agent-message-model"
          title={model}
        >
          <TruncatedText>{model}</TruncatedText>
        </p>
      )}
      {running ? (
        <p className={`mb-1 text-xs ${textMutedOnCanvas}`} data-testid="agent-message-running">
          writing…
        </p>
      ) : null}
      <MessagePrimitive.Parts
        components={{ Reasoning, Text: MarkdownText, tools: { Fallback: ToolCall } }}
      />
    </div>
  );
}

/** The most commands the list shows at once: a session with every skill installed lists
 *  hundreds, and the person narrows them by typing. */
const SHOWN_COMMANDS = 50;

/** The commands `SlashCommands` is given for a session that sent none: the same empty list on
 *  every render, so its adapter and matcher are made once. A new list would have the popover
 *  search again and put its highlight back on the first row at every frame the view renders. */
const NO_COMMANDS: readonly AgentStreamCommand[] = [];

/** The character that opens the slash list and starts the token a pick replaces or drops. */
const SLASH = "/";

/** Where the `/name` token that starts at `offset` ends: at the first space after the slash,
 *  else at the end of the message. The span a command pick replaces (`slashAtCaret`) and a mode
 *  pick drops. */
function commandNameEnd(text: string, offset: number, trigger: string): number {
  const nameEnd = text.slice(offset + trigger.length).search(/\s/u);
  return nameEnd === -1 ? text.length : offset + trigger.length + nameEnd;
}

/** How the session's publisher names a skill: `skill:<name>` (`AgentStreamCommand` in
 *  `packages/contracts/src/agent-stream.ts`; the plugin passes its host's picker names through).
 *  Anchored, so only the prefix goes and a name holding `skill:` later keeps it. */
const SKILL_PREFIX = /^skill:/u;

/**
 * The rows the list holds for `query`, in the order it shows them: the delivery modes lead the
 * session's own commands, since there are at most three of them and a session with every skill
 * installed lists hundreds. It is read in two places - the matcher below, which opens no empty
 * list, and the popover's adapter - so neither can offer what the other refuses, and it is
 * answered from `query` alone, which is the key the popover caches a search under.
 */
function slashListRows(
  commands: readonly AgentStreamCommand[],
  modes: readonly MessageDeliveryMode[],
  query: string
): Unstable_TriggerItem[] {
  return [...matchingModes(modes, query), ...matchingCommands(commands, query)];
}

/**
 * Where a slash command is being typed: the `/` token the caret sits in, whose `/` starts the
 * message or follows a space or a line break. A `/` inside a word - a path, a date - belongs to
 * that word and opens nothing. The replaced span is the whole token, so a pick made with the
 * caret inside a name replaces all of it.
 *
 * It also records where that `/` is, which is what the formatter below needs and the library
 * never hands it: `serialize(item)` takes the item alone. The matcher runs on every keystroke
 * and on every move of the caret, so the offset it leaves is the open popover's own.
 *
 * And only while the list has a row for what was typed. The popover is mounted whatever the
 * session advertises, so without this a session with no commands - or a query no mode and no
 * command matches - would open an empty "Slash commands" listbox: noise that says nothing and
 * may take the Enter meant for Send.
 */
function slashAtCaret(
  commands: readonly AgentStreamCommand[],
  modes: readonly MessageDeliveryMode[],
  triggerOffset: RefObject<number>
): Unstable_TriggerMatcher {
  return (text, trigger, cursor) => {
    // The token the caret sits in: back to the space or line break before it, or to the start.
    const offset = text.slice(0, cursor).search(/\S*$/u);
    if (!text.startsWith(trigger, offset)) return null;
    const query = text.slice(offset + trigger.length, cursor);
    if (slashListRows(commands, modes, query).length === 0) return null;
    triggerOffset.current = offset;
    return { endOffset: commandNameEnd(text, offset, trigger), offset, query };
  };
}

/**
 * What a picked command puts in the message. A pick that starts the message is a command line:
 * the session runs it as the person would have typed it at its terminal, `/skill:asd-ste100`,
 * and the popover adds the space after it. A pick inside a sentence is the person naming the
 * skill to the session - nothing there is run - so it writes the bare name, `asd-ste100`,
 * without the slash and without the publisher's `skill:` prefix.
 *
 * assistant-ui's own formatter writes a `:type[label]` directive, which the session would
 * receive as that markup rather than as its command. `parse` serves only a rich-text input,
 * which this composer is not.
 */
function slashFormatter(triggerOffset: RefObject<number>): Unstable_DirectiveFormatter {
  return {
    parse: (text) => [{ kind: "text", text }],
    serialize: (item) =>
      triggerOffset.current === 0 ? `/${item.id}` : item.id.replace(SKILL_PREFIX, ""),
  };
}

/** The prefix a mode row's id carries, so a session with a command of its own named `aside`
 *  still has a row the popover can tell from the mode's. */
const MODE_ITEM = "mode:";

/** The mode a row stands for, or undefined for one of the session's commands. */
function itemMode(item: Unstable_TriggerItem): MessageDeliveryMode | undefined {
  const mode = item.metadata?.mode;
  return typeof mode === "string" ? deliveryMode(mode) : undefined;
}

/**
 * The delivery modes the list offers, in the order the "Send as" select has them and narrowed by
 * what the person typed after the slash. They lead the list: there are at most three of them, and
 * a session with every skill installed lists hundreds of commands behind them.
 */
function matchingModes(
  modes: readonly MessageDeliveryMode[],
  query: string
): Unstable_TriggerItem[] {
  const typed = query.toLowerCase();
  return modes
    .filter((mode) => MODE_LABELS[mode].toLowerCase().startsWith(typed))
    .map((mode) => ({
      id: `${MODE_ITEM}${mode}`,
      label: MODE_LABELS[mode],
      metadata: { mode },
      type: "delivery",
    }));
}

/**
 * The commands that match what the person typed after the slash, at most `SHOWN_COMMANDS`: every
 * command the session can run before the ones only its terminal runs (listed so the person learns
 * why `/new` does nothing here), and within each, names that start with what was typed before
 * names that merely hold it, otherwise in the session's own order.
 */
function matchingCommands(
  commands: readonly AgentStreamCommand[],
  query: string
): Unstable_TriggerItem[] {
  const typed = query.toLowerCase();
  const seen = new Set<string>();
  const ranked: { command: AgentStreamCommand; rank: number }[] = [];
  for (const command of commands) {
    // A name listed twice would be two rows with one id, which the popover cannot tell apart.
    if (seen.has(command.name)) continue;
    seen.add(command.name);
    const name = command.name.toLowerCase();
    if (!name.includes(typed)) continue;
    const rank = (command.terminalOnly === true ? 2 : 0) + (name.startsWith(typed) ? 0 : 1);
    ranked.push({ command, rank });
  }
  // `sort` is stable, so equal ranks keep the session's order.
  return ranked
    .sort((left, right) => left.rank - right.rank)
    .slice(0, SHOWN_COMMANDS)
    .map(({ command }) => ({
      description: command.description,
      id: command.name,
      label: `/${command.name}`,
      metadata: { terminalOnly: command.terminalOnly === true },
      type: command.source,
    }));
}

/** One row of the list: a mode's label, or a command's name and its description, with a muted
 *  note where the row is a delivery mode or a command only the session's terminal runs. The
 *  highlighted row stays in view as the arrows move through a list taller than the popover. */
function CommandItem({ index, item }: { index: number; item: Unstable_TriggerItem }): ReactNode {
  const highlighted = unstable_useTriggerPopoverScopeContext().highlightedIndex === index;
  const row = useRef<HTMLButtonElement>(null);
  useEffect(() => {
    const highlightedRow = row.current;
    if (highlighted && highlightedRow !== null) placeInView(highlightedRow, { block: "nearest" });
  }, [highlighted]);
  const note =
    itemMode(item) !== undefined
      ? "delivery mode"
      : item.metadata?.terminalOnly === true
        ? "terminal only"
        : undefined;
  return (
    // Below 1280 px, where a pointer of the device is coarse, the touch rule in `styles.css`
    // makes the button `inline-flex` with centred items. The two lines stack explicitly and
    // each stretches to the row's width.
    <ComposerPrimitive.Unstable_TriggerPopoverItem
      className={`flex min-h-11 w-full flex-col rounded-lg border px-3 py-2 text-left text-sm ${cardHoverBorder} ${
        highlighted ? `${selectedCardBg} ${selectedCardBorder}` : card
      }`}
      index={index}
      item={item}
      // Keeps the caret in the message, so the person types on after picking.
      onMouseDown={(event) => event.preventDefault()}
      ref={row}
    >
      <span className="flex items-baseline gap-2 self-stretch">
        <span className={`font-medium ${textPrimaryOnSurface}`}>{item.label}</span>
        {note === undefined ? null : (
          <span className={`text-xs ${textOptionDescription}`}>{note}</span>
        )}
      </span>
      {item.description === undefined ? null : (
        // Whole, on as many lines as it takes (INFRA-812, R5): a row of this list is read to
        // learn what the command does, and an ellipsis there hides the half that says it.
        <span className={`self-stretch text-xs ${textOptionDescription}`}>{item.description}</span>
      )}
    </ComposerPrimitive.Unstable_TriggerPopoverItem>
  );
}

/**
 * A mode pick writes nothing into the message: it is the "Send as" pick made from the list. The
 * popover takes one behaviour child, and that is the directive the session's own commands need,
 * so the mode rows take a selection override instead - which drops the `/name` the person
 * typed, exactly as an action's `removeOnExecute` would, and leaves whatever they had written
 * around it. The span it drops is the open popover's own `/` token, wherever in the message
 * that sits (`triggerOffset`, written by the matcher).
 */
function ModePicks({
  onPick,
  triggerOffset,
}: {
  onPick: (mode: MessageDeliveryMode) => void;
  triggerOffset: RefObject<number>;
}): ReactNode {
  const { registerSelectItemOverride, setCursorPosition } =
    unstable_useTriggerPopoverScopeContext();
  const aui = useAui();
  useEffect(
    () =>
      registerSelectItemOverride((item) => {
        const mode = itemMode(item);
        if (mode === undefined) return false;
        const text = aui.composer.getState().text;
        const offset = triggerOffset.current;
        const end = commandNameEnd(text, offset, SLASH);
        const resume = text[end] === " " ? end + 1 : end;
        aui.composer.setText(text.slice(0, offset) + text.slice(resume));
        setCursorPosition(offset);
        onPick(mode);
        return true;
      }),
    [aui, onPick, registerSelectItemOverride, setCursorPosition, triggerOffset]
  );
  return null;
}

/** The delivery modes the session takes and its own slash commands, offered for the `/` token
 *  the caret sits in. A mode pick sets "Send as" and writes nothing; a command pick writes the
 *  command at the start of a message and the bare name inside a sentence (`slashFormatter`),
 *  and sending it is the composer's ordinary Send. A typed `/btw ` or `/aside ` is sent as
 *  typed, not stripped as the mention composer strips it (`deliveryPlan`): the mode belongs to
 *  the delivery picker, so the message goes in the picked mode as written (`pickedDelivery`). */
function SlashCommands({
  commands,
  modes,
  onPickMode,
}: {
  commands: readonly AgentStreamCommand[];
  modes: readonly MessageDeliveryMode[];
  onPickMode: (mode: MessageDeliveryMode) => void;
}): ReactNode {
  // Where the open popover's `/` sits, written by the matcher and read by the formatter and the
  // list, which the library gives nothing else to tell a command line from a mention by.
  const triggerOffset = useRef(0);
  const formatter = useMemo(() => slashFormatter(triggerOffset), []);
  const adapter = useMemo(
    () => ({
      categories: () => [],
      categoryItems: () => [],
      search: (query: string) => slashListRows(commands, modes, query),
    }),
    [commands, modes]
  );
  const matcher = useMemo(() => slashAtCaret(commands, modes, triggerOffset), [commands, modes]);
  return (
    <ComposerPrimitive.Unstable_TriggerPopover
      adapter={adapter}
      aria-label="Slash commands"
      char={SLASH}
      className={`absolute right-0 bottom-full left-0 z-10 mb-2 flex max-h-72 flex-col gap-1 overflow-y-auto rounded-lg border p-1 shadow-lg ${card}`}
      matcher={matcher}
    >
      <ComposerPrimitive.Unstable_TriggerPopover.Directive formatter={formatter} />
      <ModePicks onPick={onPickMode} triggerOffset={triggerOffset} />
      <ComposerPrimitive.Unstable_TriggerPopoverItems className="contents">
        {(items) =>
          items.map((item, index) => <CommandItem index={index} item={item} key={item.id} />)
        }
      </ComposerPrimitive.Unstable_TriggerPopoverItems>
    </ComposerPrimitive.Unstable_TriggerPopover>
  );
}

function HistoryPageButton({
  disabled,
  label,
  load,
}: {
  disabled: boolean;
  label: string;
  load?: (() => Promise<void>) | undefined;
}): ReactNode {
  return (
    <button
      className={`mt-1 min-h-11 rounded-md border px-3 text-sm ${secondaryButtonBorder} ${secondaryButtonHoverBorder} ${secondaryButtonText} disabled:opacity-50`}
      disabled={disabled}
      onClick={load === undefined ? undefined : () => void load()}
      type="button"
    >
      {label}
    </button>
  );
}

function EarlierTurnsControl({
  control,
  keepPlace,
}: {
  control: Extract<EarlierTurns, { kind: "page" | "waiting" }>;
  keepPlace: () => void;
}): ReactNode {
  return (
    <div className="pb-2">
      <p className={`text-sm ${textMutedOnCanvas}`}>
        {control.kind === "waiting"
          ? "Waiting to check for earlier turns."
          : "Earlier turns are available."}
      </p>
      <HistoryPageButton
        disabled={control.disabled}
        label="Load earlier turns"
        load={control.kind === "page" ? () => control.load(keepPlace) : undefined}
      />
      {control.kind === "page" && control.error ? (
        <p className={`mt-1 text-sm ${dangerText}`} role="status">
          Could not load earlier turns. Try again.
        </p>
      ) : null}
    </div>
  );
}

function MissingTurnsControl({ control }: { control: GapControl }): ReactNode {
  const error = control.kind === "gap" && control.error;
  return (
    <div className="pb-2" data-testid="agent-history-gap">
      <div className={`text-sm ${error ? dangerText : textMutedOnCanvas}`} role="status">
        <p>{error ? "Could not load missing turns." : "Some turns may be missing."}</p>
        {control.kind === "unavailable" ? <p>This session cannot send earlier turns.</p> : null}
      </div>
      {control.kind !== "unavailable" ? (
        <HistoryPageButton
          disabled={control.kind !== "gap" || control.disabled}
          label={error ? "Retry missing turns" : "Load missing turns"}
          load={control.kind === "gap" ? control.load : undefined}
        />
      ) : null}
    </div>
  );
}

/** What the rows of the history above and among the turns show, as far as it sets their
 *  height: the top row's kind and error line, and each missing-turns line's. The follow hook
 *  holds the reader's turn in place when it changes (`useLiveFollow`'s `historyRows`). */
function historyRowsKey(
  top: EarlierTurns | undefined,
  gaps: ReadonlyMap<string, GapControl> | undefined
): string {
  const rows = [top === undefined ? "" : `${top.kind} ${top.kind === "page" && top.error}`];
  for (const [id, gap] of gaps ?? []) {
    rows.push(`${id} ${gap.kind} ${gap.kind === "gap" && gap.error}`);
  }
  return rows.join("\n");
}

export interface StopPresentation {
  readonly control: { readonly busy: boolean; readonly press: () => void } | undefined;
  /** A previous press's outcome can still be visible when the next turn offers Stop. */
  readonly outcome: string | undefined;
  readonly unavailable: string | undefined;
}

/**
 * `resetKey` clears a caught error when the viewer moves to another session.
 *
 * The boundary is around the transcript alone, and deliberately not around the composer. A frame
 * this build renders wrongly throws inside assistant-ui's own conversion, and a boundary that
 * enclosed both would take the composer with it — leaving a viewer looking at an error with no
 * way to talk to the session, which is worse than the bad frame. The session's ring re-serves
 * that frame on every visit, so "worse" here means permanently.
 */
export function AgentThread({
  commands,
  contentIds,
  earlierIds,
  earlierTurns,
  empty,
  firstScreenReady,
  front,
  gapControls,
  held,
  historyPages,
  initialPlace,
  modes,
  notice,
  onPickMode,
  onPlace,
  ownSendCount,
  placeholder,
  replayCount,
  resetKey,
  sendAgain,
  sends,
  sessionId,
  stop,
  storedPending,
  submittedAt,
}: {
  /** The slash commands the composer completes, beside the delivery modes it always offers;
   *  no command is offered while this is undefined or empty. */
  commands: readonly AgentStreamCommand[] | undefined;
  /** Every turn of the transcript, in the order it is rendered, by the key each one carries in
   *  `data-message-id`: what the follow hook counts as new and finds the reader's place in. */
  contentIds: readonly string[];
  earlierIds?: ReadonlySet<string> | undefined;
  earlierTurns?: EarlierTurns | undefined;
  empty: string;
  /** The empty transcript is real content only after the relay answers. */
  firstScreenReady?: boolean;
  /** Whether this is the view the person is looking at. A view the shell keeps mounted behind
   *  the one in front is laid out over the page rather than in it, so its own geometry is the
   *  shell's doing and never the reader moving (`useLiveFollow`). */
  front: boolean;
  gapControls?: ReadonlyMap<string, GapControl> | undefined;
  /** Whether a model or thinking switch is pending on this session: Send is held (`busy` in
   *  `RefusableButton`), still reading "Send", until it ends, and `placeholder` is what says why. */
  held: boolean;
  historyPages?: number | undefined;
  /** Where this session's reader was when its view last reported, which the view's entry in
   *  `live-views.ts` holds while the view sleeps, or `null` for one that was following. */
  initialPlace: LivePlace | null;
  /** The delivery modes this session takes, in the order the row under the message box has
   *  them: the `/` list offers each of them. */
  modes: readonly MessageDeliveryMode[];
  /** A line above the transcript saying why the session is silent, by the relay's word or the
   *  session list's, or undefined for none. It shows only while the transcript holds a turn: with
   *  none, `empty` says it. */
  notice: string | undefined;
  /** Picks the mode the next message goes in, as that row's own picker does. */
  onPickMode: (mode: MessageDeliveryMode) => void;
  /** Reports the place the transcript holds, for that entry to keep. */
  onPlace: (place: LivePlace | null) => void;
  /** Bumped once per message this viewer sent that the session accepted. */
  ownSendCount: number;
  placeholder: string;
  /** Bumped once per rebuild of the whole transcript from the session's replay. */
  replayCount: number;
  resetKey: string;
  sendAgain?: SendAgainControl;
  /** Every message to the session Dispatch has not yet made, in press order, each a turn of its
   *  own at the transcript's end, and what acts on them. */
  sends: SessionSends;
  /** The session being read: what an upload from this composer belongs to. */
  sessionId: string;
  stop?: StopPresentation;
  storedPending?: boolean;
  /** A live send's original click or Enter, handed to the runtime's onNew callback at submit. */
  submittedAt?: RefObject<Event | undefined>;
}): ReactNode {
  // The element itself, not a ref held once: this viewport is inside the boundary below, which
  // renders a fresh node once a reset clears the error it was holding, and the hook binds its
  // listener and its observers to whichever node it is given.
  const [viewport, setViewport] = useState<HTMLDivElement | null>(null);
  const follow = useLiveFollow({
    contentIds,
    earlierIds,
    front,
    historyPages,
    historyRows: historyRowsKey(earlierTurns, gapControls),
    initialPlace,
    onPlace,
    ownSendCount,
    replayCount,
    storedPending,
    viewport,
  });
  const renderMessage = useCallback(
    ({ message }: { message: MessageState }) => {
      if (message.role !== "user" && message.role !== "assistant") return null;
      const gap = gapControls?.get(turnKey(message.metadata.custom, message.id));
      const Turn = message.role === "user" ? UserMessage : AssistantMessage;
      return (
        <>
          {gap === undefined ? null : <MissingTurnsControl control={gap} />}
          <Turn />
        </>
      );
    },
    [gapControls]
  );
  // What `ThreadPrimitive.Empty` below reads, so the line above the transcript and the empty slot
  // turn on the same commit.
  const threadEmpty = useAuiState((state) => state.thread.isEmpty);
  // An empty box is the one thing that refuses Send (INFRA-442): a message still out, late or
  // refused is a turn of its own, and the next message goes out behind it. A pending switch holds
  // Send and names why instead. A turn still streaming does not refuse: the session
  // decides what a message does mid-turn by its delivery mode, as at its terminal.
  const boxEmpty = useAuiState((state) => state.composer.isEmpty);
  const refusal = boxEmpty && !held ? "Type a message first." : null;
  // The line under the box reads nothing until a person presses Send and the press is refused
  // (INFRA-812, R6): an empty box is where this view rests, and a reason printed there before
  // anybody tries is rule text on the page, which the question mark under the box now holds.
  // The reason reaches a screen reader all the same, on the button's own hidden line and its
  // title, and the next thing typed clears the press.
  const [refusedPress, setRefusedPress] = useState(false);
  const shownRefusal = refusedPress ? refusal : null;
  if (refusal === null && refusedPress) setRefusedPress(false);
  const sendPress = usePressCapture(submittedAt !== undefined && front);
  const hintId = useId();
  // Finish in the session's draft even if its composer went to sleep while the file was out.
  // Each press carries this opening of the view, so a Close in the meantime takes its reference.
  const views = useLiveViews();
  const attachmentTarget = views.attachmentTarget(sessionId);
  const attachmentsPending = useSyncExternalStore(views.subscribe, () =>
    views.pendingAttachments(sessionId)
  );
  const interrupted = useSyncExternalStore(views.subscribe, () =>
    views.hasInterruptedAttachment(sessionId)
  );
  const upload = useDraftUploadWithCounter<AttachmentTarget>({
    add: (count, target) => views.startAttachments(sessionId, count, target),
    pending: attachmentsPending,
    settle: (reference, target) =>
      views.finishAttachment(
        sessionId,
        target,
        reference === undefined ? undefined : (text) => appendToDraft(text, reference)
      ),
  });
  const fileInputRef = useRef<HTMLInputElement>(null);
  // A file's reference joins the draft only once the upload succeeds. The Send control says
  // why it waits, and the form refuses a send while the upload is pending.
  const uploading = upload.pending > 0;
  // The keys the reference doors serve that assistant-ui does not (`ReferenceTriggers`), handed
  // to them before the composer reads the key.
  const referenceKeys = useRef<ReferenceKeys | null>(null);
  // The composer sits at the foot of a page that fills the screen, in its flow, above the rows
  // under it, and `Jump to latest` floats just above it while the reader is back in the
  // transcript: both are in the foot's page layer (`hooks/useFootInset.ts` lists the foot's
  // layers and the elements in each), so the floats of the layers above keep clear of their
  // bands. The rows under the composer are an element of that layer of their own
  // (`AgentConversationPage`). Only the view in front: one the shell keeps behind it is laid
  // over the page, invisible.
  const composerRef = useRef<HTMLFormElement>(null);
  useFootInset(composerRef, front, "page");
  const jumpRef = useRef<HTMLButtonElement>(null);
  useFootInset(jumpRef, front && !follow.atEnd, "page");
  // A phone's on-screen keyboard takes half the screen. The control beside Send and a tap on the
  // transcript put it away: they blur the box, which keeps what it holds. A tap on the box brings
  // it back, and so does the control while the box holds a draft. Only below `md`, where the box
  // is a phone's.
  const phone = useMediaQuery(PHONE_VIEWPORT_QUERY);
  const inputRef = useRef<HTMLTextAreaElement>(null);
  useEffect(() => {
    const node = inputRef.current;
    return () => cancelListTabExit(node);
  }, []);
  const [typing, setTyping] = useState(false);
  const keyboardLabel = typing ? "Hide keyboard" : "Show keyboard";
  return (
    <ThreadPrimitive.Root className="flex min-h-0 flex-1 flex-col">
      <ErrorBoundary region="this conversation" resetKey={resetKey}>
        {/* `relative` for the control below, which is the viewport's sibling and out of flow, so
            it changes neither `scrollHeight` nor `scrollTop`, the composer does not move, and it
            can never cover the composer's controls. */}
        <div className="relative flex min-h-0 flex-1 flex-col">
          {/* Above the scroller and outside it, so it stays in view however far the reader
              scrolls, and the viewport's first element child is still the transcript the follow
              hook measures. assistant-ui's own `thread.isEmpty` decides it, as it decides the
              empty slot below, so exactly one of the two says why while the session does not
              answer. `contentIds` would not do: they carry a transcript one commit before
              assistant-ui applies it in a passive effect (`useExternalStoreRuntime`), and for that
              commit the line showed beside the empty slot. */}
          {notice === undefined || threadEmpty ? null : (
            <p className={`mt-3 text-sm ${textMutedOnCanvas}`} data-testid="agent-silence-line">
              {notice}
            </p>
          )}
          {/* `mt-3`: the scroller clips a turn at its top edge, and without a gap that clipped
              line sat against the page's note above it and read as overlapping text. `pl-1`
              matches `pr-1` for the same reason on the left: a turn's numbered list hangs its
              marker outside the list's content box, and the scroller clipped its first digit.

              All four of assistant-ui's auto-scroll options are off and `useLiveFollow` does
              every scroll this view makes: with them off the library plants no scroll intent and
              performs none. Its own `thread.runStart` handler scrolls to the bottom without
              asking where the reader is, which is this view's whole complaint; its scroll-up
              detector requires `scrollHeight` to be unchanged, so it never notices a reader who
              scrolls back while a turn streams; and the flag it would then keep is internal, so
              nothing outside the library can clear it.

              `[overflow-anchor:none]` (the sidebar's precedent in `app.tsx`) leaves the hook's
              own compensation the only one there is: the browser's anchoring would adjust a
              rebuild a frame after the hook already had, hiding that compensation and arriving
              as a scroll event nothing can tell from the reader's own. While following, the
              invisible `::after` keeps a minimum scroll range until the hook reconciles the
              real end, without becoming part of the transcript layout or taking any input. */}
          <ThreadPrimitive.Viewport
            autoScroll={false}
            className="relative mt-3 min-h-0 flex-1 overflow-y-auto pr-1 pl-1 [overflow-anchor:none] after:pointer-events-none after:invisible after:absolute after:top-0 after:left-0 after:h-[calc(100%_+_var(--live-scroll-floor))] after:w-px after:content-['']"
            // The scroller whose place the keyboard's switch keeps (`useKeyboardOverlay`).
            data-live-thread=""
            data-testid="agent-thread"
            // iOS Safari takes no focus from a text box on a tap of plain text, so the box keeps
            // the keyboard up until the tap blurs it.
            onClick={phone && typing ? () => inputRef.current?.blur() : undefined}
            ref={setViewport}
            scrollToBottomOnInitialize={false}
            scrollToBottomOnRunStart={false}
            scrollToBottomOnThreadSwitch={false}
          >
            {/* The flow root contains the turns' margins. The viewport's reserve is not part
                of the transcript, so it stays outside this wrapper.
                `atLiveEnd` needs the fractional box difference to match the transcript's
                `scrollTop` range. Do not add vertical padding, a border or a horizontal
                scrollbar to the viewport. Do not apply a scale transform to the viewport
                or its ancestors. */}
            <div className="flow-root">
              {earlierTurns?.kind === "page" || earlierTurns?.kind === "waiting" ? (
                <EarlierTurnsControl
                  control={earlierTurns}
                  keepPlace={follow.keepPlaceForPrepend}
                />
              ) : earlierTurns?.kind === "unavailable" ? (
                <p className={`pb-2 text-sm ${textMutedOnCanvas}`} role="status">
                  This session cannot send earlier turns.
                </p>
              ) : null}
              <ThreadPrimitive.Empty>
                {/* Why there is nothing here is the page's to say: a session that cannot stream
                    never fills this space, and "the next turn appears here" would be a
                    promise. */}
                <p
                  className={`mt-6 text-sm ${textMutedOnCanvas}`}
                  data-testid="agent-thread-empty"
                  {...{
                    elementtiming:
                      firstScreenReady && rumTracking() ? "agent-live-content" : undefined,
                  }}
                >
                  {empty}
                </p>
              </ThreadPrimitive.Empty>
              <SendControls.Provider value={sends}>
                <SendAgainContext.Provider
                  value={sendAgain === undefined ? null : { ...sendAgain, held }}
                >
                  <ThreadPrimitive.Messages>{renderMessage}</ThreadPrimitive.Messages>
                </SendAgainContext.Provider>
              </SendControls.Provider>
            </div>
          </ThreadPrimitive.Viewport>
          {follow.atEnd ? null : (
            <button
              className={`absolute bottom-3 left-1/2 z-10 min-h-11 -translate-x-1/2 rounded-full px-4 text-sm font-semibold whitespace-nowrap shadow-lg ${primaryButtonBg} ${primaryButtonHoverBg}`}
              data-testid="jump-to-latest"
              onClick={follow.jumpToEnd}
              ref={jumpRef}
              type="button"
            >
              Jump to latest{follow.newCount === 0 ? "" : ` · ${follow.newCount} new`}
            </button>
          )}
        </div>
      </ErrorBoundary>
      {/* The trigger root always wraps the composer, so commands arriving or going never
          remounts the input under the person's caret. The form stays the composer's one box,
          `relative`, so the command list is anchored to it and the whole composer is what a
          layout measures. */}
      <ComposerPrimitive.Unstable_TriggerPopoverRoot>
        <ComposerPrimitive.Root
          className={`relative mt-3 flex flex-col gap-1 border-t pt-3 ${borderDefault}`}
          data-testid="agent-composer"
          onClickCapture={sendPress.onClickCapture}
          // The input is assistant-ui's own, so the paste and the drop are taken here, where
          // they bubble to: a file goes to the session's artifacts in place of the paste, and
          // the text the browser would have pasted never reaches the box. `onDragOver` is what
          // makes the form a drop target at all - without it the browser opens the file.
          onDragOver={(event) => event.preventDefault()}
          onDrop={(event) => upload.drop(event, { session: sessionId }, attachmentTarget)}
          onKeyDownCapture={sendPress.onKeyDownCapture}
          onPaste={(event) => upload.paste(event, { session: sessionId }, attachmentTarget)}
          // Where both ways out of this box arrive - the button's press and Enter, which
          // assistant-ui's input turns into this form's own submit - so this is the one place an
          // upload holds the message. The composer root sends only if this handler has not
          // prevented the default (`composeEventHandlers`).
          onSubmit={(event) => {
            const press = sendPress.take(event);
            if (views.pendingAttachments(sessionId) > 0) {
              event.preventDefault();
            } else if (submittedAt !== undefined) {
              submittedAt.current = press;
            }
          }}
          ref={composerRef}
        >
          <SlashCommands commands={commands ?? NO_COMMANDS} modes={modes} onPickMode={onPickMode} />
          {/* The three reference doors, beside the `/` above: one input, four triggers. */}
          <ReferenceTriggers keys={referenceKeys} />
          <input
            hidden
            multiple
            onChange={(event) =>
              upload.selectFiles(event, { session: sessionId }, attachmentTarget)
            }
            ref={fileInputRef}
            type="file"
          />
          <div className="flex items-end gap-2">
            {/* Never taller than 40% of the screen, scrolling inside past that: after a resize
                the textarea's autosize can leave it far taller than its text (a load at a
                phone's width, then a desktop's, left it 636px tall), and the composer then lay
                over the row under it, so a press at Send reached that row. With a phone's
                keyboard up, the screen is the part above the keyboard, and the box stops at
                96 px so the thread keeps its height. */}
            <ComposerPrimitive.Input
              className={`max-h-[40dvh] min-h-11 min-w-0 flex-1 overflow-y-auto rounded-lg px-3 py-2 text-sm ${BOX_WITH_KEYBOARD} ${inputClasses(false)}`}
              // The one handle a browser row reaches this box by, since its accessible name is
              // the placeholder, which says what the session is doing (`DISPATCH_WRITING_BOXES`).
              data-agent-message=""
              onBlur={() => setTyping(false)}
              onFocus={() => setTyping(true)}
              onKeyDownCapture={(event) => {
                referenceKeys.current?.(event);
                if (event.key !== "Tab" && !armsListTabExit(event)) return;
                // assistant-ui takes Tab in an open reference or command list on its bubble handler.
                if (!event.currentTarget.closest("form")?.querySelector('[role="listbox"]')) {
                  textareaListKey(event, event.currentTarget);
                }
              }}
              placeholder={placeholder}
              ref={inputRef}
              rows={1}
              // Enter stays the send's key during an upload. The form refuses the send rather
              // than leaving a stray line break in the draft.
              submitMode="enter"
            />
            <button
              aria-label="Attach file"
              className={composerIconButton}
              onClick={() => fileInputRef.current?.click()}
              onMouseDown={phone ? (event) => event.preventDefault() : undefined}
              title="Attach file"
              type="button"
            >
              <svg aria-hidden="true" className="size-4" fill="none" viewBox="0 0 24 24">
                <path
                  d="M21.4 11.6 12.2 20.8a6 6 0 0 1-8.5-8.5l9.2-9.2a4 4 0 0 1 5.7 5.7l-9.2 9.2a2 2 0 0 1-2.9-2.9l8.5-8.5"
                  stroke="currentColor"
                  strokeLinecap="round"
                  strokeWidth="2"
                />
              </svg>
            </button>
            {/* The phone's keyboard, put away while the box has focus and brought back while it
                holds a draft. A focus the script gives a textarea puts its selection back. A press
                here keeps the box's focus until the click decides. */}
            {phone && (typing || !boxEmpty) ? (
              <button
                aria-label={keyboardLabel}
                className={composerIconButton}
                onClick={() => (typing ? inputRef.current?.blur() : inputRef.current?.focus())}
                onMouseDown={(event) => event.preventDefault()}
                title={keyboardLabel}
                type="button"
              >
                <ChevronIcon expanded={!typing} />
              </button>
            ) : null}
            {/* A submit button, so a click and Enter both reach the form's submit, which the
                composer root turns into assistant-ui's own send: one way out for a message. On a
                phone a press keeps the box's focus: Chrome focuses a tapped button, and the
                keyboard would go down under the finger before the click lands. */}
            <RefusableButton
              busy={held ? "Send" : uploading ? "Uploading file…" : undefined}
              className="min-h-11"
              describedBy={held ? hintId : undefined}
              onMouseDown={phone ? (event) => event.preventDefault() : undefined}
              onRefusedPress={() => setRefusedPress(true)}
              refusal={refusal}
              refusalShownBy={shownRefusal === null ? undefined : hintId}
              type="submit"
              wordsMark={{
                "data-dd-action-name": TIMING_ACTION.liveSend,
                "data-timing-submit": "",
              }}
            >
              Send
            </RefusableButton>
            {stop?.control === undefined ? null : (
              <RefusableButton
                busy={stop.control.busy ? "Stopping…" : undefined}
                className="min-h-11 shrink-0"
                look="secondary"
                onMouseDown={phone ? (event) => event.preventDefault() : undefined}
                onPress={stop.control.press}
                refusal={null}
              >
                Stop
              </RefusableButton>
            )}
          </div>
          {/* A pending upload or its refusal and Retry, below the draft it belongs to. */}
          <DraftUploadStatus upload={upload} />
          {interrupted ? (
            <div className="flex flex-wrap items-center gap-x-3">
              <p className={`text-sm ${textMutedOnCanvas}`} role="status">
                The page reloaded before it could add every file reference. Attach any missing files
                again.
              </p>
              <button
                aria-label="Dismiss attachment notice"
                className={`min-h-11 text-sm ${linkText} ${linkHoverText}`}
                onClick={() => views.dismissInterruptedAttachment(sessionId)}
                type="button"
              >
                Dismiss
              </button>
            </div>
          ) : null}
          {/* The Send control's own words, and nothing else: while a switch is pending this line
              says what the box's placeholder says, which the text typed may hide, and once a
              person has pressed Send with nothing typed it says why that press was refused. At
              rest it reads nothing - how to send is a rule of the page, which the question mark
              under the box now holds (INFRA-812, R6), not a word about this press. */}
          <p
            className={`text-xs ${textMutedOnCanvas}`}
            data-testid="agent-composer-hint"
            id={hintId}
          >
            {held ? placeholder : shownRefusal}
          </p>
          {stop?.outcome === undefined ? null : (
            <p
              className={`text-xs ${textMutedOnCanvas}`}
              data-testid="agent-stop-outcome"
              role="status"
            >
              {stop.outcome}
            </p>
          )}
          {stop?.unavailable === undefined ? null : (
            <p className={`text-xs ${textMutedOnCanvas}`} data-testid="agent-stop-unavailable">
              {stop.unavailable}
            </p>
          )}
        </ComposerPrimitive.Root>
      </ComposerPrimitive.Unstable_TriggerPopoverRoot>
    </ThreadPrimitive.Root>
  );
}
