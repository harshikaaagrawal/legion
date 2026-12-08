import { type ReactNode, useContext, useState } from "react";

import type { Ask, AskResolution, AskUrgency } from "../../api/types";
import { Dot } from "../../components/RowMarks";
import { TruncatedText } from "../../components/TruncatedText";
import { useTooltips } from "../../components/tooltips";
import {
  askBlockPill,
  badgeHigh,
  badgeLow,
  badgeMed,
  pageFailedText,
  pageLabelChip,
  pagePaperBg,
  pageStateText,
} from "../../theme/classes";
import {
  badgeBlocking,
  pageQuietText,
  surfaceBg,
  textMutedOnSurface,
  textMutedOnSurfaceMuted,
} from "../../theme/shell-classes";
import type { AgentNames } from "../conversation/CachedAuthor";
import { askUrgency } from "../inbox/ask-urgency";
import { ReadingViewSlotsContext, StripMark } from "../inbox/reading-view-slots";
import { AgentName, useAgentText } from "../refs/AgentName";
import { askResolutionBadge } from "../refs/actor";
import { CopyRefButton } from "../refs/CopyRefButton";
import { buildDispatchReference, type DocumentOwner, itemRoute } from "../refs/routes";
import { Timestamp } from "../refs/Timestamp";
import { AskAnchorHeader } from "./AskAnchorLink";
import { AskAgent } from "./ask-agent";
import { ASK_LINE_WORDS, ASK_RECORD_WORDS, ASK_SHARED_WORDS } from "./ask-body-words";
import { type AskPalette, authored, ownPart, ownWords, type TextMarks } from "./ask-text";

/**
 * Where a header is drawn. Each place keeps its own layout, and every one of them reads the same
 * six fields from the same ask: `card` is the ask body's first line, which every surface draws
 * an open ask with (`AskBody`, inside `inbox/AskCard.tsx`'s card in both variants, a decision
 * block's footer and Dashboard), `answered` and `resolved` its records (`AskCompletionCard`),
 * `block` the decision block's own portalled header (`features/doc/AskBlockCard.tsx`).
 */
export type AskHeaderPlace = "answered" | "block" | "card" | "resolved";

/** What a decision block's own attributes say about its ask (`askBlockFacts`): what a block with
 *  no ask row - a past version, a block copied from another document - has to draw from. */
export interface AskHeaderBlock {
  /** The block cannot be answered as written, so its urgency mark gives way to `Malformed`. */
  readonly malformed: boolean;
  readonly state: string;
  readonly urgency: AskUrgency;
}

export interface AskHeaderProps {
  /** How the header names agents (`ask-agent.tsx`): `live` on today's surfaces and in the Inbox,
   *  as the ask body's host says (`AskBodyProps.agentNames`). */
  agentNames?: AgentNames;
  /** The indexed ask row. A decision block drawn from a past version, or copied from another
   *  document, has none and shows only the fields its own attributes hold. */
  ask?: Ask;
  /** Optional badge drawn on a line of its own under the card's first line and above its
   *  question words (`RewriteBadge`), excluded from Quote reply selections. */
  badge?: ReactNode;
  /** What the hosting decision block's own attributes say, where the header is a block's. */
  block?: AskHeaderBlock;
  /** The decision block's footer draws a card of its own, and that card's header carries the
   *  provenance; the block's own header then draws neither it nor the state the card records. */
  carded?: boolean;
  /** What the host draws inside the header. On the ask body's first line, the question's words,
   *  which `CardAskHeader` draws under the line (the kind, who asked and when, the label and the
   *  copy control) across the row's whole width; on a record, everything between its anchor and
   *  its line. A block's header has none - the editor holds the question. */
  children?: ReactNode;
  /** A control the host keeps around the asker's name (`AskAsker`'s popover). */
  control?: (name: ReactNode) => ReactNode;
  /** The header is drawn inside its own decision block, which already draws the frame, the
   *  urgency mark, the question and the kind. */
  inBlock?: boolean;
  /** The classes of the state label, where the host draws in a palette of its own: a record's
   *  (`AskCompletionCard`'s `TONES`). */
  labelTone?: string;
  /** The host's own parts at the head of the line: the first line's approval mark, urgency word
   *  and kind, or the block's `Decision`. */
  leading?: ReactNode;
  /** The classes of a record's line, in the palette of the record that hosts it. */
  lineTone?: string;
  /** The marks of a host that divides its own words from an author's (`AskBodyProps.marks`):
   *  each word of the header's own, and each dot, wears the mark of the body's words, and the
   *  asker's cached name the mark of a value. */
  marks?: TextMarks;
  /** The project document that owns an ask with no issue, so the header can name the ask's
   *  `dispatch://` reference (only Inbox rows carry `document` themselves). */
  owner?: DocumentOwner;
  /** The palette a record's anchor draws in (`AskPalette`). */
  palette?: AskPalette;
  place: AskHeaderPlace;
  /** The host's own end of the line: the answered and resolved records' own sentences, the
   *  block's `Copied from`. */
  trailing?: ReactNode;
}

const PILL_CLASS = "rounded-full px-2 py-0.5 text-[10px] font-semibold tracking-wide uppercase";

/** The urgency notch's text colour, matching the urgency badge of the same level. */
const URGENCY_NOTCH_TEXT: Record<AskUrgency, string> = {
  blocking: badgeBlocking.text,
  high: badgeHigh.text,
  low: badgeLow.text,
  med: badgeMed.text,
};

/**
 * Each colour the header draws inside `NoTooltips` (`components/tooltips.tsx`), the new issue
 * page's, by the role `main`'s colour has, as the ask body's own elements draw theirs: the first
 * line is the quiet words that qualify the question, the state label the page's label chip, and
 * the urgency notch stands on the page's paper in the colour of its level
 * (`PAGE_URGENCY_NOTCH_TEXT`).
 *
 * They stand in this table, not beside `main`'s classes, because `theme/text-on-background.test.ts`
 * pairs each text class with the nearest enclosing ground of the same file across both branches
 * of a ternary: a page colour written beside `main`'s would pair `main`'s words with the page's
 * paper and the page's words with `main`'s card.
 */
const ON_PAGE = {
  notch: pagePaperBg,
  quiet: pageQuietText,
  state: pageLabelChip,
} as const;

/** The urgency notch's words inside `NoTooltips`, matching `AskCard`'s `PAGE_URGENCY_ACCENT` on
 *  the page's paper. */
const PAGE_URGENCY_NOTCH_TEXT: Record<AskUrgency, string> = {
  blocking: pageFailedText,
  high: pageStateText.waiting,
  low: pageQuietText,
  med: "text-page-question",
};

/** Whether an ask draws its urgency notch, which hangs over the top edge of its card's own
 *  frame: that frame must be positioned and leave a row of room above it. A card inside a
 *  decision block draws none - the block's header has the urgency pill. */
function hasUrgencyNotch(ask: Pick<Ask, "urgency">, inBlock: boolean): boolean {
  return !inBlock && (ask.urgency === "blocking" || ask.urgency === "high");
}

/** Whether a card's frame leaves the row of room above it that its urgency notch hangs into: the
 *  open card's (`AskCard`) and each record's (`AskCompletionCard`). In a phone's reading view the
 *  mark stands in the view's strip instead (`AskUrgencyNotch`), so the frame there leaves none. */
export function useNotchRoom(ask: Pick<Ask, "urgency">, inBlock: boolean): boolean {
  const inReadingView = useContext(ReadingViewSlotsContext) !== null;
  return hasUrgencyNotch(ask, inBlock) && !inReadingView;
}

/** The urgency mark a card's frame wears (`hasUrgencyNotch`): the open card's (`AskCard`) and
 *  each record's (`AskCompletionCard`), drawn as a child of the positioned frame it hangs over.
 *  In a phone's reading view it stands in the view's strip beside the title instead
 *  (`StripMark`), so the question starts under the strip whatever the urgency. */
export function AskUrgencyNotch({
  ask,
  inBlock,
}: {
  ask: Pick<Ask, "urgency">;
  inBlock: boolean;
}): ReactNode {
  const tooltips = useTooltips();
  const dense = useContext(ReadingViewSlotsContext) !== null;
  if (!hasUrgencyNotch(ask, inBlock)) return null;
  const urgency = askUrgency(ask.urgency);
  const notchClass = `rounded px-1.5 text-[10px] leading-4 font-semibold tracking-wide uppercase ${tooltips ? `${surfaceBg} ${URGENCY_NOTCH_TEXT[urgency]}` : `${ON_PAGE.notch} ${PAGE_URGENCY_NOTCH_TEXT[urgency]}`}`;
  const notch = (
    <span
      aria-hidden="true"
      className={dense ? notchClass : `absolute -top-2 left-3 ${notchClass}`}
      data-ask-urgency-notch=""
    >
      {ASK_SHARED_WORDS.urgency[urgency].toUpperCase()}
    </span>
  );
  return dense ? <StripMark>{notch}</StripMark> : notch;
}

/** The asker's name, as the one naming rule spells it, and the tooltip the host puts on it. */
interface AskHeaderAsker {
  readonly label: string;
  readonly title: string;
}

/**
 * One ask's header, wherever the ask is drawn: its urgency, who asked, when, the control that
 * copies its `dispatch://` reference, and the label naming where it stands. Where the ask has an
 * anchor, one component draws it at every place (`AskAnchorHeader`): the ask body draws it above
 * its first line, a record's header draws it itself, and a decision block, which stands in the
 * document it quotes, draws none. Every place reads those fields from the same ask, so the ask
 * body's first line, the answered record, the resolved record and a document's decision block
 * cannot disagree about them.
 *
 * Each place keeps its own layout. The ask body's first line holds the kind, who asked and when,
 * then the state label and the copy control, on a line of their own above the question's words,
 * which the host passes as `children` and which take the row's whole width. A record draws its
 * anchor and the host's parts (`children`) above its one line, "Asked … · Answered by …", which
 * the label opens and the copy control ends. A block has no content of its own, and its header is
 * all it draws. The parts that are one place's alone - the first line's kind, the records' own
 * sentences, the block's `Decision`, "Answered by" and `Copied from` - come in through `leading`
 * and `trailing`.
 *
 * The state label is drawn at every place, as text, and its words are one function of where the
 * ask stands (`askStateLabel`): `Open`, `Answered`, and for a resolved ask the word naming how it
 * was resolved. A decision block reads its own attributes, which hold a state and no
 * resolution, and a block whose footer draws a card leaves the label to that card's header, so
 * one block draws one label; a malformed block, whose state cannot be read, draws none.
 * `data-ask-state` carries the state beside `data-ask-urgency`, `data-ask-asker`, `data-ask-at`
 * and `data-ask-copy`: the fields one browser row reads, with the label's own text, to hold the
 * four places to the same values. A field the place does not hold carries no attribute at all.
 *
 * Naming an asker reads the agent registry, which is a query: a header with no asker to name -
 * a decision block in a body of text, which has no ask row at all - is drawn by a surface that
 * need not have one, so only the branch that names one reads it. A block ask the server indexed
 * with no pending author has an empty login and no name to draw, and still says when it was
 * asked.
 */
export function AskHeader(props: AskHeaderProps): ReactNode {
  const { ask, carded = false } = props;
  return ask !== undefined && !carded && (ask.author.kind === "session" || ask.author.id !== "") ? (
    <NamedAskHeader {...props} ask={ask} />
  ) : (
    <DrawnAskHeader {...props} asker={undefined} />
  );
}

function NamedAskHeader(props: AskHeaderProps & { ask: Ask }): ReactNode {
  const agentText = useAgentText();
  const { author } = props.ask;
  // `author` is `label` everywhere but inside `NoTooltips`, where it is the name `AgentName`
  // draws there: a session nothing names is the page's word for an agent, never its short id.
  const label = agentText.author(author);
  return (
    <DrawnAskHeader
      {...props}
      asker={{
        label,
        // A session's tooltip also carries its full id, since the innermost title is the one a
        // browser shows, and an untitled session's name is the short form `session:<8>…` that
        // sessions started in the same minute share.
        title: author.kind === "session" ? `${label} · ${author.id}` : label,
      }}
    />
  );
}

/**
 * The words of an ask's state label, the same wherever the ask is drawn: `Open`, `Answered`, and
 * for a resolved ask the badge naming how it was resolved (`askResolutionBadge`), or `Resolved`
 * where no resolution is known - a decision block's attributes hold none. A state this build
 * does not know reads `Closed`, as a decision block has always drawn it: the ask is no longer
 * open, and the label claims no more than that.
 */
export function askStateLabel(state: string, resolution: AskResolution | undefined): string {
  switch (state) {
    case "open":
      return ASK_LINE_WORDS.state.open;
    case "answered":
      return ASK_LINE_WORDS.state.answered;
    case "resolved":
      return resolution === undefined
        ? ASK_LINE_WORDS.state.resolved
        : askResolutionBadge(resolution);
    default:
      return ASK_LINE_WORDS.state.closed;
  }
}

/**
 * The facts every place draws from the same ask, computed once: the attributes one browser row
 * reads, the copy control, the urgency mark, the state label and the time it was asked. Pure,
 * and the only place that derives the attributes, the copy control, the notch and the state
 * label from `carded`, `inBlock` and the block's own fields - so a change to one place below
 * edits one branch and nothing else.
 */
interface AskHeaderFacts {
  readonly askedAt: ReactNode;
  readonly attributes: Record<string, string>;
  /** The copy control, or nothing where this header draws none, with the class the place puts
   *  on its button (`CopyRefButton`'s own `className`) to stand it where its layout needs it,
   *  and the place's line for a failed copy's words (`useCopyControl`). */
  readonly copy: (className: string, failureIn: Element | null) => ReactNode;
  readonly notch: ReactNode;
  /** Whether this header draws who asked, when, and the copy control: the card below a decision
   *  block draws all three, so the block's own header draws none of them. */
  readonly provenance: boolean;
  /** The state label's words and its attributes, which each place draws in a span of its own
   *  classes, or null where this header draws no label. */
  readonly stateLabel: {
    readonly attributes: Record<string, string>;
    readonly words: string;
  } | null;
  readonly urgencyPill: ReactNode;
}

function askHeaderFacts(
  { ask, block, carded = false, inBlock = false, marks, owner }: AskHeaderProps,
  asker: AskHeaderAsker | undefined
): AskHeaderFacts {
  const reference = ask === undefined ? undefined : itemRoute("ask", ask, owner);
  const urgency = block?.urgency ?? ask?.urgency;
  const state = block?.state ?? ask?.state;
  const provenance = ask !== undefined && !carded;
  const copied = provenance ? reference : undefined;

  const attributes: Record<string, string> = { "data-ask-header": "" };
  if (urgency !== undefined) attributes["data-ask-urgency"] = urgency;
  if (state !== undefined) attributes["data-ask-state"] = state;
  if (provenance && ask !== undefined) attributes["data-ask-at"] = ask.created_at;
  if (asker !== undefined) attributes["data-ask-asker"] = asker.label;
  if (copied !== undefined) attributes["data-ask-copy"] = buildDispatchReference(copied);

  const urgencyPill =
    block === undefined ? null : block.malformed ? (
      <span className={`${PILL_CLASS} ${badgeBlocking.bg} ${badgeBlocking.text}`}>
        {ASK_LINE_WORDS.malformed}
      </span>
    ) : (
      <span
        className={`${PILL_CLASS} ${askBlockPill[block.urgency].bg} ${askBlockPill[block.urgency].text}`}
        data-dispatch-ask-pill={block.urgency}
      >
        {ASK_SHARED_WORDS.urgency[block.urgency]}
      </span>
    );
  const notch = ask === undefined ? null : <AskUrgencyNotch ask={ask} inBlock={inBlock} />;
  // A block reads its own attributes alone, so a later withdrawal never shows on a saved version;
  // every other place reads the ask row, whose resolution names how a resolved ask ended.
  const resolution = block === undefined ? ask?.resolution : undefined;
  const labelAttributes: Record<string, string> = { "data-ask-state-label": "" };
  // The handle the rows that read how an ask ended have always found its badge by.
  if (state === "resolved" && resolution !== undefined) {
    labelAttributes["data-testid"] = "ask-resolution-badge";
  }
  const stateLabel =
    state === undefined || carded || block?.malformed === true
      ? null
      : {
          attributes: { ...labelAttributes, ...marks?.pageChrome },
          words: askStateLabel(state, resolution),
        };

  return {
    askedAt: ask === undefined ? null : <Timestamp at={ask.created_at} />,
    attributes,
    copy: (className, failureIn) =>
      copied === undefined ? null : (
        <CopyRefButton
          className={className}
          copiedMark={true}
          failureIn={failureIn}
          route={copied}
        />
      ),
    notch,
    provenance,
    stateLabel,
    urgencyPill,
  };
}

type PlaceProps = AskHeaderProps & {
  asker: AskHeaderAsker | undefined;
  facts: AskHeaderFacts;
  /** False inside `NoTooltips` (`components/tooltips.tsx`). */
  tooltips: boolean;
};

function DrawnAskHeader(props: AskHeaderProps & { asker: AskHeaderAsker | undefined }): ReactNode {
  const tooltips = useTooltips();
  const facts = askHeaderFacts(props, props.asker);
  if (props.place === "block") {
    return <BlockAskHeader {...props} facts={facts} tooltips={tooltips} />;
  }
  if (props.place === "card") {
    return <CardAskHeader {...props} facts={facts} tooltips={tooltips} />;
  }
  return <RecordAskHeader {...props} facts={facts} tooltips={tooltips} />;
}

/** A decision block's own portalled header, with nothing of its own between the anchor and the
 *  provenance - the editor holds the question. Its layout is chosen by the header's own width
 *  (`@container`), not the viewport's: one block stands in a document's column and in the
 *  Inbox's reading pane, which a reader can narrow to 30% of its two columns at a desktop
 *  width. From 36rem of header (`ask-block-line`, named in `styles.css`'s `@theme`) it is the
 *  one wrapping row it was before it drew a label: the urgency, the block's `Decision`, the
 *  state label, who asked and when, and the copy control stand in one line that never wraps -
 *  the asker's name truncates, with the whole name in its tooltip - and the host's "Answered
 *  by" (`AskBlockCard`) follows on that row where it fits, on the next where it does not. Only
 *  the name gives up width, so a narrower line would cut it to nothing, then draw the time over
 *  the copy control and push the control out of the header. Below 36rem the line gives way to
 *  rows instead, as a phone's does: the urgency, `Decision` and the label, then the copy control
 *  at the end of their row, who asked and when on the next (`order-1`), and "Answered by" on the
 *  row after it (`order-2`). The urgency, `Decision` and the label are one group that takes the
 *  row from a zero basis and wraps in itself, so where even those three and the copy control do
 *  not fit on one line (under about 290 px of header) the label takes a second line of the group
 *  and the copy control stays at the end of the first, rather than wrapping to a line of its
 *  own. The words of a line stand on one baseline, the urgency's 10 px, `Decision`'s and who
 *  asked's 14 px and the label's 12 px alike (`items-baseline`), and the words together are
 *  centred on the copy control beside them: centred one by one, words of three sizes would
 *  stand up to 2 px apart. */
function BlockAskHeader({ ask, asker, facts, leading, tooltips, trailing }: PlaceProps): ReactNode {
  const author = ask?.author;
  // A failed copy's words take the header's last row, under "Answered by" too.
  const { copy, failureLine } = useCopyControl(
    facts,
    "@max-ask-block-line:self-start",
    "basis-full order-last"
  );
  return (
    <header
      className={`@container mb-3 flex flex-wrap items-baseline gap-x-2 gap-y-1 text-sm ${textMutedOnSurfaceMuted}`}
      {...facts.attributes}
    >
      <span className="flex min-w-0 items-center gap-x-2 whitespace-nowrap @max-ask-block-line:contents">
        <span className="flex min-w-0 items-baseline gap-x-2 @max-ask-block-line:contents">
          <span className="flex shrink-0 items-baseline gap-x-2 @max-ask-block-line:flex-1 @max-ask-block-line:flex-wrap @max-ask-block-line:gap-y-1 @max-ask-block-line:self-center">
            {facts.urgencyPill}
            {leading}
            {facts.stateLabel === null ? null : (
              <span
                className={`inline-block rounded-full px-2.5 py-1 text-xs font-medium ${tooltips ? `${badgeLow.bg} ${badgeLow.text}` : ON_PAGE.state}`}
                {...facts.stateLabel.attributes}
              >
                {facts.stateLabel.words}
              </span>
            )}
          </span>
          {!facts.provenance || author === undefined ? null : (
            <span
              className="flex min-w-0 items-baseline gap-x-2 @max-ask-block-line:order-1 @max-ask-block-line:basis-full"
              data-dispatch-ask-asked=""
            >
              {asker === undefined ? (
                <span className="shrink-0">{ASK_RECORD_WORDS.asked}</span>
              ) : (
                <>
                  <TruncatedText className="min-w-0" title={asker.title}>
                    {`${ASK_LINE_WORDS.asked_by} `}
                    <AgentName actor={author} inline />
                  </TruncatedText>
                  <Dot />
                </>
              )}
              <span className="shrink-0">{facts.askedAt}</span>
            </span>
          )}
        </span>
        {copy}
      </span>
      {trailing}
      {failureLine}
    </header>
  );
}

/** The classes of a failed copy's line (`useCopyControl`): as wide as the header at most, its
 *  words breaking anywhere, the reference among them, and out of the layout while empty. */
const FAILURE_LINE = "text-xs whitespace-normal [overflow-wrap:anywhere] empty:hidden";

/**
 * A place's copy control (`copy`, with `className` on its button) and the line it draws a failed
 * copy's words on (`failureLine`), which the place puts on a line of its own under its first
 * line with `place`'s classes; both are nothing where the header draws no copy control. The
 * control draws the words in that line's element once it is on the page (`CopyButton`'s
 * `failureIn`). The words print the whole reference, which does not fit on the first line beside
 * the label and the copy control. The line is empty, and takes no room, until a copy fails; the
 * reference in it stays selectable text (`CopyButton`'s `select-all`). A copy that succeeds is
 * confirmed in the control's own box (`copiedMark`: a check mark, with "Copied" as its status for
 * a screen reader), so a press changes no line of the header and moves none of its parts: a word
 * beside the control would take width from who asked and when, and the header would change its
 * lines while the word shows.
 */
function useCopyControl(
  facts: AskHeaderFacts,
  className: string,
  place: string
): { copy: ReactNode; failureLine: ReactNode } {
  const [failureIn, setFailureIn] = useState<HTMLDivElement | null>(null);
  const copy = facts.copy(className, failureIn);
  return {
    copy,
    failureLine:
      copy === null ? null : (
        <div className={`${FAILURE_LINE} ${place}`} data-ask-copy-failure="" ref={setFailureIn} />
      ),
  };
}

/** What clips the start of a line container's own lines: its left edge, 2 px out so a focus ring
 *  there is still drawn, and nothing on its other three sides. A part that starts one of its
 *  lines draws its separator (`SEPARATOR`) further left than that, so the separator is cut away
 *  and no line starts on a bare dot. Lengths in px, which `e2e/ask-header-reader.ts` reads as
 *  the clip it is. */
const CLIPPED_START = "[clip-path:inset(-64px_-64px_-64px_-2px)]";

/** The dot that separates a part from the part before it, drawn by the later part as its first
 *  child: a 0.25rem box, its dot centred in it, pulled into the 0.75rem gap before the part and
 *  taking no width of its own, so the gap reads "word · word" as a dot between two 0.25rem
 *  spaces did. The gap is one that is gone where the part starts a line - a flex line's
 *  `gap-x-3`, or under 20rem each part's `ml-3` inside a line container pulled 0.75rem left
 *  (`-ml-3`) - so there the dot stands outside the line's start, where the line's container
 *  clips it (`CLIPPED_START`): a line never starts on a dot, and a part that moves to a line of
 *  its own takes its dot with it rather than leaving it at the end of the line above. */
const SEPARATOR = "-ml-2 mr-1 w-1 shrink-0 text-center";

/** The words that can wrap onto a second line inside the first line's end - the asker's name,
 *  and inside `NoTooltips` the time - on lines of their own height, the first of them centred on
 *  the copy control's height (`--copy-box`) as every other part of the line is. */
const WRAPPING_WORDS = "leading-6 my-[calc((var(--copy-box)_-_1.5rem)/2)]";

/** What leads the end, on lines of its own text's height, the first of them centred on the copy
 *  control's height: the room above it is the half of that height its line leaves, and the
 *  room under it is not taken, so who asked and when, where they wrap under the kind, start
 *  beside the copy control's lower half. */
const LEADING_WORDS = "leading-6 mt-[calc((var(--copy-box)_-_1.5rem)/2)]";

/** Each element's classes where something leads the ask body's first line (the kind), by the
 *  element each stands on; the end's own comment in `CardAskHeader` says what the layout is. At
 *  every width of the body each part of the row takes a line of its own, the end first, above
 *  the question's words, and the label and the copy control are drawn over a room as wide as
 *  they are, floated at the right of the end's first line. Under 20rem the kind and who asked
 *  and when flow as words beside that room. From 20rem the kind floats at the left of the first
 *  line, one line tall, and who asked and when are one block between the two floats, no
 *  narrower than the least it takes (`min-w-min`), which moves under them across the header's
 *  width where that least does not fit between them. */
const LED = {
  asked:
    "@max-[20rem]/ask-body:ml-3 @max-[20rem]/ask-body:inline-flex @max-[20rem]/ask-body:max-w-[calc(100%_-_0.75rem)] @max-[20rem]/ask-body:align-top @max-[20rem]/ask-body:whitespace-nowrap @min-[20rem]/ask-body:min-w-min",
  asker: "grow basis-[min-content]",
  end: "relative block basis-full",
  kind: "@max-[20rem]/ask-body:ml-3 @max-[20rem]/ask-body:inline-flex @max-[20rem]/ask-body:align-top @max-[20rem]/ask-body:whitespace-nowrap @min-[20rem]/ask-body:float-left @min-[20rem]/ask-body:mr-3 @min-[20rem]/ask-body:mb-[calc((var(--copy-box)_-_1.5rem)/2)]",
  label: "absolute top-0 right-0",
  left: "flow-root @max-[20rem]/ask-body:-ml-3 @max-[20rem]/ask-body:whitespace-normal @max-[20rem]/ask-body:[clip-path:inset(-64px_-64px_-64px_10px)]",
  name: "@max-[20rem]/ask-body:line-clamp-2",
  nameAndTime: "flex-wrap",
  row: "flex flex-wrap",
} as const;

/** Each element's classes where nothing leads the first line (a decision block's card, whose
 *  frame draws the kind and the question), by the element each stands on; an element it does
 *  not name takes none of its own there. From 32rem of body the end stands alone at the row's
 *  right, as wide as what it holds and at most three quarters of the row, and under 32rem it
 *  takes the row's width from its left. */
const UNLED: Readonly<Partial<Record<keyof typeof LED, string>>> = {
  asker: "@max-[32rem]/ask-body:grow @max-[32rem]/ask-body:basis-[min-content]",
  end: "flex max-w-[75%] items-start justify-end gap-x-1 @max-[32rem]/ask-body:max-w-full @max-[32rem]/ask-body:basis-full @max-[32rem]/ask-body:justify-start",
  left: "flex min-w-0 flex-wrap items-start gap-x-3",
  nameAndTime: "@max-[32rem]/ask-body:flex-wrap",
  row: "flex flex-wrap items-baseline justify-end gap-x-3 @max-[32rem]/ask-body:justify-start",
};

/**
 * The ask body's first line: what the host leads with (`leading`: an approval request's mark and
 * the urgency word a caller asked for beside the kind, the kind's tag in the colour `NodeRow.tsx`'s
 * `RowMargin` draws a question's tag in), then who asked and when, then the state label and the
 * copy control, on a line of their own above the question's words (`children`), which take the
 * row's whole width at every width of the body. In a document's ask block the block's frame draws
 * the question and the kind, so the line holds the rest alone.
 *
 * Outside `NoTooltips` the asker's name is what gives up width first, cut with its tooltip;
 * inside it no title gives back what an ellipsis cut, and a name and an instant are values,
 * which wrap. In a body narrower than 32rem - the comments margin at its default 384 px, the
 * Inbox's drawer, a phone - outside `NoTooltips` the time says its short form ("45m ago",
 * `Timestamp`'s `shortUnder`) with the whole instant in its tooltip, as the long form does: the
 * margin card's 297 px holds the kind, who asked, the label and the copy control on one line
 * with "23h ago", and not with "23 hours ago". Inside it, where no tooltip gives the instant
 * back, the time keeps its long form, a value that wraps. The label and the copy control hold
 * the end of the end's first line at every width, and what does not fit beside them wraps
 * inside the part before them, as the end's own comment below says. The rule reads the body's
 * own box (`@container/ask-body` on the ask body's root), never the window's: at 1440 px the
 * margin's body is about 320 px wide. Who asked and when are one part, narrow and wide
 * (`data-ask-card-asked`): the time never stands apart from who asked. Outside `NoTooltips` the
 * time is held whole and the asker's name gives up the width the time needs, down to its floor,
 * before the time moves under it; inside, the time is a value that breaks anywhere as the name
 * does, and the part's one flex line keeps the two together. Each word of the body's on it, and
 * each dot between two parts, carries the mark of the body's words on its own element
 * (`AskHeaderProps.marks`); the line itself carries none.
 *
 * Every part of the end centres the words of its first line on the height of the copy control's
 * box (`--copy-box`, 32 px on a desktop and the 44 px touch box under 1280 px): the label and the
 * copy control stand on a line that tall, who asked and when take it as their own line's height,
 * and the kind leaves above its words half of what it leaves of that height. So the kind, who
 * asked, the time and the label stand on one baseline beside the box: a 24 px line beside a
 * 32 px box put the label's words 4 px under the name's, 10 px beside a 44 px box. Each dot
 * between two parts belongs to the part after it (`SEPARATOR`), so a part that moves to a line
 * of its own never leaves a bare dot behind it or starts its line with one.
 */
function CardAskHeader({
  agentNames = "live",
  ask,
  asker,
  badge,
  children,
  control,
  facts,
  leading,
  marks,
  tooltips,
}: PlaceProps): ReactNode {
  const agentText = useAgentText();
  const author = ask?.author;
  const session = author?.kind === "session" ? author : undefined;
  const dot = ownPart(marks, <Dot />);
  const separator = <span className={SEPARATOR}>{dot}</span>;
  // Whether something leads the end: the kind, where a document's ask block does not draw it.
  // Only then do who asked and when take a line of their own under the kind where they do not
  // fit beside it (the end's own comment below says how), since where nothing leads, who asked
  // is the end's first part and holds the copy control's line.
  const leads = leading !== null && leading !== undefined;
  const layout = (part: keyof typeof LED) => (leads ? LED[part] : (UNLED[part] ?? ""));
  // The asker's name, cut with its tooltip where one is drawn, and never cut to nothing. It is
  // one line clamped at its end (`line-clamp-1`) rather than a line that never breaks, so beside
  // the kind it asks for no more than its floor (`min-w-4`, a letter or two and the ellipsis) of
  // the line it shares: it is the first part of the end to give up width, and the end and the
  // asker's part wrap only what does not fit beside that floor, rather than squeezing the name's
  // control over the live link beside it. Where who asked and when stand on a line of their own
  // under the kind, it wraps onto a second line before it is cut (`line-clamp-2`), so a name two
  // lines hold stays whole. Inside `NoTooltips`, where no tooltip gives back what an ellipsis
  // cut, it is a value that breaks anywhere instead. Either way its lines are the text's own
  // height and the first of them is centred on the copy control's (`WRAPPING_WORDS`). Each of
  // its lines starts at the start of the line (`text-start`), as every other text of the header
  // does: the host's control is a button, which centres its words, and a name wrapped inside it
  // stood centred under its first line.
  // The asker's part takes no more of the line than its least, and grows to what it holds
  // (`basis-[min-content]`, `max-w-max`) - where something leads at every width, and where
  // nothing does under 32rem - so the time moves under it only where even that least and the
  // time do not fit.
  const askerPart = `max-w-max ${layout("asker")}`;
  const askerName = (name: ReactNode, part = "") =>
    tooltips ? (
      // Not `TruncatedText`: its `truncate` keeps the name on one line that never breaks, which
      // asks the line for the whole name. The clamp draws the same ellipsis as the flex item of
      // the control it stands in.
      <span
        className={`min-w-4 line-clamp-1 whitespace-normal text-start [overflow-wrap:anywhere] ${WRAPPING_WORDS} ${layout("name")} ${part}`}
        data-ask-asker-name=""
        title={asker?.title ?? ASK_LINE_WORDS.asked}
      >
        {name}
      </span>
    ) : (
      <span className={`min-w-0 text-start [overflow-wrap:anywhere] ${WRAPPING_WORDS}`}>
        {name}
      </span>
    );
  // Who asked: a session's name as the host's control where the host hands one (the card's
  // toggle of its copy handles), else the agent alone. The asker's control keeps its name and
  // opens what the host folds behind it; the component's live link sits beside it, outside the
  // control. `whitespace-pre` keeps the space before an attribution suffix, which a flex item
  // would drop; inside `NoTooltips` `whitespace-pre-wrap` keeps it too, and lets the name wrap.
  // Outside `NoTooltips` a session's name stands in a box of its own with no `min-w-0`
  // (`AgentName` draws one on its own root), so the control and the live link keep the least
  // they take, side by side. That root is the copy control's height, and centres the control,
  // the state mark and the live link on it.
  const sessionName = (name: ReactNode) =>
    tooltips ? (
      <span className={`flex min-h-(--copy-box) items-center ${askerPart}`}>{name}</span>
    ) : (
      name
    );
  const named =
    author === undefined
      ? null
      : asker === undefined || control === undefined
        ? askerName(
            asker === undefined ? (
              ownWords(marks, ASK_LINE_WORDS.asked)
            ) : (
              <AskAgent actor={author} agentNames={agentNames} marks={marks} />
            ),
            askerPart
          )
        : session !== undefined && agentNames === "live"
          ? sessionName(
              <AgentName
                actor={session}
                className={`flex min-h-(--copy-box) min-w-0 items-center ${tooltips ? "whitespace-pre" : "whitespace-pre-wrap"}`}
                control={(name) => control(askerName(name))}
                kind="control"
              />
            )
          : sessionName(
              control(
                askerName(
                  session !== undefined ? (
                    authored(marks, agentText.label(session))
                  ) : (
                    <AskAgent actor={author} agentNames={agentNames} marks={marks} />
                  )
                )
              )
            );
  const label = facts.stateLabel;
  const labelled = label !== null || facts.provenance;
  // The copy control, which an ask with no route of its own does not draw (`itemRoute`): the
  // room the label and the copy control are drawn over keeps a box for it only where it is
  // drawn. A failed copy's words take a line of their own (`basis-full`) under the end's lines,
  // over the question's words where the row draws them: the row wraps at every width, and the
  // line is out of the layout while it is empty, so the row's other lines are the ones it draws
  // without them.
  const { copy, failureLine } = useCopyControl(facts, "shrink-0", "mt-1 basis-full");
  return (
    <div className={layout("row")} data-ask-card-row="" {...facts.attributes}>
      {/* The end is two parts: what leads and who asked and when, and the label with the copy
          control, which holds the end of the first line at every width. So the copy control is
          on the line of the kind and who asked wherever the header is drawn, and the label never
          pushes it down. Its gaps are 4 px, 12 px where a dot stands in them, and the label's
          padding 4 px, so a margin card's 297 px holds the whole line with any time its short
          form says in its first year ("45m ago", "23h ago", "1d ago", "1mo ago"). Who asked and
          when are laid out from the least they take (`basis-[min-content]`) and grown to what
          they hold (`max-w-max`): the asker's name gives up width first, down to its floor, and
          only then does the time move under the name. The asker's part has no `min-w-0`: it
          never shrinks below what its name's floor, its control and its live link take, so none
          of them is drawn over another.

          Where something leads, the end is the row's first line at every width of the body
          (`basis-full`), and the question's words stand under it across the row's whole width
          (`AskBody.tsx`), a failed copy's line between the two. The label and the copy control
          are drawn over an empty box at the right of the end's first line, as wide as they are
          (`aria-hidden`, its words drawn by CSS and hidden; the label and the copy control
          `absolute` over it), one line tall, so the line under it is the header's whole width.
          From 20rem the kind floats at the left of the first line, one line tall, and who asked
          and when are one block between the kind and that box, which takes the width they leave
          it. It is no narrower than the least it takes (`min-w-min`), so where that least does
          not fit between them it moves under both, across the header's width, rather than under
          the kind alone beside the label: on a phone's 44 px boxes with "Answered" at 320 px of
          body its least is 104 px and the room 96 px, and under the kind alone the time moved
          under the name, three rows. Under 20rem the end is one line wherever every part fits
          on it with the asker's name whole, and who asked and when move to the line under the
          kind only where they do not: the name then wraps onto a second line before it is
          cut. The kind and who asked and when flow as words do there, each one box that wraps
          whole (`inline-flex`). Each takes the gap before it as a margin, and the line container
          is pulled left by as much and clips there (`-ml-3`), so a box that starts a line starts
          at the header's left edge and its dot is cut away, and the gap after the kind costs the
          kind's line nothing where nothing follows it. The label and the copy control stay on
          the kind's line at every width, and follow who asked and when in the order a screen
          reader reads.

          Where nothing leads (a decision block's card, whose frame draws the kind and the
          question) the end's two parts stand side by side and who asked holds the copy
          control's line: from 32rem of body the end stands alone at the row's right
          (`justify-end`), as wide as what it holds and at most three quarters of the row
          (`max-w-[75%]`), and under 32rem it takes the row's width, the label following who
          asked and when where they fit beside it (`justify-start`).

          20rem is the one width for both, and each side of it is a measure. Under it a phone's
          44 px touch boxes leave a short name no room beside the kind, the label and the copy
          control on the line the asker's name gives up width on: an iPhone 13's Inbox card,
          310 px of body, cut "Planner" to 29 of its 45 px there. The margin card's body, 323 px
          at every window from 1280 px, stands above it, where the desktop's boxes hold the
          whole line. The order a screen reader reads is the page's: the kind, who asked, when,
          the label, the copy control, then the question's words. */}
      <div
        className={`min-w-0 text-xs leading-(--copy-box) ${layout("end")} ${tooltips ? `shrink-0 whitespace-nowrap ${textMutedOnSurface}` : ON_PAGE.quiet}`}
        data-ask-card-end=""
        data-quote-skip=""
      >
        <span className={`${CLIPPED_START} ${layout("left")}`}>
          {leads && labelled ? (
            // The room the label and the copy control take at the right of the end's first line:
            // the same dot, the label's words in the label's own type and padding, and a box of
            // the copy control's width, as wide as what is drawn over it. The control confirms a
            // copy in its own box (`copiedMark`), so a press changes none of it. Its words are
            // CSS's, so it holds no text of its own to read or to find.
            <span
              aria-hidden="true"
              className="invisible float-right ml-1 flex h-(--copy-box) items-center gap-x-1"
            >
              {label === null ? null : (
                <>
                  <span className="before:content-['·']" />
                  <span
                    className="px-1 font-medium before:content-[attr(data-label)]"
                    data-label={label.words}
                  />
                </>
              )}
              {copy === null ? null : <span className="w-(--copy-box)" />}
            </span>
          ) : null}
          {leads ? (
            <span className={`flex flex-wrap items-center gap-x-1 ${LEADING_WORDS} ${LED.kind}`}>
              {leading}
            </span>
          ) : null}
          {!facts.provenance || ask === undefined ? null : (
            <span
              className={`flex min-w-0 items-start ${tooltips ? "max-w-max grow basis-[min-content]" : ""} ${layout("asked")}`}
              data-ask-card-asked=""
            >
              {leads ? separator : null}
              {/* Outside `NoTooltips` the asker's name and the time stand centred on each other:
                  where the name wraps onto two lines, on a line of its own under the kind, the
                  time stands beside both lines, as `main`'s card draws it (`e2e/inbox.e2e.ts`'s
                  "an ask card's time stays with its author"). On one line both are the copy
                  control's height, so the two alignments draw the same. Inside it the time is a
                  value that wraps, so each stands at the top of its own first line. */}
              <span
                className={`flex min-w-0 grow gap-x-3 ${CLIPPED_START} ${tooltips ? `items-center ${layout("nameAndTime")}` : "items-start"}`}
              >
                {named}
                {/* The time and the dot before it go together: where the time moves under the
                    asker's name, its dot stays out of the line it starts. Under 32rem of body it
                    says its short form, with the whole instant in its tooltip as in its long
                    form; inside `NoTooltips` it is a value that wraps. */}
                <span className={`flex items-start ${tooltips ? "shrink-0" : "min-w-0"}`}>
                  {separator}
                  {tooltips ? (
                    <Timestamp at={ask.created_at} className="shrink-0" shortUnder="ask-body" />
                  ) : (
                    <Timestamp at={ask.created_at} className={WRAPPING_WORDS} />
                  )}
                </span>
              </span>
            </span>
          )}
        </span>
        {!labelled ? null : (
          <span className={`flex shrink-0 items-center gap-x-1 ${layout("label")}`}>
            {label === null ? null : (
              <>
                {dot}
                <span
                  className={`inline-block shrink-0 rounded-full px-1 text-xs leading-5 font-medium ${tooltips ? `${badgeLow.bg} ${badgeLow.text}` : ON_PAGE.state}`}
                  {...label.attributes}
                >
                  {label.words}
                </span>
              </>
            )}
            {copy}
          </span>
        )}
      </div>
      {badge == null ? null : (
        <div
          className="flex basis-full justify-end @max-[32rem]/ask-body:justify-start empty:hidden"
          data-quote-skip=""
        >
          {badge}
        </div>
      )}
      {failureLine}
      {children}
    </div>
  );
}

/** The dot between two parts of a record's sentence ("alice · Asked …", "… · Answered by …"),
 *  held to the words on both sides of it by no-break spaces: the sentence wraps as text does,
 *  at any other space, and so never starts or ends a line on a bare dot. Inside the document's
 *  editor, which is editable content, WebKit breaks a line at a no-break space as it does at a
 *  space, and the decision block's record started and ended lines on the dot there; its
 *  `-webkit-nbsp-mode: normal` keeps the spaces unbreakable. No other engine reads that
 *  property, and none breaks at a no-break space. */
export const RECORD_DOT = <span className="[-webkit-nbsp-mode:normal]">{"\u00a0·\u00a0"}</span>;

/** The answered and resolved records (`AskCompletionCard`): one sentence of provenance, in the
 *  tone of the record it stands in (`lineTone`), with the copy control at the end of its first
 *  line. The sentence wraps as text does, in a box of its own beside the control, so the control
 *  stays on the label's line at every width rather than following the time onto whichever line
 *  the time wraps to; its dots stay with the words beside them (`RECORD_DOT`). */
function RecordAskHeader({
  agentNames = "live",
  ask,
  asker,
  children,
  facts,
  inBlock = false,
  labelTone = `${badgeLow.bg} ${badgeLow.text}`,
  lineTone = textMutedOnSurface,
  palette = "main",
  place,
  trailing,
}: PlaceProps): ReactNode {
  const author = ask?.author;
  // A failed copy's words take a line of their own under the record's sentence.
  const { copy, failureLine } = useCopyControl(facts, "shrink-0", "mt-1");
  return (
    <div {...facts.attributes}>
      {facts.notch}
      {ask === undefined ? null : (
        <AskAnchorHeader
          ask={ask}
          inBlock={inBlock}
          palette={palette}
          tone={place === "answered" ? "success" : "surface"}
        />
      )}
      {children}
      <div className={`mt-2 flex items-start gap-x-1.5 text-xs ${lineTone}`} data-ask-record-row="">
        <span className="min-w-0 [&>[data-ask-state-label]]:mr-1.5">
          {facts.stateLabel === null ? null : (
            <span
              className={`inline-block rounded-full px-2.5 py-1 text-xs font-medium ${labelTone}`}
              {...facts.stateLabel.attributes}
            >
              {facts.stateLabel.words}
            </span>
          )}
          {!facts.provenance || author === undefined ? null : (
            <>
              {asker === undefined ? null : (
                <>
                  <AskAgent actor={author} agentNames={agentNames} inline />
                  {RECORD_DOT}
                </>
              )}
              {`${ASK_RECORD_WORDS.asked} `}
              {facts.askedAt}
            </>
          )}
          {trailing}
        </span>
        {copy}
      </div>
      {failureLine}
    </div>
  );
}
