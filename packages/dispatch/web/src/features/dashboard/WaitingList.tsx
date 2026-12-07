import { type FocusEvent, type ReactNode, useMemo } from "react";

import { primarySpec } from "../../api/issue-cache";
import type { DecisionEntry, DisplayTree, IssueAskRow, IssueDetails } from "../../api/types";
import { pageHairBorder } from "../../theme/classes";
import {
  pageInkText,
  pageLineBorder,
  pageMutedText,
  pageQuietText,
} from "../../theme/shell-classes";
import {
  cardPaths,
  fromEntry,
  textBelowHeading,
  withStatementTexts,
} from "../decision-card/adapters";
import { decisionDocumentId } from "../decision-card/change-anchor";
import {
  type CardPalette,
  DecisionCard,
  type DecisionCardProps,
} from "../decision-card/DecisionCard";
import { WritableDecisionCard } from "../decision-card/WritableDecisionCard";
import { ApprovalChip } from "../doc/ApprovalChip";
import { decisionHeading, useDecisionHeadingWords } from "../issue/decision-heading";
import { useSetFocusedNode } from "../issue-page/focused-node";
import { DETAILS_ATTRIBUTE } from "../issue-page/margin-slot";
import { authorText, pageChrome } from "../issue-page/page-structure";
import {
  DASHBOARD_WORDS,
  EMPTY_STATE_LINES,
  NODE_STATE_WORDS,
  PRESET_NAMES,
} from "../issue-page/page-words";
import { RowText } from "../issue-page/RowText";
import { buildDispatchReference } from "../refs/routes";
import { textSourceOf } from "../refs/text-references";
import { DashboardAskBody } from "./DashboardAskBody";
import { textMarks } from "./row-text";
import { ThreadItem } from "./ThreadItem";
import type { DashboardNames } from "./useDashboardNames";
import type { WaitingItem } from "./useWaitingItems";

/** The page Dashboard is drawn on: today's issue page, as its first tab, or the new page, as its
 *  opening view. */
export type DashboardPage = "today" | "new";

/** The palette the ask body and the decision card draw in on each page: the new page's own
 *  colours on the new page (dispatch://INFRA-3940 R13), and on today's page the classes they
 *  always drew there. */
const PALETTES: Readonly<Record<DashboardPage, CardPalette>> = { new: "page", today: "main" };

/** How many items the list draws at a time (R4). */
export const WAITING_STEP = 5;

/** A question or an approval request, by the ask body, answered in place (`DashboardAskBody`),
 *  in the page's palette on the new page. On the new page, the focus going inside the item sets
 *  the page's focused node to the ask, so Details draws that ask's facts where it draws a focused
 *  node's (dispatch://INFRA-5702/spec#b-r-reads); today's page draws no Details panel. */
function AskItem({
  ask,
  issueKey,
  page,
}: {
  ask: IssueAskRow;
  issueKey: string;
  page: DashboardPage;
}): ReactNode {
  const setFocusedNode = useSetFocusedNode();
  const body = <DashboardAskBody ask={ask} palette={PALETTES[page]} />;
  if (page === "today") return body;
  // The ask as the page's focused node reads it: the ask by its own id, its address, its words,
  // who asked it and how it stands, which is open for every ask the list holds.
  const focus = () =>
    setFocusedNode({
      author: ask.author,
      id: ask.id,
      item: { id: ask.id, kind: "ask" },
      reference: buildDispatchReference({ id: ask.id, key: issueKey, kind: "ask" }),
      source: textSourceOf("ask", ask.id, issueKey),
      state: NODE_STATE_WORDS.ask.open,
      text: ask.question,
      ...(ask.question_tree === undefined ? {} : { tree: ask.question_tree }),
      type: "ask",
    });
  // The focus leaving the item hands the page back to the issue itself, as the outline does
  // (`IssueTree.tsx`'s `useReleaseFocus`), unless it went to Details, where the reader reads the
  // ask's facts, or stays inside the item.
  const release = (event: FocusEvent<HTMLDivElement>) => {
    const to = event.relatedTarget;
    if (to instanceof Node && event.currentTarget.contains(to)) return;
    if (to instanceof Element && to.closest(`[${DETAILS_ATTRIBUTE}]`) !== null) return;
    setFocusedNode(undefined);
  };
  return (
    // biome-ignore lint/a11y/noStaticElementInteractions: this observes focus bubbling from the ask body's own controls to publish the page's focused node for Details; the wrapper itself is not interactive.
    <div onBlur={release} onFocus={focus}>
      {body}
    </div>
  );
}

/** An approval a newer version made stale, by the one approval control, in the page's words:
 *  the document by the page's word for it, the version approved and the newer one, and Approve
 *  and Request changes (R5). */
function StaleItem({
  document,
  issue,
}: {
  document: Extract<WaitingItem, { kind: "stale" }>["document"];
  issue: IssueDetails;
}): ReactNode {
  return (
    <div className="flex flex-wrap items-center gap-2">
      <span className={`text-sm font-medium ${pageInkText}`} {...pageChrome}>
        {document.id === issue.primary_artifact_id ? PRESET_NAMES.spec : PRESET_NAMES.verification}
      </span>
      {/* The one approval control draws its own words, not the page's: a hosted control, marked
          as the margin's own cards are (`IssueMargin.tsx`), and `contents` keeps the chip this
          line's item. */}
      <div className="contents" {...authorText}>
        <ApprovalChip artifact={document} variant="header" />
      </div>
    </div>
  );
}

/** A decision to review, by the decision card with its author line and level word on (R5), its
 *  text and heading drawn by `RowText`, in the palette of the page it is drawn on. A statement
 *  it shaped is drawn by the words the batched name read gives it, so the card reads no
 *  statement of its own (R8). */
function DecisionItem({
  decision,
  issue,
  names,
  palette,
}: {
  decision: DecisionEntry;
  issue: IssueDetails;
  names: DashboardNames;
  palette: CardPalette;
}): ReactNode {
  const documentId = decisionDocumentId(issue, decision);
  const source = textSourceOf("artifact", documentId, issue.key);
  const { reads, tree: headingTree, words: name } = useDecisionHeadingWords(decision, source);
  const shown = useMemo(
    () =>
      withStatementTexts(fromEntry(decision), (reference) => ({
        text: names.excerptOf(reference),
      })),
    [decision, names]
  );
  const props: DecisionCardProps = {
    authorLine: true,
    decision: shown,
    heading: {
      node: (
        <RowText
          markdown={decisionHeading(decision)}
          source={source}
          tabStops
          tree={headingWords(headingTree)}
        />
      ),
      words: name,
    },
    marks: textMarks,
    palette,
    paths: cardPaths(issue.key, primarySpec(issue)),
    renderText: (text) => {
      // The card draws the decision's heading above the text, so neither the text's own heading
      // nor the plain block that names it is drawn again, as the margin leaves them out
      // (`textBelowHeading`).
      const body = textBelowHeading(text, decision.question === null ? shown.heading : undefined);
      return <RowText markdown={body.markdown} source={source} tabStops tree={body.tree} />;
    },
  };
  return (
    <>
      {reads}
      {documentId === undefined || issue.closed_at !== null ? (
        <DecisionCard {...props} />
      ) : (
        <WritableDecisionCard
          {...props}
          documentId={documentId}
          issueKey={issue.key}
          model={decision}
        />
      )}
    </>
  );
}

/** The reading of a decision's heading as the card's own heading element draws it: the card's
 *  heading is the one heading the reader's tools name, so a heading block of the reading is drawn
 *  as a paragraph of its words, as the heading parsed from its words is (`decisionHeading`). */
function headingWords(tree: DisplayTree | undefined): DisplayTree | undefined {
  const content = tree?.content;
  if (tree === undefined || !Array.isArray(content)) return tree;
  return {
    ...tree,
    content: (content as DisplayTree[]).map((node) => {
      if (node.type !== "heading") return node;
      const { attrs: _level, ...words } = node;
      return { ...words, type: "paragraph" };
    }),
  };
}

function ItemBody({
  issue,
  item,
  names,
  page,
  viewer,
}: {
  issue: IssueDetails;
  item: WaitingItem;
  names: DashboardNames;
  page: DashboardPage;
  viewer: string | undefined;
}): ReactNode {
  switch (item.kind) {
    case "question":
    case "approval":
      return <AskItem ask={item.ask} issueKey={issue.key} page={page} />;
    case "stale":
      return <StaleItem document={item.document} issue={issue} />;
    case "decision":
      return (
        <DecisionItem
          decision={item.decision}
          issue={issue}
          names={names}
          palette={PALETTES[page]}
        />
      );
    case "thread":
      return (
        <ThreadItem
          closed={issue.closed_at !== null}
          issueKey={issue.key}
          palette={PALETTES[page]}
          row={item.row}
          viewer={viewer}
        />
      );
  }
}

/**
 * Dashboard's second part, first and largest (dispatch://INFRA-5702/spec#b-r-waiting): what waits
 * on the reader under its count, which is the number of items. It draws five items at a time,
 * newest first, each whole and acted on in place, with a control that says how many are left and
 * draws the next five; where nothing waits, one line of the page's words says so. Until the reads
 * the items come from have answered, it draws neither a count nor a line.
 */
export function WaitingList({
  drawn,
  issue,
  items,
  names,
  onMore,
  page,
  viewer,
}: {
  drawn: number;
  /** The issue, once its read has answered. */
  issue: IssueDetails | undefined;
  /** R4's items, newest first, once the reads they come from have answered. */
  items: readonly WaitingItem[] | undefined;
  names: DashboardNames;
  onMore: () => void;
  /** The page the list is drawn on. */
  page: DashboardPage;
  viewer: string | undefined;
}): ReactNode {
  const shown = items?.slice(0, drawn) ?? [];
  const left = (items?.length ?? 0) - shown.length;
  return (
    <section aria-label={DASHBOARD_WORDS.parts.waiting} className="space-y-3">
      <div className="flex items-baseline gap-3">
        {items === undefined ? null : (
          <p
            className={`text-3xl leading-none font-semibold tabular-nums ${pageInkText}`}
            data-testid="dashboard-waiting-count"
            {...{ elementtiming: "issue-page-content" }}
            {...authorText}
          >
            {items.length}
          </p>
        )}
        <h2 className={`text-base font-semibold ${pageInkText}`} {...pageChrome}>
          {DASHBOARD_WORDS.parts.waiting}
        </h2>
      </div>
      {items === undefined || issue === undefined ? null : items.length === 0 ? (
        <p className={`text-sm ${pageMutedText}`} {...pageChrome}>
          {EMPTY_STATE_LINES.dashboard}
        </p>
      ) : (
        <ol className="space-y-3">
          {shown.map((item) => (
            <li
              className={`rounded-xl border p-3 ${pageHairBorder}`}
              data-testid={`dashboard-item-${item.kind}-${item.id}`}
              key={`${item.kind}-${item.id}`}
            >
              <ItemBody issue={issue} item={item} names={names} page={page} viewer={viewer} />
            </li>
          ))}
        </ol>
      )}
      {left > 0 ? (
        <button
          className={`rounded-lg border px-3 py-1 text-sm font-medium ${pageLineBorder} ${pageMutedText}`}
          onClick={onMore}
          type="button"
          {...pageChrome}
        >
          {DASHBOARD_WORDS.next_five}
          <span className={pageQuietText}>
            {" · "}
            <span {...authorText}>{left}</span>
            {` ${DASHBOARD_WORDS.left}`}
          </span>
        </button>
      ) : null}
    </section>
  );
}
