import type { MutationKey } from "@tanstack/react-query";
import { Fragment, type ReactNode, useContext, useId, useMemo, useState } from "react";

import type { DeclineAskInput, WriteBounds } from "../../api/client";
import type {
  AnswerAskInput,
  Ask,
  AskRead,
  AskUrgency,
  Comment,
  CreateCommentInput,
  OpenAskOwner,
} from "../../api/types";
import { QueryError } from "../../components/QueryError";
import { useTooltips } from "../../components/tooltips";
import { useSending } from "../../hooks/useSending";
import { compareTimestamps } from "../../lib/timestamps";
import { askUrgencyAccent, pageHairBorder, pagePaperBg } from "../../theme/classes";
import { card } from "../../theme/shell-classes";
import { AskBody, answerTakesQuote } from "../ask-body/AskBody";
import { AskEditHistory, type AskFrame } from "../ask-body/AskCompletionCard";
import { ASK_CARD_WORDS, ASK_SHARED_WORDS } from "../ask-body/ask-body-words";
import { markdownText } from "../ask-body/ask-text";
import {
  type AskAnswered,
  answerAsk,
  createReply,
  declineAsk,
  getAskThread,
  rewriteAsk,
} from "../ask-body/ask-writes";
import { ReferencedBy, ReferencedByToggle } from "../refs/ReferencedBy";
import { buildDispatchReference, type DocumentOwner, itemRoute } from "../refs/routes";
import { quoteInto, useQuoteTargetRef } from "../threads/quote-reply";
import { composerFirst } from "../threads/thread-layout";
import { useThreadOrder } from "../threads/thread-order";
import { askRepliesOwner, useMarkThreadRead } from "../threads/useMarkThreadRead";
import { AskThread, askUploadOwner } from "./AskThread";
import { AskThreadDisclosure } from "./AskThreadDisclosure";
import type { OwnedAsk } from "./ask-name";
import { askUrgency } from "./ask-urgency";
import { INBOX_NOT_REFRESHED } from "./inbox-read-back";
import { ReadingViewSlotsContext } from "./reading-view-slots";
import { useAskAnswerForm } from "./useAskAnswerForm";

export interface AskCardProps {
  artifactSlug?: string;
  ask: OwnedAsk;
  /** The project document that owns an ask whose read lacks `document` (only Inbox rows carry
   *  it), so the card can still name the ask's `dispatch://` reference. */
  owner?: DocumentOwner;
  thread?: "inline" | "collapsed";
  /** `compact` (the margin, a decision block and the Conversation) takes tighter padding
   *  (`px-3 pt-3 pb-3` against `px-4 pt-4 pb-4`). Nothing else depends on the variant: the
   *  answer box stands in place in both. */
  variant?: "compact" | "full";
  /** `card` (the default) draws the card: frame, urgency accent, the question, and the link to
   *  a block ask's document. `block` is the card hosted inside its own decision block
   *  (`features/doc/AskBlockCard.tsx`): the block shell already draws the frame and accent, the
   *  editor shows the question, the block names its kind, and the block is the link's target,
   *  so the card renders only what the block lacks — who asked and when, the exchange, and the
   *  composer or the record. */
  frame?: AskFrame;
  answerAsk?: (id: string, input: AnswerAskInput, bounds: WriteBounds) => Promise<Ask>;
  declineAsk?: (id: string, input: DeclineAskInput, bounds: WriteBounds) => Promise<Ask>;
  /** Reply-thread fetch/write seams for tests; default to the real API. */
  getAskThread?: (id: string) => Promise<AskRead>;
  /** Data the Inbox response already hydrated for the first card render. */
  initialThread?: AskRead;
  /** Timestamp of the Inbox snapshot that supplied initialThread. */
  initialThreadUpdatedAt?: number;
  createReply?: (
    issueKey: string,
    input: CreateCommentInput,
    bounds: WriteBounds
  ) => Promise<Comment>;
  /** Whether an approval ask's label also links its document and version. Default `true`: the
   *  Inbox, the drawer and the Conversation name it. The margin passes `false` — the reader is
   *  already on that document, so the link would point at the page under it. */
  documentLink?: boolean;
  /** Called once the server has recorded the reader's answer from this card. */
  onAnswered?: AskAnswered;
  /** `change` opens the seeded form when the viewer may replace the current answer. */
  mode?: "answer" | "change";
  /** The pressed row's one chance to give its focus to the form opened in `change` mode. */
  takeInitialChangeFocus?: () => boolean;
  /** Marks the ask's thread read through the shared thread read mark (`useMarkThreadRead`) once
   *  its newest write (the newest reply, or an answer given after every reply) has been on
   *  screen. Set only on the ask's own pages - its Conversation turn, its margin card, its
   *  decision block - so the Inbox, its drawer and the Answers page start no unread-set reads. */
  markRead?: boolean;
  /** The ids of the ask's replies the reader has not read, from a host that holds the fact
   *  itself: the Inbox, whose row carries the thread's read mark. Without it the card reads the
   *  set from the mark it makes under `markRead`, and a card that does neither folds by count
   *  alone. An unread reply is never folded away (`threads/thread-layout.ts`). */
  unread?: ReadonlySet<string>;
  /** The reply a deep link named: the Conversation marks that reply and opens the card's
   *  collapsed thread over it. No other surface lands on a reply. */
  currentReplyId?: string;
  /** What the ask's thread is on, which each reply's head names (`ThreadOn`): passed only by the
   *  Inbox's thread body, which draws the thread inline. Every other surface names nothing. */
  threadOn?: OpenAskOwner | null;
}

/** The card's urgency accent inside `NoTooltips`, in the new issue page's colours: blocking
 *  the failed red, high the waiting orange, med the questions' blue, low the hairline grey. */
const PAGE_URGENCY_ACCENT: Record<AskUrgency, string> = {
  blocking: "border-l-page-failed",
  high: "border-l-page-waiting",
  low: "border-l-page-hair",
  med: "border-l-page-question",
};

/**
 * One ask on every surface: the ask body (`ask-body/AskBody.tsx`), which draws the ask's
 * question, options and answer parts, its split button and its settled record, and the ask's one
 * header on their first line (`ask-body/AskHeader.tsx`), inside the card's own frame. The card
 * holds what its surfaces alone draw - the urgency accent, the edit history, the references and
 * the ask's thread - and draws each above the body or below it, never between its parts: the
 * thread above it where the reader's thread order puts the answer box at the foot (Oldest first),
 * else below it. The urgency is the card's coloured edge alone, and its name for a screen reader:
 * no label on the card repeats it, in a phone's reading view either. It also holds the form that
 * holds the ask's state (`useAskAnswerForm`), which reads the ask's thread.
 */
export function AskCard({
  artifactSlug,
  ask,
  owner,
  thread = "inline",
  variant = "full",
  frame = "card",
  answerAsk: answer = answerAsk,
  createReply: reply = createReply,
  declineAsk: decline = declineAsk,
  getAskThread: getThread = getAskThread,
  initialThread,
  initialThreadUpdatedAt,
  documentLink = true,
  onAnswered,
  mode = "answer",
  takeInitialChangeFocus,
  markRead = false,
  unread,
  currentReplyId,
  threadOn,
}: AskCardProps): ReactNode {
  const form = useAskAnswerForm({
    answer,
    ask,
    createReply: reply,
    getAskThread: getThread,
    initialThread,
    initialThreadUpdatedAt,
    initiallyChanging: mode === "change",
    onAnswered,
    takeInitialChangeFocus,
  });
  const { completed, displayedAsk, edits, questionReads, threadQuery } = form;
  const [referencesOpen, setReferencesOpen] = useState(false);
  // One page can host the same ask twice (a decision block and the margin sheet), so the
  // panel each control names is this instance's.
  const referencesPanelId = useId();
  const inBlock = frame === "block";
  /** The project document this ask belongs to: the one it was asked on, else the one the host
   *  is showing it under. It names the ask's own reference, the replies' references, and where
   *  a file dropped into the box goes. `document` is the Inbox row's: the ask read carries no
   *  owner, so the fresher `displayedAsk` cannot name it and this card's own row is where it
   *  is read. */
  const askOwner = ask.document ?? owner;
  const reference = itemRoute("ask", displayedAsk, askOwner);
  const uploadOwner = askUploadOwner(displayedAsk, askOwner);
  const tooltips = useTooltips();
  const urgency = askUrgency(displayedAsk.urgency);
  // In a phone's reading view the card starts its question 8 px under its top edge, under the
  // view's strip.
  const dense = useContext(ReadingViewSlotsContext) !== null;
  // The card's element, which says whether an Inbox row stands around it (`tabIndex` below).
  const [article, setArticle] = useState<HTMLElement | null>(null);
  // The thread's own "still open?" wording must track the post-answer ask, not the possibly
  // stale prop passed to this instance: `completed` renders before an invalidated `ask` prop
  // round-trips down from the parent.
  const currentAsk = completed ?? displayedAsk;
  // The count comes from `displayedAsk`, never from `completed`: answering an ask does not move
  // a backlink count, and the answer response is the one ask shape that carries no count.
  const referencedByCount = displayedAsk.referenced_by_count ?? 0;
  // The thread's newest write the card shows, which the shared thread read mark watches and
  // reads through: the newest reply, unless the record's answer came after it (an answer is a
  // write like a reply).
  const newestReply = (threadQuery.data?.replies ?? []).at(-1);
  const recordedAnswer = completed?.state === "answered" ? completed.answer : null;
  const answerIsNewest =
    recordedAnswer !== null &&
    (newestReply === undefined || compareTimestamps(recordedAnswer.at, newestReply.created_at) > 0);
  // The mark the card makes, and with it which of the replies on screen are still unread: an
  // unread reply is never folded away. A card that marks nothing read reads nothing, so it takes
  // what its host passes, and folds by count alone where the host passes none.
  const threadRead = useMarkThreadRead({
    enabled: markRead,
    newestShownAt: answerIsNewest ? recordedAnswer?.at : newestReply?.created_at,
    owner: askRepliesOwner(displayedAsk),
    threadId: displayedAsk.id,
    writes: threadQuery.data?.replies ?? undefined,
  });
  const markNewest = threadRead.ref;
  const unreadReplies = unread ?? threadRead.unread;
  // The one order every thread reads in, the reader's own (`threads/thread-order.ts`): it places
  // the replies, this card's options and answer box, and the thread's reply composer. Where the
  // box goes is the layout's own rule, which this card reads rather than works out again.
  const [threadOrder] = useThreadOrder();
  const answerFirst = composerFirst(threadOrder);
  const referencedByNode =
    reference === undefined || referencedByCount === 0 ? null : (
      <div className="mt-3">
        <ReferencedByToggle
          controls={referencesPanelId}
          count={referencedByCount}
          expanded={referencesOpen}
          onToggle={() => setReferencesOpen((open) => !open)}
        />
        {referencesOpen ? (
          <ReferencedBy
            className="mt-2"
            reference={buildDispatchReference(reference)}
            toggle={{ id: referencesPanelId }}
          />
        ) : null}
      </div>
    );
  // Quote reply (`threads/quote-reply.ts`). An open ask's thread quotes into the body's answer box
  // while the box takes a quote (`answerTakesQuote`); an answered or resolved ask quotes into the
  // reply box of its thread (`AskReplyComposer`), from its record and its replies, while a reply
  // is not out. Each box is named for this card alone, since the margin can draw another card of
  // the same ask beside it, and a decision block's card offers no Quote reply.
  const cardInstance = useId();
  const answerQuoteKey = useMemo<MutationKey>(
    () => ["ask-answer-quote", displayedAsk.id, cardInstance],
    [cardInstance, displayedAsk.id]
  );
  const replyQuoteKey = useMemo<MutationKey>(
    () => ["ask-reply-quote", displayedAsk.id, cardInstance],
    [cardInstance, displayedAsk.id]
  );
  const { sending: replySending } = useSending(["ask-reply", displayedAsk.id]);
  const openThreadQuoteRef = useQuoteTargetRef(
    answerTakesQuote(form, frame) ? { quote: (blocks) => quoteInto(answerQuoteKey, blocks) } : null
  );
  const answeredQuoteRef = useQuoteTargetRef(
    completed !== null && !inBlock && !replySending
      ? { quote: (blocks) => quoteInto(replyQuoteKey, blocks) }
      : null
  );
  const threadQuote = {
    key: replyQuoteKey,
    ref: completed === null ? openThreadQuoteRef : answeredQuoteRef,
  };
  // The two mounts share no spread, because the composer census reads each mount's address
  // props as they are written here (`__tests__/composer-census`).
  // jscpd:ignore-start: the composer census reads each mount's props as they are written
  const threadNode =
    thread === "collapsed" ? (
      <AskThreadDisclosure
        ask={currentAsk}
        createReply={reply}
        currentReplyId={currentReplyId}
        embedded={completed === null}
        markNewest={answerIsNewest ? undefined : markNewest}
        order={threadOrder}
        owner={askOwner}
        quote={threadQuote}
        thread={threadQuery}
        unread={unreadReplies}
        uploadOwner={uploadOwner}
      />
    ) : (
      <AskThread
        ask={currentAsk}
        createReply={reply}
        currentReplyId={currentReplyId}
        embedded={completed === null}
        markNewest={answerIsNewest ? undefined : markNewest}
        order={threadOrder}
        owner={askOwner}
        quote={threadQuote}
        thread={threadQuery}
        threadOn={threadOn}
        unread={unreadReplies}
        uploadOwner={uploadOwner}
      />
    );
  // jscpd:ignore-end
  const body = (
    <AskBody
      agentNames="live"
      artifactSlug={artifactSlug}
      ask={ask}
      decline={decline}
      documentLink={documentLink}
      form={form}
      frame={frame}
      kindWords={false}
      markRecord={answerIsNewest ? markNewest : undefined}
      onAnswered={onAnswered}
      owner={askOwner}
      quote={{ answer: answerQuoteKey, record: answeredQuoteRef }}
      renderText={markdownText}
      rewrite={rewriteAsk}
    />
  );
  const readNotice =
    form.unsettled === undefined ? null : (
      <QueryError message={`${INBOX_NOT_REFRESHED} ${form.unsettled}.`} />
    );

  // A settled ask's record, then its references and its thread under it.
  if (completed !== null) {
    return (
      <>
        {questionReads}
        {body}
        {readNotice}
        {referencedByNode}
        {threadNode}
      </>
    );
  }

  // The thread, and the body that holds the form that answers the ask with the way out of it,
  // each as one keyed block, so the card moves them past each other when the order changes (below).
  const threadBlock = <Fragment key="thread">{threadNode}</Fragment>;
  const answerBlock = (
    <Fragment key="answer">
      {body}
      {readNotice}
      {/* A rewrite is an edit of the ask, which its badge already marks. */}
      {displayedAsk.rewrite?.state === "rewritten" ? null : (
        <AskEditHistory ask={displayedAsk} edits={edits} renderText={markdownText} />
      )}
      {referencedByNode}
    </Fragment>
  );

  return (
    <article
      aria-label={`${ASK_CARD_WORDS.urgency} ${ASK_SHARED_WORDS.urgency[urgency]}`}
      className={
        inBlock
          ? "relative mt-3"
          : `relative rounded-xl border-l-4 shadow-sm ${variant === "compact" ? "px-3 pt-3 pb-3" : dense ? "px-3 pt-2 pb-3" : "px-4 pt-4 pb-4"} ${tooltips ? `${card} ${askUrgencyAccent[urgency]}` : `${pageHairBorder} ${pagePaperBg} ${PAGE_URGENCY_ACCENT[urgency]}`}`
      }
      // The one handle on a card as a whole, carrying the question the card draws: a page-level
      // key that must not fire while the reader is answering an ask (the issue page's priority
      // digits, beside this card's own options) matches the bare attribute, and the Inbox's
      // answer keys find the selected question's own card by its value (`answerHand` in
      // `Inbox.tsx`). Neither asks for a test id.
      data-ask-card={displayedAsk.id}
      data-testid={`ask-${displayedAsk.id}`}
      ref={setArticle}
      // The card in hand (`AskBody`'s keys): a press on its own text, not on a control, gives the
      // card itself the focus, so its Enter puts the cursor in the answer box
      // (`askCardLeadKeys`). Out of the Tab order: its controls are the stops. Inside an Inbox
      // row the press is the row's, which is the Inbox's own hand (`cardHand` in `Inbox.tsx`).
      tabIndex={article !== null && article.closest("[data-inbox-row]") === null ? -1 : undefined}
    >
      {questionReads}
      {/* The options and the answer box sit on the side of the thread the order puts its reply
          box: before the thread in Newest first, after it in Oldest first. The two blocks
          are one keyed list, so a change of order moves the thread to the other side of the
          answer block rather than drawing it again: its fold stays as the reader left it. */}
      {answerFirst ? [answerBlock, threadBlock] : [threadBlock, answerBlock]}
    </article>
  );
}
