import { type MutationKey, useQuery } from "@tanstack/react-query";
import {
  type ReactNode,
  type RefObject,
  useCallback,
  useContext,
  useEffect,
  useId,
  useMemo,
  useRef,
  useState,
} from "react";
import { isText } from "../../api/artifact-version";
import { api } from "../../api/client";
import { whoAmIQuery } from "../../api/queries";
import type { AskApproval, InboxRow } from "../../api/types";
import { LoadingSkeleton } from "../../components/LoadingSkeleton";
import { useSending } from "../../hooks/useSending";
import { borderDefault } from "../../theme/shell-classes";
import { versionsNewestFirst } from "../artifacts/ArtifactHeader";
import { type AskAnswered, getAskThread } from "../ask-body/ask-writes";
import { ApprovalChip } from "../doc/ApprovalChip";
import { CHANGED_BLOCK_CLASS } from "../doc/change-marks";
import { documentPlace } from "../doc/document-define";
import { liveTextQueryOptions, ownerAsksQueryOptions } from "../doc/ProofDocument";
import { putTheBoxAt } from "../doc/readers-place";
import { scrollElementToTop } from "../doc/scroll-block";
import { type ServedAsk, servedAskOfBlock } from "../doc/typed-block-drawing";
import { VersionView } from "../doc/VersionView";
import { MarkdownBody } from "../refs/MarkdownBody";
import { textSourceOf } from "../refs/text-references";
import { quoteInto, useQuoteTargetRef } from "../threads/quote-reply";
import { useThreadOrder } from "../threads/thread-order";
import {
  RequestAwaits,
  requestDocumentsApproved,
  useRequestDocuments,
} from "./ApprovalRequestReview";
import { AskCard } from "./AskCard";
import { AskThread, askUploadOwner } from "./AskThread";
import { isDecisionAsk } from "./ask-decision";
import { InboxOpenContext, type InboxOpenTiming, useInboxOpenResult } from "./inbox-open-timing";
import { type InboxListRow, rowId } from "./list-row";
import {
  artifactQueryOptions,
  DocumentPane,
  PaneFrame,
  useSettledOnDocument,
} from "./PaneDocument";
import { holdSection, type SectionHold } from "./pane-placement";
import { ReadingPaneHead } from "./ReadingPaneHead";
import { ReadingViewSlotsContext } from "./reading-view-slots";
import { ThreadPane } from "./ThreadPane";
import { useAskThreadRead } from "./useAskThreadRead";

/** What the selected question is, which is what the column shows. */
type PaneSubject =
  | { kind: "approval"; approval: AskApproval; artifactId: string }
  | { kind: "decision"; artifactId: string; blockId: string }
  | { kind: "card" };

/** An approval request is about its document's latest version; a question written as a decision
 *  block is about the document it sits in. An anchored question, and a question in no document,
 *  are the card the Inbox has always drawn. */
function subjectOf(ask: InboxRow): PaneSubject {
  if (ask.kind === "approval" && ask.approval !== undefined) {
    return { approval: ask.approval, artifactId: ask.approval.artifact_id, kind: "approval" };
  }
  if (isDecisionAsk(ask)) {
    return { artifactId: ask.block_artifact.id, blockId: ask.block_id, kind: "decision" };
  }
  return { kind: "card" };
}

export interface ReadingPaneProps {
  /** The reader's own answer landed; the list selects the next row. */
  onAnswered: AskAnswered;
  openTiming?: InboxOpenTiming | undefined;
  /** The selected row: an open ask, or a thread of the reader's own. */
  row: InboxListRow;
  viewer: string | undefined;
}

/** What every flow's head is given; each adds the controls that are its own. */
interface PaneFlowProps {
  ask: InboxRow;
  onAnswered: AskAnswered;
  viewer: string | undefined;
}

/** The question's own card, which the column draws for a question in no document and for one
 *  whose document it could not open. One card per question: the card holds the answer the
 *  reader gave in it, so the next question selected is a card of its own rather than this one
 *  showing that answer. Its hand-on, and the answer or decline it sent, are the Inbox's writes,
 *  by ask, so the card drawn for the question again shows any of them still out or refused. */
function QuestionCard({ ask, onAnswered }: Pick<PaneFlowProps, "ask" | "onAnswered">): ReactNode {
  return (
    <AskCard
      ask={ask}
      initialThread={{ ask, ...ask.thread }}
      key={ask.id}
      onAnswered={onAnswered}
      variant="full"
    />
  );
}

/** An anchored question, and a question in no document: the card the Inbox has always drawn,
 *  under the head's own controls. */
function CardBody({ ask, onAnswered, viewer }: PaneFlowProps): ReactNode {
  return (
    <PaneFrame
      head={
        <ReadingPaneHead
          artifact={undefined}
          ask={ask}
          key={ask.id}
          onAnswered={onAnswered}
          onNextChange={undefined}
          onSkipToAnswer={undefined}
          sectionBlockId={undefined}
          viewer={viewer}
        />
      }
    >
      <QuestionCard ask={ask} onAnswered={onAnswered} />
    </PaneFrame>
  );
}

/** Whether the version drawn in `content` carries blocks marked as changed. The marks are drawn
 *  into the editor after the headless engine warms, and `changeMarksAgainst` marks nothing for
 *  an engine that never warmed or refused the baseline, so "Next change" is offered for what is
 *  drawn rather than for a baseline that merely loaded. The column keeps one watch on the frame
 *  it draws into: another question replaces the blocks under it, which is a change like any
 *  other and is read the same way. */
function useMarkedBlocks(content: RefObject<HTMLDivElement | null>): boolean {
  const [marked, setMarked] = useState(false);
  useEffect(() => {
    const drawn = content.current;
    if (drawn === null) {
      return;
    }
    const read = () => setMarked(drawn.querySelector(`.${CHANGED_BLOCK_CLASS}`) !== null);
    read();
    // A decoration lands either as a class on a block already drawn or with the blocks the
    // editor draws when it mounts, so both are watched.
    const watching = new MutationObserver(read);
    watching.observe(drawn, {
      attributeFilter: ["class"],
      attributes: true,
      childList: true,
      subtree: true,
    });
    return () => watching.disconnect();
  }, [content]);
  return marked;
}

/** The replies on an approval request's own ask and the box a reply is written in, which the
 *  column draws under the request's question through the inline thread every ask card draws
 *  (`AskThread`), from the same read of the ask's thread (`useAskThreadRead`), in the reader's
 *  own order. The read is the row's own, seeded as the card the column falls back to seeds it
 *  (`QuestionCard`), so drawing it asks the server for nothing; once it reads the ask settled, it
 *  is the ask the thread stands under, as a card's is. The reply box stands while the ask is
 *  open too, since nothing else the column draws posts to the thread (`repliesWhileOpen`). No
 *  reply is marked read here, as none is by the Inbox's other cards.
 *
 *  It stands above the version the reader reads. One box for each request, so the next
 *  request's replies are a box of their own, and where the column stands is the placement's to
 *  say. */
export function ApprovalExchange({ ask }: { ask: InboxRow }): ReactNode {
  const thread = useAskThreadRead({
    ask,
    getAskThread,
    initialThread: { ask, ...ask.thread },
  });
  const [order] = useThreadOrder();
  const threadAsk = thread.data?.ask;
  const current = threadAsk !== undefined && threadAsk.state !== "open" ? threadAsk : ask;
  const exchangeId = useId();
  const quoteKey = useMemo<MutationKey>(
    () => ["ask-reply-quote", current.id, exchangeId],
    [current.id, exchangeId]
  );
  const { sending } = useSending(["ask-reply", current.id]);
  const quoteRef = useQuoteTargetRef(
    sending ? null : { quote: (blocks) => quoteInto(quoteKey, blocks) }
  );
  return (
    // `flow-root`, so a margin inside the box stays inside it rather than collapsing out through
    // its top.
    <div className={`mb-3 flow-root border-b pb-3 ${borderDefault}`}>
      <AskThread
        ask={current}
        embedded
        order={order}
        owner={ask.document}
        quote={{ key: quoteKey, ref: quoteRef }}
        repliesWhileOpen
        thread={thread}
        uploadOwner={askUploadOwner(current, ask.document)}
      />
    </div>
  );
}

/**
 * The box under an approval's question and the replies on its ask, held to the tallest it has
 * drawn, so nothing above a reader's place in the column moves while a read of what it draws is
 * out (point 6 of "Layout", `web/src/AGENTS.md`). The box draws its loading skeleton, then the
 * document's own loading line, then the document, and each is shorter than another on some
 * document: a reader at the foot of a long question was pulled up at every step. Its
 * `data-approval-held` attribute names it: the unit and browser rows find it by that.
 *
 * The box holds one block, what it draws. The observer watches that block, whose height is what
 * the box draws without its floor, so no floor is cleared to be measured. A floor raised to what
 * the block draws changes no size, since the box already stands that tall, so it is written at
 * once, inside the notification: nothing can lay out a shorter box, nor clamp the column's scroll
 * to one, before it lands. A floor lowered - only after a width the reader set - shrinks the box,
 * which can take the column's scrollbar away and widen the watched block; written inside the
 * notification, that change can end the browser's observer loop with an error on the window, so
 * it is written on the next frame, and a newer reading of the block replaces it. The floor is
 * measured rather than named, so no height is written down twice. It holds at one width: a width
 * the reader sets reflows the block freely, and the floor starts again from what the block draws
 * there. It holds for one request (`per`), and the next request starts afresh: a later version of
 * the same document that draws shorter than the one before it leaves blank space under it until
 * the reader opens another request, which is the cost of never pulling a reader up while a read
 * they cannot see is out.
 *
 * The observer starts when the box mounts and stops when it unmounts or `per` changes, through
 * the box's own ref, so a box that mounts late - after a document read that failed is read again
 * - is held as one that mounted first is.
 */
function FloorHeld({ children, per }: { children: ReactNode; per: string }): ReactNode {
  // biome-ignore lint/correctness/useExhaustiveDependencies: `per` is what starts the floor afresh, and the ref reads nothing of it.
  const hold = useCallback(
    (box: HTMLDivElement | null) => {
      const drawn = box?.firstElementChild;
      if (box === null || drawn === null || drawn === undefined) {
        return;
      }
      /** The tallest the block has drawn at its present width. */
      let held = 0;
      /** The floor written on the box. */
      let written = 0;
      let width = 0;
      let lowering = 0;
      const write = (floor: number) => {
        written = floor;
        box.style.minHeight = `${floor}px`;
      };
      const watching = new ResizeObserver(() => {
        const size = drawn.getBoundingClientRect();
        if (size.width !== width) {
          width = size.width;
          held = 0;
        }
        held = Math.max(held, size.height);
        cancelAnimationFrame(lowering);
        if (held >= written) {
          write(held);
        } else {
          const floor = held;
          lowering = requestAnimationFrame(() => write(floor));
        }
      });
      watching.observe(drawn);
      return () => {
        cancelAnimationFrame(lowering);
        watching.disconnect();
        box.style.minHeight = "";
      };
    },
    [per]
  );
  return (
    <div className="min-w-0" data-approval-held="" ref={hold}>
      <div>{children}</div>
    </div>
  );
}

/** An approval request: the document's latest version - the version Approve approves - with
 *  every word changed since the last approval marked, and "Next change" stepping the marks;
 *  above it the request's own question, and under the question the replies on its ask with the
 *  box a reply is written in (`ApprovalExchange`). */
function ApprovalBody({
  approval,
  artifactId,
  ask,
  onAnswered,
  viewer,
}: PaneFlowProps & { approval: AskApproval; artifactId: string }): ReactNode {
  const scroller = useRef<HTMLElement>(null);
  const content = useRef<HTMLDivElement>(null);
  /** Where "Next change" stands in the marked blocks, and the question it stands in: another
   *  question is read from its first marked block, not from where the last one was left. */
  const nextChangeAt = useRef({ askId: ask.id, at: 0 });
  /** This column's hold while the request opens, and the one thing that decides its write. The
   *  write is a placement for an opened item, so it is the reader's to end like every other:
   *  the request's own question is drawn from the first frame, and the column stands there
   *  while the document settles and its artifact and version are read, which is long enough
   *  for a reader to scroll in. No `drawing()` is ever called on it, so neither of its clocks
   *  starts: it holds until the reader presses, scrolls, touches or types in the column, or
   *  until the write below lets it go. */
  const hold = useRef<SectionHold | undefined>(undefined);
  const settled = useSettledOnDocument(artifactId);
  const approvedVersion = approval.approved?.version;

  const user = useQuery(whoAmIQuery()).data;
  // A phone's reading view has a strip of one line and puts the head's controls under More, so
  // the item draws the request's state itself, where it wraps.
  const onPhone = useContext(ReadingViewSlotsContext) !== null;
  const artifactQuery = useQuery({ ...artifactQueryOptions(artifactId), enabled: settled });
  // The version the request is marked against: the document's last approval by any person, read
  // under the document page's own version key, as today's card reads it (`EarlierApproval`).
  const baselineQuery = useQuery({
    enabled: settled && approvedVersion !== undefined,
    queryFn: () => {
      if (approvedVersion === undefined) {
        throw new Error("A baseline read needs the approved version.");
      }
      return api.getArtifactVersion(artifactId, approvedVersion);
    },
    queryKey: ["artifact", artifactId, "version", approvedVersion],
  });

  const artifact = artifactQuery.data;
  const documents = useRequestDocuments(approval, artifact !== undefined);
  // The baseline the version is marked against, as the answer carried it: Go's reading where it
  // sent one, and the stored text itself where it did not - a pod of the build before this one,
  // or a version whose text is empty, for which the server builds no tree. The marks are drawn
  // from whichever of the two arrived (`changeMarksAgainst`), so a rolling deploy leaves the
  // approver reading an unmarked document for no longer than it takes to answer.
  const baselineText = isText(baselineQuery.data) ? baselineQuery.data : undefined;
  const changeBaseline =
    baselineText === undefined
      ? undefined
      : { markdown: baselineText.markdown, tree: baselineText.markdown_tree };
  const latestVersion =
    artifact === undefined ? undefined : versionsNewestFirst(artifact.versions)[0]?.number;
  // A document the column cannot read, and a request on a document that holds no version to
  // show, both fall back to the card.
  const failed = artifactQuery.isError || (artifact !== undefined && latestVersion === undefined);
  // The version the column draws, read under the key `VersionView` reads it by: both readers
  // share the one cache entry, so naming it here costs the page no second request, and the
  // answer tells the column when the text it shows has landed.
  const versionQuery = useQuery({
    enabled: settled && latestVersion !== undefined,
    queryFn: () => {
      if (latestVersion === undefined) {
        throw new Error("A version read needs the latest version.");
      }
      return api.getArtifactVersion(artifactId, latestVersion);
    },
    queryKey: ["artifact", artifactId, "version", latestVersion],
  });
  // The server's read of the ask each block of the version shows, read as the document page reads
  // it (`ProofDocument`'s `servedAsk`), under its keys: the asks of the document's owner, and then
  // what the live text answers for the block in its asks. A version this build writes keeps an
  // answered block's state, and who answered it and when, but not the words or the options
  // chosen: the server holds those on the ask alone, so the block's card reads them from here.
  // Both reads wait for the version and start only where it holds an ask block, by the test the
  // server makes of a text before it reads its asks (docs.holdsAskOpener): whether it holds
  // `:ask{`, which every ask block's opener holds from its fence's last colon on and the opener
  // of a plan task, `:::plan_task{`, does not. `VersionView` reads the server's read only for an
  // ask block of that version.
  const issueKey = artifact?.issue_key ?? null;
  const readsAsks =
    settled &&
    artifact !== undefined &&
    isText(versionQuery.data) &&
    versionQuery.data.markdown.includes(":ask{");
  const asksQuery = useQuery({
    ...ownerAsksQueryOptions(artifactId, issueKey),
    enabled: readsAsks,
  });
  const liveTextQuery = useQuery({ ...liveTextQueryOptions(artifactId), enabled: readsAsks });
  const servedAsk = (blockId: string): ServedAsk | undefined =>
    servedAskOfBlock(asksQuery.data ?? [], liveTextQuery.data, artifactId, blockId);
  /** The request the column has read a version for, which is what the start of the column is
   *  written for: the one scroller outlives the row, so a second request on a document opens
   *  where the first one was left unless the column is sent back. The write waits for the
   *  version's text, so a request whose version has not been read yet writes nothing at all;
   *  where the body under the question is still a skeleton because another of its reads - the
   *  signed-in person, or the approval's own baseline - has not landed, the write lands under
   *  the question all the same. A version the column could not read, and a document it could
   *  not read, each hold no text and write nothing, which leaves the reader where they were. */
  const opened = isText(versionQuery.data) ? ask.id : undefined;
  // One hold for each request, which is what `[ask.id]` is here for: the reader who moved this
  // column has moved it for the request they moved it in, and the next request is placed.
  // biome-ignore lint/correctness/useExhaustiveDependencies: the request is what this effect is of; the hold it arms reads only the scroller's ref.
  useEffect(() => {
    const column = scroller.current;
    if (column === null) {
      return;
    }
    const held = holdSection(column);
    hold.current = held;
    return () => {
      held.release();
      hold.current = undefined;
    };
  }, [ask.id]);
  useEffect(() => {
    const column = scroller.current;
    const held = hold.current;
    if (opened === undefined || column === null || held?.writes() !== true) {
      return;
    }
    // Keyed on the request and not on the version number: a later version of the same request
    // is a redraw of what the column already holds, drawn from its own start, so it is left
    // alone and a reader reading one is not pulled back up.
    //
    // The start is written straight rather than through `scrollElementToTop`: that one measures
    // the move against the drawn rects, and where nothing is laid out every rect is zero and
    // the move computes to nothing. It goes through `putTheBoxAt` all the same, so the write is
    // recorded as the page's own place-keeping and no landing correction watching this column
    // reads it as the reader (`readers-place.ts`).
    putTheBoxAt(column, 0);
    // Once for each request, and the hold is what says so: let go here, it answers no to every
    // later pass of this request - a new version of the document, or a read that failed and
    // recovered - and the next request the reader opens arms a hold of its own.
    held.release();
  }, [opened]);

  const marked = useMarkedBlocks(content);

  const askId = ask.id;
  /** The next block the version marks as changed, wrapping at the end of the document. */
  const nextChange = useCallback(() => {
    const column = scroller.current;
    const drawn = content.current;
    if (column === null || drawn === null) {
      return;
    }
    if (nextChangeAt.current.askId !== askId) {
      nextChangeAt.current = { askId, at: 0 };
    }
    const found = drawn.querySelectorAll(`.${CHANGED_BLOCK_CLASS}`);
    const block = found[nextChangeAt.current.at % found.length];
    if (block === undefined) {
      return;
    }
    nextChangeAt.current = { askId, at: (nextChangeAt.current.at + 1) % found.length };
    scrollElementToTop(block, column);
  }, [askId]);

  const body = (): ReactNode => {
    // The card the column falls back to draws the whole question itself, and the question
    // belongs on screen once: a block above that card would say it twice.
    if (failed) {
      return <QuestionCard ask={ask} onAnswered={onAnswered} />;
    }
    /** The question the request itself asks, which is the requester's own words about the
     *  document below it. `AskCard`'s renderer draws it, so a message with a list or a link
     *  reads as it was written, and a rule tells it from the document's first paragraph. */
    const question = (
      <div
        className={`mb-3 border-b pb-3 ${borderDefault}`}
        data-inbox-approval-question={ask.id}
        data-testid="pane-approval-question"
      >
        <MarkdownBody
          markdown={ask.question}
          source={textSourceOf("ask", ask.id, ask.issue_key)}
          surface="approval-ask-question"
          tree={ask.question_tree}
        />
      </div>
    );
    /** Whether the document below the question is still opening: every read `VersionView` needs
     *  has to have landed before the column can draw it. The version's own text is not among
     *  them: the view draws its own line while that read is out, and holding the skeleton for it
     *  instead would tie the pane to the read's retries, which hung this pane's own unit rows. */
    const opening =
      !settled ||
      artifact === undefined ||
      user === undefined ||
      latestVersion === undefined ||
      (approvedVersion !== undefined && baselineQuery.isPending);
    // The question stands while the skeleton does: it is the pane's alone to draw, and waits
    // on none of the document's reads. So do the replies under it, which the row carries. On a
    // phone the request's state comes with the document, under the replies. Below them stands
    // one box, `FloorHeld`: what it draws changes as the reads land, and it never grows shorter
    // for that while the reader is on the request.
    return (
      <>
        {question}
        <ApprovalExchange ask={ask} key={ask.id} />
        <FloorHeld per={ask.id}>
          {opening ? (
            <LoadingSkeleton label={`Opening ${approval.name}`} />
          ) : (
            <>
              {onPhone ? (
                <div className="mb-3 flex flex-wrap empty:hidden">
                  {documents.length === 1 || requestDocumentsApproved(documents) ? (
                    <ApprovalChip artifact={artifact} size="compact" />
                  ) : (
                    <RequestAwaits documents={documents} />
                  )}
                </div>
              ) : null}
              <VersionView
                artifactId={artifact.id}
                // The pane names no asker over a stored version, so it passes no ask rows. Each
                // block's answer is the server's read of its ask (`servedAsk`).
                asks={[]}
                changeBaseline={changeBaseline}
                createdAt={
                  (artifact.versions ?? []).find((version) => version.number === latestVersion)
                    ?.created_at
                }
                definePlace={documentPlace(artifact)}
                highlight={undefined}
                issueKey={artifact.issue_key}
                keyScope="inbox"
                owner={
                  artifact.issue_key === null
                    ? { project: artifact.project, slug: artifact.slug }
                    : undefined
                }
                servedAsk={servedAsk}
                version={latestVersion}
              />
            </>
          )}
        </FloorHeld>
      </>
    );
  };

  return (
    <PaneFrame
      content={content}
      head={
        <ReadingPaneHead
          artifact={artifact}
          ask={ask}
          key={ask.id}
          onAnswered={onAnswered}
          onNextChange={marked ? nextChange : undefined}
          onSkipToAnswer={undefined}
          sectionBlockId={undefined}
          viewer={viewer}
        />
      }
      scroller={scroller}
    >
      {body()}
    </PaneFrame>
  );
}

/** A question written as a decision block: the live document, drawn by the document page's own
 *  component in its pane surface, scrolled so that the heading of the question's section sits
 *  at the top of the column, with a bar marking the section down to the block. */
function DecisionBody({
  artifactId,
  ask,
  blockId,
  onAnswered,
  viewer,
}: PaneFlowProps & { artifactId: string; blockId: string }): ReactNode {
  return (
    <DocumentPane
      anchoredThread={undefined}
      artifactId={artifactId}
      blockId={blockId}
      fallback={<QuestionCard ask={ask} onAnswered={onAnswered} />}
      head={(document) => (
        <ReadingPaneHead
          artifact={document.artifact}
          ask={ask}
          key={ask.id}
          onAnswered={onAnswered}
          onNextChange={undefined}
          onSkipToAnswer={document.showsDocument ? document.skipToBlock : undefined}
          sectionBlockId={document.sectionBlockId}
          viewer={viewer}
        />
      )}
      issueKey={ask.issue_key}
      item={ask.id}
      loadingName={ask.approval?.name ?? ask.document?.name ?? "the document"}
      onAskAnswered={onAnswered}
    />
  );
}

/**
 * The Inbox's reading column: what the selected row is, where it is answered.
 *
 * A question is one of three flows, each with only its own reads and its own effects under the
 * one head: a question written as a decision block (`DecisionBody`), an approval request
 * (`ApprovalBody`), and a question in no document (`CardBody`), which is what a question whose
 * document could not be opened falls back to as well — the column never shows the document
 * page's rebuild or repair prompts. A Reply or an Agent row is one of four thread bodies
 * (`ThreadPane.tsx`), which fall back the same way.
 *
 * Each flow keys its head by the ask, so the next question selected is drawn under a head of its
 * own. The head holds no write: the Inbox holds each snooze and each Assign to me, by ask, and
 * the head shows its own ask's (`useAskSnoozeWrites`, `AskAssignWritesProvider`).
 */
export function ReadingPane({ onAnswered, openTiming, row, viewer }: ReadingPaneProps): ReactNode {
  useInboxOpenResult(openTiming, row.kind === "ask" ? row.ask : undefined, rowId(row), "ask");
  if (row.kind === "thread") {
    return (
      <InboxOpenContext value={openTiming}>
        <ThreadPane thread={row.thread} />
      </InboxOpenContext>
    );
  }
  const ask = row.ask;
  const subject = subjectOf(ask);
  const flow = { ask, onAnswered, viewer };
  if (subject.kind === "approval") {
    return <ApprovalBody {...flow} approval={subject.approval} artifactId={subject.artifactId} />;
  }
  if (subject.kind === "decision") {
    return <DecisionBody {...flow} artifactId={subject.artifactId} blockId={subject.blockId} />;
  }
  return <CardBody {...flow} />;
}
