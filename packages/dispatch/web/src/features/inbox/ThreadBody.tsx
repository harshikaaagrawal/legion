/**
 * A thread of the Inbox, drawn whole.
 *
 * One element for the four shapes a Reply or an Agent row comes in — a comment thread, an issue
 * message conversation, an ask's thread, and a one-off message to an agent session — read when it
 * is shown, every message rendered whole with `MarkdownBody`, laid out by the one order-and-
 * collapse rule (`threads/thread-layout.ts`), each message the reader has not read marked
 * **New**, and ending in the composer of the thread's own page, so a reply sent from here goes
 * where one sent there goes. The reading pane draws it - beside the list from 1280 px, in place
 * of the list below - the drawer's card draws it, and inside a document it is drawn in the slot
 * under the block it is anchored to (`ThreadPane.tsx`).
 *
 * What is unread is the row's own answer, never a count this module works out: a Reply row
 * carries the thread's read mark (`read_through`) and an Agent row the ids of its unread replies.
 * Nothing here marks anything read.
 */

import { inboxThreadRow } from "@legion/contracts/dispatch-api-constants";
import { DISPATCH_TIMING_GET_ROUTES } from "@legion/contracts/dispatch-api-limits";
import { useQuery } from "@tanstack/react-query";
import { type ReactNode, useEffect, useRef, useState } from "react";

import { api } from "../../api/client";
import { agentMessagesQuery, issueQuery } from "../../api/queries";
import type {
  Actor,
  CommentWithTrees,
  DisplayTree,
  MessageRead,
  MessageWithTrees,
  MyReplyAgentRow,
  MyReplyRow,
  MyReplyThreadRow,
  OpenAskOwner,
} from "../../api/types";
import { LoadingSkeleton } from "../../components/LoadingSkeleton";
import { useSending } from "../../hooks/useSending";
import { compareTimestamps } from "../../lib/timestamps";
import {
  badgePrimary,
  quoteAccentBorder,
  quoteBodyText,
  textMutedOnCanvas,
  textPrimaryOnSurfaceMuted,
} from "../../theme/classes";
import {
  borderDefault,
  dangerText,
  linkHoverText,
  linkText,
  surfaceMutedBg,
  textMutedOnSurfaceMuted,
} from "../../theme/shell-classes";
import { AgentMessageComposer } from "../agents/AgentMessageComposer";
import { withdrawnFromSession } from "../agents/attempts";
import { agentReplyTo, newestAttempt } from "../agents/exchange-delivery";
import { useMarkShownRepliesRead } from "../agents/unread";
import { type ComposerOwner, commentListKey } from "../conversation/composer-model";
import { rootOf } from "../conversation/conversation-model";
import { deliveryMode, noDeliveryLine } from "../conversation/delivery";
import { KeptReplyToDeleted } from "../conversation/KeptDraftOffers";
import { MentionComposer } from "../conversation/MentionComposer";
import { placeInView } from "../doc/readers-place";
import { useProjectArtifact } from "../document/useProjectArtifact";
import { AgentName } from "../refs/AgentName";
import { agentsQuery } from "../refs/agent-registry";
import { PostBody } from "../refs/PostBody";
import { EditedMark } from "../refs/PostMarks";
import { buildAgentLivePath } from "../refs/page-routes";
import { type PostDeletion, postDeletion } from "../refs/post-marks";
import { Timestamp } from "../refs/Timestamp";
import { textSourceOf } from "../refs/text-references";
import { WorkspaceLink } from "../refs/WorkspaceLink";
import { type DwellRef, useDwell } from "../shell/useDwell";
import { EarlierReplies } from "../threads/EarlierReplies";
import { quoteInto } from "../threads/quote-reply";
import { QuotableText } from "../threads/SelectedWordsBar";
import { threadLayout, unreadWrites } from "../threads/thread-layout";
import { useThreadOrder } from "../threads/thread-order";
import { type RepliesOwner, useMarkThreadRead } from "../threads/useMarkThreadRead";
import { AskCard } from "./AskCard";
import { useInboxAskRead, useInboxOpenRead, useInboxOpenResult } from "./inbox-open-timing";
import { INBOX_THREAD_SEND } from "./inbox-row";
import { threadOwner } from "./list-row";
import { ThreadOn } from "./ThreadOn";

/** One message of a thread, whatever route it was read from. A flattened view model, so the two
 *  marks a corrected post carries are read into it rather than from the row. */
interface ThreadTurn {
  readonly id: string;
  readonly author: Actor;
  readonly body: string;
  readonly created_at: string;
  /** Which record the turn is, so its body is drawn as that record's own text: the comment or
   *  the issue message the route it was read from answered with. */
  readonly kind: "comment" | "message";
  /** The issue that record is on; null for a direct message. */
  readonly issue: string | null;
  /** The post's deletion, null for one nobody deleted. */
  readonly deleted: PostDeletion | null;
  /** When the post's author last replaced its body; null for one nobody edited. */
  readonly edited: string | null;
  /** The reading Go sent with `body`, which the turn draws rather than parsing the markdown
   *  again (`MarkdownBody`). */
  readonly tree?: DisplayTree;
  /** Drawn under the body: an Agent reply the session took as a turn of its live conversation
   *  says so there. */
  readonly note?: ReactNode;
}

/** The text a thread in a document is anchored to, which a card and the pane's fall-back show in
 *  place of the document itself. */
function ThreadQuote({ thread }: { thread: MyReplyRow }): ReactNode {
  if (thread.kind === "agent") return null;
  const quote = thread.anchor?.quote;
  if (quote === undefined || quote === "") return null;
  return (
    <blockquote
      className={`mt-2 border-l-2 pl-2 text-sm ${quoteAccentBorder} ${quoteBodyText}`}
      data-inbox-thread-quote=""
    >
      {/* The document's own words, as they are: the reading list's `anchor-quote`. */}
      {quote}
    </blockquote>
  );
}

function ThreadTurnView({
  first,
  threadOn,
  turn,
  unread,
}: {
  /** Whether this is the first unread message of the thread, which the pane opens scrolled to. */
  first?: boolean;
  /** What the thread is on, named in the head between the author and the time (`ThreadOn`). */
  threadOn: OpenAskOwner | null;
  turn: ThreadTurn;
  unread: boolean;
}): ReactNode {
  return (
    <div
      className={`rounded-lg p-2 text-sm ${surfaceMutedBg}`}
      data-inbox-thread-first-unread={first === true ? "" : undefined}
      data-inbox-thread-turn={turn.id}
      data-inbox-thread-unread={unread ? "" : undefined}
    >
      <p className={`mb-1 flex flex-wrap items-center gap-x-2 text-xs ${textMutedOnSurfaceMuted}`}>
        <span>
          <AgentName actor={turn.author} inline />
          <ThreadOn owner={threadOn} /> · <Timestamp at={turn.created_at} />
          <EditedMark at={turn.edited} deleted={turn.deleted} />
        </span>
        {unread ? (
          <span
            className={`rounded-full px-1.5 py-0.5 text-[10px] font-semibold uppercase ${badgePrimary.bg} ${badgePrimary.text}`}
          >
            New
          </span>
        ) : null}
      </p>
      <div className={textPrimaryOnSurfaceMuted}>
        <PostBody
          deleted={turn.deleted}
          markdown={turn.body}
          source={textSourceOf(turn.kind, turn.id, turn.issue)}
          surface="inbox-thread-turn"
          tree={turn.tree}
        />
      </div>
      {turn.note}
    </div>
  );
}

/**
 * The thread as it is drawn: the root, the replies in the reader's order with the oldest read
 * ones folded behind **Show N earlier replies**, and the composer at the end of that order, next
 * to the newest message. `threadLayout` is the only rule here; this draws what it answers.
 */
function ThreadTurns({
  composer,
  markNewest,
  openAtFirstUnread,
  replies,
  root,
  threadId,
  threadOn,
  unread,
}: {
  composer: ReactNode;
  /** The read mark's watch, placed on the thread's newest message: once that message has been
   *  on screen long enough (`useDwell`), the thread is read. */
  markNewest: DwellRef;
  /** Whether the thread scrolls its first unread message into view when it opens, which the
   *  reading pane's own thread body and its fall-backs do under **Oldest first**, and which a
   *  thread drawn inside a document the pane has placed and a card never do. */
  openAtFirstUnread: boolean;
  /** The thread's replies, oldest first. */
  replies: readonly ThreadTurn[];
  root: ThreadTurn | undefined;
  threadId: string;
  /** What the thread is on, which each message's head names: its issue or project document
   *  (`threadOwner`), or null for an Agent row's, which is on neither. */
  threadOn: OpenAskOwner | null;
  unread: ReadonlySet<string>;
}): ReactNode {
  const [order] = useThreadOrder();
  const [showEarlier, setShowEarlier] = useState(false);
  const firstUnread = useRef<HTMLDivElement>(null);
  const { composerFirst, folded, shown } = threadLayout({
    collapse: true,
    order,
    replies,
    unread,
  });
  // The thread opens where the reader left off: under Oldest first its first unread message is
  // at the top of the column, since everything above it has been read. Newest first already puts
  // the newest message first, so it opens where it stands. The order the thread opened in
  // decides this. An order picked while the thread is open reorders it where it stands and
  // scrolls nothing.
  const openedIn = useRef({ order, threadId });
  if (openedIn.current.threadId !== threadId) openedIn.current = { order, threadId };
  const openAt = openAtFirstUnread && openedIn.current.order === "oldest" ? threadId : undefined;
  useEffect(() => {
    if (openAt === undefined) return;
    const unreadFrom = firstUnread.current;
    if (unreadFrom !== null) placeInView(unreadFrom, { block: "start" });
  }, [openAt]);
  /** The first message of the thread, in drawn order, that the reader has not read. */
  const firstUnreadId = [...(root === undefined ? [] : [root]), ...shown].find((turn) =>
    unread.has(turn.id)
  )?.id;
  // The thread's newest message, whatever order it is drawn in: the one the read mark watches.
  // Every message is drawn and an unread one is never folded away, so it is always on the page.
  const newestId = (replies.at(-1) ?? root)?.id;
  const turnView = (turn: ThreadTurn): ReactNode => (
    <div key={turn.id} ref={turn.id === firstUnreadId ? firstUnread : undefined}>
      <div ref={turn.id === newestId ? markNewest : undefined}>
        <ThreadTurnView
          first={turn.id === firstUnreadId}
          threadOn={threadOn}
          turn={turn}
          unread={unread.has(turn.id)}
        />
      </div>
    </div>
  );
  // The fold and what it holds are one block, drawn furthest from the newest message: under the
  // root in Oldest first, at the foot of the thread in Newest first (`thread-layout.ts`).
  const fold = (
    <EarlierReplies
      count={folded.length}
      onToggle={() => setShowEarlier(!showEarlier)}
      open={showEarlier}
      replies={(id) => (
        <div className="space-y-2" id={id}>
          {folded.map(turnView)}
        </div>
      )}
    />
  );
  return (
    <div className="mt-2 space-y-2" data-inbox-thread={threadId}>
      {root === undefined ? null : turnView(root)}
      {composerFirst ? composer : fold}
      {shown.length === 0 ? null : <div className="space-y-2">{shown.map(turnView)}</div>}
      {composerFirst ? fold : composer}
    </div>
  );
}

/** Where a thread's reads and its composer are addressed: the issue it sits on, or the project
 *  document it was written in. */
type ThreadOwner = Extract<ComposerOwner, { kind: "issue" } | { kind: "artifact" }>;

/** The name the thread's reply is sent under: one per thread, so a reply still out or refused is
 *  shown by whichever surface mounts the composer again (`held-sends.ts`), and by no box drawn for
 *  another thread - an Agent row's thread too, though its session has threads besides. The draft
 *  matrix's Inbox files seed a stopped reply under it. */
export function threadSendKey(threadId: string): readonly unknown[] {
  return [INBOX_THREAD_SEND, threadId];
}

/**
 * The read mark a Reply row's thread carries: the dwell rule the thread's own pages already use
 * (`useMarkThreadRead`, `features/shell/useDwell.ts`) over the row's own newest write. The
 * returned ref goes on the newest message. Reading a thread takes it out of no list - it stays in
 * the Inbox until it is dismissed - so the mark is all this does.
 */
function useThreadRead(thread: MyReplyThreadRow, owner: RepliesOwner | undefined): DwellRef {
  return useMarkThreadRead({
    // A row the reader has already read needs no mark, and reads no unread set to decide it.
    enabled: thread.unread,
    newestShownAt: thread.reply.created_at,
    owner,
    threadId: thread.thread_id,
  }).ref;
}

/** The replies an Agent thread marks when nothing has dwelled yet. */
const NO_REPLIES: readonly MessageWithTrees[] = [];

/**
 * An Agent row's read mark. Its replies are read by id (`useMarkShownRepliesRead`), never by
 * moving the session's own read mark, so a reply in the live conversation or in another thread
 * of the same session stays unread. The watch is the Reply rows' dwell rule, on the thread's
 * newest message, and it marks the unread replies the row names among the ones drawn - every
 * one of them at or before that newest message, since the body draws the thread whole.
 */
function useAgentThreadRead(
  thread: MyReplyAgentRow,
  replies: readonly MessageWithTrees[]
): DwellRef {
  const unreadIds = thread.unread_reply_ids;
  // Which set of unread replies has dwelled, as `useMarkThreadRead` keeps which reply has: a
  // reply that arrives while the thread is on screen is read only once it has dwelled too.
  const seen = `${thread.thread_id} ${unreadIds.join(" ")}`;
  const [read, setRead] = useState<string | undefined>(undefined);
  const ref = useDwell({
    enabled: thread.unread && unreadIds.length > 0,
    onDwell: () => setRead(seen),
    resetKey: seen,
  });
  useMarkShownRepliesRead(
    thread.session.id,
    read === seen ? replies.filter((reply) => unreadIds.includes(reply.id)) : NO_REPLIES
  );
  return ref;
}

/** A reply thread's quote target and read marks are the same for comments and issue messages.
 *  Each caller supplies its own composer because message replies can also target an agent. */
function QuotableReplyThread({
  composer,
  markNewest,
  openAtFirstUnread,
  replies,
  root,
  sending,
  thread,
}: {
  composer: ReactNode;
  markNewest: DwellRef;
  openAtFirstUnread: boolean;
  replies: readonly ThreadTurn[];
  root: ThreadTurn | undefined;
  sending: boolean;
  thread: MyReplyThreadRow;
}): ReactNode {
  return (
    <QuotableText
      onQuote={
        root === undefined || root.deleted !== null || sending
          ? undefined
          : (blocks) => quoteInto(threadSendKey(thread.thread_id), blocks)
      }
    >
      <ThreadTurns
        composer={composer}
        markNewest={markNewest}
        openAtFirstUnread={openAtFirstUnread}
        replies={replies}
        root={root}
        threadId={thread.thread_id}
        threadOn={threadOwner(thread)}
        unread={unreadWrites(thread, [...(root === undefined ? [] : [root]), ...replies])}
      />
    </QuotableText>
  );
}

/** A comment thread on an issue, or in a project document: every comment whose reply chain leads
 *  to the row's root. */
function CommentThreadBody({
  openAtFirstUnread,
  owner,
  thread,
}: {
  openAtFirstUnread: boolean;
  owner: ThreadOwner;
  thread: MyReplyThreadRow;
}): ReactNode {
  // Quote reply on the thread's words goes into its box, while the thread takes a reply and none
  // is out (`threads/quote-reply.ts`).
  const { sending } = useSending(threadSendKey(thread.thread_id));
  const markNewest = useThreadRead(
    thread,
    owner.kind === "issue" ? { issue: owner.issueKey } : { artifact: owner.artifactId }
  );
  const issueKey = owner.kind === "issue" ? owner.issueKey : undefined;
  const issue = useQuery({ ...issueQuery(issueKey), enabled: issueKey !== undefined });
  // The reads the issue's Conversation and the document's margin already hold, under their own
  // keys: the same request, shared rather than made a second time.
  const commentsKey = commentListKey(owner);
  const timing = useInboxOpenRead(
    commentsKey,
    owner.kind === "issue"
      ? DISPATCH_TIMING_GET_ROUTES.issueComments
      : DISPATCH_TIMING_GET_ROUTES.artifactComments
  );
  const comments = useQuery({
    queryKey: commentsKey,
    queryFn: () =>
      timing.read((press) =>
        owner.kind === "issue"
          ? api.listComments(owner.issueKey, undefined, press)
          : api.listArtifactComments(owner.artifactId, press)
      ),
  });
  useInboxOpenResult(
    timing.open,
    comments.isSuccess &&
      timing.open !== undefined &&
      comments.data.some((comment) => comment.id === thread.thread_id)
      ? comments.data
      : undefined,
    thread.thread_id
  );
  if (comments.isPending) return <LoadingSkeleton label="Opening the thread" />;
  if (comments.isError) {
    return <p className={`mt-2 text-sm ${dangerText}`}>Could not load this thread.</p>;
  }
  const byId = new Map(comments.data.map((comment) => [comment.id, comment]));
  const root = byId.get(thread.thread_id);
  const replies = comments.data
    .filter(
      (comment) => comment.id !== thread.thread_id && rootOf(byId, comment).id === thread.thread_id
    )
    .sort(
      (left, right) =>
        compareTimestamps(left.created_at, right.created_at) || left.id.localeCompare(right.id)
    )
    .map(commentTurn);
  const rootTurn = root === undefined ? undefined : commentTurn(root);
  return (
    <QuotableReplyThread
      composer={
        root === undefined ? null : postDeletion(root) !== null ? (
          // A root its author deleted takes no reply (`409 POST_DELETED`), so the thread draws no
          // box under it, as the margin's card draws no reply composer there: a reply the reader
          // kept for it is drawn itself, with Discard my draft (`KeptReplyToDeleted`).
          <KeptReplyToDeleted
            actor={root.author}
            mutationKey={threadSendKey(thread.thread_id)}
            parentKind="comment"
          />
        ) : (
          // Keyed by the thread its send is named for (`threadSendKey`): the column draws this
          // body for one thread after another, and the composer holds the uploads made in it -
          // an upload's refusal and its Retry with them - so the next thread is drawn with a
          // composer of its own, never under this one's refusal. What the reader typed and did
          // not send waits under the same name (`standing`), for the box drawn when the column
          // comes back to this thread. The key names the composer too: the thread's root is
          // drawn beside it under the thread's id, and siblings are told apart by their keys.
          <MentionComposer
            box="inbox-thread-reply"
            closed={issue.data !== undefined && issue.data.closed_at !== null}
            frame="mt-2"
            inline
            kind="comment"
            key={`composer:${thread.thread_id}`}
            mutationKey={threadSendKey(thread.thread_id)}
            onClose={noReturn}
            onSent={noReturn}
            owner={owner}
            replyParent={root}
            replyTo={{ actor: root.author, excerpt: "", id: root.id, parentKind: "comment" }}
            standing
          />
        )
      }
      markNewest={markNewest}
      openAtFirstUnread={openAtFirstUnread}
      replies={replies}
      root={rootTurn}
      sending={sending}
      thread={thread}
    />
  );
}

function commentTurn(comment: CommentWithTrees): ThreadTurn {
  return {
    author: comment.author,
    body: comment.body,
    created_at: comment.created_at,
    deleted: postDeletion(comment),
    edited: comment.edited_at,
    id: comment.id,
    issue: comment.issue_key,
    kind: "comment",
    tree: comment.body_tree,
  };
}

function messageTurn(message: MessageWithTrees, note?: ReactNode): ThreadTurn {
  return {
    author: message.author,
    body: message.body,
    created_at: message.created_at,
    deleted: postDeletion(message),
    edited: message.edited_at,
    id: message.id,
    issue: message.issue_key,
    kind: "message",
    tree: message.body_tree,
    ...(note === undefined ? {} : { note }),
  };
}

/** An issue message conversation: the root message the row names and every reply under it, as the
 *  issue's Conversation reads them. */
function MessageThreadBody({
  issueKey,
  openAtFirstUnread,
  thread,
}: {
  issueKey: string;
  openAtFirstUnread: boolean;
  thread: MyReplyThreadRow;
}): ReactNode {
  const { sending } = useSending(threadSendKey(thread.thread_id));
  const markNewest = useThreadRead(thread, { issue: issueKey });
  const issue = useQuery(issueQuery(issueKey));
  const messagesKey = ["issue-messages", issueKey];
  const timing = useInboxOpenRead(messagesKey, DISPATCH_TIMING_GET_ROUTES.issueMessages);
  const messages = useQuery({
    queryKey: messagesKey,
    queryFn: () => timing.read((press) => api.listIssueMessages(issueKey, press)),
  });
  const read = messages.data?.find((candidate) => candidate.message.id === thread.thread_id);
  useInboxOpenResult(
    timing.open,
    messages.isSuccess && read !== undefined ? messages.data : undefined,
    thread.thread_id
  );
  if (messages.isPending) return <LoadingSkeleton label="Opening the thread" />;
  if (messages.isError) {
    return <p className={`mt-2 text-sm ${dangerText}`}>Could not load this thread.</p>;
  }
  const root = read?.message;
  const rootTurn = root === undefined ? undefined : messageTurn(root);
  const replies = (read?.replies ?? []).map((message) => messageTurn(message));
  // A reply into a targeted thread is delivered as the thread's newest attempt was, which is how
  // the issue's Conversation addresses one.
  const last =
    read === undefined ? undefined : newestAttempt([read.message, ...(read.replies ?? [])]);
  const target = root?.target;
  return (
    <QuotableReplyThread
      composer={
        root === undefined ? null : postDeletion(root) !== null ? (
          // A deleted root takes no reply, as a comment thread's does (`CommentThreadBody`).
          <KeptReplyToDeleted
            actor={root.author}
            mutationKey={threadSendKey(thread.thread_id)}
            parentKind="message"
          />
        ) : (
          // Keyed by the thread, as a comment thread's composer is (`CommentThreadBody`).
          <MentionComposer
            box="inbox-thread-reply"
            closed={issue.data !== undefined && issue.data.closed_at !== null}
            frame="mt-2"
            inline
            key={`composer:${thread.thread_id}`}
            mutationKey={threadSendKey(thread.thread_id)}
            onClose={noReturn}
            onSent={noReturn}
            owner={{ issueKey, kind: "issue" }}
            replyParent={root}
            replyTo={{
              actor: root.author,
              excerpt: "",
              id: root.id,
              parentKind: "message",
              ...(target === null || target === undefined
                ? {}
                : {
                    thread: { delivery: deliveryMode(last?.delivery ?? "") ?? "steer", target },
                  }),
            }}
            standing
          />
        )
      }
      markNewest={markNewest}
      openAtFirstUnread={openAtFirstUnread}
      replies={replies}
      root={rootTurn}
      sending={sending}
      thread={thread}
    />
  );
}

/** The thread of an ask: the ask's own card, which draws the question, its answer and its
 *  exchange, and answers or replies in place. The card draws the thread whole, so the mark
 *  watches the card itself rather than one message inside it: the newest write is in it, and
 *  the dwell rule reads a card taller than the screen as the screen filling with it. The card
 *  marks nothing itself, so which of the replies are unread is this row's own answer, passed
 *  down: without it the card would fold by count alone and hide replies this mark then reads. */
function AskThreadBody({
  artifactId,
  thread,
}: {
  artifactId: string | undefined;
  thread: MyReplyThreadRow;
}): ReactNode {
  const issueKey = thread.issue?.key;
  const markNewest = useThreadRead(
    thread,
    issueKey !== undefined
      ? { issue: issueKey }
      : artifactId === undefined
        ? undefined
        : { artifact: artifactId }
  );
  const { open, thread: read } = useInboxAskRead(thread.thread_id);
  useInboxOpenResult(
    open,
    read.isSuccess && read.data.ask.id === thread.thread_id ? read.data : undefined,
    thread.thread_id
  );
  if (read.isPending) return <LoadingSkeleton label="Opening the thread" />;
  if (read.isError) {
    return <p className={`mt-2 text-sm ${dangerText}`}>Could not load this thread.</p>;
  }
  return (
    <div className="mt-2" data-inbox-thread={thread.thread_id} ref={markNewest}>
      {/* Keyed by the ask: the column draws this body for one ask's thread after another, and
          the card holds the writes it made - an upload, an unfollow, an unsubscribe - each with
          its refusal and its Retry, so the next ask is drawn with a card of its own, never under
          this one's refusal. Its answer, question back, reply, decline and hand-on are the
          Inbox's, by ask, so the card drawn for an ask shows that ask's own. */}
      <AskCard
        ask={read.data.ask}
        initialThread={read.data}
        key={read.data.ask.id}
        owner={thread.document}
        thread="inline"
        threadOn={threadOwner(thread)}
        unread={unreadWrites(thread, read.data.replies ?? [])}
        variant="full"
      />
    </div>
  );
}

/** What the live view says of a session its list no longer holds. */
const ENDED_SESSION_LINE = "Not in the live session list — it may have ended.";

/** Links the live view for a message the session accepted or a stop withdrew. */
function LiveTurnNote({
  sessionId,
  withdrawn,
}: {
  sessionId: string;
  withdrawn: boolean;
}): ReactNode {
  return (
    <p className={`mt-1 flex flex-wrap items-center gap-x-1 text-xs ${textMutedOnSurfaceMuted}`}>
      {withdrawn ? (
        <span data-testid="agent-reply-withdrawn">A stop withdrew this message before it ran.</span>
      ) : (
        <span data-testid="agent-reply-accepted">Taken as a turn of the live conversation.</span>
      )}
      <WorkspaceLink
        className={`${linkText} ${linkHoverText}`}
        to={buildAgentLivePath({ left: sessionId, right: null })}
      >
        Live view
      </WorkspaceLink>
    </p>
  );
}

/**
 * A one-off message the reader sent an agent session, with every message under it: the reader's
 * own follow-ups included, and a reply the session took as a turn of its live conversation saying
 * so. The composer replies under the thread's newest message, in the mode the Agents page uses for
 * a reply in that thread (`exchangeDelivery`), so a reply sent here behaves as one sent there.
 */
function AgentThreadBody({
  openAtFirstUnread,
  thread,
}: {
  openAtFirstUnread: boolean;
  thread: MyReplyAgentRow;
}): ReactNode {
  const sessionId = thread.session.id;
  const options = agentMessagesQuery(sessionId);
  const timing = useInboxOpenRead(options.queryKey, DISPATCH_TIMING_GET_ROUTES.live);
  const messages = useQuery({
    ...options,
    queryFn: () => timing.read((press) => api.listAgentMessages(sessionId, press)),
  });
  const live = useQuery(agentsQuery());
  const agent = live.data?.find((candidate) => candidate.session_id === sessionId);
  const sendKey = threadSendKey(thread.thread_id);
  const hold = useSending(sendKey);
  // Read before the loading branches, because the mark below is a hook: the thread's own
  // conversation among the session's, which is undefined until the read lands.
  const read: MessageRead | undefined = messages.data?.find(
    (candidate) => candidate.message.id === thread.thread_id
  );
  useInboxOpenResult(
    timing.open,
    messages.isSuccess && read !== undefined ? messages.data : undefined,
    thread.thread_id
  );
  const markNewest = useAgentThreadRead(thread, read?.replies ?? NO_REPLIES);
  if (messages.isPending) return <LoadingSkeleton label="Opening the conversation" />;
  if (messages.isError) {
    return <p className={`mt-2 text-sm ${dangerText}`}>Could not load this conversation.</p>;
  }
  const newest = read === undefined ? undefined : ((read.replies ?? []).at(-1) ?? read.message);
  const turn = (message: MessageWithTrees): ThreadTurn => {
    const withdrawn = withdrawnFromSession(message.deliveries, sessionId);
    const accepted = message.deliveries?.some((attempt) => attempt.accepted_as === "user_turn");
    return messageTurn(
      message,
      withdrawn || accepted ? (
        <LiveTurnNote sessionId={sessionId} withdrawn={withdrawn} />
      ) : undefined
    );
  };
  const turns = read === undefined ? [] : [read.message, ...(read.replies ?? [])].map(turn);
  // The warning of a session whose capabilities hold no delivery mode; undefined for one that
  // takes a mode.
  const noDelivery = noDeliveryLine(agent?.capabilities ?? []);
  return (
    <>
      <QuotableText
        onQuote={
          agent === undefined ||
          read === undefined ||
          newest === undefined ||
          noDelivery !== undefined ||
          hold.sending
            ? undefined
            : (blocks) => {
                if (hold.sendingNow()) return;
                quoteInto(sendKey, blocks);
              }
        }
      >
        <ThreadTurns
          composer={
            agent === undefined || read === undefined || newest === undefined ? null : (
              <div data-inbox-agent-composer="">
                {noDelivery !== undefined ? (
                  <>
                    <p className={`mt-2 text-xs ${textMutedOnCanvas}`}>Takes no messages</p>
                    <p
                      className={`mt-1 text-sm ${dangerText}`}
                      data-testid="agent-takes-no-messages"
                    >
                      {noDelivery}
                    </p>
                  </>
                ) : null}
                {/* Keyed by the thread, as a comment thread's composer is (`CommentThreadBody`), and
                  its send named by it (`threadSendKey`): the draft, its uploads and its reply out
                  or refused are this thread's, and the session's other sends it shows are the
                  ones answering this thread. */}
                <AgentMessageComposer
                  agent={agent}
                  hold={hold}
                  key={`composer:${thread.thread_id}`}
                  onCancelReply={noReturn}
                  onClose={noReturn}
                  replyParent={newest}
                  replyTo={agentReplyTo(agent, read, newest)}
                  sendKey={sendKey}
                  standing
                  thread={new Set(turns.map((shown) => shown.id))}
                />
              </div>
            )
          }
          markNewest={markNewest}
          openAtFirstUnread={openAtFirstUnread}
          replies={turns.slice(1)}
          root={turns[0]}
          threadId={thread.thread_id}
          threadOn={null}
          unread={unreadWrites(thread, turns)}
        />
      </QuotableText>
      {/* A session the live list no longer holds takes no message at all, so the thread shows
          what the live view shows and offers no composer, as the Agents page's "Replied, no
          longer connected" rows do. */}
      {agent === undefined && !live.isPending ? (
        <p className={`mt-2 text-xs ${textMutedOnCanvas}`} data-testid="agent-session-ended">
          {ENDED_SESSION_LINE}
        </p>
      ) : null}
    </>
  );
}

/** The composer has nothing to close here: the thread's reply box is the thread's, not a reply
 *  the reader opened and can leave. */
function noReturn(): void {}

export interface ThreadBodyProps {
  /** Whether the thread scrolls its first unread message into view when it opens: the reading
   *  pane's own thread body and its fall-backs under **Oldest first**, never a thread drawn
   *  inside a document the pane has placed, and never a card. */
  openAtFirstUnread?: boolean;
  /** Whether the text the thread is anchored to is drawn above it, which a card and the pane's
   *  fall-back do in place of the document. */
  quote?: boolean;
  thread: MyReplyRow;
}

/** A Reply or an Agent row's thread, whichever shape it is. */
export function ThreadBody({
  openAtFirstUnread = false,
  quote = false,
  thread,
}: ThreadBodyProps): ReactNode {
  // The route answers both kinds of row under one schema, so the row is read as the shape its
  // own kind names first. An Agent row is on no issue and in no document, so it has neither of
  // these; its own body needs neither.
  const row = inboxThreadRow(thread);
  const document = row.kind === "agent" ? undefined : row.document;
  const anchor = row.kind === "agent" ? undefined : row.anchor;
  // A thread in a project document is read under that document's id. An anchored root carries it;
  // an unanchored one is found by the document's own `project/slug` read, the one the document
  // page shares.
  const artifact = useProjectArtifact(
    document === undefined || anchor !== undefined
      ? undefined
      : { kind: "document", project: document.project, slug: document.slug }
  );
  const artifactId = anchor?.artifact_id ?? artifact.data?.id;
  const body = (): ReactNode => {
    if (row.kind === "agent") {
      return <AgentThreadBody openAtFirstUnread={openAtFirstUnread} thread={row} />;
    }
    if (row.kind === "ask") {
      return <AskThreadBody artifactId={artifactId} thread={row} />;
    }
    const issueKey = row.issue?.key;
    if (row.kind === "message") {
      return issueKey === undefined ? null : (
        <MessageThreadBody issueKey={issueKey} openAtFirstUnread={openAtFirstUnread} thread={row} />
      );
    }
    if (issueKey !== undefined) {
      return (
        <CommentThreadBody
          openAtFirstUnread={openAtFirstUnread}
          owner={{ issueKey, kind: "issue" }}
          thread={row}
        />
      );
    }
    if (document === undefined || artifactId === undefined) {
      return artifact.isPending ? <LoadingSkeleton label="Opening the thread" /> : null;
    }
    return (
      <CommentThreadBody
        openAtFirstUnread={openAtFirstUnread}
        owner={{ artifactId, kind: "artifact", project: document.project }}
        thread={row}
      />
    );
  };
  return (
    <div
      className={`border-t pt-2 ${borderDefault}`}
      data-inbox-thread-body={thread.kind}
      data-testid={`inbox-thread-${thread.kind}`}
    >
      {quote ? <ThreadQuote thread={thread} /> : null}
      {body()}
    </div>
  );
}
