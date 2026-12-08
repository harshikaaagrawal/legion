import {
  type MutationKey,
  type QueryKey,
  type QueryKeyWithDataTag,
  type UseQueryOptions,
  useQuery,
  useQueryClient,
} from "@tanstack/react-query";
import { type ReactNode, useId, useMemo, useState } from "react";
import { Link } from "react-router-dom";

import { askThreadQuery, myRepliesKey } from "../../api/queries";
import type {
  Actor,
  AskRead,
  CommentRead,
  CommentWithTrees,
  DisplayTree,
  MessageRead,
  MessageWithTrees,
  MyReplyRow,
} from "../../api/types";
import { useSending } from "../../hooks/useSending";
import { pageInkText, pageMutedText, pageQuietText } from "../../theme/shell-classes";
import { newestAttempt } from "../agents/exchange-delivery";
import type { AskPalette } from "../ask-body/ask-text";
import type { ReplyTarget } from "../conversation/composer-model";
import { deliveryMode } from "../conversation/delivery";
import { KeptReplyToDeleted } from "../conversation/KeptDraftOffers";
import { MentionComposer } from "../conversation/MentionComposer";
import { AskReplyComposer, takesReply } from "../inbox/AskThread";
import { useIssuePageChoice } from "../issue-page/choice";
import { authorText, pageChrome } from "../issue-page/page-structure";
import { DASHBOARD_WORDS } from "../issue-page/page-words";
import { RowText } from "../issue-page/RowText";
import { useAgentText } from "../refs/AgentName";
import { agentsQuery, EMPTY_AGENTS } from "../refs/agent-registry";
import { buildIssuePath } from "../refs/page-routes";
import { postDeletion } from "../refs/post-marks";
import { commentQuery, EVENT_FRESH, messageQuery } from "../refs/reference-target";
import { Timestamp } from "../refs/Timestamp";
import { type TextSource, textSourceOf } from "../refs/text-references";
import { quoteInto, useQuoteTargetRef } from "../threads/quote-reply";
import { QuotableText } from "../threads/SelectedWordsBar";
import { unreadWrites } from "../threads/thread-layout";
import { DashboardAskBody } from "./DashboardAskBody";

/**
 * A thread of what waits on the reader (dispatch://INFRA-5702/spec#b-r-in-place): a row of the
 * reader's unread `me/replies`, read through its thread's own route - the ask, the comment or the
 * message - and never through the issue's whole comments or messages list. It draws the thread's
 * first entry and each write the reader has not read, each whole, the reply control the Inbox
 * draws for that kind of thread, and a link to the whole thread at its own address. Drawing it
 * marks nothing read: a reply the reader sends moves their read mark as their own write does,
 * and the item leaves.
 */

/** The texts a thread's own read holds of what its item draws, which name what the thread cites:
 *  the root's body - an ask's question - and each reply's body. */
function threadTexts(
  root: string,
  replies: readonly { readonly body: string }[] | null | undefined
): readonly string[] {
  return [root, ...(replies ?? []).map((reply) => reply.body)];
}

const askTexts = (read: AskRead) => threadTexts(read.ask.question, read.replies);
const commentTexts = (read: CommentRead) => threadTexts(read.comment.body, read.replies);
const messageTexts = (read: MessageRead) => threadTexts(read.message.body, read.replies);

/** A thread's own read as `useQueries` takes it: `Read` under `Key`, selected into the thread's
 *  texts, its key tagged with what it holds as `queryOptions` tags one. */
type ThreadTextsRead<Read, Key extends QueryKey> = UseQueryOptions<
  Read,
  Error,
  readonly string[],
  Key
> &
  QueryKeyWithDataTag<Key, Read, Error>;

/** The read of a thread's own route, the one this item draws from, answering its texts
 *  (`threadTexts`) from that kind's own read, by the row's kind: Dashboard waits on it before it
 *  asks for the names those texts cite. Each `select` is one function for every render, so a read
 *  is selected again only when it changes, and a read that changes shape fails to type-check
 *  rather than answering no texts. Its type is written out, with the key type each kind's own
 *  query infers: the inferred type names a file inside TanStack Query's core, which this package
 *  does not depend on, so its declaration could not be written (TS2742). */
export function threadQuery(
  issueKey: string,
  row: Pick<MyReplyRow, "kind" | "thread_id">
):
  | ThreadTextsRead<AskRead, string[]>
  | ThreadTextsRead<MessageRead, (string | undefined)[]>
  | ThreadTextsRead<CommentRead, (string | undefined)[]> {
  switch (row.kind) {
    case "ask":
      return { ...askThreadQuery(row.thread_id), select: askTexts };
    case "message":
      return { ...messageQuery(issueKey, row.thread_id), ...EVENT_FRESH, select: messageTexts };
    default:
      return { ...commentQuery(row.thread_id), ...EVENT_FRESH, select: commentTexts };
  }
}

/** One write of a thread as the item draws it. */
interface Entry {
  readonly author: Actor;
  readonly body: string;
  readonly created_at: string;
  readonly id: string;
  readonly tree?: DisplayTree;
}

/** The writes of `entries` the reader has not read: each the thread's row reads as unread
 *  (`unreadWrites`, the one rule every surface reads it by) that the reader did not write. */
function unreadEntries<Write extends Entry>(
  row: MyReplyRow,
  entries: readonly Write[],
  viewer: string | undefined
): readonly Write[] {
  const unread = unreadWrites(row, entries);
  return entries.filter(
    (entry) => unread.has(entry.id) && !(entry.author.kind === "user" && entry.author.id === viewer)
  );
}

function EntryView({ entry, source }: { entry: Entry; source: TextSource | undefined }): ReactNode {
  const text = useAgentText();
  return (
    <li className="space-y-1" data-thread-entry={entry.id}>
      <p className={`text-xs ${pageQuietText}`} {...pageChrome}>
        <span className={`font-medium ${pageMutedText}`} {...authorText}>
          {text.author(entry.author)}
        </span>
        {" · "}
        <Timestamp at={entry.created_at} />
      </p>
      <div className={`text-sm ${pageInkText}`}>
        <RowText markdown={entry.body} source={source} tabStops tree={entry.tree} />
      </div>
    </li>
  );
}

function ThreadLink({ to }: { to: string }): ReactNode {
  // On the new page the link opens the thread's record in Threads, `/issues/<KEY>/threads/<id>`
  // with the key and the id of the thread's own address (dispatch://INFRA-5704/spec#b-r-addresses,
  // R12): a thread's record goes by its ask's, its first comment's or its root message's id. On
  // today's page it keeps the thread's own address.
  const [page] = useIssuePageChoice();
  const own = /^\/issues\/([^/]+)\/(?:asks|comments|messages)\/([^/?#]+)$/.exec(to);
  if (page === "outline" && own !== null) {
    const record = buildIssuePath({ key: own[1] ?? "", kind: "threads", record: own[2] ?? "" });
    return (
      <Link
        className={`text-xs font-medium underline ${pageMutedText}`}
        to={record}
        {...pageChrome}
      >
        {DASHBOARD_WORDS.thread_link}
      </Link>
    );
  }
  return (
    <Link className={`text-xs font-medium underline ${pageMutedText}`} to={to} {...pageChrome}>
      {DASHBOARD_WORDS.thread_link}
    </Link>
  );
}

/** The agents a reply's mentions offer, from the client's cache of `GET /api/v1/agents`: the read
 *  is enabled only once the reader reaches for the reply control - by focus, pointer or touch -
 *  so drawing it sends none (R8). */
function useReachedAgents(): { agents: typeof EMPTY_AGENTS; reach: () => void } {
  const [reached, setReached] = useState(false);
  const agents = useQuery({ ...agentsQuery(), enabled: reached }).data ?? EMPTY_AGENTS;
  return { agents, reach: () => setReached(true) };
}

export { useReachedAgents };

/** Where a reply's send is held, by the thread it answers. */
export function replySendKey(threadId: string): readonly unknown[] {
  return ["dashboard-thread-reply", threadId];
}

const noReturn = (): void => {};

/** A comment's or a message's thread, from its own read (`CommentThread`, `MessageThread`): the
 *  root and each reply the reader has not read, the Inbox's reply control for the thread, in the
 *  palette of the page it is drawn on - or, where the root's author deleted it, the reply a draft
 *  kept for it - and the link to it. */
function ReplyThread({
  closed,
  issueKey,
  palette,
  parentKind,
  readQuery,
  replies,
  root,
  thread,
}: {
  closed: boolean;
  issueKey: string;
  palette: AskPalette;
  /** What the root is, which names each entry's source, the reply's parent and the address. */
  parentKind: "comment" | "message";
  /** The thread's own read (`commentQuery`, `messageQuery`), which a sent reply reads again. */
  readQuery: { readonly queryKey: QueryKey };
  /** The replies the reader has not read. */
  replies: readonly (CommentWithTrees | MessageWithTrees)[];
  root: CommentWithTrees | MessageWithTrees;
  /** How a reply into a targeted message's thread is delivered. */
  thread?: ReplyTarget["thread"];
}): ReactNode {
  const queryClient = useQueryClient();
  const { agents, reach } = useReachedAgents();
  // Quote reply (`threads/quote-reply.ts`): the thread's words go into its reply
  // box, while the root takes a reply and none of the box's is out.
  const { sending } = useSending(replySendKey(root.id));
  const entry = (post: CommentWithTrees | MessageWithTrees) => (
    <EntryView
      entry={{ ...post, tree: post.body_tree }}
      key={post.id}
      source={textSourceOf(parentKind, post.id, post.issue_key)}
    />
  );
  return (
    // The thread's writes and the shared reply box are not the page's words, so the item wears
    // the mark of a value, as the margin's own cards do (`IssueMargin.tsx`); each entry's line
    // and the link mark the page's own words inside it (`EntryView`, `ThreadLink`).
    <div className="space-y-2" {...authorText}>
      <QuotableText
        onQuote={
          postDeletion(root) !== null || sending
            ? undefined
            : (blocks) => quoteInto(replySendKey(root.id), blocks)
        }
      >
        <ol className="space-y-2">
          {entry(root)}
          {replies.map(entry)}
        </ol>
      </QuotableText>
      {postDeletion(root) !== null ? (
        <KeptReplyToDeleted
          actor={root.author}
          agentNames="cache"
          mutationKey={replySendKey(root.id)}
          parentKind={parentKind}
        />
      ) : (
        <fieldset
          className="m-0 min-w-0 border-0 p-0"
          onFocus={reach}
          onPointerEnter={reach}
          onTouchStart={reach}
        >
          <MentionComposer
            agentNames="cache"
            agents={agents}
            box="inbox-thread-reply"
            closed={closed}
            inline
            mutationKey={replySendKey(root.id)}
            onClose={noReturn}
            onSent={() => {
              void queryClient.invalidateQueries({ queryKey: readQuery.queryKey });
              void queryClient.invalidateQueries({ queryKey: myRepliesKey });
            }}
            owner={{ issueKey, kind: "issue" }}
            palette={palette}
            replyParent={root}
            replyTo={{
              actor: root.author,
              excerpt: "",
              id: root.id,
              parentKind,
              ...(thread === undefined ? {} : { thread }),
            }}
            standing
          />
        </fieldset>
      )}
      <ThreadLink to={buildIssuePath({ id: root.id, key: issueKey, kind: parentKind })} />
    </div>
  );
}

function CommentThread({
  closed,
  issueKey,
  palette,
  row,
  viewer,
}: {
  closed: boolean;
  issueKey: string;
  palette: AskPalette;
  row: MyReplyRow;
  viewer: string | undefined;
}): ReactNode {
  const read = useQuery({ ...commentQuery(row.thread_id), ...EVENT_FRESH }).data;
  if (read === undefined) return null;
  const root = read.comment;
  return (
    <ReplyThread
      closed={closed}
      issueKey={issueKey}
      palette={palette}
      parentKind="comment"
      readQuery={commentQuery(root.id)}
      replies={unreadEntries(row, read.replies ?? [], viewer)}
      root={root}
    />
  );
}

function MessageThread({
  closed,
  issueKey,
  palette,
  row,
  viewer,
}: {
  closed: boolean;
  issueKey: string;
  palette: AskPalette;
  row: MyReplyRow;
  viewer: string | undefined;
}): ReactNode {
  const read = useQuery({ ...messageQuery(issueKey, row.thread_id), ...EVENT_FRESH }).data;
  if (read === undefined) return null;
  const root = read.message;
  const all = read.replies ?? [];
  // A reply into a targeted thread is delivered as the thread's newest attempt was, which is how
  // the Inbox's thread addresses one.
  const last = newestAttempt([root, ...all]);
  const target = root.target;
  return (
    <ReplyThread
      closed={closed}
      issueKey={issueKey}
      palette={palette}
      parentKind="message"
      readQuery={messageQuery(issueKey, root.id)}
      replies={unreadEntries(row, all, viewer)}
      root={root}
      thread={
        target === null || target === undefined
          ? undefined
          : { delivery: deliveryMode(last?.delivery ?? "") ?? "steer", target }
      }
    />
  );
}

/** An ask's thread, from its own read: the ask by its body (`DashboardAskBody`), in the
 *  palette of the page it is drawn on, each reply the reader has not read, the reply control
 *  while the ask takes one, and the link to it. Named apart from the Inbox's `AskThread`, which
 *  the composer census tells mounts apart by. */
function AskThreadItem({
  issueKey,
  palette,
  row,
  viewer,
}: {
  issueKey: string;
  palette: AskPalette;
  row: MyReplyRow;
  viewer: string | undefined;
}): ReactNode {
  // Quote reply (`threads/quote-reply.ts`): an open ask's replies quote into the
  // ask body's answer box, as its question and options do; a settled ask's record and replies
  // into the thread's reply box, while no reply is out. Each box is named for this item alone,
  // since the page can draw the same ask elsewhere beside it.
  const quoteInstance = useId();
  const answerQuoteKey = useMemo<MutationKey>(
    () => ["ask-answer-quote", row.thread_id, quoteInstance],
    [quoteInstance, row.thread_id]
  );
  const replyQuoteKey = useMemo<MutationKey>(
    () => ["ask-reply-quote", row.thread_id, quoteInstance],
    [quoteInstance, row.thread_id]
  );
  const { sending: replySending } = useSending(["ask-reply", row.thread_id]);
  // The thread is this item's own read, under the key the ask's form reads it by
  // (`DashboardAskBody`), so the form reads no thread of its own and the ask it draws is this one.
  const read = useQuery(askThreadQuery(row.thread_id)).data;
  const open = read?.ask.state === "open";
  const takesQuote = read !== undefined && !open && takesReply(read.ask) && !replySending;
  const recordQuoteRef = useQuoteTargetRef(
    takesQuote ? { quote: (blocks) => quoteInto(replyQuoteKey, blocks) } : null
  );
  if (read === undefined) return null;
  const ask = read.ask;
  const replies = unreadEntries(row, read.replies ?? [], viewer);
  return (
    // As `ReplyThread`'s: the ask body and the entries mark their own words.
    <div className="space-y-2" {...authorText}>
      <DashboardAskBody
        ask={ask}
        palette={palette}
        quote={{ answer: answerQuoteKey, record: recordQuoteRef }}
      />
      {replies.length === 0 ? null : (
        <QuotableText
          onQuote={
            open
              ? (blocks) => quoteInto(answerQuoteKey, blocks)
              : takesQuote
                ? (blocks) => quoteInto(replyQuoteKey, blocks)
                : undefined
          }
        >
          <ol className="space-y-2">
            {replies.map((reply) => (
              <EntryView
                entry={{ ...reply, tree: reply.body_tree }}
                key={reply.id}
                source={textSourceOf("comment", reply.id, reply.issue_key)}
              />
            ))}
          </ol>
        </QuotableText>
      )}
      {takesReply(ask) ? (
        <AskReplyComposer ask={ask} quoteKey={replyQuoteKey} uploadOwner={{ issue: issueKey }} />
      ) : null}
      <ThreadLink to={buildIssuePath({ id: ask.id, key: issueKey, kind: "ask" })} />
    </div>
  );
}

/** One thread item, by its kind. A row of any other kind draws nothing here. */
export function ThreadItem({
  closed,
  issueKey,
  palette = "main",
  row,
  viewer,
}: {
  /** The issue is closed, which takes replies all the same; the composer says so itself. */
  closed: boolean;
  issueKey: string;
  /** The palette an ask's body and a comment's or a message's reply control draw in
   *  (`DashboardAskBody`, `MentionComposer`): `main`'s unless the list hands the page's. */
  palette?: AskPalette;
  row: MyReplyRow;
  viewer: string | undefined;
}): ReactNode {
  switch (row.kind) {
    case "ask":
      return <AskThreadItem issueKey={issueKey} palette={palette} row={row} viewer={viewer} />;
    case "comment":
      return (
        <CommentThread
          closed={closed}
          issueKey={issueKey}
          palette={palette}
          row={row}
          viewer={viewer}
        />
      );
    case "message":
      return (
        <MessageThread
          closed={closed}
          issueKey={issueKey}
          palette={palette}
          row={row}
          viewer={viewer}
        />
      );
    default:
      return null;
  }
}
