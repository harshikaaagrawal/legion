import { hashKey } from "@tanstack/react-query";
import { type ReactNode, useEffect, useId, useState } from "react";

import { linkHoverText, linkText } from "../../theme/shell-classes";
import { onQuote } from "../threads/quote-reply";
import { composerFirst } from "../threads/thread-layout";
import {
  AskReplyComposer,
  AskThread,
  type AskThreadProps,
  takesReply,
  UnsentReply,
  useUnsentReply,
} from "./AskThread";

/** The collapsed thread takes the thread's inputs, but owns when its composer is shown.
 *  The host's order places its disclosure and composer (`composerFirst`). */
type AskThreadDisclosureProps = Pick<
  AskThreadProps,
  | "ask"
  | "thread"
  | "createReply"
  | "embedded"
  | "uploadOwner"
  | "markNewest"
  | "currentReplyId"
  | "owner"
  | "order"
  | "quote"
  | "unread"
>;

export function AskThreadDisclosure({
  ask,
  thread,
  createReply,
  embedded = false,
  uploadOwner,
  markNewest,
  currentReplyId,
  owner,
  order,
  quote,
  unread,
}: AskThreadDisclosureProps): ReactNode {
  const [composerOpen, setComposerOpen] = useState(false);
  const composerId = useId();
  // A Quote reply opens Write a reply; the box takes the words as it mounts (`AskReplyComposer`).
  const quoteName = quote === undefined ? undefined : hashKey(quote.key);
  useEffect(
    () => (quoteName === undefined ? undefined : onQuote(quoteName, () => setComposerOpen(true))),
    [quoteName]
  );
  const unsentReply = useUnsentReply(ask);
  if (thread.isError) {
    const message =
      thread.error instanceof Error ? thread.error.message : "Unable to load replies.";
    return (
      <button
        aria-expanded="false"
        className={`mt-3 min-h-11 text-sm font-medium ${linkText} ${linkHoverText}`}
        onClick={() => {
          void thread.refetch();
        }}
        title={message}
        type="button"
      >
        Replies unavailable — retry
      </button>
    );
  }

  const replyCount = (thread.data?.replies ?? []).length;
  if (replyCount === 0 && !takesReply(ask) && unsentReply === "") return null;

  // The composer follows the control that reveals it, so the next Tab from the control lands in
  // the field and a screen reader meets the expanded panel right after its button. The control is
  // "Write a reply" so a screen reader can tell it from the form's own "Reply" submit button.
  // The pair sits where the order puts a reply box: next to the newest message.
  const threadNode =
    replyCount === 0 ? null : (
      <AskThread
        ask={ask}
        currentReplyId={currentReplyId}
        embedded={embedded}
        markNewest={markNewest}
        order={order}
        owner={owner}
        quote={quote}
        showComposer={false}
        thread={thread}
        unread={unread}
      />
    );
  // An open ask takes no reply composer: a reply the reader typed while it was settled, before it
  // opened again, stands in the composer's place, read-only (`useUnsentReply`). One typed while it
  // was open, in the host that replies while it is open, is that host's and draws nothing here.
  const composer = !takesReply(ask) ? (
    unsentReply === "" ? null : (
      <UnsentReply className="mt-3" text={unsentReply} />
    )
  ) : (
    <>
      <button
        aria-controls={composerId}
        aria-expanded={composerOpen}
        className={`mt-3 min-h-11 text-sm font-medium ${linkText} ${linkHoverText}`}
        onClick={() => setComposerOpen((open) => !open)}
        type="button"
      >
        Write a reply
      </button>
      {composerOpen ? (
        <div className="mt-2" id={composerId}>
          <AskReplyComposer
            ask={ask}
            createReply={createReply}
            quoteKey={quote?.key}
            uploadOwner={uploadOwner}
          />
        </div>
      ) : null}
    </>
  );

  return composerFirst(order) ? (
    <>
      {composer}
      {threadNode}
    </>
  ) : (
    <>
      {threadNode}
      {composer}
    </>
  );
}
