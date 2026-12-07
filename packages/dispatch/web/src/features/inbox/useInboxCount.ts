import { useQuery } from "@tanstack/react-query";

import { myRepliesCountQuery } from "../../api/queries";
import { isHuman, useIsHuman } from "../../hooks/useIsHuman";
import {
  needsYouCountOf,
  needsYouFetching,
  READER_ONLY,
  useNeedsYouCount,
  useNeedsYouReads,
} from "./BlockedOnYou";

/** The read of the unread total below, which asks only while `human` holds: while the sign-in
 *  read names a person (`isHuman`), as the route's `person` scope needs. */
function useUnreadThreadRead(human: boolean, reader: Partial<typeof READER_ONLY> = {}) {
  return useQuery({ ...myRepliesCountQuery(), enabled: human, ...reader });
}

/** How many of the Inbox's thread rows are unread: the `total` of
 *  `GET /api/v1/me/replies?kind=reply,agent&limit=1`, which the sidebar's and the compact
 *  header's one Inbox number adds to the work waiting on the reader. One request per page load,
 *  never the Inbox's own unpaged read. The route needs the `person` scope, which a signed-in
 *  browser holds, so nothing without it asks. Undefined until that read answers, and after a
 *  first read that failed. Its own module, so the shell reads it without loading the Inbox. */
export function useUnreadThreadCount(): number | undefined {
  return useUnreadThreadRead(useIsHuman()).data;
}

/** The Inbox number from its two halves: undefined while either is, so a sum that counted an
 *  unread list as empty is never drawn. */
function inboxCountOf(waiting: number | undefined, unread: number | undefined): number | undefined {
  return waiting === undefined || unread === undefined ? undefined : waiting + unread;
}

/** The one number the Inbox entry carries, wherever it is drawn - the sidebar's rail and the
 *  compact header's link: the work waiting on the reader (open asks whose turn is theirs and
 *  every pending credential request) plus the threads they have not read. Each site draws its
 *  own badge; the number is this one. A site that draws it reads it with its mark
 *  (`useDrawnInboxCount`); this hook is for a reader of the number alone, as the shell is for its
 *  icon rail, whose Inbox name carries no mark. It is undefined while any read it adds up has not
 *  answered or has failed (`useNeedsYouCount`, `useUnreadThreadCount`), and a site then draws the
 *  entry without a number: a sum that counted an unread list as empty would be a number that is
 *  not the reader's. */
export function useInboxCount(): number | undefined {
  const waiting = useNeedsYouCount();
  const unread = useUnreadThreadCount();
  return inboxCountOf(waiting, unread);
}

/** The Inbox number for an element that draws it: `count`, the number `useInboxCount` answers,
 *  and `pending`, whether it is not final yet - true while any read it adds up is being fetched
 *  (`needsYouFetching`, and the unread total's read), its first read and every refetch alike.
 *  Both come from one set of the reads, in one render. Every element that draws the number -
 *  the rail's Inbox link (`Sidebar.tsx`), the compact top bar's badge (`app.tsx`) and the Inbox's
 *  phone bar (`PhoneInboxBar.tsx`) - marks it `data-inbox-count-pending` while `pending` holds,
 *  as a Markdown body is marked `data-markdown-pending` while its formatting is owed, so a reader
 *  of the page can tell a number that may still change from a settled one (the layout rows'
 *  settle wait, `e2e/review-routes.ts`). Only those elements read the fetch state: TanStack
 *  Query draws a caller again for every property of a read it has read, so the reads' fetches
 *  draw again only what marks the number, never a caller of `useInboxCount`. Its reads are
 *  readers only (`READER_ONLY`), and the unread total's gate is read from the sign-in read among
 *  them rather than from one of its own: the shell's own `useInboxCount` holds the same reads on
 *  every page, and it fetches them and polls the credential list.
 *
 *  The mark is each read's own fetch state, with no timer. A read's first fetch, which a mount
 *  starts, marks the number from that render; any other fetch - an invalidation, the credential
 *  list's poll, a refetch on focus or on another observer's mount - reaches the reads a scheduler
 *  tick after it starts, so its mark is on from the render that follows. The mark goes in the
 *  commit that draws the number the reads answered. A read that failed is not fetching, so it
 *  leaves no mark behind. */
export function useDrawnInboxCount(): { count: number | undefined; pending: boolean } {
  const reads = useNeedsYouReads(READER_ONLY);
  const unread = useUnreadThreadRead(isHuman(reads.viewer.data), READER_ONLY);
  const count = inboxCountOf(needsYouCountOf(reads), unread.data);
  const waitingFetching = needsYouFetching(reads);
  const unreadFetching = unread.isFetching;
  return { count, pending: waitingFetching || unreadFetching };
}
