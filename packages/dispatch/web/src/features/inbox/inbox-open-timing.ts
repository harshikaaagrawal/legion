import { DISPATCH_TIMING_GET_ROUTES } from "@legion/contracts/dispatch-api-limits";
import { type QueryKey, useQuery, useQueryClient } from "@tanstack/react-query";
import { createContext, type RefObject, use, useLayoutEffect, useRef } from "react";

import { api } from "../../api/client";
import { askThreadQuery } from "../../api/queries";
import {
  armInboxOpenBound,
  beginNamedPress,
  drawInboxOpenResult,
  dropNamedPress,
  type InboxPressRoute,
  type NamedInboxPress,
} from "../../lib/browser-timings";
import { TIMING_MARK } from "../../lib/timing-contract";

export interface InboxOpenTiming {
  readonly press: NamedInboxPress;
  readonly isCurrent: () => boolean;
  readonly canTimeRead: (queryHash: string) => boolean;
  /** The thread's own query the open's result reads (the ask, comment list, message list or
   *  session messages), whether or not it held data at the press, and that read's route
   *  (`useInboxOpenRead`). No other read the result waits on, such as a document read, is held. */
  read?: { readonly hash: string; readonly route: InboxPressRoute };
  /** The number of result hooks (`useInboxOpenResult`) that currently have the result's data.
   *  At zero, the result still waits on its thread's own read for data. */
  ready: number;
  /** The hash of the query whose read the open times: its first attempt, and each retry the
   *  page makes of it (`useInboxOpenRead`). */
  timed?: string;
  result?: object;
}

interface InboxOpenSelection {
  readonly id: string;
  readonly priorReads: ReadonlySet<string>;
  readonly timing: InboxOpenTiming;
  readonly endBound: () => void;
}

/** Puts `next` in `slot`. The open it replaces is no longer the selection, so its bound ends. */
function select(
  slot: RefObject<InboxOpenSelection | undefined>,
  next: InboxOpenSelection | undefined
): void {
  const previous = slot.current;
  slot.current = next;
  if (previous !== next) previous?.endBound();
}

export function useInboxOpenTiming(
  selectedId: string | undefined,
  paneRef: RefObject<HTMLElement | null>
) {
  const client = useQueryClient();
  const slot = useRef<InboxOpenSelection | undefined>(undefined);
  useLayoutEffect(() => {
    // A filter can remove the pane while the selection still holds the row's ID.
    if (slot.current?.id !== selectedId || paneRef.current === null) select(slot, undefined);
  });
  useLayoutEffect(() => {
    const onVisibilityChange = () => {
      if (document.hidden) select(slot, undefined);
    };
    document.addEventListener("visibilitychange", onVisibilityChange);
    return () => {
      document.removeEventListener("visibilitychange", onVisibilityChange);
      select(slot, undefined);
    };
  }, []);
  useLayoutEffect(
    () =>
      // A failed attempt can still be followed by a retry (`queryRetry`, `api/query-client.ts`).
      // Once the page gives the query up (`error` with no fetch out), the open sends no mark,
      // even if that query still holds cached data.
      client.getQueryCache().subscribe(({ query, type }) => {
        const open = slot.current?.timing;
        const { fetchStatus, status } = query.state;
        if (
          type === "updated" &&
          open?.read?.hash === query.queryHash &&
          status === "error" &&
          fetchStatus === "idle"
        ) {
          dropNamedPress(open.press);
        }
      }),
    [client]
  );

  const start = (id: string, event: Event | undefined) => {
    // A second press on this row does not replace its open.
    if (id === selectedId) {
      if (slot.current?.id !== id) select(slot, undefined);
      return;
    }
    const press = beginNamedPress(TIMING_MARK.inboxOpen, event);
    if (press?.name !== TIMING_MARK.inboxOpen) {
      select(slot, undefined);
      return;
    }
    // The thread can mount later, after a read that was in flight here has already settled.
    const priorReads = new Set<string>();
    for (const query of client.getQueryCache().getAll()) {
      if (query.state.data !== undefined || query.state.fetchStatus !== "idle") {
        priorReads.add(query.queryHash);
      }
    }
    const timing: InboxOpenTiming = {
      canTimeRead: (hash) => slot.current?.timing === timing && !slot.current.priorReads.has(hash),
      isCurrent: () => slot.current?.timing === timing,
      press,
      ready: 0,
    };
    // While the open's result has no data, its thread's own read is out while that read's query
    // fetches: an attempt of it is out, or the page waits to ask again after a failed one, whether
    // the open times that read or found it out already. A fetch of that query once the result has
    // its data is not that read, and no other read the result waits on, such as a document read,
    // is named.
    const readOut = () => {
      const { read } = timing;
      if (read === undefined || timing.ready > 0) return;
      const query = client.getQueryCache().get(read.hash);
      return query?.state.fetchStatus === "fetching" ? read.route : undefined;
    };
    select(slot, {
      endBound: armInboxOpenBound(press, timing.isCurrent, readOut),
      id,
      priorReads,
      timing,
    });
  };
  return { slot, start };
}

export const InboxOpenContext = createContext<InboxOpenTiming | undefined>(undefined);

/** The open's hold on its thread's own read, of `queryKey` and `route`: the open's result waits on
 *  that read while it has no data, and `read` times its attempts for the open's press when the
 *  open makes it. It is the only read an open names at its bound; a document read is never one. */
export function useInboxOpenRead(queryKey: QueryKey, route: InboxPressRoute) {
  const open = use(InboxOpenContext);
  const client = useQueryClient();
  const before = open === undefined ? undefined : client.getQueryState(queryKey);
  const cold = before === undefined || (before.data === undefined && before.fetchStatus === "idle");
  const queryHash =
    open === undefined ? undefined : client.defaultQueryOptions({ queryKey }).queryHash;
  useLayoutEffect(() => {
    // The open's result reads this query whether or not it holds data: a list the cache holds
    // can lack the thread's root, and the result then waits for the list's refetch. The open
    // waits on this read, timed or found already out, untimed: once the page gives it up, the
    // open ends (`useInboxOpenTiming`), and while the result has no data and the read is out at
    // the open's bound, the open's over-bound mark names its route (`armInboxOpenBound`). No
    // other read the result waits on, such as a document read, is named there.
    if (open === undefined || queryHash === undefined || !open.isCurrent() || open.press.marked) {
      return;
    }
    open.read = { hash: queryHash, route };
  }, [open, queryHash, route]);
  return {
    open,
    read: <T extends object>(request: (press?: NamedInboxPress) => Promise<T>): Promise<T> => {
      if (open === undefined || queryHash === undefined || !open.isCurrent() || open.press.marked) {
        return request();
      }
      const query = client.getQueryCache().get(queryHash);
      if (query === undefined || query.state.data !== undefined) return request();
      // The open times the first attempt of a cold read it makes, and each retry of that read
      // while it has no answer: every attempt the read's result waits for is timed for the press.
      // A read that was out or answered before the press is not the open's to time.
      if (open.press.attempted ? open.timed !== queryHash : !cold || !open.canTimeRead(queryHash)) {
        return request();
      }
      open.timed = queryHash;
      return request(open.press).then((data) => {
        if (open.press.request !== undefined) {
          open.result = data;
        }
        return data;
      });
    },
  };
}

/** Both the pane's kind check and its card share the same ask query. */
export function useInboxAskRead(threadId: string) {
  const options = askThreadQuery(threadId);
  const { open, read } = useInboxOpenRead(options.queryKey, DISPATCH_TIMING_GET_ROUTES.ask);
  const thread = useQuery({
    ...options,
    queryFn: () => read((press) => api.getAsk(threadId, press)),
  });
  return { open, thread };
}

/** Watches for the draw of the open's result once its data is there. The reading pane also calls
 *  this with no data for a thread, so each ready call holds its own count until its cleanup.
 *  An empty call cannot clear another call's readiness. */
export function useInboxOpenResult(
  open: InboxOpenTiming | undefined,
  data: object | undefined,
  threadId: string,
  target: "thread" | "ask" = "thread"
): void {
  const hasResult = data !== undefined;
  const matchesResponse = hasResult && open?.result === data;
  useLayoutEffect(() => {
    if (open === undefined || !hasResult) return;
    open.ready += 1;
    return () => {
      open.ready -= 1;
    };
  }, [hasResult, open]);
  useLayoutEffect(() => {
    if (open === undefined || !hasResult) return;
    const id = CSS.escape(threadId);
    const selector =
      target === "ask"
        ? `#inbox-pane :is([data-ask-card="${id}"], [data-ask-record="${id}"], [data-inbox-approval-question="${id}"])`
        : `#inbox-pane [data-inbox-thread="${id}"]`;
    return drawInboxOpenResult(open.press, selector, open.isCurrent, matchesResponse);
  }, [hasResult, matchesResponse, open, target, threadId]);
}
