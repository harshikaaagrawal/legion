import { useQuery, useQueryClient } from "@tanstack/react-query";
import { type ReactNode, useState } from "react";

import {
  api,
  isFollowerNotFound,
  isSubscriberNotFound,
  removedEvenIfGone,
  type WriteBounds,
} from "../../api/client";
import { invalidateWaitingForPaused } from "../../api/query-client";
import { useReadBound } from "../../api/read-bound";
import type { Ask, AskFollower, IssueDetails, Subscriber } from "../../api/types";
import { pressOfWrite, type WritePress } from "../../components/focus-place";
import { heldPress, useHeldThroughAnswer } from "../../components/held-press";
import { QueryError } from "../../components/QueryError";
import { useTooltips } from "../../components/tooltips";
import { useIsHuman } from "../../hooks/useIsHuman";
import { textMutedOnSurface } from "../../theme/shell-classes";
import { RouteReachUnknownMarker, UnreachableRouteMarker } from "../issue/RouteReach";
import { UnsubscribeDialog } from "../issue/UnsubscribeDialog";
import { AgentName, useAgentText } from "../refs/AgentName";
import { sessionChipClassName, sessionRemoveButtonClassName } from "../refs/SessionChip";
import { stoppedNote, useKeyedWrite } from "../writes/useKeyedWrite";

const removeAskFollower = (askId: string, sessionId: string, bounds: WriteBounds): Promise<void> =>
  api.removeAskFollower(askId, sessionId, bounds);

const EMPTY_SUBSCRIBERS: readonly Subscriber[] = [];

/** What the card says where the read of its recipients after an Unfollow or an Unsubscribe has
 *  not settled once its hold ran out, before the reason (`useReadBound`). */
const RECIPIENTS_NOT_LOADED = "Could not load the recipients.";

/** The ask's owner, whose topic subscribers also hear every event on the ask. An ask on an
 *  issue (including one in an issue-linked document) routes through the issue's topics; an
 *  ask on a project document routes through the document's. */
type AskOwner = Pick<Ask, "artifact_id" | "issue_key">;

/** The topic family an ask's owner routes through: the issue's or the document's, as a press of
 *  the card's Unsubscribe carries it. */
interface OwnerSubscription {
  id: string;
  label: string;
  list: () => Promise<Subscriber[]>;
  noun: "issue" | "document";
  remove: (sessionId: string, bounds: WriteBounds) => Promise<void>;
}

/** The subscribers list shared with the owner's header: the issue's Subscribed agents panel
 *  (`IssueHeader`) or the project document page. Same key, so a removal from either surface
 *  refreshes both, and a `subscription.removed` on the live event feed refreshes this card too. */
function ownerSubscription(owner: AskOwner): OwnerSubscription | undefined {
  if (owner.issue_key !== null) {
    const key = owner.issue_key;
    return {
      id: key,
      label: key,
      list: () => api.getIssueSubscribers(key),
      noun: "issue",
      remove: (sessionId, bounds) => api.unsubscribeIssueSession(key, sessionId, bounds),
    };
  }
  if (owner.artifact_id !== undefined && owner.artifact_id !== null) {
    const id = owner.artifact_id;
    return {
      id,
      label: "this document",
      list: () => api.getArtifactSubscribers(id),
      noun: "document",
      remove: (sessionId, bounds) => api.unsubscribeArtifactSession(id, sessionId, bounds),
    };
  }
  return undefined;
}

export interface AskRecipientsProps {
  askId: string;
  /** The session holding the claim on the ask's issue, from the same thread read. */
  claimant: string | null;
  /** Oldest first, as `GET /api/v1/asks/{id}` returns them. */
  followers: readonly AskFollower[];
  owner: AskOwner;
  /** Write seam for tests; defaults to the real API. */
  removeFollower?: (askId: string, sessionId: string, bounds: WriteBounds) => Promise<void>;
  /** The ask's issue's route (`session:<id>` or `role:<name>`), from the same thread read. */
  route: string | null;
  /** The live session the route reaches now (the routed session, or the role's holder), from the
   *  same thread read; null when nobody holds the route or the listener did not say. */
  routeHolder: string | null;
  /** Whether the route reaches anyone, from the same thread read: `unknown` when the Envoy
   *  listener did not answer, so a null `routeHolder` says nothing about who receives it. */
  routeStatus: IssueDetails["route_status"];
}

/** A row the ask reaches through its issue rather than through a follow or a subscription: the
 *  claimant (`via claim`) or the route (`via route`). Neither is removable from the card; the
 *  claim and the route change on the issue. */
export interface IssueReachRow {
  /** The session the row reaches, or the route itself (`role:<name>`) while no session is known
   *  to hold it. */
  id: string;
  /** Whether a session receives through the row now. A role route that no session holds does
   *  not: its row names the route with the issue's `Nobody holds it right now` marker
   *  (`UnreachableRouteMarker`), and `Reaches N` leaves it out. */
  reaches: boolean;
  /** Set on the route's row while the listener did not answer (`route_status: unknown`): the row
   *  carries the issue's `Route reach unknown` marker (`RouteReachUnknownMarker`) and claims
   *  neither that the route reaches someone nor that nobody holds it. A `session:<id>` route still
   *  names and counts its session, which
   *  is published to either way (its running state is the registry's, as for every agent); a
   *  role route names the bare route, uncounted, and the count says the route reaches an unknown
   *  number more (`reachLabel`). */
  reachUnknown?: true;
  /** `via claim`, `via route`, or `via route (role:<name>)` on the session holding a role route. */
  via: string;
}

/** Every row the card lists, each session once, and how many distinct sessions they reach. */
export interface Reach {
  /** Distinct sessions a person's answer and replies are known to reach now: the `Reaches N`
   *  count. */
  count: number;
  issueRows: IssueReachRow[];
  /** The session the route delivers to: its holder, else a `session:<id>` route's own session
   *  (offline or unjudged, since the listener does not list it). Undefined for no route or a role
   *  route with no known holder. */
  routeSession: string | undefined;
  /** The owner's subscribers that are not followers, in the order the subscribers read lists them. */
  subscribers: Subscriber[];
  /** A role route the listener could not judge: it may reach a session `count` leaves out. */
  unknownRoute: boolean;
}

/** The routing list's heading, `Reaches N`, or `Reaches N + route (unknown)` while a role route's
 *  reach is unknown, so the count never reads as the route reaching nobody. */
export function reachLabel({ count, unknownRoute }: Pick<Reach, "count" | "unknownRoute">): string {
  return unknownRoute ? `Reaches ${count} + route (unknown)` : `Reaches ${count}`;
}

/**
 * Lists each receiving session once: as a follower, else as a subscriber (both keep their
 * control), else under `via claim`, else under `via route`. The route's receiving session goes
 * through the same dedupe as the claimant's, so a role holder that is also the claimant, a
 * follower or a subscriber is counted once. A role route no session holds is listed as the route
 * itself and counted nowhere, since it reaches nobody now. While the listener did not answer
 * (`routeStatus` `unknown`) the route's row is marked reach unknown: a role route is still the
 * bare route, uncounted, and flagged `unknownRoute` so the count does not read as reaching nobody;
 * a session route still counts its session, which is published to either way.
 */
export function reachRows({
  claimant,
  followers,
  route,
  routeHolder,
  routeStatus,
  subscribers: subscriberRows,
}: {
  claimant: string | null;
  followers: readonly AskFollower[];
  route: string | null;
  routeHolder: string | null;
  routeStatus: IssueDetails["route_status"];
  subscribers: readonly Subscriber[];
}): Reach {
  const listed = new Set(followers.map((follower) => follower.session_id));
  const subscribers = subscriberRows.filter((subscriber) => !listed.has(subscriber.session_id));
  for (const subscriber of subscribers) {
    listed.add(subscriber.session_id);
  }
  const issueRows: IssueReachRow[] = [];
  const unknown = route !== null && routeStatus === "unknown";
  const addIssueRow = (sessionId: string, via: string, reachUnknown = false): void => {
    if (listed.has(sessionId)) {
      return;
    }
    listed.add(sessionId);
    issueRows.push(
      reachUnknown
        ? { id: sessionId, reaches: true, reachUnknown, via }
        : { id: sessionId, reaches: true, via }
    );
  };
  if (claimant !== null) {
    addIssueRow(claimant, "via claim");
  }
  const role = route?.startsWith("role:") === true;
  const routeSession =
    routeHolder ?? (route?.startsWith("session:") ? route.slice("session:".length) : undefined);
  if (routeSession !== undefined) {
    addIssueRow(routeSession, role ? `via route (${route})` : "via route", unknown);
  } else if (route !== null && role) {
    issueRows.push(
      unknown
        ? { id: route, reaches: false, reachUnknown: true, via: "via route" }
        : { id: route, reaches: false, via: "via route" }
    );
  }
  return {
    count: listed.size,
    issueRows,
    routeSession,
    subscribers,
    unknownRoute: unknown && role && routeSession === undefined,
  };
}

type Confirming =
  | { kind: "follower"; sessionId: string }
  | { kind: "subscriber"; sessionId: string };

/**
 * Every session the server routes this ask's answer and replies to, under a `Reaches N` heading,
 * in the popover the asker's chevron opens on the card (`ask-body/AskAsker.tsx`), so the list is
 * one click away and takes no line of the card itself: the
 * ask's followers (every session that wrote to the ask, minus any that unfollowed); then the
 * session holding the issue's claim, under `via claim`, and the session the issue's route reaches,
 * under `via route` (`via route (role:<name>)` for a role's holder; the bare `role:<name>`,
 * uncounted and marked as held by nobody, while nobody holds the role); then every session
 * subscribed to the owner's topic family, under `via issue subscription` (or `via document
 * subscription`). Each session is listed and counted once (`reachRows`): as a follower, else as a
 * subscriber, else via the claim, else via the route, so a session keeps the control it has. Each
 * session is drawn by `AgentName`: its name, its state from the agent registry - running,
 * unresponsive or not running - (not the subscribers endpoint's `live`, a second snapshot taken
 * at another time; unknown, not offline, while the registry's latest read failed), and its live
 * link. A session that has missed its heartbeats is still reached and still counted: the
 * listener stores what is sent to it, so its row differs only by that mark. While the listener
 * did not answer, the route's row carries the issue page's `Route reach unknown` marker, and a
 * role route then reads `Reaches N + route (unknown)` (`reachLabel`). A follower's Unfollow and
 * a subscriber's Unsubscribe each confirm first, name what still reaches the session (a
 * subscription, the claim or the route, or that a role route nobody is known to hold may, while
 * its reach is unknown), and then cut the route that actually delivers; the claim and route rows
 * have no control, since both change on the issue. Every Unfollow is held from the press that
 * confirms one until the commit after its write's answer, and every Unsubscribe the same way
 * (`useHeldThroughAnswer`), never disabled: the dialog hands the focus back to the one that
 * opened it, which keeps it, and a press of a held one opens nothing. A write stays pending
 * until the read its landing starts has answered, which is the read that takes the session's
 * chip away, so the pressed control stays held until it goes with its chip. That wait has a
 * bound of its own, the request deadline (`useReadBound`): a read the network does not answer,
 * as offline, lets the controls go then, and the card says
 * why its recipients are not read. A subscriber whose only matching topic is wider than this
 * owner (e.g. `notifications.dispatch.>`) names that topic and has no control, as the header's
 * Subscribed agents panel does. While the subscribers fetch is out, the heading reads
 * `Recipients` and counts nobody, since the subscribers it would add are not read yet. When the
 * fetch fails, the card says so with a retry - the shared refilling notice while Envoy's agent
 * list refills - and counts nobody, instead of passing the follower count off as the whole set.
 */
export function AskRecipients({
  askId,
  claimant,
  followers,
  owner,
  removeFollower = removeAskFollower,
  route,
  routeHolder,
  routeStatus,
}: AskRecipientsProps): ReactNode {
  const queryClient = useQueryClient();
  const subscription = ownerSubscription(owner);
  // The subscribers endpoints need the `person` scope, which a signed-in browser holds; the card
  // only asks once the sign-in read says the principal is a user, so nothing without the scope
  // cycles on a 403.
  const human = useIsHuman();
  const readsSubscribers = subscription !== undefined && human;
  // Same key as the issue header (`IssueHeader`) and the project document page
  // (`DocumentPage`), so an Inbox of cards on one issue shares one fetch with its header. Each
  // fetch is two Envoy listener round trips (interests + sessions), so it is held fresh for a
  // while rather than refetched on every mount and focus; the event feed's invalidation still
  // refreshes it.
  const subscribersQuery = useQuery({
    enabled: readsSubscribers,
    queryKey: ["subscribers", subscription?.id],
    queryFn: () => {
      if (subscription === undefined) {
        throw new Error("Ask recipients query requires an owner.");
      }
      return subscription.list();
    },
    staleTime: 30_000,
  });
  const subscriberRows = subscribersQuery.data ?? EMPTY_SUBSCRIBERS;
  const text = useAgentText();
  // Inside `NoTooltips` no row sets a `title`: a session's id and a wide subscription's reason
  // are tooltips, which that surface draws none of.
  const tooltips = useTooltips();
  const { count, issueRows, routeSession, subscribers, unknownRoute } = reachRows({
    claimant,
    followers,
    route,
    routeHolder,
    routeStatus,
    subscribers: subscriberRows,
  });
  // `Reaches N` waits on the subscriber read when one runs: until it answers, the count would be
  // of the followers, the claimant and the route alone, short of the subscribers it then adds.
  // It holds back on a read that failed too, which says nothing of how many there are, and the
  // card says why instead. With no read to run, it counts at once every recipient the card has:
  // an ask on neither an issue nor a document has no subscribers to read. The sign-in check
  // (`human`) holds back no read in the app, since `AuthGate` (`app.tsx`) draws the dashboard
  // only for a signed-in person.
  const counted = !readsSubscribers || (!subscribersQuery.isPending && !subscribersQuery.isError);
  const [confirming, setConfirming] = useState<Confirming | undefined>(undefined);
  // Each is a `DELETE`: made again after one that landed, it finds the session off the ask
  // already (`404 FOLLOWER_NOT_FOUND`, `404 SUBSCRIBER_NOT_FOUND`), which is the change done
  // (`removedEvenIfGone`). Each press carries the ask, or the owner's subscription, it is of:
  // `retry()` runs the newest render's `write` with the press's own values (`useKeyedWrite`),
  // and a host may draw one card for one ask after another, so the Retry of a press the reader
  // stopped, and what its landing reads again, are of that press's ask, not of the one the card
  // shows.
  // Each write stays pending through the read its landing starts, for the request deadline at
  // the most (`useReadBound`): an Unfollow through the read of the ask's thread, which lists its
  // followers, and an Unsubscribe through the read of the owner's subscribers. Each read has one
  // hold for every card of it, and `unsettled` is why such a read has not settled once its hold
  // ran out, until it settles or the next write of the same read lands. The read waits on a fetch
  // the network had already paused too (`invalidateWaitingForPaused`), which the bound ends as
  // well. The hold is the press's the write began under (`pressOfWrite`), never a later press of
  // the reader's on the card.
  const [unfollowUnsettled, holdUnfollowThrough] = useReadBound(["ask-thread", askId]);
  const [unsubscribeUnsettled, holdUnsubscribeThrough] = useReadBound([
    "subscribers",
    subscription?.id,
  ]);
  const unsettled = unfollowUnsettled ?? unsubscribeUnsettled;
  const unfollow = useKeyedWrite({
    method: "DELETE",
    write: (press: { askId: string; sessionId: string }, bounds) =>
      removedEvenIfGone(removeFollower(press.askId, press.sessionId, bounds), isFollowerNotFound),
    label: (press) => `${text.sessionText(press.sessionId, undefined)} taken off this ask`,
    onMutate: pressOfWrite,
    onSuccess: (_result, press, writePress: WritePress) =>
      holdUnfollowThrough(
        invalidateWaitingForPaused(queryClient, ["ask-thread", press.askId]),
        writePress
      ),
  });
  const unsubscribe = useKeyedWrite({
    method: "DELETE",
    write: async (
      press: { sessionId: string; subscription: OwnerSubscription | undefined },
      bounds
    ) => {
      if (press.subscription === undefined) {
        throw new Error("Ask recipients unsubscribe requires an owner.");
      }
      await removedEvenIfGone(
        press.subscription.remove(press.sessionId, bounds),
        isSubscriberNotFound
      );
    },
    label: (press) =>
      `${text.sessionText(press.sessionId, subscribers.find((row) => row.session_id === press.sessionId)?.title)} unsubscribed from ${press.subscription?.label ?? "this ask"}`,
    onMutate: pressOfWrite,
    onSuccess: (_result, press, writePress: WritePress) =>
      holdUnsubscribeThrough(
        invalidateWaitingForPaused(queryClient, ["subscribers", press.subscription?.id]),
        writePress
      ),
  });
  const unfollowHeld = useHeldThroughAnswer(unfollow.isPending);
  const unsubscribeHeld = useHeldThroughAnswer(unsubscribe.isPending);

  if (
    followers.length === 0 &&
    issueRows.length === 0 &&
    subscribers.length === 0 &&
    !subscribersQuery.isError
  ) {
    return null;
  }

  // A follower carries no title of its own: it reads by its registry title, else its short id.
  const followerLabel = (sessionId: string): string => text.sessionText(sessionId, undefined);
  const viaLabel = subscription === undefined ? "" : `via ${subscription.noun} subscription`;
  // What still delivers to a session once its claim or route is all that is left; the route's
  // session is a role's holder too. A role route the listener could not judge may be held by any
  // session, so one not otherwise known to be reached is told it may still hear the ask.
  const issueReach = (sessionId: string): string | undefined => {
    if (sessionId === claimant) {
      return "A person's answer and replies still reach them through the claim.";
    }
    if (sessionId === routeSession) {
      return "A person's answer and replies still reach them through the route.";
    }
    if (unknownRoute) {
      return "A person's answer and replies may still reach them through the route: Dispatch could not tell who holds it.";
    }
    return undefined;
  };
  // What still delivers to a session once it is unfollowed, named by the group it moves into.
  const stillReachesUnfollowed = (sessionId: string): string => {
    if (subscription !== undefined && subscriberRows.some((row) => row.session_id === sessionId)) {
      return `Its answer and replies still reach them through the ${subscription.noun} subscription.`;
    }
    return issueReach(sessionId) ?? "Its answer and replies will no longer reach them.";
  };

  return (
    <section aria-label="Recipients">
      <h3 className={`text-xs font-semibold tracking-wide uppercase ${textMutedOnSurface}`}>
        {counted ? reachLabel({ count, unknownRoute }) : "Recipients"}
      </h3>
      {followers.length === 0 ? null : (
        <ul aria-label="Followers" className="mt-2 flex flex-wrap gap-2">
          {followers.map((follower) => (
            <li className={sessionChipClassName} key={follower.session_id}>
              <span title={tooltips ? follower.session_id : undefined}>
                <AgentName sessionId={follower.session_id} storedTitle={undefined} />
              </span>
              <button
                className={sessionRemoveButtonClassName}
                {...heldPress(unfollowHeld, () =>
                  setConfirming({ kind: "follower", sessionId: follower.session_id })
                )}
                type="button"
              >
                Unfollow
              </button>
            </li>
          ))}
        </ul>
      )}
      {issueRows.length === 0 ? null : (
        <ul aria-label="Via claim or route" className="mt-2 flex flex-wrap gap-2">
          {issueRows.map((row) => (
            <li className={sessionChipClassName} key={`${row.via}:${row.id}`}>
              {row.reaches ? (
                <span title={tooltips ? row.id : undefined}>
                  <AgentName sessionId={row.id} storedTitle={undefined} />
                </span>
              ) : (
                <span title={tooltips ? row.id : undefined}>{row.id}</span>
              )}
              <span className="text-xs italic">{row.via}</span>
              {row.reachUnknown ? (
                <RouteReachUnknownMarker />
              ) : row.reaches ? null : (
                <UnreachableRouteMarker
                  issue={{
                    route: row.id,
                    route_holder: null,
                    route_status: routeStatus,
                    route_status_reason: null,
                  }}
                />
              )}
            </li>
          ))}
        </ul>
      )}
      {subscribers.length === 0 ? null : (
        <>
          <p className={`mt-1.5 text-xs italic ${textMutedOnSurface}`}>{viaLabel}</p>
          <ul
            aria-label={`Via ${subscription?.noun} subscription`}
            className="mt-1 flex flex-wrap gap-2"
          >
            {subscribers.map((subscriber) => (
              <li className={sessionChipClassName} key={subscriber.session_id}>
                <span title={tooltips ? subscriber.session_id : undefined}>
                  <AgentName sessionId={subscriber.session_id} storedTitle={subscriber.title} />
                </span>
                {subscriber.removable ? (
                  <button
                    className={sessionRemoveButtonClassName}
                    {...heldPress(unsubscribeHeld, () =>
                      setConfirming({ kind: "subscriber", sessionId: subscriber.session_id })
                    )}
                    type="button"
                  >
                    Unsubscribe
                  </button>
                ) : (
                  <span
                    className="text-xs italic"
                    title={
                      tooltips
                        ? `Subscribed only via ${subscriber.via}, which also covers other issues and documents — cannot unsubscribe just this one`
                        : undefined
                    }
                  >
                    via {subscriber.via}
                  </span>
                )}
              </li>
            ))}
          </ul>
        </>
      )}
      {subscribersQuery.isError ? (
        <div className="mt-2">
          <QueryError
            error={subscribersQuery.error}
            message="Subscribers unavailable — Envoy listener unreachable."
            onRetry={() => subscribersQuery.refetch()}
            retrying={subscribersQuery.isFetching}
          />
        </div>
      ) : null}
      {unfollow.isError ? (
        <div className="mt-2">
          <QueryError
            message={stoppedNote(unfollow, "the unfollow", "made") ?? "Could not unfollow."}
            onRetry={unfollow.retry}
            retrying={unfollow.isPending}
          />
        </div>
      ) : null}
      {unsubscribe.isError ? (
        <div className="mt-2">
          <QueryError
            message={
              stoppedNote(unsubscribe, "the unsubscribe", "made") ?? "Could not unsubscribe."
            }
            onRetry={unsubscribe.retry}
            retrying={unsubscribe.isPending}
          />
        </div>
      ) : null}
      {unsettled === undefined ? null : (
        <div className="mt-2">
          {/* A read of the recipients that outlived its hold: the card says why, with no Retry,
              since the read is still out and draws the recipients once it answers. */}
          <QueryError message={`${RECIPIENTS_NOT_LOADED} ${unsettled}.`} />
        </div>
      )}
      {confirming === undefined ? null : confirming.kind === "follower" ? (
        // Unfollowing cuts the follower route only: a session that is also the claimant, the
        // route session, or subscribed to the owner still hears the ask, and the card then shows
        // it under that group.
        <UnsubscribeDialog
          label="Unfollow"
          message={`Unfollow ${followerLabel(confirming.sessionId)} from this ask? ${stillReachesUnfollowed(
            confirming.sessionId
          )} They will be told.`}
          onCancel={() => setConfirming(undefined)}
          onConfirm={() => {
            unfollow.mutate({ askId, sessionId: confirming.sessionId });
            setConfirming(undefined);
          }}
        />
      ) : (
        // Unsubscribing cuts the subscription only: a claimant or the route session still hears a
        // person's answer and replies, and the card then shows it under that group.
        <UnsubscribeDialog
          message={[
            `Unsubscribe ${text.sessionText(confirming.sessionId, subscribers.find((row) => row.session_id === confirming.sessionId)?.title)} from ${subscription?.label}?`,
            issueReach(confirming.sessionId),
            "They will be told.",
          ]
            .filter((part) => part !== undefined)
            .join(" ")}
          onCancel={() => setConfirming(undefined)}
          onConfirm={() => {
            unsubscribe.mutate({ sessionId: confirming.sessionId, subscription });
            setConfirming(undefined);
          }}
        />
      )}
    </section>
  );
}
