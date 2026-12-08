import { DELETED_POST_DELIVERY_ERROR } from "@legion/contracts/dispatch-api-constants";

import type { Actor, DispatchEvent } from "../../api/types";
import { queuedWait } from "../conversation/delivery";
import {
  blockInvalidDescription,
  noRoleRecorder,
  pullRequestCloseLine,
} from "../issue/event-description";
import { textSourceOf } from "../refs/text-references";
import { askQuestionProse, askResolvedParts, eventProse, type SentencePart } from "./SentenceParts";

export function dateKey(iso: string): string {
  const date = new Date(iso);
  return `${date.getFullYear()}-${String(date.getMonth() + 1).padStart(2, "0")}-${String(date.getDate()).padStart(2, "0")}`;
}

function localDate(key: string): Date {
  const [year, month, day] = key.split("-").map(Number);
  return new Date(year ?? 1970, (month ?? 1) - 1, day ?? 1);
}

/** The heading a day falls under, in the reader's own words: Today, Yesterday, or the day
 *  written out. Both arguments are `dateKey` days, and `today` is read once for a whole list,
 *  so a reading that crosses midnight heads two entries of the same day alike. */
export function dayLabel(date: string, today: string): string {
  if (date === today) return "Today";

  const yesterday = localDate(today);
  yesterday.setDate(yesterday.getDate() - 1);
  if (date === dateKey(yesterday.toISOString())) return "Yesterday";

  const sameYear = date.slice(0, 4) === today.slice(0, 4);
  return new Intl.DateTimeFormat(undefined, {
    day: "numeric",
    month: "long",
    weekday: "long",
    ...(sameYear ? {} : { year: "numeric" }),
  }).format(localDate(date));
}

/** Whether two actors are the same writer: one session id, or one human login. */
function sameActor(left: Actor, right: Actor): boolean {
  return left.kind === right.kind && left.id === right.id;
}

/** One line of the Activity tab, as `SentencePart`s: an agent it names keeps its identity until
 *  `ActivityLine` draws it through `AgentName`, and a text of the record it quotes - an ask's
 *  question, a resolution's reason - stays a part the one reader draws (`SentenceParts`). */
export function activityDescription(event: DispatchEvent, previousStatus?: string): SentencePart[] {
  const description = describe(event, previousStatus);
  return typeof description === "string" ? [description] : description;
}

function describe(
  event: DispatchEvent,
  previousStatus: string | undefined
): string | SentencePart[] {
  switch (event.type) {
    case "project.created":
      return `created project ${event.payload.key}`;
    case "project.updated":
      return `updated project ${event.payload.key}`;
    // No build writes this event now: a project's default repository is on the project. An event
    // retained from an earlier build keeps its wording.
    case "settings.repo_project.updated":
      return `${event.payload.deleted ? "removed" : "updated"} repository mapping ${event.payload.mapping.repo}`;
    // No write clears a default now: a project always names the person its unowned work lands
    // on. An event retained from before that rule can record a clear, and keeps its wording.
    case "settings.project_default_assignee.updated":
      return event.payload.assignee === null
        ? `cleared the default assignee of ${event.payload.project}`
        : `set the default assignee of ${event.payload.project} to ${event.payload.assignee}`;
    case "settings.architecture_source.updated":
      return `${event.payload.deleted ? "removed" : "updated"} architecture source ${event.payload.source.repo}`;
    case "settings.spec_source.updated":
      return `${event.payload.deleted ? "removed" : "updated"} spec source ${event.payload.source.repo}`;
    // An event retained from before a project had several sources names no repository and
    // keeps its original wording.
    case "architecture.synced":
      return event.payload.repo === undefined
        ? `synced the architecture model at ${event.payload.commit.slice(0, 12)}`
        : `synced the architecture model from ${event.payload.repo} at ${event.payload.commit.slice(0, 12)}`;
    case "architecture.sync_failed":
      return event.payload.repo === undefined
        ? `failed to sync the architecture model: ${event.payload.error}`
        : `failed to sync the architecture model from ${event.payload.repo}: ${event.payload.error}`;
    case "user_state.updated":
      return "updated user state";
    case "user_agent_state.updated":
      return "updated agent conversation state";
    case "user_thread_state.updated":
      return "read a thread";
    case "decision.kept":
      return "kept a decision";
    case "priority.updated":
      return `${event.payload.change} priority ${event.payload.id}`;
    case "project.access_changed":
      return `changed access: ${event.payload.change.replace("_", " ")}`;
    case "project.controller_changed":
      return event.payload.session === null ? "cleared the controller" : "registered a controller";
    case "issue.created":
      return "created the issue";
    case "issue.updated":
      return previousStatus === "done" && event.payload.status !== "done"
        ? `reopened the issue into ${event.payload.status}`
        : "updated the issue";
    case "issue.closed":
      return "closed the issue";
    case "issue.claimed":
      return event.payload.previous_claim === undefined
        ? "claimed the issue"
        : ["took the claim from ", { actor: event.payload.previous_claim.actor }];
    case "issue.released": {
      // A release always carries the claim it cleared (the server appends the event only with a
      // claim in hand), so the only question is whose it was: naming the releaser's own claim
      // back at them reads as somebody else's.
      if (event.payload.reason === "closed") {
        return "released the claim with the close";
      }
      const released = event.payload.previous_claim.actor;
      return sameActor(released, event.actor)
        ? "released the claim"
        : ["released ", { actor: released }, "'s claim"];
    }
    case "issue.deployed":
      return `deployed ${event.payload.repo}#${event.payload.number} to production (run ${event.payload.run_id})`;
    case "issue.role_holders_changed":
      return event.payload.holders.length === 0
        ? "cleared the role holders"
        : `gave the roles to ${event.payload.holders.map((holder) => `${holder.role} ${holder.session}`).join(", ")}`;
    case "deploy.recorded":
      return `recorded a deploy of ${event.payload.program} in ${event.payload.repo} at ${event.payload.commit}, deployed ${event.payload.deployed_at}.`;
    case "handoff.recorded":
      return `recorded the ${event.payload.phase} handoff, version ${event.payload.version}`;
    case "artifact.created":
      return `added ${event.payload.artifact.name}`;
    case "artifact.renamed":
      return `renamed ${event.payload.previous_name} to ${event.payload.artifact.name}`;
    case "artifact.removed":
      return `removed ${event.payload.artifact.name}`;
    case "document.retired":
      return `retired ${event.payload.name}`;
    case "artifact.version":
      return `saved ${event.payload.name} v${event.payload.version.number}`;
    case "artifact.human_edited":
      return `edited ${event.payload.name} v${event.payload.from_version} to v${event.payload.to_version}`;
    case "comment.created":
      if (event.payload.ask_id !== null) {
        return event.payload.ask_question === undefined
          ? "replied to “an ask”"
          : [
              "replied to “",
              eventProse(
                event,
                "payload.ask_question",
                event.payload.ask_question,
                textSourceOf("ask", event.payload.ask_id, event.issue_key)
              ),
              "”",
            ];
      }
      if (event.payload.reply_to !== null) return "replied to a comment";
      // The quote is the document's own words where the comment was left, shown as the
      // characters they are: the reading list's `anchor-quote` (`DISPATCH_READING_SURFACES`).
      return `commented on ${event.payload.artifact_name}: “${event.payload.anchor?.quote ?? ""}”`;
    case "comment.answered":
      return "answered a comment";
    // Same rule as the issue timeline's line. A queued mention is the listener holding it for a
    // session that is not running, which is neither delivered nor refused, so it reads as queued
    // first, a queued repeat included; a repeat the stream recognised says so next. A failure
    // carrying the delete's words is the receipt the post's delete appended for a send it ended,
    // which says nothing of whether that send reached the session.
    case "comment.delivery":
      if (event.payload.state === "queued") {
        return `queued a comment mention for ${event.payload.target}, which ${queuedWait}`;
      }
      if (event.payload.duplicate === true) {
        return `already delivered a comment mention to ${event.payload.target}`;
      }
      if (event.payload.state !== "failed") {
        return `delivered a comment mention to ${event.payload.target}`;
      }
      return event.payload.error === DELETED_POST_DELIVERY_ERROR
        ? `the post's delete ended a comment mention to ${event.payload.target}`
        : `could not deliver a comment mention to ${event.payload.target}`;
    case "comment.resolved":
      return `resolved a comment on ${event.payload.artifact_name}`;
    case "comment.anchor_refreshed":
      return event.payload.anchor?.orphaned
        ? `made a comment on ${event.payload.artifact_name} lose its quote`
        : `re-anchored a comment on ${event.payload.artifact_name} after an edit`;
    case "comment.reopened":
      return `reopened a comment on ${event.payload.artifact_name}`;
    case "artifact.approved":
      return `approved ${event.payload.name} v${event.payload.version}`;
    case "artifact.changes_requested":
      return `requested changes on ${event.payload.name} v${event.payload.version}`;
    case "comment.edited":
      return `edited a comment on ${event.payload.artifact_name}`;
    case "comment.deleted":
      return `deleted a comment on ${event.payload.artifact_name}`;
    case "suggestion.accepted":
      return `accepted a suggestion on ${event.payload.artifact_name}`;
    case "suggestion.rejected":
      return `rejected a suggestion on ${event.payload.artifact_name}`;
    case "ask.resolved":
      return askResolvedParts(event);
    case "ask.opened":
      return ["asked “", askQuestionProse(event), "”"];
    case "ask.anchor_refreshed":
      return [
        event.payload.anchor?.orphaned
          ? "made an ask lose its quote: “"
          : "re-anchored an ask after an edit: “",
        askQuestionProse(event),
        "”",
      ];
    case "ask.rewriting":
    case "ask.rewrite_failed":
      // The question as the agent wrote it, which the rewrite keeps as its original.
      return [
        event.type === "ask.rewriting"
          ? "asked Dispatch to rewrite the question “"
          : "could not rewrite the question “",
        eventProse(
          event,
          "payload.rewrite.original.body",
          event.payload.rewrite.original.body,
          textSourceOf("ask", event.payload.id, event.issue_key)
        ),
        "”",
      ];
    case "ask.edited":
      return ['edited the question "', askQuestionProse(event), '"'];
    case "ask.handed_back":
      return ["handed “", askQuestionProse(event), "” back for approval"];
    case "ask.asked_of":
      // Who the ask waits on now. The payload names no login where it was handed to the
      // assignee of its own issue: an ask with no `asked_of` waits on that assignee, or on its
      // project's default assignee while the issue holds nobody.
      return [
        "handed “",
        askQuestionProse(event),
        `” to ${event.payload.asked_of ?? "the issue's assignee"}`,
      ];
    case "ask.answered":
      return [
        event.payload.previous_answer === undefined ? "answered “" : "changed the answer to “",
        askQuestionProse(event),
        "”",
      ];
    case "message.created":
      return "sent a message";
    case "message.delivery": {
      const target = event.payload.target ?? `session:${event.payload.session_id}`;
      // A message the listener holds for a session that is not running is not delivered yet. A
      // failed one reads as a mention's does: the delete's words mark a send the post's delete
      // ended, and any other failure a send that did not deliver it.
      if (event.payload.state === "queued") {
        return `queued a message for ${target}, which ${queuedWait}`;
      }
      if (event.payload.state !== "failed") {
        return "delivered a message";
      }
      return event.payload.error === DELETED_POST_DELIVERY_ERROR
        ? `the post's delete ended a message to ${target}`
        : `could not deliver a message to ${target}`;
    }
    case "message.accepted":
      return "took a message as its own turn";
    case "message.withdrawn":
      return "withdrew a queued message";
    case "message.answered":
      return "answered a message";
    case "message.edited":
      return "edited a message";
    case "message.deleted":
      return "deleted a message";
    case "child.status":
      return `moved ${event.payload.child_key} from ${event.payload.from} to ${event.payload.to}`;
    case "child.added":
      return `added child ${event.payload.child_key}`;
    case "child.removed":
      return `removed child ${event.payload.child_key}`;
    case "subscription.remove_requested":
      return [
        "requested unsubscribe for ",
        { sessionId: event.payload.session_id, storedTitle: undefined },
      ];
    case "subscription.removed":
      return [
        "unsubscribed ",
        { sessionId: event.payload.session_id, storedTitle: undefined },
        " from notifications",
      ];
    case "ask.follower_added":
      return event.actor.kind === "session" && event.actor.id === event.payload.session_id
        ? "followed an ask"
        : [
            "added ",
            { sessionId: event.payload.session_id, storedTitle: undefined },
            " to an ask's followers",
          ];
    case "ask.follower_removed":
      return event.actor.kind === "session" && event.actor.id === event.payload.session_id
        ? "unfollowed an ask"
        : [
            "removed ",
            { sessionId: event.payload.session_id, storedTitle: undefined },
            " from an ask's followers",
          ];
    case "thread.follower_added":
      return event.actor.kind === "session" && event.actor.id === event.payload.session_id
        ? "followed a thread"
        : [
            "added ",
            { sessionId: event.payload.session_id, storedTitle: undefined },
            " to a thread's followers",
          ];
    case "thread.follower_removed":
      return event.actor.kind === "session" && event.actor.id === event.payload.session_id
        ? "left a thread"
        : [
            "removed ",
            { sessionId: event.payload.session_id, storedTitle: undefined },
            " from a thread's followers",
          ];
    case "block.repaired":
      return `repaired server-owned state on block ${event.payload.block_id}`;
    case "block.invalid":
      return blockInvalidDescription(event.payload);
    case "result.recorded": {
      const { issue, role } = event.payload;
      const recorder = role !== "" ? role : noRoleRecorder(event.actor.kind, issue);
      return `recorded ${event.payload.verdict} for check ${event.payload.check_block_id} at ${event.payload.commit_sha} as ${recorder}`;
    }
    case "result.retracted":
      // The reason is shown as the characters it is, as the result it withdraws is: the reading
      // list's `check-retraction-reason` (`DISPATCH_READING_SURFACES`).
      return `retracted the result of check ${event.payload.check_block_id} at ${event.payload.commit_sha}: ${event.payload.reason}`;
    case "issue.pull_request_attribution_changed":
      return `moved pull request ${event.payload.repo}#${event.payload.number} from ${event.payload.from ?? "no issue"} to ${event.payload.to ?? "no issue"}, decided by ${event.payload.source}`;
    case "issue.pull_request_closed":
      return pullRequestCloseLine(event.payload, "closed");
    // Same rule as the issue timeline's line: the outbox, as a system actor, reports an event's
    // copy for a role that reached no session, and why it stopped keeping it.
    case "role.undelivered": {
      const head = `did not deliver event ${event.payload.event_id} (${event.payload.event_type}) to role ${event.payload.role}`;
      const keeps = event.payload.keeps;
      return event.payload.reason === "expired"
        ? `${head}: it was kept ${keeps} time${keeps === 1 ? "" : "s"} for an hour and no session took it`
        : `${head}: Envoy no longer held it after ${keeps} keep${keeps === 1 ? "" : "s"}`;
    }
  }
}

/** One event of the issue's history as the Activity tab lists it, with the dividers that break
 *  the list into days and mark where the reader's watermark falls. */
export type ActivityItem =
  | {
      kind: "event";
      id: string;
      at: string;
      author: Actor;
      description: SentencePart[];
      event: DispatchEvent;
      seq: number;
    }
  | { kind: "day-divider"; id: string; date: string; label: string }
  | { kind: "unread-divider"; id: "unread-divider" };

export interface ActivityInput {
  events: DispatchEvent[];
  /** `user_issue_state.last_read_seq`; the Conversation is its only writer. */
  lastReadSeq: number;
  /** Local YYYY-MM-DD. */
  today: string;
}

/**
 * Every event of the issue, newest first, one line each: no grouping into turns and no hiding,
 * which is what separates this list from the Conversation's. A line's description is read in
 * sequence order, so `issue.updated` can say what status it reopened from.
 */
export function buildActivityItems({ events, lastReadSeq, today }: ActivityInput): ActivityItem[] {
  const lines: Extract<ActivityItem, { kind: "event" }>[] = [];
  let previousIssueStatus: string | undefined;

  for (const event of [...events].sort((left, right) => left.seq - right.seq)) {
    lines.push({
      kind: "event",
      id: `activity:${event.id}`,
      at: event.created_at,
      author: event.actor,
      description: activityDescription(event, previousIssueStatus),
      event,
      seq: event.seq,
    });
    if (
      event.type === "issue.created" ||
      event.type === "issue.updated" ||
      event.type === "issue.closed"
    ) {
      previousIssueStatus = event.payload.status;
    }
  }

  // The divider sits between the newest read line and the oldest unread one, so it is drawn only
  // when the loaded pages hold both.
  let unreadPlaced = !(
    lines.some((line) => line.seq <= lastReadSeq) && lines.some((line) => line.seq > lastReadSeq)
  );
  const items: ActivityItem[] = [];
  let currentDay: string | undefined;

  for (let index = lines.length - 1; index >= 0; index -= 1) {
    const line = lines[index] as Extract<ActivityItem, { kind: "event" }>;
    const day = dateKey(line.at);
    if (day !== currentDay) {
      currentDay = day;
      items.push({ kind: "day-divider", id: `day:${day}`, date: day, label: dayLabel(day, today) });
    }
    if (!unreadPlaced && line.seq <= lastReadSeq) {
      items.push({ kind: "unread-divider", id: "unread-divider" });
      unreadPlaced = true;
    }
    items.push(line);
  }

  return items;
}
