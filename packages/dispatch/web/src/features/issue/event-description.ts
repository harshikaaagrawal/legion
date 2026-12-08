import type {
  BlockInvalidEventPayload,
  CommentDeliveryEventPayload,
  IssueEventPayload,
  IssuePullRequestClosedEventPayload,
  MessageDeliveryEventPayload,
} from "@legion/contracts";
import { DELETED_POST_DELIVERY_ERROR } from "@legion/contracts/dispatch-api-constants";
import type { DispatchEvent } from "../../api/types";
import {
  askQuestionProse,
  askResolvedParts,
  eventProse,
  type SentencePart,
} from "../activity/SentenceParts";
import { capabilityLabel } from "../conversation/delivery";
import type { AgentPart } from "../refs/AgentName";
import { type DeletablePost, postDeletion } from "../refs/post-marks";
import { textSourceOf } from "../refs/text-references";
import { inheritedPriorityWords, issuePriority } from "./issue-priority";

/** The line of an `issue.updated` whose `changed` names only `resolved_priority` and
 *  `priority_from`: Dispatch appends one on each issue whose inherited priority another write
 *  moved, with the priority it works at now and the issue that comes from - "Priority now P0,
 *  from ACME-1", or "Priority now none" - since "Issue updated" would say nothing of what
 *  changed. Undefined for every other `issue.updated`. */
function inheritedPriorityLine(payload: IssueEventPayload): string | undefined {
  const changed = payload.changed ?? [];
  const inheritedOnly = changed.every(
    (field) => field === "resolved_priority" || field === "priority_from"
  );
  if (changed.length === 0 || !inheritedOnly) return undefined;
  const { from, level } = issuePriority(payload);
  if (level === null) return "Priority now none";
  return from === null
    ? `Priority now P${level}`
    : `Priority now ${inheritedPriorityWords(level, from)}`;
}

/** An event's line in the Pinned tab, as `SentencePart`s: an agent it names keeps its identity
 *  until `EventBody` draws it through `AgentName`, and a text of the record it quotes stays a
 *  part the one reader draws (`SentenceParts`). */
export function eventDescription(event: DispatchEvent): SentencePart[] {
  const description = describe(event);
  return typeof description === "string" ? [description] : description;
}

/**
 * The line a deleted post's event shows in place of its body. The read of the event takes
 * `body` out of the payload and stamps `deleted_at` and `deleted_by` in its place
 * (`api/events.go`), so there is no text here to print and the mark is what a reader meets.
 * `undefined` for a post nobody deleted, which prints its body as it always has.
 */
function deletedPost(payload: DeletablePost, kind: string): AgentPart[] | undefined {
  const deleted = postDeletion(payload);
  if (deleted === null) {
    return undefined;
  }
  return deleted.by === null ? [`${kind} deleted`] : [`${kind} deleted by `, { actor: deleted.by }];
}

/** A `block.invalid`'s line, in the Pinned tab and the Activity tab alike: a check block whose
 *  `ci_check` settlement refused, or an ask block it marked malformed. */
export function blockInvalidDescription(payload: BlockInvalidEventPayload): string {
  if (payload.block_type === "check") {
    // The reason is the server's own words for why it refused the check.
    return `refused check ${payload.block_id}: ${payload.reason}`;
  }
  // The reason is the server's own words for what is malformed in the block.
  return `marked decision ${payload.block_id} malformed: ${payload.reason}`;
}

/** Why Dispatch closed the pull request, in the pinned event and the Activity tab. */
export function pullRequestCloseLine(
  { repo, number, url, rule, since }: IssuePullRequestClosedEventPayload,
  verb: "Closed" | "closed"
): SentencePart[] {
  const pullRequest = `${repo}#${number}`;
  const reason =
    rule === "idle"
      ? "nobody changed it for 7 days"
      : `its issue had been ${rule === "done" ? "done" : "in backlog"} since ${since}`;
  // Only a GitHub pull request URL can become a Markdown link destination.
  if (!/^https:\/\/github\.com\/[\w.-]+\/[\w.-]+\/pull\/[1-9]\d*$/u.test(url)) {
    return [`${verb} pull request ${pullRequest}: ${reason}`];
  }
  const label = pullRequest.replace(/[()[\]\\*_`~&<>!]/gu, "\\$&");
  return [
    `${verb} pull request `,
    { prose: `[${label}](${url})`, source: undefined, tree: undefined },
    `: ${reason}`,
  ];
}

/** Who recorded a `result.recorded` whose role is empty, in the issue log and the Activity tab
 *  alike: a person, or a session, with no role of the issue it recorded on. "With no role" is true
 *  whether the session holds no role there or its credential did not prove it on a project that
 *  records proven sessions, and for a person. */
export function noRoleRecorder(actorKind: string, issue: string): string {
  return `${actorKind === "user" ? "a person" : "a session"} with no role of ${issue}`;
}

/**
 * A delivery receipt's line, a message's and a comment mention's alike. A queued attempt reads as
 * queued, a queued repeat included: the listener holds it for a session that is not running. Any
 * other duplicate attempt reached the listener and the stream stored nothing new; its state is
 * still `sent`, so reporting the state alone would read as a fresh delivery. A failure carrying
 * the delete's words is the receipt the post's delete appended for a send it ended, which says
 * nothing of whether that send reached the session, so it says the delete ended the send, as the
 * Activity tab's line does (`activityDescription`), and never that the send failed.
 */
function deliveryReceipt(
  kind: "Comment" | "Message",
  receipt: CommentDeliveryEventPayload | MessageDeliveryEventPayload
): string {
  const mode = capabilityLabel(receipt.delivery);
  if (receipt.state !== "queued" && receipt.duplicate === true) {
    return `${kind} already delivered: ${mode}`;
  }
  if (receipt.state === "failed" && receipt.error === DELETED_POST_DELIVERY_ERROR) {
    return `${kind} send ended by the post's delete: ${mode}`;
  }
  return `${kind} ${receipt.state}: ${mode}`;
}

function describe(event: DispatchEvent): string | SentencePart[] {
  switch (event.type) {
    case "project.created":
      return `Project created: ${event.payload.name}`;
    case "project.updated":
      return `Project updated: ${event.payload.name}`;
    // No build writes this event now: a project's default repository is on the project. An event
    // retained from an earlier build keeps its wording.
    case "settings.repo_project.updated":
      return `${event.payload.deleted ? "Repository mapping removed" : "Repository mapping updated"}: ${event.payload.mapping.repo}`;
    // No write clears a default now: a project always names somebody. An event retained from
    // before that rule can record a clear, and keeps its wording.
    case "settings.project_default_assignee.updated":
      return event.payload.assignee === null
        ? `Default assignee cleared: ${event.payload.project}`
        : `Default assignee updated: ${event.payload.project} → ${event.payload.assignee}`;
    case "settings.architecture_source.updated":
      return `${event.payload.deleted ? "Architecture source removed" : "Architecture source updated"}: ${event.payload.source.repo}`;
    case "settings.spec_source.updated":
      return `${event.payload.deleted ? "Spec source removed" : "Spec source updated"}: ${event.payload.source.repo}`;
    // An event retained from before a project had several sources names no repository and
    // keeps its original wording.
    case "architecture.synced": {
      const count = `${event.payload.components} component${event.payload.components === 1 ? "" : "s"} at ${event.payload.commit.slice(0, 12)}`;
      return event.payload.repo === undefined
        ? `Architecture synced: ${count}`
        : `Architecture synced from ${event.payload.repo}: ${count}`;
    }
    case "architecture.sync_failed":
      return event.payload.repo === undefined
        ? `Architecture sync failed: ${event.payload.error}`
        : `Architecture sync from ${event.payload.repo} failed: ${event.payload.error}`;
    case "user_state.updated":
      return "User state updated";
    case "user_agent_state.updated":
      return "Agent conversation state updated";
    case "user_thread_state.updated":
      return "Thread read";
    case "decision.kept":
      return "Kept a decision";
    case "priority.updated":
      return `Priority ${event.payload.change}: ${event.payload.id}`;
    case "project.access_changed":
      return `Access changed: ${event.payload.change.replace("_", " ")}`;
    case "project.controller_changed":
      return event.payload.session === null ? "Controller cleared" : "Controller registered";
    case "ask.resolved":
      return askResolvedParts(event);
    case "ask.answered":
      return [
        event.payload.previous_answer === undefined ? "Ask answered: " : "Answer changed: ",
        askQuestionProse(event),
      ];
    case "ask.rewriting":
    case "ask.rewrite_failed":
      // The question as the agent wrote it, which the rewrite keeps as its original: a text of
      // the record, drawn by the one reader of an event's line (`SentenceParts`).
      return [
        event.type === "ask.rewriting" ? "Ask rewrite started: " : "Ask rewrite failed: ",
        eventProse(
          event,
          "payload.rewrite.original.body",
          event.payload.rewrite.original.body,
          textSourceOf("ask", event.payload.id, event.issue_key)
        ),
      ];
    case "ask.edited":
      return ["Ask edited: ", askQuestionProse(event)];
    case "ask.handed_back":
      return ["Ask handed back: ", askQuestionProse(event)];
    case "ask.asked_of":
      // Who the ask waits on now. The payload names no login where it was handed to the
      // assignee of its own issue: an ask with no `asked_of` waits on that assignee, or on its
      // project's default assignee while the issue holds nobody.
      return [
        `Ask handed to ${event.payload.asked_of ?? "the issue's assignee"}: `,
        askQuestionProse(event),
      ];
    case "comment.resolved":
      return "Comment resolved";
    case "comment.reopened":
      return "Comment reopened";
    case "comment.edited":
      return "Comment edited";
    case "comment.deleted":
      return deletedPost(event.payload, "Comment") ?? "Comment deleted";
    case "message.edited":
      return "Message edited";
    case "message.deleted":
      return deletedPost(event.payload, "Message") ?? "Message deleted";
    case "message.created":
    case "message.answered":
      // The body is absent only on a deleted post, which deletedPost answers first.
      return (
        deletedPost(event.payload, "Message") ?? [
          eventProse(
            event,
            "payload.body",
            event.payload.body ?? "",
            textSourceOf("message", event.payload.id, event.issue_key)
          ),
        ]
      );
    case "message.delivery":
      return deliveryReceipt("Message", event.payload);
    case "message.accepted":
      return "Message taken as the session's own turn";
    case "message.withdrawn":
      return "Message withdrawn from the session's queue";
    case "ask.opened":
      return ["Ask opened: ", askQuestionProse(event)];
    case "ask.anchor_refreshed":
      return event.payload.anchor?.orphaned
        ? "Ask lost its quote"
        : "Ask re-anchored after an edit";
    case "comment.created":
    case "comment.answered":
      // The body is absent only on a deleted post, which deletedPost answers first.
      return (
        deletedPost(event.payload, "Comment") ?? [
          eventProse(
            event,
            "payload.body",
            event.payload.body ?? "",
            textSourceOf("comment", event.payload.id, event.issue_key)
          ),
        ]
      );
    case "comment.anchor_refreshed":
      return event.payload.anchor?.orphaned
        ? "Comment lost its quote"
        : "Comment re-anchored after an edit";
    case "comment.delivery":
      return deliveryReceipt("Comment", event.payload);
    case "issue.created":
      return "Issue created";
    case "issue.updated":
      return inheritedPriorityLine(event.payload) ?? "Issue updated";
    case "issue.closed":
      return "Issue closed";
    case "issue.claimed":
      return event.payload.previous_claim === undefined
        ? "Issue claimed"
        : ["Claim taken from ", { actor: event.payload.previous_claim.actor }];
    case "issue.released":
      return event.payload.reason === "closed" ? "Claim released on close" : "Claim released";
    case "issue.deployed":
      return `Deployed by run ${event.payload.run_id}`;
    case "issue.role_holders_changed":
      return event.payload.holders.length === 0
        ? "Role holders cleared"
        : `Roles given: ${event.payload.holders.map((holder) => `${holder.role} ${holder.session}`).join(", ")}`;
    case "deploy.recorded":
      return `Recorded a deploy of ${event.payload.program} in ${event.payload.repo} at ${event.payload.commit}, deployed ${event.payload.deployed_at}.`;
    case "handoff.recorded":
      return `Recorded the ${event.payload.phase} handoff, version ${event.payload.version}`;
    case "artifact.created":
      return `Added ${event.payload.artifact.name}`;
    case "artifact.renamed":
      return `Renamed ${event.payload.previous_name} to ${event.payload.artifact.name}`;
    case "artifact.removed":
      return `Removed ${event.payload.artifact.name}`;
    case "document.retired":
      return `Retired ${event.payload.name}`;
    case "artifact.approved":
      return `Approved ${event.payload.name} v${event.payload.version}`;
    case "artifact.changes_requested":
      return `Changes requested on ${event.payload.name} v${event.payload.version}`;
    case "artifact.version":
      return `Saved ${event.payload.name} v${event.payload.version.number}`;
    case "artifact.human_edited":
      return `Edited ${event.payload.name} v${event.payload.from_version} to v${event.payload.to_version}`;
    case "suggestion.accepted":
      return "Suggestion accepted";
    case "suggestion.rejected":
      return "Suggestion rejected";
    case "child.status":
      return "Child status changed";
    case "child.added":
      return `Added child ${event.payload.child_key}`;
    case "child.removed":
      return `Removed child ${event.payload.child_key}`;
    case "subscription.remove_requested":
      return [
        "Unsubscribe requested for ",
        { sessionId: event.payload.session_id, storedTitle: undefined },
      ];
    case "subscription.removed":
      return ["Unsubscribed ", { sessionId: event.payload.session_id, storedTitle: undefined }];
    case "ask.follower_added":
      return [{ sessionId: event.payload.session_id, storedTitle: undefined }, " follows an ask"];
    case "ask.follower_removed":
      return [
        { sessionId: event.payload.session_id, storedTitle: undefined },
        " unfollowed an ask",
      ];
    case "thread.follower_added":
      return [{ sessionId: event.payload.session_id, storedTitle: undefined }, " follows a thread"];
    case "thread.follower_removed":
      return [{ sessionId: event.payload.session_id, storedTitle: undefined }, " left a thread"];
    case "block.repaired":
      return `Repaired block ${event.payload.block_id}`;
    case "block.invalid":
      return blockInvalidDescription(event.payload);
    case "result.recorded": {
      // That line names the recording issue, so it adds no " on".
      const { issue, role } = event.payload;
      const outcome = `Check ${event.payload.check_block_id} ${event.payload.verdict === "pass" ? "passed" : "failed"} at ${event.payload.commit_sha}`;
      if (role !== "") {
        return `${outcome}, recorded by ${role}${issue === event.payload.check_issue ? "" : ` on ${issue}`}`;
      }
      return `${outcome}, recorded by ${noRoleRecorder(event.actor.kind, issue)}`;
    }
    case "result.retracted":
      // The reason is shown as the characters it is, as the result it withdraws is: the reading
      // list's `check-retraction-reason` (`DISPATCH_READING_SURFACES`).
      return `Check ${event.payload.check_block_id}'s result at ${event.payload.commit_sha} was retracted: ${event.payload.reason}`;
    case "issue.pull_request_attribution_changed":
      return `Pull request ${event.payload.repo}#${event.payload.number} moved from ${event.payload.from ?? "no issue"} to ${event.payload.to ?? "no issue"}, decided by ${event.payload.source}`;
    case "issue.pull_request_closed":
      return pullRequestCloseLine(event.payload, "Closed");
    // Dispatch's outbox writes it, as a system actor, when an event's copy for a role reached no
    // session: each keep of the copy ended its hour untaken, or Envoy no longer held the copy to
    // keep it again.
    case "role.undelivered": {
      const kept = `Not delivered to role ${event.payload.role}: event ${event.payload.event_id} (${event.payload.event_type}) was kept ${event.payload.keeps} time${event.payload.keeps === 1 ? "" : "s"}`;
      return event.payload.reason === "expired"
        ? `${kept} for an hour and no session took it`
        : `${kept} and Envoy no longer held it to keep again`;
    }
  }
  return event satisfies never;
}
