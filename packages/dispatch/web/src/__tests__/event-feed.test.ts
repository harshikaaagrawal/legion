import { beforeAll, expect, spyOn, test } from "bun:test";
import { QueryClient, QueryClientProvider, type QueryKey } from "@tanstack/react-query";
import { renderHook, waitFor } from "@testing-library/react";
import { createElement, type ReactNode } from "react";

import { api } from "../api/client";
import {
  markAskThreadsSeededByAnInFlightInbox,
  mergeEventPages,
  prependEventToLog,
} from "../api/event-feed";
import { askThreadsIssue, eventRefreshTargets } from "../api/event-refresh";
import {
  advancesIssuesQuery,
  agentMessagesQuery,
  architectureSourcesQuery,
  askThreadQuery,
  inboxQuery,
  inboxThreadsQuery,
  issueQuery,
  issueStepsQuery,
  myRepliesCountQuery,
  prioritiesQuery,
  priorityHistoryQuery,
  prioritySummaryQuery,
  projectArchitectureSourcesQuery,
  projectDefaultAssigneesQuery,
  projectIssuesQuery,
  projectsQuery,
  userStateQuery,
} from "../api/queries";
import { refreshQueries } from "../api/query-refresh";
import type { Ask, AskRead, DispatchEvent, EventType, InboxRow } from "../api/types";
import { hasPendingAskThreadInvalidation } from "../features/inbox/ask-thread-freshness";
import { issueAsk } from "../features/inbox/inbox-fixture";
import { useAskAnswerForm } from "../features/inbox/useAskAnswerForm";
import { warmMarkdownRenderer } from "../features/refs/markdown-engine";
import {
  askQuery,
  blockQuery,
  commentQuery,
  documentSummaryQuery,
  issueSummaryQuery,
  messageQuery,
} from "../features/refs/reference-target";

// The rows draw through the shared renderer, whose Markdown engine loads lazily, and they run in
// random order, so the file loads the engine before its first row, whichever row that is.
beforeAll(async () => {
  await warmMarkdownRenderer();
});

// The page every rule is read against: one read of each family a Dispatch tab holds, under the
// key its own reader builds, for issue CORE-1 (child of CORE-0, grandchild of CORE-00) and for
// what sits beside it. A rule is what an event marks stale here, through the real scheduler.
const READS = {
  // The work under one priority, as a scoped issues table reads it: the priority's own page.
  advancesWork: { key: advancesIssuesQuery({ advances: "linkage-closure" }, true).queryKey },
  // A fault list of the Priorities page: the work under any priority standing in backlog or
  // icebox, with its move there, as that page's Issues table reads it.
  parkedWork: {
    key: advancesIssuesQuery(
      { advances: "any", statuses: ["backlog", "icebox"], moved: true },
      true
    ).queryKey,
  },
  // The other fault list: the work in flight under no priority, which a delete can add to.
  noPriorityWork: {
    key: advancesIssuesQuery(
      { advances: "none", statuses: ["in_progress", "testing", "needs_review", "retro"] },
      true
    ).queryKey,
  },
  // The work under another priority, which a delete of linkage-closure leaves where it is.
  otherAdvancesWork: { key: advancesIssuesQuery({ advances: "oss-verify" }, true).queryKey },
  agentsPicker: { key: ["agents", "issue-picker"] },
  // The Agents page's conversation with session planner, which lists the issue messages aimed at
  // it.
  agentConversation: { key: agentMessagesQuery("planner").queryKey },
  answers: { key: ["me", "answers"] },
  architecture: { key: ["architecture", "CORE"] },
  ask: { key: askQuery("ask-1").queryKey },
  askPanel: {
    data: { edges: [], node: { id: "ask-9", kind: "ask" } },
    key: ["references", "to", "dispatch://CORE-9/ask/ask-9"],
  },
  asks: { key: ["asks", "CORE-1"] },
  // The Conversation tab's list of CORE-1's asks, each with its thread, beneath the issue's.
  askThreads: { key: ["asks", "CORE-1", "thread"] },
  collaborators: { key: ["issue", "CORE-1", "collaborators"] },
  comment: { key: commentQuery("comment-1").queryKey },
  // Block b2 of CORE-1's comment-1, read by a link to it and, pinned to the comment's revision 1,
  // by another link.
  commentBlock: {
    data: { edges: [], node: { id: "comment/comment-1#b2", kind: "block" } },
    key: blockQuery("dispatch://CORE-1/comment/comment-1#b-b2").queryKey,
  },
  commentBlockPinned: {
    data: { edges: [], node: { id: "comment/comment-1#b2", kind: "block" } },
    key: blockQuery("dispatch://CORE-1/comment/comment-1#b-b2@v1").queryKey,
  },
  comments: { key: ["comments", "CORE-1"] },
  components: { key: ["components", "CORE"] },
  conversationMessages: { key: ["issue-messages", "CORE-1"] },
  // The issue's decisions: its Decisions view reads them under this key with a query of its own
  // (`DecisionsPanel.tsx`), and its outline, the margin beside its spec and the spec's marks
  // through `issueDecisionsQuery`.
  decisions: { key: ["decisions", "CORE-1"] },
  detail: { key: issueQuery("CORE-1").queryKey },
  docAskPanel: {
    data: { edges: [], node: { id: "ask-7", kind: "ask" } },
    key: ["references", "to", "dispatch://CORE/artifact/plan-md/ask/ask-7"],
  },
  // A project document's ask list and its block listing: the first's rows are asks.
  docAsks: {
    data: [{ id: "ask-7", question: "Ship it?" }],
    key: ["artifact", "artifact-1", "asks"],
  },
  docBlocks: {
    data: [{ from: 0, id: "intro", to: 4, type: "paragraph" }],
    key: ["artifact", "artifact-1", "blocks"],
  },
  docSummary: { data: { id: "artifact-1" }, key: documentSummaryQuery("CORE", "plan-md").queryKey },
  documentPage: { data: { id: "artifact-1" }, key: ["artifact-ref", "CORE/plan-md"] },
  documentPanel: {
    data: { edges: [], node: { id: "artifact-1", kind: "artifact" } },
    key: ["references", "to", "dispatch://CORE/artifact/plan-md"],
  },
  grandparent: { key: issueQuery("CORE-00").queryKey },
  handoffs: { key: ["handoffs", "CORE-1"] },
  inbox: { key: inboxQuery().queryKey },
  inboxThreads: { key: inboxThreadsQuery().queryKey },
  issuePanel: {
    data: { edges: [], node: { id: "CORE-1", kind: "issue" } },
    key: ["references", "to", "dispatch://CORE-1"],
  },
  labelledProjectList: { key: projectIssuesQuery("CORE", ["ui"]).queryKey },
  log: { key: ["events", "CORE-1"] },
  message: { key: messageQuery("CORE-1", "message-1").queryKey },
  messageBlock: {
    data: { edges: [], node: { id: "message/message-0#b1", kind: "block" } },
    key: blockQuery("dispatch://CORE-1/message/message-0#b-b1").queryKey,
  },
  newParentPanel: {
    data: { edges: [], node: { id: "CORE-8", kind: "issue" } },
    key: ["references", "to", "dispatch://CORE-8"],
  },
  otherAsk: { key: askQuery("ask-9").queryKey },
  otherCommentBlock: {
    data: { edges: [], node: { id: "comment/comment-9#b2", kind: "block" } },
    key: blockQuery("dispatch://CORE-1/comment/comment-9#b-b2").queryKey,
  },
  otherDocSummary: {
    data: { id: "artifact-2" },
    key: documentSummaryQuery("CORE", "notes-md").queryKey,
  },
  otherDocumentPage: { data: { id: "artifact-2" }, key: ["artifact-ref", "CORE/notes-md"] },
  otherHandoffs: { key: ["handoffs", "CORE-9"] },
  otherIssueMessage: { key: messageQuery("CORE-9", "message-9").queryKey },
  otherProjectAsks: { key: ["asks", "OTHER-1"] },
  otherProjectList: { key: projectIssuesQuery("OTHER", []).queryKey },
  // Another block of CORE-1's spec, which a link elsewhere on the page names. A block of a
  // document belongs to it (`parent`), as the server answers every one.
  otherSpecBlock: {
    data: {
      edges: [],
      node: {
        id: "CORE-1/spec#outro",
        kind: "block",
        parent: { id: "artifact-3", kind: "artifact" },
      },
    },
    key: blockQuery("dispatch://CORE-1/spec#b-outro").queryKey,
  },
  // Another issue's step records, which the Steps tab of CORE-9 reads.
  otherSteps: { key: issueStepsQuery("CORE-9").queryKey },
  parent: { key: issueQuery("CORE-0").queryKey },
  // CORE-1 is CORE-0's child: CORE-0's panel lists the `child_of` edge from it.
  parentPanel: {
    data: {
      edges: [{ direction: "in", kind: "child_of", node: { id: "CORE-1", kind: "issue" } }],
      node: { id: "CORE-0", kind: "issue" },
    },
    key: ["references", "to", "dispatch://CORE-0"],
  },
  parentSummary: { key: issueSummaryQuery("CORE-0").queryKey },
  pinned: { key: ["issues", "pinned"] },
  // The Priorities page's body and the rail's two counts: one key family, the summary under the
  // body's prefix.
  priorities: { key: prioritiesQuery().queryKey },
  // One priority's page margin, its history, under the same prefix.
  priorityHistory: { key: priorityHistoryQuery("linkage-closure").queryKey },
  prioritySummary: { key: prioritySummaryQuery().queryKey },
  projectDefaultAssignees: { key: projectDefaultAssigneesQuery().queryKey },
  projectInbox: { key: ["inbox", "CORE"] },
  projectList: { key: projectIssuesQuery("CORE", []).queryKey },
  projects: { key: projectsQuery().queryKey },
  // The names `referenceTargetsQuery` keeps under the set of references it was asked for.
  referenceTargets: {
    key: ["reference-targets", ["dispatch://CORE-1/comment/comment-1", "dispatch://CORE-1/spec"]],
  },
  referencesTab: { key: ["issue", "CORE-1", "references"] },
  replies: { key: myRepliesCountQuery().queryKey },
  rootComment: { key: commentQuery("root-1").queryKey },
  rootMessage: { key: messageQuery("CORE-1", "message-0").queryKey },
  // An answer the search palette keeps under the words typed and the request it sent: the
  // keystroke's keyword leg, with no chip set (`useTieredSearch.ts`, `SearchRequest`).
  searchAnswer: { key: ["search", "zarquon", { keywords_only: true }] },
  // A block of CORE-1's spec, read by a link to it (its panel shares the key) and, pinned to
  // version 2, by another link.
  specBlock: {
    data: {
      edges: [],
      node: {
        id: "CORE-1/spec#intro",
        kind: "block",
        parent: { id: "artifact-3", kind: "artifact" },
      },
    },
    key: blockQuery("dispatch://CORE-1/spec#b-intro").queryKey,
  },
  specBlockPinned: {
    data: {
      edges: [],
      node: {
        id: "CORE-1/spec#intro",
        kind: "block",
        parent: { id: "artifact-3", kind: "artifact" },
      },
    },
    key: blockQuery("dispatch://CORE-1/spec#b-intro@v2").queryKey,
  },
  // CORE-1's spec itself, as its document page reads it (`ProofDocument`).
  specDocument: { key: ["artifact", "artifact-3"] },
  // CORE-1's spec, one document, opened on two spellings of its address.
  specPanel: {
    data: { edges: [], node: { id: "artifact-3", kind: "artifact" } },
    key: ["references", "to", "dispatch://CORE-1/spec"],
  },
  specPanelBySlug: {
    data: { edges: [], node: { id: "artifact-3", kind: "artifact" } },
    key: ["references", "to", "dispatch://CORE-1/artifact/spec"],
  },
  // The Steps tab's read of CORE-1's step records.
  steps: { key: issueStepsQuery("CORE-1").queryKey },
  summary: { key: issueSummaryQuery("CORE-1").queryKey },
  // The Reply-thread card's reads (`askThreadQuery`, `GET /asks/{id}`), each cut to the fields
  // the rules read: an open question on CORE-1 nobody handed on, one handed on, one answered, an
  // open one on CORE-9, one on another project's issue, and one on a project document of CORE and
  // of another project.
  thread: {
    data: { ask: { asked_of: null, id: "ask-1", issue_key: "CORE-1", state: "open" } },
    key: askThreadQuery("ask-1").queryKey,
  },
  threadAnswered: {
    data: { ask: { asked_of: null, id: "ask-3", issue_key: "CORE-1", state: "answered" } },
    key: askThreadQuery("ask-3").queryKey,
  },
  threadHandedOn: {
    data: {
      ask: { asked_of: "dave@example.com", id: "ask-2", issue_key: "CORE-1", state: "open" },
    },
    key: askThreadQuery("ask-2").queryKey,
  },
  threadOnDocument: {
    data: {
      ask: {
        anchor_artifact: { name: "plan.md", primary: false, project: "CORE", slug: "plan-md" },
        asked_of: null,
        id: "ask-7",
        issue_key: null,
        state: "open",
      },
    },
    key: askThreadQuery("ask-7").queryKey,
  },
  threadOnOtherDocument: {
    data: {
      ask: {
        anchor_artifact: { name: "notes.md", primary: false, project: "OTHER", slug: "notes-md" },
        asked_of: null,
        id: "ask-8",
        issue_key: null,
        state: "open",
      },
    },
    key: askThreadQuery("ask-8").queryKey,
  },
  threadOnOtherIssue: {
    data: { ask: { asked_of: null, id: "ask-9", issue_key: "CORE-9", state: "open" } },
    key: askThreadQuery("ask-9").queryKey,
  },
  threadOnOtherProject: {
    data: { ask: { asked_of: null, id: "ask-6", issue_key: "OTHER-1", state: "open" } },
    key: askThreadQuery("ask-6").queryKey,
  },
  unrelatedDetail: { key: issueQuery("CORE-9").queryKey },
  unrelatedPanel: {
    data: { edges: [], node: { id: "CORE-9", kind: "issue" } },
    key: ["references", "to", "dispatch://CORE-9"],
  },
  userState: { key: userStateQuery().queryKey },
} satisfies Record<string, { data?: unknown; key: QueryKey }>;

type ReadName = keyof typeof READS;

interface PageOptions {
  /** Whether the viewer has CORE-1 pinned. */
  readonly pinned: boolean;
  /** Whether the Inbox lists CORE-1's ask-1 and CORE-9's ask-9. */
  readonly inboxHolds: boolean;
  /** Where the Architecture page's tree lists CORE-1: in a component's work list, among the
   *  unassigned issues, or nowhere. */
  readonly treeLists: "component" | "unassigned" | "nowhere";
  /** Whether the Inbox's thread rows hold a thread on CORE-1. */
  readonly threadsHold: boolean;
  /** The rows both Inbox reads hold, in place of the two `inboxHolds` names. */
  readonly inboxRows?: readonly Partial<InboxRow>[];
  /** The rows every issue's ask list and the project document's hold, in place of their own. */
  readonly askRows?: readonly Partial<Ask>[];
  /** The priorities the one issue each named read holds advances, in place of its own data: an
   *  issue read (`ISSUE_READS`) answers the issue, any other read a list of that one row. */
  readonly advances?: Readonly<Partial<Record<ReadName, readonly string[]>>>;
}

/** The reads that answer one issue rather than a list of them. */
const ISSUE_READS: readonly ReadName[] = ["detail", "parent", "grandparent", "unrelatedDetail"];

function dataFor(name: ReadName, page: PageOptions): unknown {
  const advanced = page.advances?.[name];
  if (advanced !== undefined) {
    const row = { advances: advanced.map((id) => ({ id, inherited: false })), key: "CORE-1" };
    return ISSUE_READS.includes(name) ? row : [row];
  }
  if (name === "pinned") {
    return page.pinned ? [{ key: "CORE-1" }] : [{ key: "CORE-5" }];
  }
  if (name === "inbox" || name === "projectInbox") {
    if (page.inboxRows !== undefined) return page.inboxRows;
    return page.inboxHolds
      ? [
          { id: "ask-1", issue_key: "CORE-1" },
          { id: "ask-9", issue_key: "CORE-9" },
        ]
      : [{ id: "ask-5", issue_key: "CORE-5" }];
  }
  if (
    page.askRows !== undefined &&
    (name === "asks" || name === "askThreads" || name === "otherProjectAsks" || name === "docAsks")
  ) {
    return page.askRows;
  }
  if (name === "architecture") {
    const listed = [{ key: page.treeLists === "nowhere" ? "CORE-5" : "CORE-1" }];
    return {
      components: [{ id: "web", issues: page.treeLists === "unassigned" ? [] : listed }],
      not_architectural: [],
      retired_links: [],
      unassigned: page.treeLists === "unassigned" ? listed : [],
    };
  }
  if (name === "inboxThreads") {
    const key = page.threadsHold ? "CORE-1" : "CORE-5";
    return {
      as_of: "2026-10-26T00:00:00Z",
      limit: 0,
      offset: 0,
      rows: [{ issue: { key, title: "Ship the release" }, kind: "comment", thread_id: "root-1" }],
      total: 1,
    };
  }
  const read: { data?: unknown; key: QueryKey } = READS[name];
  return read.data ?? { loaded: name };
}

/** The reads of the page `event` marks stale, signed in as alice. */
function refreshedReads(event: DispatchEvent, page: Partial<PageOptions> = {}): ReadName[] {
  const options: PageOptions = {
    inboxHolds: true,
    pinned: true,
    threadsHold: true,
    treeLists: "component",
    ...page,
  };
  const queryClient = new QueryClient();
  const names = Object.keys(READS) as ReadName[];
  for (const name of names) {
    queryClient.setQueryData(READS[name].key, dataFor(name, options));
  }
  refreshQueries(queryClient, eventRefreshTargets(event, "alice"));
  return names.filter((name) => queryClient.getQueryState(READS[name].key)?.isInvalidated);
}

function event(
  type: DispatchEvent["type"],
  payload: Record<string, unknown> = {},
  overrides: Partial<DispatchEvent> = {}
): DispatchEvent {
  return {
    actor: { id: "planner", kind: "session" },
    created_at: "2026-10-26T00:00:00Z",
    id: 12,
    issue_key: "CORE-1",
    notify: true,
    payload,
    project: "CORE",
    seq: 4,
    type,
    ...overrides,
  } as DispatchEvent;
}

/** An `issue.*` payload as the server writes it: the issue after the write, flat. */
function issue(fields: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    assignee: "alice@example.com",
    blocked_by: [],
    closed_at: null,
    components: { ids: [], inherited_from: null, mode: "inherit", reason: null, unknown: [] },
    key: "CORE-1",
    parent: "CORE-0",
    priority: 1,
    resolved_priority: 1,
    priority_from: null,
    project: "CORE",
    status: "in_progress",
    title: "Ship the release",
    ...fields,
  };
}

const documentOwner = { artifact_id: "artifact-1", issue_key: null, project: "CORE" } as const;

/** The outbox's `role.undelivered` on one owner, CORE-1 unless `owner` names another: written as
 *  a system actor, so it wakes nobody. */
function roleUndelivered(owner: Partial<DispatchEvent> = {}): DispatchEvent {
  return event(
    "role.undelivered",
    {
      dropped_at: "2026-10-26T03:00:00Z",
      event_id: 11,
      event_type: "comment.created",
      keeps: 3,
      kept_at: "2026-10-26T02:00:00Z",
      reason: "expired",
      role: "reviewer",
    },
    { actor: { id: "dispatch-outbox", kind: "system" }, notify: false, ...owner }
  );
}

interface Rule {
  readonly event: DispatchEvent;
  readonly page?: Partial<PageOptions>;
  readonly refreshes: readonly ReadName[];
  readonly spares: readonly ReadName[];
}

const rules: Record<string, Rule> = {
  "a retitle refreshes the issue, its summary, the lists and pages showing its title, and every ancestor's children":
    {
      event: event(
        "issue.updated",
        issue({ ancestors: ["CORE-0", "CORE-00"], changed: ["title"] })
      ),
      refreshes: [
        "detail",
        "log",
        "projectList",
        "labelledProjectList",
        "summary",
        "agentsPicker",
        "pinned",
        "inbox",
        "projectInbox",
        "parent",
        "grandparent",
        "referencesTab",
        "architecture",
        "inboxThreads",
      ],
      spares: [
        "unrelatedDetail",
        "parentSummary",
        "otherProjectList",
        "projects",
        "replies",
        "userState",
        "components",
        "message",
        "ask",
        "comment",
        "issuePanel",
        "parentPanel",
        "docSummary",
      ],
    },
  "a retitle leaves the pinned list, the Inbox, its thread rows and the Architecture page alone when none lists the issue":
    {
      event: event("issue.updated", issue({ ancestors: ["CORE-0"], changed: ["title"] })),
      page: { inboxHolds: false, pinned: false, threadsHold: false, treeLists: "nowhere" },
      refreshes: ["summary"],
      spares: ["pinned", "inbox", "projectInbox", "inboxThreads", "architecture", "components"],
    },
  "a retitle refreshes the Architecture page that lists the issue as unassigned": {
    event: event("issue.updated", issue({ ancestors: [], changed: ["title"] })),
    page: { treeLists: "unassigned" },
    refreshes: ["architecture"],
    spares: ["components"],
  },
  "a status move that leaves the issue open refreshes every ancestor's rollup, and neither the project counts nor an Inbox that does not list it":
    {
      event: event(
        "issue.updated",
        issue({ ancestors: ["CORE-0", "CORE-00"], changed: ["status"], thread_logins: [] })
      ),
      page: { inboxHolds: false },
      refreshes: [
        "detail",
        "parent",
        "grandparent",
        "summary",
        "pinned",
        "components",
        "architecture",
        "agentsPicker",
        "priorities",
        "prioritySummary",
        "advancesWork",
        // The Legion daemon moves the status as an issue's phase moves, and the step records of
        // the phase it left and the phase it entered come with that move.
        "steps",
      ],
      spares: [
        "inbox",
        "projectInbox",
        "projects",
        "unrelatedDetail",
        "replies",
        "parentPanel",
        "referencesTab",
        "parentSummary",
        "otherSteps",
      ],
    },
  "a reopen refreshes the whole Inbox and the project counts, since its open asks come back": {
    event: event(
      "issue.updated",
      issue({
        ancestors: ["CORE-0", "CORE-00"],
        changed: ["status", "closed_at"],
        closed_at: null,
        status: "backlog",
        thread_logins: [],
      })
    ),
    page: { inboxHolds: false },
    refreshes: [
      "detail",
      "parent",
      "grandparent",
      "summary",
      "pinned",
      "inbox",
      "projectInbox",
      "projects",
      "components",
      "architecture",
      "agentsPicker",
    ],
    spares: ["unrelatedDetail", "replies", "parentPanel", "referencesTab", "parentSummary"],
  },
  "a close refreshes the Inbox only where it lists the issue, and the Replies of those it moves": {
    event: event(
      "issue.closed",
      issue({
        ancestors: ["CORE-0"],
        changed: ["status", "closed_at"],
        closed_at: "2026-10-26T00:00:00Z",
        status: "done",
        thread_logins: ["alice"],
      })
    ),
    page: { inboxHolds: false },
    // The close is the merge's end, which the merge step's record comes with.
    refreshes: ["detail", "parent", "summary", "projects", "replies", "agentsPicker", "steps"],
    spares: ["inbox", "projectInbox", "unrelatedDetail", "otherSteps"],
  },
  "a close that moves someone else's Replies leaves the viewer's alone": {
    event: event(
      "issue.closed",
      issue({
        ancestors: [],
        changed: ["status", "closed_at"],
        closed_at: "2026-10-26T00:00:00Z",
        status: "done",
        thread_logins: ["bob"],
      })
    ),
    refreshes: ["inbox", "projects"],
    spares: ["replies"],
  },
  // Moving CORE-1 can change its approval gate, and the Inbox caches its open ask.
  "a reparent refreshes every issue detail and the panels of the old parent and the new": {
    event: event(
      "issue.updated",
      issue({ ancestors: ["CORE-8"], changed: ["parent"], parent: "CORE-8" })
    ),
    refreshes: [
      "detail",
      "parent",
      "grandparent",
      "unrelatedDetail",
      "parentPanel",
      "newParentPanel",
      "components",
      "architecture",
      "referencesTab",
      "priorities",
      "prioritySummary",
      "advancesWork",
      "parkedWork",
      "inbox",
    ],
    spares: ["unrelatedPanel", "issuePanel", "summary", "projects", "pinned"],
  },
  "a component change refreshes every issue detail and the component tree": {
    event: event("issue.updated", issue({ ancestors: ["CORE-0"], changed: ["components"] })),
    refreshes: ["unrelatedDetail", "components", "architecture"],
    spares: ["projects", "summary", "inbox", "pinned"],
  },
  "an issue write that does not say what it changed refreshes as broadly as before": {
    event: event("issue.updated", issue()),
    refreshes: [
      "detail",
      "unrelatedDetail",
      "summary",
      "agentsPicker",
      "pinned",
      "inbox",
      "projects",
      "replies",
      "inboxThreads",
      "components",
      "architecture",
      "referencesTab",
      "parentPanel",
    ],
    spares: ["otherProjectList", "userState"],
  },
  "a priority change refreshes the Inbox row, the Inbox's thread rows, the work list showing it, every ancestor's children, and nothing that shows no priority":
    {
      event: event("issue.updated", issue({ ancestors: ["CORE-0"], changed: ["priority"] })),
      refreshes: ["detail", "projectList", "inbox", "inboxThreads", "parent", "architecture"],
      spares: [
        "summary",
        "pinned",
        "projects",
        "grandparent",
        "unrelatedDetail",
        "agentsPicker",
        "components",
        "steps",
      ],
    },
  "a resolved_priority-only issue event refreshes its detail, Inbox ask rows and Inbox thread rows":
    {
      event: event(
        "issue.updated",
        issue({
          ancestors: ["CORE-0", "CORE-00"],
          changed: ["resolved_priority"],
          priority: null,
          resolved_priority: 0,
          priority_from: "CORE-0",
        }),
        { notify: false }
      ),
      refreshes: ["detail", "inbox", "inboxThreads"],
      spares: ["unrelatedDetail", "otherProjectList"],
    },
  "a priority_from-only issue event refreshes the Inbox rows that name the new source": {
    event: event(
      "issue.updated",
      issue({
        ancestors: ["CORE-0", "CORE-00"],
        changed: ["priority_from"],
        priority: null,
        resolved_priority: 0,
        priority_from: "CORE-00",
      }),
      { notify: false }
    ),
    refreshes: ["detail", "inbox", "inboxThreads"],
    spares: ["unrelatedDetail", "otherProjectList"],
  },
  "a write of any field refreshes every ancestor's children, which show the subtree's newest activity":
    {
      event: event(
        "issue.updated",
        issue({ ancestors: ["CORE-0", "CORE-00"], changed: ["labels"] })
      ),
      page: { treeLists: "nowhere" },
      refreshes: ["detail", "parent", "grandparent"],
      spares: ["unrelatedDetail", "parentSummary", "summary", "architecture", "components"],
    },
  "an issue write that does not name its ancestors refreshes every issue detail": {
    event: event("issue.updated", issue({ changed: ["priority"] })),
    refreshes: ["detail", "parent", "grandparent", "unrelatedDetail"],
    spares: ["summary", "pinned"],
  },
  "a route move refreshes the issue's steps, since the role that holds it changed": {
    event: event("issue.updated", issue({ ancestors: ["CORE-0"], changed: ["route"] })),
    refreshes: ["detail", "steps"],
    spares: ["otherSteps", "summary"],
  },
  // An assignee write moves the questions nobody has handed on from one person to another, and
  // every reader's Inbox read holds every open question of the issue, so a test against the rows
  // she holds finds every list it moves. An Inbox holding no row of the issue has nothing to move
  // whoever the event names - nobody, as a server mid-deploy writes it, or the reader herself -
  // and only her thread rows, which the names decide, are read again.
  "an assignee change naming nobody leaves an Inbox that lists no row of the issue alone": {
    event: event("issue.updated", issue({ ancestors: [], changed: ["assignee"] })),
    page: { inboxHolds: false },
    refreshes: ["detail", "replies"],
    spares: ["inbox", "projectInbox", "summary", "pinned"],
  },
  "an assignee move naming the viewer leaves an Inbox that lists no row of the issue alone": {
    event: event(
      "issue.updated",
      issue({ ancestors: [], changed: ["assignee"], thread_logins: ["alice"] })
    ),
    page: { inboxHolds: false },
    refreshes: ["detail", "replies"],
    spares: ["inbox", "projectInbox", "summary", "pinned"],
  },
  "an assignee move between two other people leaves an Inbox that lists no row of the issue alone":
    {
      event: event(
        "issue.updated",
        issue({ ancestors: [], changed: ["assignee"], thread_logins: ["bob", "carol"] })
      ),
      page: { inboxHolds: false, threadsHold: false },
      refreshes: ["detail"],
      spares: ["inbox", "projectInbox", "replies", "inboxThreads"],
    },
  "a blocker change refreshes the detail of each blocker it names, whose Referenced by count moved":
    {
      event: event(
        "issue.updated",
        issue({
          ancestors: [],
          changed: ["blocked_by"],
          references_changed: [{ id: "CORE-9", kind: "issue" }],
        })
      ),
      refreshes: ["detail", "unrelatedDetail"],
      spares: ["parent", "grandparent", "summary"],
    },
  "an advances change refreshes the priorities body, the summary and the work under a priority, and no backlink panel":
    {
      event: event("issue.updated", issue({ ancestors: [], changed: ["advances"] })),
      refreshes: ["detail", "priorities", "prioritySummary", "advancesWork", "parkedWork"],
      spares: ["issuePanel", "parentPanel", "referencesTab", "summary", "components"],
    },
  "an assignee move leaves the work under a priority where it is": {
    event: event("issue.updated", issue({ ancestors: [], changed: ["assignee"] })),
    refreshes: ["detail"],
    spares: ["advancesWork", "parkedWork", "priorities", "prioritySummary"],
  },
  // No rule reads the due date: its write refreshes what every write of the issue does - its own
  // detail and its ancestors', and its project's lists - and nothing that draws no due date.
  "an issue.updated whose changed names only due_date refreshes the issue and its project's lists and no Inbox row":
    {
      event: event(
        "issue.updated",
        issue({ ancestors: ["CORE-0"], changed: ["due_date"], due_date: "2026-12-03" })
      ),
      refreshes: ["detail", "parent", "projectList", "labelledProjectList"],
      spares: [
        "inbox",
        "projectInbox",
        "inboxThreads",
        "replies",
        "unrelatedDetail",
        "otherProjectList",
        "summary",
        "pinned",
        "projects",
        "agentsPicker",
        "priorities",
        "advancesWork",
        "components",
      ],
    },
  "a new issue refreshes its ancestors' rollups and the Agents page's issue picker, not every detail or the project counts":
    {
      event: event(
        "issue.created",
        issue({
          ancestors: ["CORE-0"],
          changed: ["title", "status", "parent", "components", "repo"],
        })
      ),
      refreshes: [
        "detail",
        "parent",
        "summary",
        "agentsPicker",
        "components",
        "architecture",
        "referencesTab",
        "projectList",
        "parentPanel",
      ],
      spares: ["unrelatedDetail", "grandparent", "projects", "pinned", "inbox", "replies"],
    },
  "a child's status move refreshes its parent's detail alone": {
    event: event(
      "child.status",
      { child_key: "CORE-1", from: "todo", to: "in_progress" },
      { issue_key: "CORE-0" }
    ),
    refreshes: ["parent", "projectList"],
    spares: [
      "detail",
      "grandparent",
      "unrelatedDetail",
      "parentSummary",
      "projects",
      "inbox",
      "pinned",
      "parentPanel",
    ],
  },
  "a child added refreshes its parent's backlink panel": {
    event: event("child.added", { child_key: "CORE-1" }, { issue_key: "CORE-0" }),
    refreshes: ["parent", "parentPanel"],
    spares: ["issuePanel", "detail"],
  },
  "a claim refreshes the issue, its collaborators, its steps and its project list only": {
    event: event("issue.claimed", {
      claim: { actor: { id: "planner", kind: "session" }, at: "2026-10-26T00:00:00Z" },
      key: "CORE-1",
      reason: "claimed",
      status: "in_progress",
    }),
    refreshes: ["collaborators", "detail", "log", "projectList", "steps"],
    spares: ["summary", "pinned", "inbox", "projects", "replies", "userState"],
  },
  "a release refreshes the issue's steps, since a role's run ended": {
    event: event("issue.released", { claim: null, key: "CORE-1" }),
    refreshes: ["detail", "steps"],
    spares: ["otherSteps", "summary", "pinned"],
  },
  "a deploy leaves the issue's steps alone": {
    event: event("issue.deployed", { number: 1, repo: "acme/widgets" }),
    refreshes: ["detail", "log"],
    spares: ["steps", "collaborators"],
  },
  "a change of the role holders refreshes the issue's log and its collaborators, and no step": {
    event: event("issue.role_holders_changed", {
      holders: [{ recorded_at: "2026-11-25T18:06:17Z", role: "architect", session: "session-b" }],
      key: "CORE-1",
      previous_holders: [
        { recorded_at: "2026-11-25T00:34:14Z", role: "architect", session: "session-a" },
      ],
    }),
    refreshes: ["collaborators", "detail", "log", "projectList"],
    spares: ["steps", "summary", "pinned", "inbox", "projects"],
  },
  "a person's edit notice refreshes the issue's log only, since each edit's version refreshed the rest":
    {
      event: event("artifact.human_edited", {
        artifact_id: "artifact-1",
        from_version: 4,
        to_version: 7,
      }),
      refreshes: ["detail", "log", "projectList"],
      spares: ["summary", "pinned", "inbox", "projects", "replies", "userState"],
    },
  "a recorded handoff refreshes the issue's handoff list, its steps and its log, and no rollup": {
    event: event("handoff.recorded", { handoff_id: "handoff-1", phase: "implement", version: 2 }),
    refreshes: ["handoffs", "detail", "log", "projectList", "steps"],
    spares: [
      "otherHandoffs",
      "otherSteps",
      "parent",
      "grandparent",
      "unrelatedDetail",
      "referencesTab",
      "summary",
      "pinned",
      "inbox",
      "projects",
      "replies",
    ],
  },
  "a message refreshes the issue's message reads, and the Replies of those in its thread": {
    event: event("message.created", { id: "message-2", thread_logins: ["alice"] }),
    refreshes: ["detail", "log", "message", "rootMessage", "conversationMessages", "replies"],
    spares: ["otherIssueMessage", "inbox", "pinned", "projects", "ask", "summary", "userState"],
  },
  "a withdrawal refreshes the stopped session's conversation even for a role-targeted message": {
    event: event("message.withdrawn", {
      message_id: "message-2",
      session_id: "planner",
      target: "role:planner",
      attempt: 2,
      turn_id: "turn-1",
    }),
    refreshes: ["agentConversation", "conversationMessages", "message", "rootMessage"],
    spares: ["otherIssueMessage", "inbox", "pinned", "replies", "userState"],
  },
  "a message in a thread the viewer has no row in leaves the viewer's Replies alone": {
    event: event("message.created", { id: "message-2", thread_logins: ["bob"] }),
    refreshes: ["message"],
    spares: ["replies"],
  },
  "the viewer's own message refreshes the viewer's Replies": {
    event: event(
      "message.created",
      { id: "message-2", thread_logins: [] },
      { actor: { id: "alice", kind: "user" } }
    ),
    refreshes: ["replies"],
    spares: [],
  },
  "a message that does not say whose Replies it moves refreshes the viewer's": {
    event: event("message.answered", { id: "message-2", in_reply_to: "message-0" }),
    refreshes: ["replies", "rootMessage"],
    spares: ["inbox"],
  },
  "a reply refreshes the comment it replies to, and no Inbox row": {
    event: event("comment.created", {
      anchor: null,
      ask_id: null,
      id: "comment-1",
      reply_to: "root-1",
      thread_logins: [],
    }),
    refreshes: ["comment", "rootComment", "comments"],
    spares: ["inbox", "projectInbox", "ask", "asks", "answers", "replies", "steps"],
  },
  "a reply on an ask refreshes the ask, its Inbox row and the answers page": {
    event: event("comment.created", { anchor: null, ask_id: "ask-1", id: "comment-2" }),
    refreshes: ["ask", "inbox", "projectInbox", "asks", "answers"],
    spares: ["projects", "pinned"],
  },
  "an ask opening refreshes the Inbox, the project counts and the pinned row": {
    event: event("ask.opened", { anchor: null, id: "ask-1", thread_logins: [] }),
    refreshes: ["ask", "inbox", "projects", "pinned", "asks", "referencesTab"],
    spares: ["summary", "unrelatedDetail", "replies"],
  },
  "an ask edit moves its Inbox row and no count": {
    event: event("ask.edited", { anchor: null, id: "ask-1" }),
    refreshes: ["ask", "inbox"],
    spares: ["projects", "pinned"],
  },
  "a citation refreshes the cited issue's count, its references and its panel": {
    event: event("message.created", {
      id: "message-2",
      references_changed: [{ id: "CORE-9", kind: "issue" }],
    }),
    refreshes: ["unrelatedDetail", "unrelatedPanel"],
    spares: ["issuePanel", "parentPanel", "inbox"],
  },
  "a citation of an ask refreshes its reads, its Inbox row and its panel": {
    event: event("message.created", {
      id: "message-2",
      references_changed: [{ id: "ask-9", issue_key: "CORE-9", kind: "ask" }],
    }),
    refreshes: ["otherAsk", "askPanel", "inbox"],
    spares: ["ask", "unrelatedPanel"],
  },
  "a citation of an ask the Inbox does not list leaves the Inbox alone": {
    event: event("message.created", {
      id: "message-2",
      references_changed: [{ id: "ask-9", issue_key: "CORE-9", kind: "ask" }],
    }),
    page: { inboxHolds: false },
    refreshes: ["otherAsk"],
    spares: ["inbox", "projectInbox"],
  },
  "a citation of a project document's ask refreshes that ask's panel": {
    event: event("comment.edited", {
      anchor: null,
      id: "comment-1",
      references_changed: [{ artifact_id: "artifact-1", id: "ask-7", kind: "ask" }],
    }),
    refreshes: ["docAskPanel"],
    spares: ["askPanel", "documentPanel"],
  },
  "a citation of a project document refreshes the panel opened on its address": {
    event: event("comment.created", {
      anchor: null,
      id: "comment-2",
      references_changed: [
        { id: "artifact-1", kind: "artifact", ref: "dispatch://CORE/artifact/plan-md" },
      ],
    }),
    refreshes: ["documentPanel"],
    spares: ["specPanel", "specPanelBySlug", "docAskPanel", "issuePanel", "unrelatedPanel"],
  },
  "a citation of an issue's spec refreshes its panel under every spelling of the document": {
    event: event("message.created", {
      id: "message-2",
      references_changed: [{ id: "artifact-3", kind: "artifact", ref: "dispatch://CORE-1/spec" }],
    }),
    refreshes: ["specPanel", "specPanelBySlug"],
    spares: ["documentPanel", "issuePanel"],
  },
  "a citation of a document that names no address refreshes the panel whose read is that document":
    {
      event: event("comment.edited", {
        anchor: null,
        id: "comment-1",
        references_changed: [{ id: "artifact-1", kind: "artifact" }],
      }),
      refreshes: ["documentPanel"],
      spares: ["specPanel", "docAskPanel"],
    },
  "a citation of a block refreshes every read of that block and its document's panel": {
    event: event("message.created", {
      id: "message-2",
      references_changed: [
        {
          artifact_id: "artifact-3",
          id: "CORE-1/spec#intro",
          kind: "block",
          ref: "dispatch://CORE-1/spec#b-intro",
        },
      ],
    }),
    refreshes: ["specBlock", "specBlockPinned", "specPanel", "specPanelBySlug"],
    spares: ["otherSpecBlock", "documentPanel", "issuePanel", "summary", "unrelatedDetail"],
  },
  "a version of a document that changes a cited block refreshes the reads of that block": {
    event: event("artifact.version", {
      artifact_id: "artifact-3",
      name: "Plan",
      references_changed: [
        {
          artifact_id: "artifact-3",
          id: "CORE-1/spec#intro",
          kind: "block",
          ref: "dispatch://CORE-1/spec#b-intro",
        },
      ],
    }),
    refreshes: ["specBlock", "specBlockPinned", "specPanel", "summary"],
    spares: ["otherSpecBlock", "documentPanel"],
  },
  "a version of a document that names none of its blocks leaves every block read alone": {
    event: event("artifact.version", { artifact_id: "artifact-3", name: "Plan" }),
    refreshes: ["summary"],
    spares: ["specBlock", "specBlockPinned", "otherSpecBlock"],
  },
  // A server written before `references_changed_truncated_kinds`, which came with the document
  // and block kinds, counted issues and asks alone.
  "an event cut past the server's cap that names no kinds (an older server) refreshes every issue and ask count and panel, and no document's":
    {
      event: event("message.created", { id: "message-2", references_changed_truncated: true }),
      refreshes: [
        "unrelatedDetail",
        "parent",
        "issuePanel",
        "unrelatedPanel",
        "ask",
        "otherAsk",
        "askPanel",
        "inbox",
      ],
      spares: ["projects", "documentPanel", "specBlock", "commentBlock"],
    },
  "an event that cut only documents refreshes every document panel and still the issue it names": {
    event: event("message.created", {
      id: "message-2",
      references_changed: [{ id: "CORE-9", kind: "issue" }],
      references_changed_truncated: true,
      references_changed_truncated_kinds: ["artifact"],
    }),
    refreshes: [
      "documentPanel",
      "specPanel",
      "specPanelBySlug",
      "unrelatedDetail",
      "unrelatedPanel",
    ],
    spares: [
      "parent",
      "issuePanel",
      "inbox",
      "projectInbox",
      "asks",
      "askPanel",
      "docAsks",
      "specBlock",
    ],
  },
  "an event that cut only issues refreshes every issue detail and issue panel": {
    event: event("message.created", {
      id: "message-2",
      references_changed_truncated: true,
      references_changed_truncated_kinds: ["issue"],
    }),
    refreshes: [
      "unrelatedDetail",
      "parent",
      "grandparent",
      "referencesTab",
      "issuePanel",
      "unrelatedPanel",
      "parentPanel",
    ],
    spares: ["inbox", "asks", "askPanel", "documentPanel", "specBlock", "docAsks"],
  },
  "an event that cut only asks refreshes every ask read, ask list and panel, and the Inbox": {
    event: event("message.created", {
      id: "message-2",
      references_changed_truncated: true,
      references_changed_truncated_kinds: ["ask"],
    }),
    refreshes: [
      "ask",
      "otherAsk",
      "asks",
      "docAsks",
      "inbox",
      "projectInbox",
      "askPanel",
      "docAskPanel",
    ],
    spares: ["unrelatedDetail", "parent", "issuePanel", "documentPanel", "docBlocks", "specBlock"],
  },
  "an event that cut only blocks refreshes every block read of a document and every document panel, and no block of a comment or message":
    {
      event: event("message.created", {
        id: "message-2",
        references_changed_truncated: true,
        references_changed_truncated_kinds: ["block"],
      }),
      refreshes: ["specBlock", "specBlockPinned", "otherSpecBlock", "specPanel", "documentPanel"],
      spares: [
        "unrelatedDetail",
        "issuePanel",
        "inbox",
        "askPanel",
        "docAsks",
        "docBlocks",
        "commentBlock",
        "otherCommentBlock",
        "messageBlock",
      ],
    },
  "an event that cut a kind this build does not know refreshes every count and every panel": {
    event: event("message.created", {
      id: "message-2",
      references_changed_truncated: true,
      references_changed_truncated_kinds: ["component"],
    }),
    refreshes: ["unrelatedDetail", "ask", "issuePanel", "documentPanel", "specBlock", "inbox"],
    spares: ["projects"],
  },
  "the viewer's pin in another tab refreshes the pinned list": {
    event: event(
      "user_state.updated",
      { changed: ["pinned"], login: "alice", state: {} },
      { issue_key: null }
    ),
    refreshes: ["userState", "pinned"],
    spares: ["inbox", "projectInbox", "detail"],
  },
  "the viewer's read mark in another tab leaves the pinned list alone": {
    event: event(
      "user_state.updated",
      { changed: ["last_read_seq"], login: "alice", state: {} },
      { issue_key: null }
    ),
    refreshes: ["userState"],
    spares: ["pinned", "inbox"],
  },
  "the viewer's state write that does not say what it changed refreshes the pinned list": {
    event: event("user_state.updated", { login: "alice", state: {} }, { issue_key: null }),
    refreshes: ["userState", "pinned"],
    spares: ["inbox"],
  },
  "the viewer's snooze in another tab refreshes every Inbox read": {
    event: event(
      "user_state.updated",
      { changed: ["snoozed"], login: "alice" },
      { issue_key: null }
    ),
    refreshes: ["userState", "inbox", "projectInbox"],
    spares: ["pinned", "detail", "replies"],
  },
  "the viewer's snooze refreshes the Inbox reads whatever rows they hold": {
    event: event(
      "user_state.updated",
      { changed: ["snoozed"], login: "alice" },
      { issue_key: null }
    ),
    page: { inboxHolds: false },
    refreshes: ["userState", "inbox", "projectInbox"],
    spares: ["pinned"],
  },
  "another person's snooze refreshes nothing": {
    event: event("user_state.updated", { changed: ["snoozed"], login: "bob" }, { issue_key: null }),
    refreshes: [],
    spares: ["userState", "inbox", "projectInbox"],
  },
  "another person's state write refreshes nothing": {
    event: event(
      "user_state.updated",
      { changed: ["pinned"], login: "bob", state: {} },
      { issue_key: null }
    ),
    refreshes: [],
    spares: ["userState", "pinned", "inbox"],
  },
  "a version of an issue's document refreshes the issue's reference summary": {
    event: event("artifact.version", { artifact_id: "artifact-3", name: "Plan" }),
    refreshes: ["summary", "detail"],
    spares: ["projects", "inbox", "docSummary", "parentSummary"],
  },
  "the upload of a document of the issue leaves the issue's decisions alone": {
    event: event("artifact.created", {
      artifact: { id: "artifact-4", name: "notes.md", slug: "notes-md" },
    }),
    refreshes: ["summary", "detail"],
    spares: ["decisions"],
  },
  "a version of a project document refreshes that document's summary and page alone": {
    event: event("artifact.version", { artifact_id: "artifact-1", name: "Plan" }, documentOwner),
    refreshes: ["docSummary", "documentPage"],
    spares: ["otherDocSummary", "otherDocumentPage", "projects", "inbox", "detail", "summary"],
  },
  "a comment anchored in a project document refreshes that document's panel": {
    event: event(
      "comment.created",
      { anchor: { artifact_id: "artifact-1" }, ask_id: null, id: "comment-1" },
      documentOwner
    ),
    refreshes: ["documentPanel", "comment"],
    spares: ["inbox", "projects", "issuePanel"],
  },
  "an edit of a comment a project document owns refreshes that document's panel": {
    event: event("comment.edited", { anchor: null, ask_id: null, id: "comment-1" }, documentOwner),
    refreshes: ["documentPanel", "comment"],
    spares: ["specPanel", "issuePanel", "inbox"],
  },
  "a delete of a comment a project document owns refreshes that document's panel": {
    event: event("comment.deleted", { anchor: null, ask_id: null, id: "comment-1" }, documentOwner),
    refreshes: ["documentPanel", "comment"],
    spares: ["specPanel", "issuePanel", "inbox"],
  },
  "an edit of a comment refreshes every read of its blocks, pinned or not, and no other block": {
    event: event("comment.edited", { anchor: null, ask_id: null, id: "comment-1" }),
    refreshes: ["commentBlock", "commentBlockPinned", "comment"],
    spares: ["otherCommentBlock", "messageBlock", "specBlock", "otherSpecBlock"],
  },
  "an edit of a comment a project document owns refreshes the reads of its blocks": {
    event: event("comment.edited", { anchor: null, ask_id: null, id: "comment-1" }, documentOwner),
    refreshes: ["commentBlock", "commentBlockPinned"],
    spares: ["otherCommentBlock", "messageBlock"],
  },
  "a resolution of a comment leaves the reads of its blocks alone": {
    event: event("comment.resolved", { anchor: null, ask_id: null, id: "comment-1" }),
    refreshes: ["comment"],
    spares: ["commentBlock", "commentBlockPinned"],
  },
  "a reply that names a block of a comment refreshes that block's reads, which list it": {
    event: event("comment.created", {
      anchor: null,
      ask_id: null,
      id: "comment-2",
      reply_block: { block_id: "b2", node: "comment/comment-1#b2" },
      reply_to: "comment-1",
    }),
    refreshes: ["commentBlock", "commentBlockPinned", "comment"],
    spares: ["otherCommentBlock", "messageBlock"],
  },
  "a reply that names a block of a message refreshes that block's read": {
    event: event("message.answered", {
      id: "message-2",
      in_reply_to: "message-0",
      reply_block: { block_id: "b1", node: "message/message-0#b1" },
    }),
    refreshes: ["messageBlock", "rootMessage"],
    spares: ["commentBlock", "otherCommentBlock"],
  },
  "an edit of an ask anchored in an issue's spec refreshes the spec's panel": {
    event: event("ask.edited", { anchor: { artifact_id: "artifact-3" }, id: "ask-1" }),
    refreshes: ["specPanel", "specPanelBySlug", "ask", "inbox"],
    spares: ["documentPanel", "issuePanel"],
  },
  "a resolution of a comment on a project document leaves that document's panel alone": {
    event: event(
      "comment.resolved",
      { anchor: { artifact_id: "artifact-1" }, ask_id: null, id: "comment-1" },
      documentOwner
    ),
    refreshes: ["comment"],
    spares: ["documentPanel"],
  },
  "a suggestion's verdict leaves the document's panel alone": {
    event: event(
      "suggestion.rejected",
      { anchor: { artifact_id: "artifact-1" }, ask_id: null, id: "comment-1" },
      documentOwner
    ),
    refreshes: ["comment"],
    spares: ["documentPanel"],
  },
  // A retained event no build writes now: a project's default repository is on the project, so an
  // event an earlier build stored moves no read.
  "a retained settings.repo_project.updated refreshes nothing": {
    event: event(
      "settings.repo_project.updated",
      { deleted: false, mapping: { default: true, project: "CORE", repo: "acme/widgets" } },
      { issue_key: null }
    ),
    refreshes: [],
    spares: ["detail", "unrelatedDetail", "projects", "projectList", "inbox", "pinned"],
  },
  // The outbox's report that an event's copy for a role reached no session moves only its
  // owner's log: an issue's, which the page reads; a project document's, which takes the
  // document's path; and a project's, which no page reads.
  "a role.undelivered on an issue refreshes its detail, its log and its project list alone": {
    event: roleUndelivered(),
    refreshes: ["detail", "log", "projectList"],
    spares: [
      "unrelatedDetail",
      "parent",
      "summary",
      "projects",
      "inbox",
      "pinned",
      "otherProjectList",
      "steps",
      "collaborators",
      "referencesTab",
    ],
  },
  "a role.undelivered on a project document refreshes that document's page and no issue read": {
    event: roleUndelivered(documentOwner),
    refreshes: ["documentPage"],
    spares: [
      "otherDocumentPage",
      "docSummary",
      "detail",
      "log",
      "projectList",
      "inbox",
      "projects",
    ],
  },
  "a role.undelivered on a project refreshes nothing": {
    event: roleUndelivered({ artifact_id: null, issue_key: null }),
    refreshes: [],
    spares: [
      "detail",
      "unrelatedDetail",
      "log",
      "projectList",
      "projects",
      "inbox",
      "documentPage",
    ],
  },
  // A session following or leaving a comment thread moves no read the dashboard draws: no read
  // lists a thread's followers, so it is a line in its issue's log.
  "a thread follower change on an issue refreshes its detail, its log and its project list alone": {
    event: event("thread.follower_removed", {
      by: { id: "planner", kind: "session" },
      comment_id: "comment-1",
      session_id: "planner",
    }),
    refreshes: ["detail", "log", "projectList"],
    spares: [
      "comment",
      "unrelatedDetail",
      "projects",
      "inbox",
      "pinned",
      "otherProjectList",
      "steps",
      "collaborators",
      "referencesTab",
    ],
  },
  // The Inbox's thread rows, by the event that moves each of them.
  "an issue-less message.created naming the viewer refreshes the Inbox's Agent rows": {
    event: event(
      "message.created",
      { id: "message-2", target: "session:planner", thread_logins: ["alice"] },
      { issue_key: null, project: undefined }
    ),
    refreshes: ["inboxThreads", "replies"],
    spares: ["inbox"],
  },
  "an issue-less message.answered naming the viewer refreshes the Inbox's Agent rows": {
    event: event(
      "message.answered",
      { id: "message-2", target: "session:planner", thread_logins: ["alice"] },
      { issue_key: null, project: undefined }
    ),
    refreshes: ["inboxThreads", "replies"],
    spares: ["inbox"],
  },
  "an issue-less message naming somebody else leaves the Inbox's thread rows alone": {
    event: event(
      "message.answered",
      { id: "message-2", target: "session:planner", thread_logins: ["bob"] },
      { actor: { id: "bob", kind: "user" }, issue_key: null, project: undefined }
    ),
    refreshes: [],
    spares: ["inboxThreads", "replies"],
  },
  "a user_agent_state.updated naming the viewer refreshes the Inbox's thread rows": {
    event: event("user_agent_state.updated", { login: "alice" }, { issue_key: null }),
    refreshes: ["inboxThreads", "replies"],
    spares: ["inbox"],
  },
  "a user_agent_state.updated naming somebody else refreshes nothing of the viewer's": {
    event: event("user_agent_state.updated", { login: "bob" }, { issue_key: null }),
    refreshes: [],
    spares: ["inboxThreads", "replies"],
  },
  "a user_thread_state.updated naming no thread - a Mark all read - refreshes the Inbox's thread rows":
    {
      event: event(
        "user_thread_state.updated",
        { login: "alice", project: "CORE" },
        { issue_key: null }
      ),
      refreshes: ["inboxThreads", "replies"],
      spares: ["inbox"],
    },
  "an assignee move naming the viewer refreshes the Inbox's thread rows": {
    event: event(
      "issue.updated",
      issue({ ancestors: ["CORE-0"], changed: ["assignee"], thread_logins: ["alice"] })
    ),
    refreshes: ["inboxThreads", "replies"],
    spares: ["summary"],
  },
  // The conditional half of the belt: the event names somebody else's threads, so the whole
  // read does not refresh, and only a thread row already carrying the issue's key does.
  "an assignee move naming somebody else still refreshes a listed Reply row's issue": {
    event: event(
      "issue.updated",
      issue({ ancestors: ["CORE-0"], changed: ["assignee"], thread_logins: ["bob"] })
    ),
    refreshes: ["inboxThreads", "inbox"],
    spares: ["replies", "summary"],
  },
  "an assignee move naming somebody else leaves a thread read holding no row of that issue alone": {
    event: event(
      "issue.updated",
      issue({ ancestors: ["CORE-0"], changed: ["assignee"], thread_logins: ["bob"] })
    ),
    page: { threadsHold: false },
    refreshes: ["inbox"],
    spares: ["inboxThreads", "replies"],
  },
  // The Reply-thread card draws a question's Asked-of badge from its thread, which never goes
  // stale on its own: an assignee move reads again the thread of each open question of the issue
  // nobody handed on, and no thread of another issue, a question handed on or one answered.
  "an assignee move refreshes the Reply-thread reads of the issue's open questions nobody handed on":
    {
      event: event(
        "issue.updated",
        issue({ ancestors: ["CORE-0"], changed: ["assignee"], thread_logins: ["bob"] })
      ),
      refreshes: ["thread"],
      spares: [
        "threadOnOtherIssue",
        "threadHandedOn",
        "threadAnswered",
        "threadOnDocument",
        "threadOnOtherProject",
      ],
    },
  // A project's default assignee is the last step of the chain that decides who a question
  // reaches, so moving it carries every open ask on an issue of that project nobody holds out
  // of one person's lists and into the other's. The event names both of them.
  "a project's default assignee moving to the viewer refreshes their Inbox and thread rows with the Settings table":
    {
      event: event(
        "settings.project_default_assignee.updated",
        { assignee: "alice", project: "CORE", thread_logins: ["alice", "bob"] },
        { issue_key: null }
      ),
      refreshes: ["projectDefaultAssignees", "inbox", "projectInbox", "inboxThreads", "replies"],
      spares: ["detail", "projects", "projectList", "summary"],
    },
  // A reader the event does not name still holds, in her one unfiltered Inbox read, every open
  // question she can see with the person it waits on, which her assignee filter and the Asked-of
  // badge read. A question the default decides - nobody handed it on, and nobody holds its issue
  // or it is on a project document - changes person in her list too.
  "a project's default assignee moving between two other people refreshes a reader's Inbox holding a question on an issue nobody holds":
    {
      event: event(
        "settings.project_default_assignee.updated",
        { assignee: "carol", project: "CORE", thread_logins: ["bob", "carol"] },
        { issue_key: null }
      ),
      page: {
        inboxRows: [
          {
            asked_of: null,
            id: "ask-1",
            issue: { assignee: null, key: "CORE-1", title: "Ship the release" },
            issue_key: "CORE-1",
            state: "open",
          },
        ],
      },
      refreshes: ["projectDefaultAssignees", "inbox", "projectInbox"],
      spares: ["inboxThreads", "replies", "detail"],
    },
  "a project's default assignee moving between two other people refreshes a reader's Inbox holding a question on one of its documents":
    {
      event: event(
        "settings.project_default_assignee.updated",
        { assignee: "carol", project: "CORE", thread_logins: ["bob", "carol"] },
        { issue_key: null }
      ),
      page: {
        inboxRows: [
          {
            asked_of: null,
            document: { name: "plan.md", project: "CORE", slug: "plan-md" },
            id: "ask-7",
            issue_key: null,
            state: "open",
          },
        ],
      },
      refreshes: ["projectDefaultAssignees", "inbox", "projectInbox"],
      spares: ["inboxThreads", "replies", "detail"],
    },
  // Every question here waits on a step above the default, or belongs to another project, so the
  // move changes none of them.
  "a project's default assignee moving between two other people leaves alone a reader whose lists hold no question it decides":
    {
      event: event(
        "settings.project_default_assignee.updated",
        { assignee: "carol", project: "CORE", thread_logins: ["bob", "carol"] },
        { issue_key: null }
      ),
      page: {
        inboxRows: [
          {
            asked_of: null,
            id: "ask-1",
            issue: { assignee: "alice@example.com", key: "CORE-1", title: "Ship the release" },
            issue_key: "CORE-1",
            state: "open",
          },
          {
            asked_of: "dave@example.com",
            id: "ask-2",
            issue: { assignee: null, key: "CORE-2", title: "Handed on" },
            issue_key: "CORE-2",
            state: "open",
          },
          {
            asked_of: "dave@example.com",
            document: { name: "plan.md", project: "CORE", slug: "plan-md" },
            id: "ask-7",
            issue_key: null,
            state: "open",
          },
          {
            asked_of: null,
            id: "ask-8",
            issue: { assignee: null, key: "OTHER-1", title: "Another project's" },
            issue_key: "OTHER-1",
            state: "open",
          },
          {
            asked_of: null,
            document: { name: "notes.md", project: "OTHER", slug: "notes-md" },
            id: "ask-9",
            issue_key: null,
            state: "open",
          },
        ],
      },
      refreshes: ["projectDefaultAssignees"],
      spares: ["inbox", "projectInbox", "inboxThreads", "replies", "detail"],
    },
  // The issue page and the document page draw the same Asked-of badge from their own ask lists,
  // each row with the person the server resolved for it: a list of the project holding a
  // question nobody handed on reads again. The document list's key and rows do not name its
  // project, so it reads again whichever project's document it is.
  "a project's default assignee moving refreshes the issue and document ask lists holding a question nobody handed on":
    {
      event: event(
        "settings.project_default_assignee.updated",
        { assignee: "carol", project: "CORE", thread_logins: ["bob", "carol"] },
        { issue_key: null }
      ),
      page: { askRows: [{ asked_of: null, id: "ask-1", question: "Ship it?", state: "open" }] },
      refreshes: ["projectDefaultAssignees", "asks", "askThreads", "docAsks"],
      spares: ["otherProjectAsks", "docBlocks", "ask", "detail", "inboxThreads"],
    },
  "a project's default assignee moving leaves alone the ask lists whose every question was handed on":
    {
      event: event(
        "settings.project_default_assignee.updated",
        { assignee: "carol", project: "CORE", thread_logins: ["bob", "carol"] },
        { issue_key: null }
      ),
      page: {
        askRows: [
          { asked_of: "dave@example.com", id: "ask-1", question: "Ship it?", state: "open" },
        ],
      },
      refreshes: ["projectDefaultAssignees"],
      spares: ["asks", "askThreads", "docAsks", "otherProjectAsks"],
    },
  // An answered or closed question's card draws no Asked-of badge, so a list whose every question
  // nobody handed on is answered holds nothing the move changes.
  "a project's default assignee moving leaves alone the ask lists whose every question nobody handed on is answered":
    {
      event: event(
        "settings.project_default_assignee.updated",
        { assignee: "carol", project: "CORE", thread_logins: ["bob", "carol"] },
        { issue_key: null }
      ),
      page: {
        askRows: [{ asked_of: null, id: "ask-1", question: "Ship it?", state: "answered" }],
      },
      refreshes: ["projectDefaultAssignees"],
      spares: ["asks", "askThreads", "docAsks", "otherProjectAsks"],
    },
  // The Inbox's Reply-thread card draws the same badge from the question's thread: a thread of
  // the project's open question nobody handed on reads again, on an issue or on a project
  // document, and a thread of another project's, of a question handed on or of one answered does
  // not. A thread does not say who holds its issue, so CORE-9's reads again too.
  "a project's default assignee moving refreshes the Reply-thread reads of the questions it carries and no other":
    {
      event: event(
        "settings.project_default_assignee.updated",
        { assignee: "carol", project: "CORE", thread_logins: ["bob", "carol"] },
        { issue_key: null }
      ),
      refreshes: ["projectDefaultAssignees", "thread", "threadOnOtherIssue", "threadOnDocument"],
      spares: ["threadHandedOn", "threadAnswered", "threadOnOtherProject", "threadOnOtherDocument"],
    },
  // The project list carries no default assignee, so a new project's is in the defaults read
  // alone; an update of a project moves no default assignee.
  "a new project refreshes the defaults read the Settings table reads its default from": {
    event: event(
      "project.created",
      { created_at: "2026-10-26T00:00:00Z", key: "CORE", name: "Core" },
      { issue_key: null }
    ),
    refreshes: ["projects", "projectDefaultAssignees"],
    spares: ["inbox", "detail"],
  },
  // An update can move the project's default repository, which every issue of the project that
  // names no repository resolves to: every loaded issue list and issue detail reads again.
  // The project's gated steps can also change, and the Inbox caches rows of CORE.
  "a project's update refreshes the project list and every issue list and detail, and leaves the defaults read alone":
    {
      event: event(
        "project.updated",
        {
          created_at: "2026-10-26T00:00:00Z",
          default_repo: "acme/widgets",
          key: "CORE",
          name: "Core",
        },
        { issue_key: null }
      ),
      refreshes: [
        "projects",
        "projectList",
        "otherProjectList",
        "labelledProjectList",
        "pinned",
        "detail",
        "unrelatedDetail",
        "inbox",
      ],
      spares: ["projectDefaultAssignees"],
    },
  // A message's correction names the logins with a row on its thread, as its create does: a
  // viewer it does not name, and who did not write it, reads no thread row again.
  "a correction of a message in a thread the viewer has no row in leaves the viewer's Inbox thread rows alone":
    {
      event: event("message.edited", { id: "message-0", target: null, thread_logins: ["bob"] }),
      refreshes: ["conversationMessages", "messageBlock"],
      spares: ["inboxThreads", "replies"],
    },
  // A comment's correction names them too (`commentCorrectionPayload` in the server's
  // comment_projection.go), as its create does.
  "a correction of a comment in a thread the viewer has no row in leaves the viewer's Inbox thread rows alone":
    {
      event: event("comment.edited", {
        anchor: null,
        ask_id: null,
        id: "comment-1",
        reply_to: "root-1",
        thread_logins: ["bob"],
      }),
      refreshes: ["comment", "rootComment", "comments"],
      spares: ["inboxThreads", "replies"],
    },
  // The answers page lists the viewer's answers and replies on asks: a comment on no ask is none
  // of them, and neither is the ask list or the Inbox row of an ask.
  "a delete of a comment on no ask leaves the answers page and every ask read alone": {
    event: event("comment.deleted", { anchor: null, ask_id: null, id: "comment-1" }),
    refreshes: ["comment", "comments"],
    spares: ["answers", "asks", "inbox", "projectInbox"],
  },
};

test.each(Object.entries(rules))("%s", (_name, rule) => {
  const refreshed = refreshedReads(rule.event, rule.page);
  for (const name of rule.refreshes) {
    expect({ read: name, refreshed: refreshed.includes(name) }).toEqual({
      read: name,
      refreshed: true,
    });
  }
  for (const name of rule.spares) {
    expect({ read: name, refreshed: refreshed.includes(name) }).toEqual({
      read: name,
      refreshed: false,
    });
  }
});

test.each([
  ["an issue root", "CORE-1", "role:planner", ["issue-messages", "CORE-1"], false],
  ["an issue reply", "CORE-1", "role:planner", ["issue-messages", "CORE-1"], true],
  ["a direct reply", null, "session:other", ["broadcast", "broadcast-1"], true],
] as const)(
  "a withdrawal of %s refreshes the stopped session and each conversation holding the message",
  (_name, issueKey, target, ownerRead, isReply) => {
    const queryClient = new QueryClient();
    const stopped = agentMessagesQuery("planner").queryKey;
    const reviewer = agentMessagesQuery("reviewer").queryKey;
    const root = { id: "message-1", target: "session:reviewer" };
    const withdrawn = { id: "message-2", target };
    const matching = isReply
      ? [{ message: root, replies: [{ ...withdrawn, in_reply_to: root.id }] }]
      : [{ message: withdrawn }];
    const reads = [
      { data: [], key: stopped, stale: true },
      { data: matching, key: reviewer, stale: true },
      {
        data: [{ message: { id: "unrelated", target: "session:other" } }],
        key: agentMessagesQuery("other").queryKey,
        stale: false,
      },
      { data: matching, key: [...stopped, "page"], stale: false },
      { data: matching, key: ["agents", "reviewer", "settings"], stale: false },
      { data: [], key: ownerRead, stale: true },
    ];
    for (const { data, key } of reads) queryClient.setQueryData(key, data);

    const incoming = event(
      "message.withdrawn",
      { attempt: 1, message_id: withdrawn.id, session_id: "planner", target, turn_id: "turn-1" },
      { issue_key: issueKey }
    );
    refreshQueries(queryClient, eventRefreshTargets(incoming, "alice"));

    for (const { key, stale } of reads) {
      expect(queryClient.getQueryState(key)?.isInvalidated, JSON.stringify(key)).toBe(stale);
    }
  }
);

type Correction = "comment.edited" | "comment.deleted" | "message.edited" | "message.deleted";

/** One edit and one delete of each kind of post of CORE-1: comment-1, a reply to root-1 in ask-1's
 *  thread, anchored in CORE-1's spec; and message-0, a root aimed at session planner. Alice has a
 *  row on both threads, and each correction names her in `thread_logins`, as the post's create
 *  did. */
const corrections: Record<Correction, DispatchEvent> = {
  "comment.edited": event("comment.edited", {
    anchor: { artifact_id: "artifact-3" },
    ask_id: "ask-1",
    id: "comment-1",
    reply_to: "root-1",
    thread_logins: ["alice"],
  }),
  "comment.deleted": event("comment.deleted", {
    anchor: { artifact_id: "artifact-3" },
    ask_id: "ask-1",
    id: "comment-1",
    reply_to: "root-1",
    thread_logins: ["alice"],
  }),
  "message.edited": event("message.edited", {
    id: "message-0",
    target: "session:planner",
    thread_logins: ["alice"],
  }),
  "message.deleted": event("message.deleted", {
    id: "message-0",
    target: "session:planner",
    thread_logins: ["alice"],
  }),
};

const commentCorrections: readonly Correction[] = ["comment.edited", "comment.deleted"];
const messageCorrections: readonly Correction[] = ["message.edited", "message.deleted"];

/** Each read that prints a post - its body, a part of it, or its edit and delete marks - with the
 *  corrections of the posts it prints. The last row is two reads no create refreshes, and only a
 *  correction does: the search palette's answers, every one of them (`POST_CORRECTIONS`), and
 *  the reference-target names whose key names an address of the post's issue, here CORE-1's
 *  comment-1 (`referenceNameTargets`, `api/event-refresh.ts`). */
const correctedReads: readonly (readonly [string, readonly Correction[], readonly ReadName[]])[] = [
  [
    "the Inbox's thread rows and their count",
    [...commentCorrections, ...messageCorrections],
    ["inboxThreads", "replies"],
  ],
  ["the issue's References tab", [...commentCorrections, ...messageCorrections], ["referencesTab"]],
  [
    "the issue's comments, which the margin and the Conversation draw",
    commentCorrections,
    ["comments"],
  ],
  [
    "the issue's ask lists and the Inbox rows of the ask the comment replies on",
    commentCorrections,
    ["asks", "askThreads", "inbox", "projectInbox"],
  ],
  ["the document the comment is anchored in", commentCorrections, ["specDocument"]],
  [
    "the comment's read, its root's, and its ask's read and thread",
    commentCorrections,
    ["comment", "rootComment", "ask", "thread"],
  ],
  [
    "every read of the comment's blocks",
    commentCorrections,
    ["commentBlock", "commentBlockPinned"],
  ],
  ["the answers page", commentCorrections, ["answers"]],
  ["every read of the message's blocks", messageCorrections, ["messageBlock"]],
  [
    "the Agents page's conversation the message is aimed at",
    messageCorrections,
    ["agentConversation"],
  ],
  [
    "the issue's message reads, which the Conversation and every reference to a message draw",
    messageCorrections,
    ["conversationMessages", "message", "rootMessage"],
  ],
  [
    "every answer the search palette keeps, and every set of reference-target names naming an address of the post's issue",
    [...commentCorrections, ...messageCorrections],
    ["searchAnswer", "referenceTargets"],
  ],
];

// R2 and R3 of dispatch://INFRA-1523: a page open across a post's edit or delete marks the post
// edited, or says it is deleted and prints no part of it, without a reload, so every read that
// prints a post reads again on its corrections, whether or not its create refreshes it.
test.each(
  correctedReads.flatMap(([page, types, names]) =>
    types.map((type) => [type, page, names] as const)
  )
)("%s refreshes %s", (type, _page, names) => {
  const refreshed = refreshedReads(corrections[type]);
  for (const name of names) {
    expect({ read: name, refreshed: refreshed.includes(name) }).toEqual({
      read: name,
      refreshed: true,
    });
  }
});

// Settings lists every project's sources, the project page and an issue's components line read
// the project's own list, and the Architecture pane and the components picker read the model;
// each architecture event names one source and refreshes all of them for its project.
test("an architecture event refreshes the source lists and the project's model", () => {
  for (const incoming of [
    event(
      "settings.architecture_source.updated",
      { deleted: true, source: { project: "CORE", repo: "acme/infra" } },
      { issue_key: null }
    ),
    event(
      "architecture.synced",
      { branch: "main", commit: "c0ffee", components: 2, repo: "acme/infra" },
      { issue_key: null }
    ),
    event(
      "architecture.sync_failed",
      { branch: "main", error: "broken", repo: "acme/infra" },
      { issue_key: null }
    ),
  ]) {
    expect(eventRefreshTargets(incoming, "alice").map((target) => target.queryKey)).toEqual([
      architectureSourcesQuery().queryKey,
      projectArchitectureSourcesQuery("CORE").queryKey,
      ["components", "CORE"],
      ["architecture", "CORE"],
    ]);
  }
});

// No page reads a project's spec sources yet, so a write of one refreshes nothing.
test("a spec-source event refreshes nothing", () => {
  expect(
    eventRefreshTargets(
      event(
        "settings.spec_source.updated",
        { deleted: false, source: { project: "CORE", repo: "acme/app" } },
        { issue_key: null }
      ),
      "alice"
    )
  ).toEqual([]);
});

// A recorded result moves two reads and no more: the results of the check's issue, where the
// event sits, and the results of the issue that recorded it, which lists what it recorded. A
// result recorded on the check's own issue names one. Each key is the one the Verification tab
// reads under (`issueResultsQuery`), so a result recorded while that tab is open appears without
// a reload. event-refresh's switches all have a default, so this pins the decision rather than
// the compiler.
test("a recorded result refreshes the results of the check's issue and of the recording issue", () => {
  const own = event("result.recorded", {
    check_block_id: "k1",
    check_issue: "CORE-1",
    commit_sha: "1111111111111111111111111111111111111111",
    issue: "CORE-1",
    role: "implementer",
    verdict: "pass",
  });
  expect(eventRefreshTargets(own, "alice").map((target) => target.queryKey)).toEqual([
    ["issue", "CORE-1"],
    ["events", "CORE-1"],
    ["issues", "project", "CORE"],
    ["issue", "CORE-1", "results"],
  ]);
  const child = event("result.recorded", {
    check_block_id: "k1",
    check_issue: "CORE-1",
    commit_sha: "1111111111111111111111111111111111111111",
    issue: "CORE-9",
    role: "tester",
    verdict: "pass",
  });
  expect(eventRefreshTargets(child, "alice").map((target) => target.queryKey)).toEqual([
    ["issue", "CORE-1"],
    ["events", "CORE-1"],
    ["issues", "project", "CORE"],
    ["issue", "CORE-1", "results"],
    ["issue", "CORE-9", "results"],
  ]);
});

test("a recorded deploy refreshes the receiving issue's verification results", () => {
  const incoming = event("deploy.recorded", {
    repo: "acme/widgets",
    program: "worker",
    commit: "c".repeat(40),
    deployed_at: "2026-10-25T00:00:00Z",
    source: "route",
  });
  expect(eventRefreshTargets(incoming, "alice").map((target) => target.queryKey)).toEqual([
    ["issue", "CORE-1"],
    ["events", "CORE-1"],
    ["issues", "project", "CORE"],
    ["issue", "CORE-1", "results"],
  ]);
});

test("closing a pull request does not refresh verification results", () => {
  const targets = eventRefreshTargets(eventsByType["issue.pull_request_closed"], "alice");
  expect(targets).toEqual([
    { exact: true, queryKey: ["issue", "CORE-1"] },
    { queryKey: ["events", "CORE-1"] },
    { queryKey: ["issues", "project", "CORE"] },
  ]);
});

// A retraction moves exactly the two reads a record moves, for the same reason: the result
// stays in both listings and stops counting as evidence there. A tab that did not refetch would
// keep showing a retracted result as proof.
test("a retracted result refreshes the results of the check's issue and of the recording issue", () => {
  const retracted = event("result.retracted", {
    check_block_id: "k1",
    check_issue: "CORE-1",
    commit_sha: "1111111111111111111111111111111111111111",
    issue: "CORE-9",
    reason: "The run was against the wrong commit.",
  });
  expect(eventRefreshTargets(retracted, "alice").map((target) => target.queryKey)).toEqual([
    ["issue", "CORE-1"],
    ["events", "CORE-1"],
    ["issues", "project", "CORE"],
    ["issue", "CORE-1", "results"],
    ["issue", "CORE-9", "results"],
  ]);
});

// A document version moves what the Spec tab's gap pills and the Verification tab's checks
// read: adding a `check` to verification.md, or a `requirement` to the spec, changes both. Both
// reads hang under the issue's key, and every issue target is `exact`, so the branch names them
// itself; without that a mounted page shows the old gaps and the old checks for the rest of the
// session.
test("a document version refreshes the issue's coverage and its recorded results", () => {
  const version = event("artifact.version", { artifact_id: "artifact-3", name: "Verification" });
  const keys = eventRefreshTargets(version, "alice").map((target) =>
    JSON.stringify(target.queryKey)
  );
  expect(keys).toContain(JSON.stringify(["issue", "CORE-1", "coverage"]));
  expect(keys).toContain(JSON.stringify(["issue", "CORE-1", "results"]));
});

// The Collaborators tab's read, and the "Not running" options the composer draws from it, hang
// under the issue's key, and every issue target is `exact`, so the key needs a rule of its own
// (`changesCollaborators`). The rule is the server's own list of what makes a collaborator
// (`collaboratorEventReasons`), plus a change of the role holders, which the server's view reads
// its Legion agents from (`issueCollaboratorsOf`), and an assignee move, which makes one with no
// write of its own. Several branches return before the end of the target list - the claim's among
// them, and a claim is how a Legion agent arrives on an issue - so the rule sits ahead of them.
test("an event that makes a collaborator refreshes the issue's collaborators", () => {
  const refreshesCollaborators = (incoming: DispatchEvent): boolean =>
    eventRefreshTargets(incoming, "alice").some(
      (target) =>
        target.exact === true &&
        JSON.stringify(target.queryKey) === JSON.stringify(["issue", "CORE-1", "collaborators"])
    );

  // A write the server counts: the writer is a collaborator from this event on.
  const posted = event("comment.created", { anchor: null, id: "comment-1" });
  expect(refreshesCollaborators(posted)).toBe(true);
  // The assignee is a collaborator the server lists with no write of their own.
  const reassigned = event("issue.updated", issue({ changed: ["assignee"] }));
  expect(refreshesCollaborators(reassigned)).toBe(true);
  expect(refreshesCollaborators(event("issue.claimed", { key: "CORE-1" }))).toBe(true);
  // The server's view lists every session a set of the issue's role holders named.
  expect(refreshesCollaborators(eventsByType["issue.role_holders_changed"])).toBe(true);
  // A write that makes nobody a collaborator: the priority moved, and the issue's people did not.
  const reprioritised = event("issue.updated", issue({ changed: ["priority"] }));
  expect(refreshesCollaborators(reprioritised)).toBe(false);
});

/** One write of priority linkage-closure by bob, as the server appends it: ownerless and quiet. */
function priorityWrite(change: "created" | "updated" | "deleted"): DispatchEvent {
  return event(
    "priority.updated",
    { change, id: "linkage-closure" },
    { actor: { id: "bob", kind: "user" }, issue_key: null, notify: false, project: undefined }
  );
}

/** A page whose reads of CORE-1 - its issue read, a project's list, the pinned list, the Agents
 *  page's issue picker, the parked fault list and the work under linkage-closure - hold it
 *  advancing linkage-closure, beside an issue read, a project's list and the work under
 *  oss-verify that advance oss-verify alone. */
const HOLDS_LINKAGE: NonNullable<PageOptions["advances"]> = {
  advancesWork: ["linkage-closure"],
  agentsPicker: ["linkage-closure"],
  detail: ["linkage-closure", "oss-verify"],
  otherAdvancesWork: ["oss-verify"],
  otherProjectList: ["oss-verify"],
  parkedWork: ["linkage-closure"],
  pinned: ["linkage-closure"],
  projectList: ["linkage-closure"],
  unrelatedDetail: ["oss-verify"],
};

// A create, a rename, a move in the order and a description save move only the priorities reads:
// an issue row carries a priority by its id alone, so not one issue read refetches, even where
// every row names the priority. The description autosaves as the person types, so each save
// would otherwise refetch both fault lists on every open Priorities page.
test.each(["created", "updated"] as const)(
  "a priority.updated of a %s priority refreshes ['priorities'] and no issue read",
  (change) => {
    const incoming = priorityWrite(change);
    expect(eventRefreshTargets(incoming, "alice")).toEqual([{ queryKey: ["priorities"] }]);
    expect(refreshedReads(incoming, { advances: HOLDS_LINKAGE }).sort()).toEqual([
      "priorities",
      "priorityHistory",
      "prioritySummary",
    ]);
  }
);

// A delete takes the priority out of every relation and writes no issue event: the work under it
// and the work under none read again whatever they hold, and every issue read and issue list
// whose row advances it reads again too, so an open issue's next whole-set write of `advances`
// does not send the priority that is gone.
test("a priority.updated of a deleted priority refreshes its work, the work under none, and every read of an issue advancing it", () => {
  const incoming = priorityWrite("deleted");
  const holds = expect.any(Function);
  expect(eventRefreshTargets(incoming, "alice")).toEqual([
    { queryKey: ["priorities"] },
    { queryKey: ["issues", "advances", "linkage-closure"] },
    { queryKey: ["issues", "advances", "none"] },
    { queryKey: ["issue"], when: holds },
    { queryKey: ["issues"], when: holds },
    { exact: true, queryKey: ["agents", "issue-picker"], when: holds },
  ]);
  expect(refreshedReads(incoming, { advances: HOLDS_LINKAGE }).sort()).toEqual([
    "advancesWork",
    "agentsPicker",
    "detail",
    "noPriorityWork",
    "parkedWork",
    "pinned",
    "priorities",
    "priorityHistory",
    "prioritySummary",
    "projectList",
  ]);
});

// The same delete, on a page where no cached issue advances the priority: the reads that hold an
// issue advancing another one, the issue's own read among them, stay as they are.
test("a priority.updated of a deleted priority refetches no issue read that does not advance it", () => {
  const otherOnly: NonNullable<PageOptions["advances"]> = {
    agentsPicker: ["oss-verify"],
    detail: ["oss-verify"],
    parkedWork: ["oss-verify"],
    pinned: ["oss-verify"],
    projectList: ["oss-verify"],
  };
  expect(refreshedReads(priorityWrite("deleted"), { advances: otherOnly }).sort()).toEqual([
    "advancesWork",
    "noPriorityWork",
    "priorities",
    "priorityHistory",
    "prioritySummary",
  ]);
});

// No read of this page carries a project's owner, visibility or access list yet, and the one
// family a change of them refreshes, every question-map read (`questionMapTargets` in
// `api/event-refresh.ts`, held by `api/question-map-refresh.test.ts`), is not among this page's
// reads. The feed knows the type, so it is no unknown one, which would refresh every query.
test("a project.access_changed refreshes none of this page's reads, which hold no question map", () => {
  expect(refreshedReads(eventsByType["project.access_changed"])).toEqual([]);
});

test("a project.controller_changed refreshes no reads and needs no artifact", () => {
  expect(eventRefreshTargets(eventsByType["project.controller_changed"], "alice")).toEqual([]);
});

/** One event of every type the feed can carry, keyed by type so a new one fails to compile here
 *  until it has a row. */
const eventsByType: Record<EventType, DispatchEvent> = {
  "architecture.sync_failed": event("architecture.sync_failed", {}, { issue_key: null }),
  "architecture.synced": event("architecture.synced", {}, { issue_key: null }),
  "artifact.approved": event("artifact.approved", { artifact_id: "artifact-3", ask_id: null }),
  "artifact.changes_requested": event("artifact.changes_requested", {
    artifact_id: "artifact-3",
    ask_id: "ask-1",
  }),
  "artifact.created": event("artifact.created", { artifact: { id: "artifact-3" } }),
  "artifact.renamed": event("artifact.renamed", {
    artifact: { id: "artifact-3", name: "Launch notes" },
    previous_name: "Lanuch notes",
  }),
  "artifact.removed": event("artifact.removed", {
    artifact: { id: "artifact-3", name: "Launch notes" },
  }),
  "artifact.version": event("artifact.version", { artifact_id: "artifact-3" }),
  "artifact.human_edited": event("artifact.human_edited", {
    artifact_id: "artifact-3",
    from_version: 4,
    to_version: 7,
  }),
  "ask.anchor_refreshed": event("ask.anchor_refreshed", { anchor: null, id: "ask-1" }),
  "ask.answered": event("ask.answered", { anchor: null, id: "ask-1" }),
  "ask.asked_of": event("ask.asked_of", { anchor: null, id: "ask-1", asked_of: "bob" }),
  "ask.edited": event("ask.edited", { anchor: null, id: "ask-1" }),
  "ask.follower_added": event("ask.follower_added", { ask_id: "ask-1", session_id: "s1" }),
  "ask.follower_removed": event("ask.follower_removed", { ask_id: "ask-1", session_id: "s1" }),
  "ask.rewriting": event("ask.rewriting", { id: "ask-1" }),
  "ask.rewrite_failed": event("ask.rewrite_failed", { id: "ask-1" }),
  "ask.handed_back": event("ask.handed_back", { anchor: null, id: "ask-1" }),
  "ask.opened": event("ask.opened", { anchor: null, id: "ask-1" }),
  "ask.resolved": event("ask.resolved", { anchor: null, id: "ask-1" }),
  "block.invalid": event("block.invalid", { block_id: "b-1" }),
  "block.repaired": event("block.repaired", { block_id: "b-1" }),
  "child.added": event("child.added", { child_key: "CORE-2" }),
  "child.removed": event("child.removed", { child_key: "CORE-2" }),
  "child.status": event("child.status", { child_key: "CORE-2", from: "todo", to: "done" }),
  "comment.anchor_refreshed": event("comment.anchor_refreshed", { anchor: null, id: "comment-1" }),
  "comment.answered": event("comment.answered", { anchor: null, id: "comment-1" }),
  "comment.created": event("comment.created", { anchor: null, id: "comment-1" }),
  "comment.delivery": event("comment.delivery", { comment_id: "comment-1" }),
  "comment.deleted": event("comment.deleted", { anchor: null, id: "comment-1" }),
  "comment.edited": event("comment.edited", { anchor: null, id: "comment-1" }),
  "comment.reopened": event("comment.reopened", { anchor: null, id: "comment-1" }),
  "comment.resolved": event("comment.resolved", { anchor: null, id: "comment-1" }),
  "decision.kept": event("decision.kept", {
    artifact_id: "artifact-3",
    block_id: "b-1",
    changed_version: 2,
  }),
  "document.retired": event("document.retired", {
    artifact_id: "artifact-3",
    name: "decisions.md",
    reason: "Converted to decision blocks.",
    ref_key: "CORE-1/decisions-md",
    role: "decisions",
    superseded_approval: null,
    versions_through: 2,
  }),
  "handoff.recorded": event("handoff.recorded", {
    handoff_id: "handoff-1",
    phase: "implement",
    version: 2,
  }),
  "issue.claimed": event("issue.claimed", { key: "CORE-1" }),
  "issue.closed": event("issue.closed", issue({ status: "done" })),
  "issue.created": event("issue.created", issue()),
  "issue.deployed": event("issue.deployed", { number: 1, repo: "acme/widgets" }),
  "deploy.recorded": event("deploy.recorded", {
    repo: "acme/widgets",
    program: "worker",
    commit: "c".repeat(40),
    deployed_at: "2026-10-25T00:00:00Z",
    source: "route",
  }),
  "issue.released": event("issue.released", { key: "CORE-1" }),
  "issue.role_holders_changed": event("issue.role_holders_changed", {
    holders: [],
    key: "CORE-1",
    previous_holders: [],
  }),
  "issue.updated": event("issue.updated", issue()),
  "message.accepted": event("message.accepted", { target: "session:planner" }),
  "message.answered": event("message.answered", { id: "message-2" }),
  "message.created": event("message.created", { id: "message-2" }),
  "message.deleted": event("message.deleted", { id: "message-2" }),
  "message.edited": event("message.edited", { id: "message-2" }),
  "message.delivery": event("message.delivery", { target: "session:planner" }),
  "message.withdrawn": event("message.withdrawn", {
    target: "session:planner",
    session_id: "planner",
  }),
  "priority.updated": event(
    "priority.updated",
    { change: "updated", id: "linkage-closure" },
    { issue_key: null, project: undefined }
  ),
  "project.access_changed": event(
    "project.access_changed",
    { change: "owner", project: "PROJ" },
    { issue_key: null, project: "PROJ" }
  ),
  "project.controller_changed": event(
    "project.controller_changed",
    { previous_session: null, session: "controller-session", written_at: "2026-01-01T00:00:00Z" },
    { issue_key: null, project: "PROJ" }
  ),
  "project.created": event("project.created", {}, { issue_key: null }),
  "project.updated": event("project.updated", {}, { issue_key: null }),
  "result.recorded": event("result.recorded", {
    check_block_id: "k1",
    check_issue: "CORE-1",
    commit_sha: "1111111111111111111111111111111111111111",
    issue: "CORE-1",
    role: "implementer",
    verdict: "pass",
  }),
  "result.retracted": event("result.retracted", {
    check_block_id: "k1",
    check_issue: "CORE-1",
    commit_sha: "1111111111111111111111111111111111111111",
    issue: "CORE-1",
    reason: "The run was against the wrong commit.",
  }),
  "issue.pull_request_attribution_changed": event("issue.pull_request_attribution_changed", {
    repo: "acme/widgets",
    number: 42,
    url: "https://github.com/acme/widgets/pull/42",
    from: "CORE-1",
    to: "CORE-2",
    source: "branch",
  }),
  "issue.pull_request_closed": event("issue.pull_request_closed", {
    repo: "acme/widgets",
    number: 42,
    url: "https://github.com/acme/widgets/pull/42",
    rule: "done",
    status: "done",
    since: "2026-10-25T00:00:00Z",
    comment_id: 123,
    comment_url: "https://github.com/acme/widgets/pull/42#issuecomment-123",
  }),
  "role.undelivered": roleUndelivered(),
  "settings.architecture_source.updated": event(
    "settings.architecture_source.updated",
    {},
    { issue_key: null }
  ),
  "settings.project_default_assignee.updated": event(
    "settings.project_default_assignee.updated",
    {},
    { issue_key: null }
  ),
  "settings.repo_project.updated": event("settings.repo_project.updated", {}, { issue_key: null }),
  "settings.spec_source.updated": event("settings.spec_source.updated", {}, { issue_key: null }),
  "subscription.remove_requested": event("subscription.remove_requested", { session_id: "s1" }),
  "subscription.removed": event("subscription.removed", { session_id: "s1" }),
  "suggestion.accepted": event("suggestion.accepted", { anchor: null, id: "comment-1" }),
  "suggestion.rejected": event("suggestion.rejected", { anchor: null, id: "comment-1" }),
  "thread.follower_added": event("thread.follower_added", {
    comment_id: "comment-1",
    session_id: "s1",
  }),
  "thread.follower_removed": event("thread.follower_removed", {
    comment_id: "comment-1",
    session_id: "s1",
  }),
  "user_agent_state.updated": event(
    "user_agent_state.updated",
    { login: "alice" },
    { issue_key: null }
  ),
  "user_state.updated": event("user_state.updated", { login: "alice" }, { issue_key: null }),
  "user_thread_state.updated": event(
    "user_thread_state.updated",
    { login: "alice", thread_id: "c1" },
    { issue_key: null }
  ),
};

test.each(
  Object.entries(eventsByType).filter(
    ([type, incoming]) => incoming.issue_key !== null && type !== "subscription.remove_requested"
  )
)(
  "%s refreshes its issue's detail, its log and its project list, and no other issue's detail",
  (_type, incoming) => {
    const refreshed = refreshedReads(incoming);
    expect(refreshed).toContain("detail");
    expect(refreshed).toContain("log");
    expect(refreshed).toContain("projectList");
    expect(refreshed).not.toContain("otherProjectList");
  }
);

test("a feed event prepends a newer event to the loaded log page", () => {
  const client = new QueryClient();
  client.setQueryData(["events", "CORE-1"], {
    pageParams: [null],
    pages: [[event("message.created", {}, { id: 7, seq: 7 })]],
  });
  prependEventToLog(client, event("message.created", {}, { id: 8, seq: 8 }));
  expect(client.getQueryData<{ pages: DispatchEvent[][] }>(["events", "CORE-1"])?.pages[0]).toEqual(
    [
      event("message.created", {}, { id: 8, seq: 8 }),
      event("message.created", {}, { id: 7, seq: 7 }),
    ]
  );
});

test("a log page that predates streamed events keeps them in front of it", () => {
  const seq = (n: number) => event("message.created", { body: `m${n}` }, { id: n, seq: n });
  expect(
    mergeEventPages(
      { pageParams: [null], pages: [[seq(9), seq(8), seq(7)]] },
      { pageParams: [null], pages: [[seq(7), seq(6)]] }
    )
  ).toEqual({ pageParams: [null], pages: [[seq(9), seq(8), seq(7), seq(6)]] });
  // A response at or beyond the cached head is the newer truth and replaces the page whole -
  // including an event the stream had at an older shape.
  const edited = event("message.created", { body: "m9 edited" }, { id: 9, seq: 9 });
  expect(
    mergeEventPages(
      { pageParams: [null], pages: [[seq(9), seq(8)]] },
      { pageParams: [null], pages: [[edited, seq(8), seq(7)]] }
    )
  ).toEqual({ pageParams: [null], pages: [[edited, seq(8), seq(7)]] });
  expect(mergeEventPages(undefined, { pageParams: [null], pages: [[seq(7)]] })).toEqual({
    pageParams: [null],
    pages: [[seq(7)]],
  });
});

// Every open ask card lists who a person's answer reaches through its issue, read from its thread:
// the issue's claimant and the session its route reaches. The thread key holds only the ask id, so
// the rule tests each cached thread's ask for its issue.

/** A thread read as `GET /asks/{id}` answers it, cut to the one field the rule reads. */
function cacheThread(client: QueryClient, id: string, issueKey: string | null): void {
  client.setQueryData(["ask-thread", id], { ask: { id, issue_key: issueKey } });
}

function refreshedThreads(incoming: DispatchEvent): string[] {
  const client = new QueryClient();
  cacheThread(client, "ask-1", "CORE-1");
  cacheThread(client, "ask-2", "CORE-2");
  cacheThread(client, "ask-doc", null);
  refreshQueries(client, eventRefreshTargets(incoming, "alice"));
  return ["ask-1", "ask-2", "ask-doc"].filter(
    (id) => client.getQueryState(["ask-thread", id])?.isInvalidated
  );
}

test("a claim, a release or a write that moves the route refreshes the ask threads on its issue and no other", () => {
  const onIssue = [
    event("issue.claimed", { key: "CORE-1", claim: null }),
    event("issue.released", { key: "CORE-1", claim: null }),
    event("issue.updated", issue({ changed: ["route"], route: "role:reviewer" })),
    // One PATCH that sets the route and closes the issue emits this alone.
    event(
      "issue.closed",
      issue({
        changed: ["status", "closed_at", "route"],
        closed_at: "2026-10-26T00:00:00Z",
        route: "role:reviewer",
        status: "done",
      })
    ),
    // An older server says nothing of what moved, so the route may have.
    event("issue.updated", issue()),
  ];
  for (const incoming of onIssue) {
    expect(askThreadsIssue(incoming)).toBe("CORE-1");
    expect(refreshedThreads(incoming)).toEqual(["ask-1"]);
  }
});

test("a write that moves neither the claimant nor the route refreshes no ask thread", () => {
  const elsewhere = [
    event("issue.updated", issue({ changed: ["title"], title: "Renamed" })),
    // A close that releases a claim appends its own issue.released.
    event(
      "issue.closed",
      issue({ changed: ["status", "closed_at"], closed_at: "2026-10-26T00:00:00Z", status: "done" })
    ),
    event("issue.deployed", { number: 501, repo: "acme/widgets" }),
  ];
  for (const incoming of elsewhere) {
    expect(askThreadsIssue(incoming)).toBeNull();
    expect(refreshedThreads(incoming)).toEqual([]);
  }
});

test("a thread on its first load is judged on the response that lands: refreshed on the claimed issue, left alone elsewhere", async () => {
  const client = new QueryClient();
  const onIssue = Promise.withResolvers<AskRead>();
  const elsewhere = Promise.withResolvers<AskRead>();
  // Neither ask is read yet, so the cache cannot tell their issues when the claim arrives.
  const loads = [
    client.prefetchQuery({ queryFn: () => onIssue.promise, queryKey: ["ask-thread", "ask-3"] }),
    client.prefetchQuery({ queryFn: () => elsewhere.promise, queryKey: ["ask-thread", "ask-4"] }),
  ];
  refreshQueries(client, eventRefreshTargets(event("issue.claimed", { key: "CORE-1" }), "alice"));
  onIssue.resolve({ ask: { id: "ask-3", issue_key: "CORE-1" } } as unknown as AskRead);
  elsewhere.resolve({ ask: { id: "ask-4", issue_key: "CORE-2" } } as unknown as AskRead);
  await Promise.all(loads);
  expect(client.getQueryState(["ask-thread", "ask-3"])?.isInvalidated).toBe(true);
  expect(client.getQueryState(["ask-thread", "ask-4"])?.isInvalidated).toBe(false);
});

function threadOf(row: InboxRow, claimant: string | null = row.thread.claimant): AskRead {
  return { ask: row, ...row.thread, claimant };
}

test("a claim that moves while the Inbox is in flight sends that issue's later cards to the ask endpoint, until a newer Inbox lands", async () => {
  const onIssue = issueAsk({ id: "ask-1" });
  const sibling = issueAsk({ id: "ask-3" });
  const elsewhere = issueAsk({
    id: "ask-2",
    issue: { assignee: "alice", key: "CORE-2", title: "Other" },
    issue_key: "CORE-2",
  });
  const rows = [onIssue, sibling, elsewhere];
  const inFlight = Promise.withResolvers<InboxRow[]>();
  const getInbox = spyOn(api, "getInbox").mockImplementationOnce(() => inFlight.promise);
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  client.setQueryData(["whoami"], { kind: "user", login: "alice" });
  const inboxKey = inboxQuery().queryKey;
  const reads: string[] = [];
  // The endpoint answers after the claim: every thread on CORE-1 names the new claimant.
  const getAskThread = async (id: string): Promise<AskRead> => {
    reads.push(id);
    const row = rows.find((candidate) => candidate.id === id) as InboxRow;
    return threadOf(row, row.issue_key === "CORE-1" ? "session-now" : null);
  };
  const wrapper = ({ children }: { children: ReactNode }) =>
    createElement(QueryClientProvider, { client }, children);
  const mountCard = (row: InboxRow) =>
    renderHook(
      () =>
        useAskAnswerForm({
          answer: async () => row as Ask,
          ask: row,
          createReply: async () => {
            throw new Error("no reply in this test");
          },
          getAskThread,
          initialThread: threadOf(row),
          initialThreadUpdatedAt: Date.now(),
        }),
      { wrapper }
    );
  const cards: { unmount: () => void }[] = [];
  try {
    void client.prefetchQuery(inboxQuery());
    await waitFor(() => expect(client.getQueryState(inboxKey)?.fetchStatus).toBe("fetching"));
    const claimed = event("issue.claimed", {
      claim: { actor: { id: "session-now", kind: "session" }, at: "2026-09-24T06:00:00Z" },
      reason: "claimed",
    });
    markAskThreadsSeededByAnInFlightInbox(
      client,
      eventRefreshTargets(claimed, "alice"),
      askThreadsIssue(claimed)
    );
    // The in-flight body was composed before the claim.
    inFlight.resolve(rows);
    await waitFor(() => expect(client.getQueryState(inboxKey)?.fetchStatus).toBe("idle"));
    expect(hasPendingAskThreadInvalidation(client, onIssue)).toBe(true);
    expect(hasPendingAskThreadInvalidation(client, elsewhere)).toBe(false);

    const first = mountCard(onIssue);
    cards.push(first);
    await waitFor(() =>
      expect(first.result.current.threadQuery.data?.claimant).toBe("session-now")
    );
    const other = mountCard(elsewhere);
    cards.push(other);
    expect(other.result.current.threadQuery.data?.claimant).toBeNull();
    // One card's own read leaves the issue's mark for the next card on it.
    const second = mountCard(sibling);
    cards.push(second);
    await waitFor(() =>
      expect(second.result.current.threadQuery.data?.claimant).toBe("session-now")
    );
    expect([...reads].sort()).toEqual(["ask-1", "ask-3"]);

    // A newer Inbox, composed after the claim, clears the issue's mark.
    getInbox.mockResolvedValueOnce(rows);
    await client.refetchQueries({ queryKey: inboxKey });
    expect(hasPendingAskThreadInvalidation(client, onIssue)).toBe(false);
    expect(hasPendingAskThreadInvalidation(client, sibling)).toBe(false);
  } finally {
    for (const card of cards) card.unmount();
    getInbox.mockRestore();
  }
});
