import { afterEach, beforeAll, beforeEach, expect, type Mock, mock, spyOn, test } from "bun:test";
import type { ArtifactRebuildReport } from "@legion/contracts";
import { useQuery } from "@tanstack/react-query";
import {
  act,
  type BoundFunctions,
  // biome-ignore lint/style/noRestrictedImports: this file keeps fireEvent for a blur while the window has no focus, which user-event has no form for
  fireEvent,
  type queries,
  type RenderResult,
  waitFor,
  within,
} from "@testing-library/react";
import userEvent, { type UserEvent } from "@testing-library/user-event";
import { type ReactNode, useState } from "react";

import { graphNode } from "../../__tests__/graph-fixture";
import { heldNotDisabled } from "../../__tests__/held-press";
import { COMPOSING, pressInputMethodKey } from "../../__tests__/input-method-keys";
import { keyedAttempt } from "../../__tests__/keyed-attempt";
import { panelOf, pickNamed, valuedRows } from "../../__tests__/list-picks";
import { artifact as specDocument } from "../../__tests__/proof-document";
import { answerIssuePatches } from "../../__tests__/send-answers";
import { ApiError, api } from "../../api/client";
import type {
  Actor,
  AnswerAskInput,
  ArchitectureSource,
  Artifact,
  ArtifactReview,
  Ask,
  AskRead,
  ClaimHolderLiveness,
  Comment,
  Issue,
  IssueClaim,
  IssueComponents,
  IssueDetails,
  UserIssueState,
} from "../../api/types";
import { CopyButton } from "../../components/CopyButton";
import { MultiSelect } from "../../components/MultiSelect";
import { approvalPillClassName, LabelPill, Pill, StatusPill } from "../../components/Pill";
import { PinButton } from "../../components/PinButton";
import { RefusableButton } from "../../components/RefusableButton";
import { withoutEllipsis } from "../../components/tooltips";
import {
  pageFailedText,
  pageHairBorder,
  pageHeaderControl,
  pagePaperBg,
  textPrimaryOnSurface,
} from "../../theme/classes";
import {
  borderDefault,
  focusVisibleRing,
  inputClasses,
  pageInkText,
  pageLineBorder,
  pageMutedText,
  pageQuietText,
  textMutedOnSurface,
} from "../../theme/shell-classes";
import { ASK_FORM_WORDS } from "../ask-body/ask-body-words";
import { ApprovalChip } from "../doc/ApprovalChip";
import { ConnectionDot } from "../doc/ConnectionDot";
import { AskCard } from "../inbox/AskCard";
import { UnsentReply } from "../inbox/AskThread";
import { ApprovalSteps } from "../issue/ApprovalSteps";
import { AssigneeControl } from "../issue/AssigneeControl";
import { badgeSelectWrapper } from "../issue/badge-select";
import { ClaimChip } from "../issue/ClaimChip";
import { GitHubLink } from "../issue/GitHubLink";
import type { StepEntry } from "../issue/gated-steps";
import { IssueComponentsLine } from "../issue/IssueComponentsLine";
import { IssueLabels } from "../issue/IssueLabels";
import { issuePriority } from "../issue/issue-priority";
import { PriorityControl, PriorityEditor } from "../issue/PriorityControl";
import { RepoControl } from "../issue/RepoControl";
import {
  RouteReachUnknownMarker,
  UnreachableRouteMarker,
  UnresponsiveRouteMarker,
} from "../issue/RouteReach";
import { SubscribedAgents } from "../issue/SubscribedAgents";
import { issue as marginIssue } from "../margin/margin-fixture";
import { IssuePriorityLine } from "../priorities/IssuePriorityLine";
import { AgentName, AgentUnresponsiveNote, useAgentText } from "../refs/AgentName";
import { warmMarkdownRenderer } from "../refs/markdown-engine";
import { mentionOptions } from "../refs/party-options";
import { Timestamp } from "../refs/Timestamp";
import { KeymapProvider } from "../shell/KeymapProvider";
import { useDialog } from "../shell/useDialog";
import { emulateChromiumFocusFixup } from "./chromium-focus-fixup";
import { FormActions, type IssueField, IssueFieldForms } from "./IssueFieldForms";
import { AUTHOR_TEXT_ATTRIBUTE, PAGE_CHROME_ATTRIBUTE, PROPERTY_LABELS } from "./page-structure";
import { ANSWER_LINES, AUTHOR_KIND_WORDS, CONTROL_LABELS } from "./page-words";
import {
  architecture,
  CLAIMED_AT,
  classOf,
  definePopover,
  definitionOf,
  doc,
  draw,
  FOCUS_VARIANTS,
  GONE_SESSION,
  HandOnPickerOpen,
  holdsItsLine,
  idlePriorityWrite,
  LIVE_SESSION,
  listed,
  minutesFromNow,
  offPageColours,
  openAsk,
  priorities,
  proofDocument,
  rewriteBadges,
  SPEC_ID,
  STALLED_SESSION,
  type Surface,
  settleReads,
  specRequest,
  splitToken,
  threadOf,
  tokens,
  type UncarriedApproval,
  undraw,
  VERIFICATION_ID,
} from "./shared-controls-fixture";
import { useIssueHeaderWrites } from "./useIssueHeaderWrites";

/**
 * The options the shared controls take: each option's default is `main`'s shape, the options of
 * the new issue page's surface change nothing outside `NoTooltips`, and each shape an option draws
 * is the one the new issue page needs in its header, in a row of Details and for an author's name.
 * Each case draws the controls through `draw` (`shared-controls-fixture.tsx`), every read answered
 * by a stub on `api` below.
 */

// An Inbox row's card draws a question's text and its options through the Markdown engine, a
// module loaded on first use (`markdown-engine.ts`). A row that holds the clock before it presses
// an option spends its wait in moments of that clock, which a load on the real one does not keep
// pace with, so the engine is loaded before the rows begin.
beforeAll(warmMarkdownRenderer);

function specEntry(approval?: UncarriedApproval): StepEntry {
  return { document: doc(SPEC_ID, "spec.md", approval), label: "Spec", step: "spec" };
}

function verificationEntry(approval?: UncarriedApproval): StepEntry {
  return {
    document: doc(VERIFICATION_ID, "verification.md", approval),
    label: "Verification",
    step: "criteria",
  };
}

// ---------------------------------------------------------------------------------------------
// What the controls read, each answered by a stub on `api`
// ---------------------------------------------------------------------------------------------

/** A session nothing names: the registry does not list it and no write stamped its title. Its
 *  short id, `main`'s name for it, is `session:01234567…`. */
const NAMELESS_SESSION = "0123456789abcdef";

/** The project's one architecture source, so the components line draws its picker
 *  (`IssueComponentsLine.test.tsx`'s `source`, counting the one component of `architecture`). */
const source: ArchitectureSource = {
  branch: "main",
  components: 1,
  created_at: "2026-09-10T00:00:00Z",
  created_by: { id: "alice", kind: "user" },
  enabled: true,
  last_commit: "3be61df5be90",
  last_error: null,
  last_sync_at: "2026-09-17T00:00:00Z",
  project: "CORE",
  repo: "legion/legion",
};

/** The `api` reads the controls make, each answered for the whole file and restored after each
 *  test: a read no stub answers reaches the network, which fails the test (`setup.ts`). */
interface Stubs {
  readonly getArchitecture: Mock<typeof api.getArchitecture>;
  readonly getArtifact: Mock<typeof api.getArtifact>;
  readonly getArtifactBlocks: Mock<typeof api.getArtifactBlocks>;
  readonly getArtifactText: Mock<typeof api.getArtifactText>;
  readonly getArtifactTextWithBlocks: Mock<typeof api.getArtifactTextWithBlocks>;
  readonly getDocumentRead: Mock<typeof api.getDocumentRead>;
  readonly getIssueDecisions: Mock<typeof api.getIssueDecisions>;
  readonly getIssueSubscribers: Mock<typeof api.getIssueSubscribers>;
  readonly getReferences: Mock<typeof api.getReferences>;
  readonly githubRest: Mock<typeof api.githubRest>;
  readonly listAgents: Mock<typeof api.listAgents>;
  readonly listIssueAsks: Mock<typeof api.listIssueAsks>;
  readonly listPriorities: Mock<typeof api.listPriorities>;
  readonly listProjectArchitectureSources: Mock<typeof api.listProjectArchitectureSources>;
  readonly listProjects: Mock<typeof api.listProjects>;
  readonly listUsers: Mock<typeof api.listUsers>;
  readonly putDocumentRead: Mock<typeof api.putDocumentRead>;
  readonly whoAmI: Mock<typeof api.whoAmI>;
}

let stubs: Stubs;

// A reviewer's reason and a components reason are drawn by the renderer, which draws a short
// body in the commit that mounts it once its engine is loaded.
beforeAll(async () => {
  await warmMarkdownRenderer();
});

beforeEach(() => {
  stubs = {
    getArchitecture: spyOn(api, "getArchitecture").mockResolvedValue(architecture),
    getArtifact: spyOn(api, "getArtifact").mockResolvedValue(specDocument),
    // The spec holds one block, which one ask and one comment reference.
    getArtifactBlocks: spyOn(api, "getArtifactBlocks").mockResolvedValue([
      {
        from: 0,
        id: "block-1",
        references: { asks: 1, comments: 1 },
        to: 17,
        token: "sha256:block-1",
        type: "paragraph",
      },
    ]),
    getArtifactText: spyOn(api, "getArtifactText").mockResolvedValue({
      markdown: "The live document",
      token: "sha256:spec-text",
      version: null,
      unsettled: true,
    }),
    // An open decision's card reads its block's document for the question's marks
    // (`useBlockQuestion`); the spec holds no such block, so the card shows the ask's own question.
    getArtifactTextWithBlocks: spyOn(api, "getArtifactTextWithBlocks").mockResolvedValue({
      blocks: [],
      markdown: "The live document",
      token: "sha256:spec-text",
      version: null,
    } as never),
    getDocumentRead: spyOn(api, "getDocumentRead").mockImplementation(async (id) => ({
      artifact_id: id,
      read_at: null,
      version: null,
    })),
    getIssueDecisions: spyOn(api, "getIssueDecisions").mockResolvedValue({
      decisions: [],
      document: null,
      entries: [],
      open_questions: [],
    }),
    getIssueSubscribers: spyOn(api, "getIssueSubscribers").mockResolvedValue([]),
    getReferences: spyOn(api, "getReferences").mockResolvedValue({
      edges: [],
      node: graphNode({ id: "ask-1", kind: "ask" }),
    }),
    githubRest: spyOn(api, "githubRest").mockImplementation(async (path) => {
      const answer = (body: unknown) =>
        new Response(JSON.stringify(body), { headers: { "Content-Type": "application/json" } });
      if (path === "repos/owner/repository/issues/7") {
        return answer({ state: "open", title: "Ship it" });
      }
      // A merged pull request whose one check passed, for its state and its checks' chips.
      if (path === "repos/owner/repository/pulls/8") {
        return answer({ head: { sha: "abcdef" }, merged: true, state: "closed", title: "Ship it" });
      }
      if (path.startsWith("repos/owner/repository/commits/abcdef/check-runs")) {
        return answer({
          check_runs: [
            {
              check_suite: { id: 1 },
              conclusion: "success",
              id: 1,
              name: "ci",
              status: "completed",
            },
          ],
        });
      }
      if (path.startsWith("repos/owner/repository/actions/runs")) {
        return answer({
          workflow_runs: [{ check_suite_id: 1, event: "pull_request", name: "ci" }],
        });
      }
      throw new Error(`no GitHub answer for ${path}`);
    }),
    listAgents: spyOn(api, "listAgents").mockResolvedValue([
      listed(LIVE_SESSION, "Implementer"),
      listed(STALLED_SESSION, "Reviewer", "unresponsive"),
    ]),
    listIssueAsks: spyOn(api, "listIssueAsks").mockResolvedValue([]),
    listPriorities: spyOn(api, "listPriorities").mockResolvedValue(priorities),
    listProjectArchitectureSources: spyOn(api, "listProjectArchitectureSources").mockResolvedValue([
      source,
    ]),
    listProjects: spyOn(api, "listProjects").mockResolvedValue([]),
    listUsers: spyOn(api, "listUsers").mockResolvedValue([
      { login: "alice@example.com" },
      { login: "bob@example.com" },
    ]),
    putDocumentRead: spyOn(api, "putDocumentRead").mockImplementation(async (id, version) => ({
      artifact_id: id,
      read_at: "2026-09-09T00:00:00Z",
      version,
    })),
    whoAmI: spyOn(api, "whoAmI").mockResolvedValue({
      event_head: "0",
      kind: "user",
      login: "alice",
    }),
  };
});

afterEach(() => {
  for (const stub of Object.values(stubs)) stub.mockRestore();
});

/** An open decision in the spec, its own block, which the document's navigator counts. */
function blockAsk(id: string, blockId: string, question: string) {
  return {
    ...openAsk({
      block_artifact: { id: specDocument.id, primary: true, slug: "spec" },
      block_id: blockId,
      id,
      question,
      urgency: "high",
    }),
    last_reply: null,
  };
}

// ---------------------------------------------------------------------------------------------
// Reading what a control drew
// ---------------------------------------------------------------------------------------------

/** What `node` draws on `surface` once its reads have landed. React numbers each `useId` from
 *  one counter for every root (`_r_<n>_`), so two mounts of one control differ by that number
 *  alone; it is read as one placeholder. */
async function markupOf(node: ReactNode, surface: Surface): Promise<string> {
  const view = draw(node, surface);
  try {
    await settleReads();
    return view.container.innerHTML.replace(/_r_[0-9a-v]+_/g, "_r_id_");
  } finally {
    undraw(view);
  }
}

/** The element a control drew inside its `<div data-case>` of a mount, by selector. */
function caseOf(view: RenderResult, name: string): HTMLElement {
  const found = view.container.querySelector<HTMLElement>(`[data-case="${name}"]`);
  if (found === null) throw new Error(`no case ${name}`);
  return found;
}

function parentOf(element: Element): HTMLElement {
  const parent = element.parentElement;
  if (parent === null) throw new Error("the element has no parent");
  return parent;
}

function sessionClaim(sessionId: string): IssueClaim {
  return { actor: { id: sessionId, kind: "session" }, at: CLAIMED_AT };
}

/** A holder that missed its heartbeats ten minutes ago and keeps the claim twenty minutes more:
 *  built on each call, since it reads the clock. */
function waitingLiveness(): ClaimHolderLiveness {
  return {
    holder_state: "unresponsive",
    last_seen: minutesFromNow(-10),
    takeable_at: minutesFromNow(20),
  };
}

function explicitComponents(ids: string[]): IssueComponents {
  return { ids, inherited_from: null, mode: "explicit", reason: null, unknown: [] };
}

function componentsIssue(components: IssueComponents, key = "CORE-1") {
  return { components, key, project: "CORE", status: "todo", title: "Ship" };
}

// ---------------------------------------------------------------------------------------------
// The cases
// ---------------------------------------------------------------------------------------------

// So that nothing the page drew is lost, the link to the version an approval request asks about,
// which the panel's old card drew, is Details' approval entry's own: inside `NoTooltips` each
// entry links its document at the version the request names - not the document's latest - or the
// version a review approved, opened in place of the outline. The header's copy holds only what
// tells a reader to act, so it links nothing. `actions`, `reasons` and `testId` default to the
// header's shape of `main`: both actions on the primary document, each reason under the list, and
// `issue-approval-steps`.
test("an approval entry links its document at the version the request asks about", () => {
  const entries = [
    specEntry({ latest_version: 2, state: "awaiting", waiting_on: "human" }),
    verificationEntry({
      by: { id: "bob", kind: "user" },
      latest_version: 4,
      reason: "The checks name no command.",
      state: "changes_requested",
      version: 4,
    }),
  ];
  const details = draw(
    <ApprovalSteps
      entries={entries}
      primaryArtifactId={SPEC_ID}
      versions={{ asks: [specRequest], issueKey: "CORE-1" }}
    />,
    "inside"
  );
  try {
    const scope = within(details.container);
    expect(scope.getByRole("link", { name: "spec.md, version 1" }).getAttribute("href")).toBe(
      "/issues/CORE-1/artifacts/spec-md?v=1"
    );
    expect(
      scope.getByRole("link", { name: "verification.md, version 4" }).getAttribute("href")
    ).toBe("/issues/CORE-1/artifacts/verification-md?v=4");
    // Each default: the list's test id is `main`'s, the primary document carries both actions,
    // and the step sent back says why under the list.
    expect(scope.getByRole("list", { name: "Approvals" }).dataset.testid).toBe(
      "issue-approval-steps"
    );
    const [spec] = within(scope.getByRole("list", { name: "Approvals" })).getAllByRole("listitem");
    expect(spec.dataset.approvalStep).toBe("spec");
    expect(within(spec).getByRole("button", { name: "Approve" })).toBeInTheDocument();
    expect(within(spec).getByRole("button", { name: "Request changes" })).toBeInTheDocument();
    expect(
      details.container.querySelector('[data-approval-step-reason="criteria"]')?.textContent
    ).toContain("The checks name no command.");
  } finally {
    undraw(details);
  }

  const header = draw(
    <ApprovalSteps
      actions={false}
      entries={entries}
      primaryArtifactId={SPEC_ID}
      reasons={false}
      size="compact"
      testId="issue-header-approval-steps"
    />,
    "inside"
  );
  try {
    const scope = within(header.container);
    // The list is drawn, each entry's chip with it: what is missing is missing by its option.
    expect(scope.getByRole("list", { name: "Approvals" }).dataset.testid).toBe(
      "issue-header-approval-steps"
    );
    expect(scope.queryByTestId("issue-approval-steps")).toBeNull();
    expect(scope.getByRole("button", { name: "Awaiting approval" })).toBeInTheDocument();
    expect(scope.getByRole("button", { name: "Changes requested" })).toBeInTheDocument();
    expect(scope.queryAllByRole("link")).toHaveLength(0);
    expect(scope.queryByRole("button", { name: /^Approve( v\d+)?$/ })).toBeNull();
    expect(scope.queryByRole("button", { name: "Request changes" })).toBeNull();
    expect(header.container.querySelector("[data-approval-step-reason]")).toBeNull();
  } finally {
    undraw(header);
  }
});

// A gate has two steps, so the stale approval the case above has no step left for is a gate of
// its own: Details' entry for a verification approved at a version before its latest links the
// version the review approved, not the latest, and the header's copy draws its chip and links
// nothing.
test("an approval entry links a stale document at the version the review approved", () => {
  const entries = [
    specEntry({ latest_version: 2, state: "awaiting", waiting_on: "human" }),
    verificationEntry({ latest_version: 3, state: "stale", version: 2 }),
  ];
  const details = draw(
    <ApprovalSteps
      entries={entries}
      primaryArtifactId={SPEC_ID}
      versions={{ asks: [specRequest], issueKey: "CORE-1" }}
    />,
    "inside"
  );
  try {
    expect(
      within(details.container)
        .getByRole("link", { name: "verification.md, version 2" })
        .getAttribute("href")
    ).toBe("/issues/CORE-1/artifacts/verification-md?v=2");
  } finally {
    undraw(details);
  }

  const header = draw(
    <ApprovalSteps
      actions={false}
      entries={entries}
      primaryArtifactId={SPEC_ID}
      reasons={false}
      size="compact"
      testId="issue-header-approval-steps"
    />,
    "inside"
  );
  try {
    const scope = within(header.container);
    expect(
      scope.getByRole("button", { name: `Approved v2 · ${CONTROL_LABELS.approval_latest} v3` })
    ).toBeInTheDocument();
    expect(scope.queryAllByRole("link")).toHaveLength(0);
  } finally {
    undraw(header);
  }
});

// Outside `NoTooltips` the options of the new issue page's surface draw exactly what `main` draws.
// Each pair draws a control without the option and with it; inside `NoTooltips` the same pair
// differs, so a pass outside is no pair that draws nothing either way. The exception is `author`
// on a session: inside, every form of `AgentName` names a session as an author is named, so
// `author` changes nothing there either, and the case names those pairs as the same inside.
test("outside NoTooltips inRow, author, versions and exact change nothing", async () => {
  const waiting = waitingLiveness();
  const throughAgent: Actor = { act: { session: LIVE_SESSION }, id: "alice", kind: "user" };
  const steps = () => [specEntry({ latest_version: 2, state: "awaiting", waiting_on: "human" })];
  const pairs: readonly (readonly [string, () => ReactNode, () => ReactNode])[] = [
    [
      "ClaimChip inRow",
      () => <ClaimChip claim={sessionClaim(LIVE_SESSION)} />,
      () => <ClaimChip claim={sessionClaim(LIVE_SESSION)} inRow />,
    ],
    [
      "ClaimChip author, a session nothing names",
      () => <ClaimChip claim={sessionClaim(NAMELESS_SESSION)} />,
      () => <ClaimChip author claim={sessionClaim(NAMELESS_SESSION)} />,
    ],
    [
      "ClaimChip author, an act made through an agent",
      () => <ClaimChip claim={{ actor: throughAgent, at: CLAIMED_AT }} />,
      () => <ClaimChip author claim={{ actor: throughAgent, at: CLAIMED_AT }} />,
    ],
    [
      "ClaimChip inRow and author, waiting to come free",
      () => <ClaimChip claim={sessionClaim(STALLED_SESSION)} liveness={waiting} />,
      () => <ClaimChip author claim={sessionClaim(STALLED_SESSION)} inRow liveness={waiting} />,
    ],
    [
      "RepoControl inRow, no repository",
      () => <RepoControl issueKey="CORE-1" project="CORE" repo={null} resolvedRepo={null} />,
      () => <RepoControl inRow issueKey="CORE-1" project="CORE" repo={null} resolvedRepo={null} />,
    ],
    [
      "RepoControl inRow, an inherited repository",
      () => <RepoControl issueKey="CORE-1" project="CORE" repo={null} resolvedRepo="acme/web" />,
      () => (
        <RepoControl inRow issueKey="CORE-1" project="CORE" repo={null} resolvedRepo="acme/web" />
      ),
    ],
    [
      "IssueComponentsLine inRow",
      () => (
        <IssueComponentsLine issue={componentsIssue(explicitComponents(["dispatch-server"]))} />
      ),
      () => (
        <IssueComponentsLine
          inRow
          issue={componentsIssue(explicitComponents(["dispatch-server"]))}
        />
      ),
    ],
    [
      "IssuePriorityLine inRow, advancing none",
      () => (
        <IssuePriorityLine
          disabled={false}
          issue={{ advances: [], advances_revision: 1, key: "CORE-1" }}
        />
      ),
      () => (
        <IssuePriorityLine
          disabled={false}
          inRow
          issue={{ advances: [], advances_revision: 1, key: "CORE-1" }}
        />
      ),
    ],
    [
      "IssuePriorityLine inRow, advancing one",
      () => (
        <IssuePriorityLine
          disabled={false}
          issue={{
            advances: [{ id: "rocq-lean", inherited: false }],
            advances_revision: 1,
            key: "CORE-1",
          }}
        />
      ),
      () => (
        <IssuePriorityLine
          disabled={false}
          inRow
          issue={{
            advances: [{ id: "rocq-lean", inherited: false }],
            advances_revision: 1,
            key: "CORE-1",
          }}
        />
      ),
    ],
    [
      "AgentName author, a session's actor",
      () => <AgentName actor={{ id: NAMELESS_SESSION, kind: "session" }} />,
      () => <AgentName actor={{ id: NAMELESS_SESSION, kind: "session" }} author />,
    ],
    [
      "AgentName author, a session's id",
      () => <AgentName sessionId={NAMELESS_SESSION} storedTitle={undefined} />,
      () => <AgentName author sessionId={NAMELESS_SESSION} storedTitle={undefined} />,
    ],
    [
      "AgentName author, an act made through an agent",
      () => <AgentName actor={throughAgent} />,
      () => <AgentName actor={throughAgent} author />,
    ],
    [
      "ApprovalSteps versions",
      () => <ApprovalSteps entries={steps()} primaryArtifactId={SPEC_ID} />,
      () => (
        <ApprovalSteps
          entries={steps()}
          primaryArtifactId={SPEC_ID}
          versions={{ asks: [specRequest], issueKey: "CORE-1" }}
        />
      ),
    ],
    [
      "Timestamp exact",
      () => <Timestamp at={CLAIMED_AT} />,
      () => <Timestamp at={CLAIMED_AT} exact />,
    ],
  ];

  const changedOutside: { name: string; plain: string; given: string }[] = [];
  const sameInside: string[] = [];
  for (const [name, plain, given] of pairs) {
    const plainOutside = await markupOf(plain(), "outside");
    const givenOutside = await markupOf(given(), "outside");
    if (givenOutside !== plainOutside) {
      changedOutside.push({ given: givenOutside, name, plain: plainOutside });
    }
    if ((await markupOf(given(), "inside")) === (await markupOf(plain(), "inside"))) {
      sameInside.push(name);
    }
  }
  expect(changedOutside).toEqual([]);
  expect(sameInside).toEqual([
    "ClaimChip author, a session nothing names",
    "AgentName author, a session's actor",
    "AgentName author, a session's id",
  ]);
});

// The header variant of the assignee and the priority is the prototype's `.person` and `.prio`,
// drawn on the trigger of the same list as the badge, at the header line's 24 px.
test("the header variant draws the person and the priority bars on the trigger of the same list", async () => {
  const expectHeaderWrapper = (wrapper: HTMLElement) => {
    expect(classOf(wrapper)).toContain("min-h-6");
    expect(classOf(wrapper).filter((token) => token.startsWith("md:min-h-"))).toEqual([]);
  };
  const user = userEvent.setup();
  // The rows the list `trigger` opens offers, once it holds `count` of them, each as its value
  // and its text, and the values it holds picked: each list is read open, its rows in its panel,
  // and closed again before the other opens.
  const offered = async (trigger: HTMLElement, count: number) => {
    await user.click(trigger);
    const list = within(panelOf(trigger)).getByRole("listbox");
    await waitFor(() => expect(within(list).getAllByRole("option")).toHaveLength(count));
    const offers = valuedRows(list);
    await user.keyboard("{Escape}");
    return offers;
  };

  for (const level of [0, 1, 2, 3, null] as const) {
    const header = draw(
      <PriorityEditor
        issueKey="CORE-1"
        variant="header"
        write={{ ...idlePriorityWrite, shown: issuePriority({ priority: level }) }}
      />,
      "inside"
    );
    const badge = draw(
      <PriorityEditor
        issueKey="CORE-1"
        write={{ ...idlePriorityWrite, shown: issuePriority({ priority: level }) }}
      />,
      "inside"
    );
    try {
      const trigger = within(header.container).getByRole("button", {
        name: pickNamed("Priority of CORE-1"),
      });
      const wrapper = parentOf(trigger);
      expect(wrapper.querySelectorAll("rect")).toHaveLength(3);
      expect(wrapper.querySelectorAll("rect[class~='fill-page-ink']")).toHaveLength(
        level === null ? 0 : 3 - level
      );
      const label = level === null ? PROPERTY_LABELS.priority : `P${level}`;
      expect(trigger.querySelector(":scope > span > span")?.textContent).toBe(label);
      const badgeTrigger = within(badge.container).getByRole("button", {
        name: pickNamed("Priority of CORE-1"),
      });
      expect(trigger).toHaveAccessibleName(`Priority of CORE-1 ${label}`);
      expect(badgeTrigger).toHaveAccessibleName(`Priority of CORE-1 ${label}`);
      expect(await offered(trigger, 5)).toEqual(await offered(badgeTrigger, 5));
      expectHeaderWrapper(wrapper);
    } finally {
      undraw(header);
      undraw(badge);
    }
  }

  for (const assignee of ["alice@example.com", null]) {
    const header = draw(
      <AssigneeControl assignee={assignee} issueKey="CORE-1" variant="header" />,
      "inside"
    );
    const badge = draw(<AssigneeControl assignee={assignee} issueKey="CORE-1" />, "inside");
    try {
      const select = within(header.container).getByRole("button", {
        name: pickNamed("Assignee of CORE-1"),
      });
      const badgeSelect = within(badge.container).getByRole("button", {
        name: pickNamed("Assignee of CORE-1"),
      });
      // A press reads who has signed in, and both lists then offer each of them.
      expect(await offered(select, 3)).toEqual(await offered(badgeSelect, 3));
      const wrapper = parentOf(select);
      const shown = select.querySelector(":scope > span > span");
      if (assignee === null) {
        expect(shown?.textContent).toBe(CONTROL_LABELS.unassigned);
        expect(wrapper.querySelector("[data-initial]")).toBeNull();
      } else {
        expect(shown?.textContent).toBe(assignee);
        expect(wrapper.querySelector("[data-initial]")?.getAttribute("data-initial")).toBe("A");
      }
      expectHeaderWrapper(wrapper);
    } finally {
      undraw(header);
      undraw(badge);
    }
  }
});

// At the `compact` size the chip is the prototype's `.pill` and Request changes its `.hbtn`
// (`pageHeaderControl`); Approve has that size, filled with the page's ink and never the
// application's blue. `size` acts on every surface.
test("the compact size draws the chip and both actions at the header's size, with Approve in the ink", () => {
  for (const surface of ["inside", "outside"] as const) {
    const view = draw(
      <ApprovalSteps
        entries={[specEntry({ latest_version: 1, state: "awaiting", waiting_on: "human" })]}
        primaryArtifactId={SPEC_ID}
        reasons={false}
        size="compact"
      />,
      surface
    );
    try {
      const scope = within(view.container);
      const approve = classOf(scope.getByRole("button", { name: "Approve" }));
      expect(approve).toContain("min-h-6");
      expect(approve).toContain("bg-page-ink");
      expect(approve).not.toContain("bg-primary");
      expect(scope.getByRole("button", { name: "Request changes" }).getAttribute("class")).toBe(
        pageHeaderControl
      );
      const chip = classOf(scope.getByRole("button", { name: "Awaiting approval" }));
      expect(chip).toContain("min-h-6");
      expect(chip).toContain("leading-[18px]");
    } finally {
      undraw(view);
    }
  }
});

/** Where the layout cases' verification stands: sent back with a reason, or a document nobody
 *  has asked to review. A gate has two steps, so the cases draw a gate for each. */
type LayoutVerification = "not requested" | "sent back";

const LAYOUT_VERIFICATIONS: readonly LayoutVerification[] = ["sent back", "not requested"];

/** A gate's two steps as the layout cases draw them: the spec awaiting its review, and the
 *  verification where `verification` says it stands. */
function layoutEntries(verification: LayoutVerification): StepEntry[] {
  return [
    specEntry({ latest_version: 1, state: "awaiting", waiting_on: "human" }),
    verification === "sent back"
      ? verificationEntry({
          by: { id: "bob", kind: "user" },
          latest_version: 4,
          reason: "The checks name no command.",
          state: "changes_requested",
          version: 4,
        })
      : verificationEntry(),
  ];
}

/** What of `items` is not its line's own: each box between an item and `line` that draws a box,
 *  as the item's text and the box's class. */
function boxedBelow(line: Element, items: readonly Element[]): string[] {
  return items.flatMap((item) => {
    const boxed: string[] = [];
    for (let at = parentOf(item); at !== line; at = parentOf(at)) {
      const box = at.getAttribute("class") ?? "";
      if (box !== "contents") boxed.push(`${item.textContent}: ${box}`);
    }
    return boxed;
  });
}

// `layout` defaults to `block`, which is `main`'s list. The list and each entry are boxes of their
// own that wrap within themselves, and the primary document's chip and its two actions are each
// its entry's own item, with no box around the actions. Given or not, `block` draws the same
// markup, with `main`'s options and with the header's, on both surfaces, for each gate of
// `layoutEntries`.
test("ApprovalSteps at its default layout draws main's list", async () => {
  const changed: string[] = [];
  for (const verification of LAYOUT_VERIFICATIONS) {
    const pairs: readonly (readonly [string, () => ReactNode, () => ReactNode])[] = [
      [
        "main's options",
        () => <ApprovalSteps entries={layoutEntries(verification)} primaryArtifactId={SPEC_ID} />,
        () => (
          <ApprovalSteps
            entries={layoutEntries(verification)}
            layout="block"
            primaryArtifactId={SPEC_ID}
          />
        ),
      ],
      [
        "the header's options",
        () => (
          <ApprovalSteps
            actionsOn={[SPEC_ID, VERIFICATION_ID]}
            entries={layoutEntries(verification)}
            primaryArtifactId={SPEC_ID}
            reasons={false}
            size="compact"
            testId="issue-header-approval-steps"
          />
        ),
        () => (
          <ApprovalSteps
            actionsOn={[SPEC_ID, VERIFICATION_ID]}
            entries={layoutEntries(verification)}
            layout="block"
            primaryArtifactId={SPEC_ID}
            reasons={false}
            size="compact"
            testId="issue-header-approval-steps"
          />
        ),
      ],
    ];
    for (const surface of ["outside", "inside"] as const) {
      for (const [name, plain, given] of pairs) {
        if ((await markupOf(given(), surface)) !== (await markupOf(plain(), surface))) {
          changed.push(`${name}, the verification ${verification}, ${surface}`);
        }
      }
    }
  }
  expect(changed).toEqual([]);

  const view = draw(
    <ApprovalSteps entries={layoutEntries("sent back")} primaryArtifactId={SPEC_ID} />,
    "outside"
  );
  try {
    const list = within(view.container).getByRole("list", { name: "Approvals" });
    expect(list.dataset.testid).toBe("issue-approval-steps");
    expect(list.getAttribute("class")).toBe(
      "flex w-full min-w-0 flex-wrap items-center gap-x-4 gap-y-2"
    );
    expect(parentOf(list).getAttribute("class")).toBe("flex w-full min-w-0 flex-col gap-2");
    const entries = within(list).getAllByRole("listitem");
    expect(entries.map((entry) => entry.getAttribute("class"))).toEqual([
      "flex min-w-0 flex-wrap items-center gap-2",
      "flex min-w-0 flex-wrap items-center gap-2",
    ]);
    const [spec] = entries;
    if (spec === undefined) throw new Error("no entry for the spec");
    const chipBox = parentOf(within(spec).getByRole("button", { name: "Awaiting approval" }));
    expect(chipBox.getAttribute("class")).toBe("contents");
    expect(parentOf(chipBox)).toBe(spec);
    expect(parentOf(within(spec).getByRole("button", { name: "Approve" }))).toBe(chipBox);
    expect(parentOf(within(spec).getByRole("button", { name: "Request changes" }))).toBe(chipBox);
    expect(view.container.querySelector("[class~='flex-nowrap']")).toBeNull();
    expect(
      view.container.querySelector('[data-approval-step-reason="criteria"]')?.parentElement
    ).toBe(parentOf(list));
  } finally {
    undraw(view);
  }
});

// `keepActionsTogether` is off by default, so a caller that draws the chip alone, as today's issue
// header, a document's header and the Inbox's reading pane do, gets `main`'s markup: Approve and
// Request changes are each the chip's parent's own item, with no box around them. Given as false,
// it draws the same markup, on both surfaces.
test("ApprovalChip at its defaults draws its two actions with no box around them", async () => {
  const awaiting = doc(SPEC_ID, "spec.md", {
    latest_version: 1,
    state: "awaiting",
    waiting_on: "human",
  });
  const changed: string[] = [];
  for (const surface of ["outside", "inside"] as const) {
    const given = await markupOf(
      <ApprovalChip artifact={awaiting} keepActionsTogether={false} variant="header" />,
      surface
    );
    const plain = await markupOf(<ApprovalChip artifact={awaiting} variant="header" />, surface);
    if (given !== plain) changed.push(surface);
  }
  expect(changed).toEqual([]);

  const view = draw(
    <div data-case="host">
      <ApprovalChip artifact={awaiting} variant="header" />
    </div>,
    "outside"
  );
  try {
    const host = caseOf(view, "host");
    const chipBox = parentOf(within(host).getByRole("button", { name: /^Awaiting approval/ }));
    expect(parentOf(within(host).getByRole("button", { name: "Approve" }))).toBe(chipBox);
    expect(parentOf(within(host).getByRole("button", { name: "Request changes" }))).toBe(chipBox);
    expect(host.querySelector("[class~='flex-nowrap']")).toBeNull();
  } finally {
    undraw(view);
  }
});

// At `layout="contents"` neither the list nor an entry draws a box, so in the new issue page's
// header line each entry's name, its chip and its actions are that line's items; the actions are
// one box that does not wrap, so Approve and Request changes never land on two lines. The list
// keeps its name and test id, and a reason is still drawn. `layout` acts on every surface.
test("ApprovalSteps with layout contents adds no box of its own and keeps each entry's actions together", () => {
  for (const surface of ["inside", "outside"] as const) {
    const view = draw(
      <div className="flex flex-wrap" data-case="line">
        <ApprovalSteps
          actionsOn={[SPEC_ID, VERIFICATION_ID]}
          entries={layoutEntries("sent back")}
          layout="contents"
          primaryArtifactId={SPEC_ID}
          size="compact"
          testId="issue-header-approval-steps"
        />
      </div>,
      surface
    );
    try {
      const line = caseOf(view, "line");
      const list = within(line).getByRole("list", { name: "Approvals" });
      expect(list.dataset.testid).toBe("issue-header-approval-steps");
      const entries = within(list).getAllByRole("listitem");
      expect(entries.map((entry) => entry.dataset.approvalStep)).toEqual(["spec", "criteria"]);
      const [spec, verification] = entries;
      if (spec === undefined || verification === undefined) {
        throw new Error("an entry is missing");
      }

      // Each action is found by the words it draws, which its name begins with: inside
      // `NoTooltips` the name goes on to say its document, since `actionsOn` names two (read in
      // `shared-writes.test.ts`).
      const groups = [spec, verification].map((entry) => {
        const approve = within(entry).getByRole("button", { name: /^Approve\b/u });
        const group = parentOf(approve);
        expect(parentOf(within(entry).getByRole("button", { name: /^Request changes\b/u }))).toBe(
          group
        );
        expect(group.children).toHaveLength(2);
        expect(classOf(group)).toEqual(
          expect.arrayContaining(["flex-nowrap", "whitespace-nowrap"])
        );
        expect(classOf(group)).not.toContain("contents");
        return group;
      });
      const reason = line.querySelector('[data-approval-step-reason="criteria"]');
      if (reason === null) throw new Error("the verification's reason is not drawn");
      expect(reason.textContent).toContain("The checks name no command.");
      const names = entries.map((entry) => {
        const name = entry.firstElementChild;
        if (name === null) throw new Error(`the ${entry.dataset.approvalStep} entry draws nothing`);
        return name;
      });
      expect(names.map((name) => name.textContent)).toEqual(["Spec", "Verification"]);
      const items: Element[] = [
        ...names,
        within(spec).getByRole("button", { name: "Awaiting approval" }),
        within(verification).getByRole("button", { name: "Changes requested" }),
        ...groups,
        reason,
      ];
      // Each item's every box up to the line draws none, so the item is the line's own.
      expect(boxedBelow(line, items)).toEqual([]);
    } finally {
      undraw(view);
    }
  }
});

// A gate has two steps, so the step with no request the case above has no step left for is a
// gate of its own: at `layout="contents"` its "Not requested" pill is an item of the caller's
// line too. `layout` acts on every surface.
test("ApprovalSteps with layout contents draws a step with no request as an item of the line", () => {
  for (const surface of ["inside", "outside"] as const) {
    const view = draw(
      <div className="flex flex-wrap" data-case="line">
        <ApprovalSteps
          actionsOn={[SPEC_ID, VERIFICATION_ID]}
          entries={layoutEntries("not requested")}
          layout="contents"
          primaryArtifactId={SPEC_ID}
          size="compact"
          testId="issue-header-approval-steps"
        />
      </div>,
      surface
    );
    try {
      const line = caseOf(view, "line");
      const list = within(line).getByRole("list", { name: "Approvals" });
      const entries = within(list).getAllByRole("listitem");
      expect(entries.map((entry) => entry.dataset.approvalStep)).toEqual(["spec", "criteria"]);
      const [, verification] = entries;
      if (verification === undefined) throw new Error("the verification's entry is missing");
      const pill = within(verification).getByText(
        surface === "inside" ? CONTROL_LABELS.not_requested : "Not requested"
      );
      expect(boxedBelow(line, [pill])).toEqual([]);
    } finally {
      undraw(view);
    }
  }
});

// Inside `NoTooltips` a control drawn as the value of a row of Details draws no label of its own,
// since the row draws it, and says Details' words.
test("inRow draws no label and the words of Details", async () => {
  const waiting = waitingLiveness();
  const free: ClaimHolderLiveness = {
    holder_state: "unresponsive",
    last_seen: minutesFromNow(-90),
    takeable_at: minutesFromNow(-30),
  };
  const view = draw(
    <>
      <div data-case="held">
        <ClaimChip claim={sessionClaim(LIVE_SESSION)} inRow />
      </div>
      <div data-case="waiting">
        <ClaimChip claim={sessionClaim(STALLED_SESSION)} inRow liveness={waiting} />
      </div>
      <div data-case="free">
        <ClaimChip claim={sessionClaim(STALLED_SESSION)} inRow liveness={free} />
      </div>
      <div data-case="no repository">
        <RepoControl inRow issueKey="CORE-1" project="CORE" repo={null} resolvedRepo={null} />
      </div>
      <div data-case="repository">
        <RepoControl
          inRow
          issueKey="CORE-2"
          project="CORE"
          repo="acme/api"
          resolvedRepo="acme/api"
        />
      </div>
      <div data-case="components">
        <IssueComponentsLine
          inRow
          issue={componentsIssue(explicitComponents(["dispatch-server"]), "CORE-3")}
        />
      </div>
      <div data-case="no priority">
        <IssuePriorityLine
          disabled={false}
          inRow
          issue={{ advances: [], advances_revision: 1, key: "CORE-4" }}
        />
      </div>
      <div data-case="priority">
        <IssuePriorityLine
          disabled={false}
          inRow
          issue={{
            advances: [{ id: "rocq-lean", inherited: false }],
            advances_revision: 1,
            key: "CORE-5",
          }}
        />
      </div>
    </>,
    "inside"
  );
  try {
    await settleReads();
    const scope = within(view.container);
    await scope.findByText("Dispatch server");
    await scope.findByRole("link", { name: /Rocq and Lean/ });

    const text = view.container.textContent ?? "";
    for (const label of [
      PROPERTY_LABELS.claim,
      `${PROPERTY_LABELS.repository}:`,
      `${PROPERTY_LABELS.components}:`,
      PROPERTY_LABELS.advances,
    ]) {
      expect(text).not.toContain(label);
    }

    // The claim is plain words in the ink, and no part of it is held whole.
    for (const name of ["held", "waiting", "free"]) {
      const chip = within(caseOf(view, name)).getByTestId("issue-claim");
      expect(classOf(chip)).toEqual(expect.arrayContaining(tokens(pageInkText)));
      expect(classOf(chip)).not.toContain("rounded-full");
      expect(classOf(chip)).not.toContain("whitespace-nowrap");
      const words = [...chip.querySelectorAll("span, time")].filter(
        (element) => element.closest("[data-agent-name]") === null
      );
      expect(words.length).toBeGreaterThan(0);
      expect(words.filter((element) => classOf(element).includes("shrink-0"))).toEqual([]);
    }
    const takeableAt = waiting.takeable_at ?? "";
    const comesFree = within(caseOf(view, "waiting")).getByTestId("issue-claim-takeable");
    expect(comesFree.textContent?.startsWith(`, ${CONTROL_LABELS.takeable} `)).toBe(true);
    const instant = comesFree.querySelector("time");
    expect(instant?.getAttribute("dateTime")).toBe(takeableAt);
    expect(instant?.textContent).toContain(
      new Date(takeableAt).toLocaleDateString(undefined, { dateStyle: "short" })
    );
    expect(instant?.textContent).toContain(
      new Date(takeableAt).toLocaleTimeString(undefined, { timeStyle: "short" })
    );
    expect(within(caseOf(view, "free")).getByTestId("issue-claim-takeable").textContent).toBe(
      `, ${CONTROL_LABELS.takeable_now}`
    );

    // With nothing resolved the row reads "None", as every empty row of Details does: the page's
    // word, with its mark and in its quiet words, on a control named by that word and by what it
    // sets. With a repository the row draws it as text, on a control named by the repository and
    // by what it sets. No box is drawn until one of them is pressed.
    const noRepository = within(caseOf(view, "no repository"));
    const none = noRepository.getByRole("button", {
      name: `${CONTROL_LABELS.none}, Repository of CORE-1`,
    });
    expect(none.textContent).toBe(CONTROL_LABELS.none);
    expect(none.hasAttribute(PAGE_CHROME_ATTRIBUTE)).toBe(true);
    expect(classOf(none)).toEqual(expect.arrayContaining(tokens(pageQuietText)));
    expect(noRepository.queryByRole("combobox")).toBeNull();
    const repository = within(caseOf(view, "repository"));
    expect(
      repository.getByRole("button", { name: "acme/api, Repository of CORE-2" }).textContent
    ).toBe("acme/api");
    expect(repository.queryByRole("combobox")).toBeNull();

    const components = within(caseOf(view, "components")).getByTestId("issue-components");
    expect(within(components).getByText("Dispatch server")).toBeInTheDocument();
    expect(within(components).queryByText("dispatch-server")).toBeNull();

    expect(
      within(caseOf(view, "no priority")).getByRole("button", { name: "Add a priority to CORE-4" })
        .textContent
    ).toBe(CONTROL_LABELS.add_priority);
    expect(view.container.querySelector('[data-testid="issue-advances"]')).toBeNull();
  } finally {
    undraw(view);
  }
});

/** Fixed instants for the claims whose markup a case records: the holder's last heartbeat, a
 *  moment it comes free that is still ahead, and one already past. */
const CLAIM_HEARD_AT = "2026-09-24T05:50:00Z";
const CLAIM_FREE_FROM = "2099-09-24T06:00:00Z";
const CLAIM_FREED_AT = "2026-09-24T06:20:00Z";

/** Each state a claim is drawn in: held, lapsed, unresponsive with its heartbeat and the moment it
 *  comes free - still ahead (`waiting`) or past (`free`) - and, with the agent list unreadable,
 *  unchecked. */
const CLAIM_STATES = ["held", "lapsed", "waiting", "free", "unchecked"] as const;
type ClaimState = (typeof CLAIM_STATES)[number];

function claimIn(state: ClaimState, inRow: boolean): ReactNode {
  if (state === "lapsed") return <ClaimChip claim={sessionClaim(GONE_SESSION)} inRow={inRow} />;
  if (state === "waiting" || state === "free") {
    return (
      <ClaimChip
        claim={sessionClaim(STALLED_SESSION)}
        inRow={inRow}
        liveness={{
          holder_state: "unresponsive",
          last_seen: CLAIM_HEARD_AT,
          takeable_at: state === "waiting" ? CLAIM_FREE_FROM : CLAIM_FREED_AT,
        }}
      />
    );
  }
  return <ClaimChip claim={sessionClaim(LIVE_SESSION)} inRow={inRow} />;
}

/** What `read` finds in the claim `state` draws on `surface`, once the agent list has answered,
 *  or, for `unchecked`, failed. */
async function readClaim<T>(
  state: ClaimState,
  surface: Surface,
  inRow: boolean,
  read: (chip: HTMLElement) => T
): Promise<T> {
  if (state === "unchecked") {
    stubs.listAgents.mockRejectedValueOnce(new Error("Envoy listener unreachable"));
  }
  const view = draw(claimIn(state, inRow), surface);
  try {
    await waitFor(() => expect(stubs.listAgents).toHaveBeenCalled());
    await settleReads();
    return read(within(view.container).getByTestId("issue-claim"));
  } finally {
    undraw(view);
  }
}

/** A claim's markup as its own elements draw it: each element's tag and class and each text
 *  node, in order. The holder's `AgentName` and each `<time>` stand by their tag and class: what
 *  they hold is theirs, and a time's words are the clock's. */
function claimShape(chip: Element): string[] {
  const shape: string[] = [];
  const walk = (node: Node) => {
    if (node.nodeType === node.TEXT_NODE) {
      shape.push(JSON.stringify(node.textContent));
      return;
    }
    if (!(node instanceof Element)) return;
    shape.push(`<${node.tagName.toLowerCase()} class="${node.getAttribute("class") ?? ""}">`);
    if (node.hasAttribute("data-agent-name") || node.tagName === "TIME") return;
    for (const child of node.childNodes) walk(child);
  };
  walk(chip);
  return shape;
}

/** A text node as `claimShape` records it. */
function textNode(words: string): string {
  return JSON.stringify(words);
}

/** The claim's markup in each state as `ClaimChip` drew it before a claim in a row of Details
 *  became a sentence (`claimShape`): `main`'s pill outside `NoTooltips`, with `inRow` or without,
 *  and the header's pill inside it. Inside, each of the page's words is built from its list
 *  (`PROPERTY_LABELS`, `CONTROL_LABELS`); outside, each is `main`'s string, the holder's name
 *  sits in `TruncatedText` (dispatch://INFRA-5200), whose `title` is the whole name, and the pill
 *  holds two groups, Holder and Since, in the shape that wraps (the Layout rule of
 *  `web/src/AGENTS.md`). */
const RECORDED_CLAIMS: Readonly<Record<Surface, Readonly<Record<ClaimState, readonly string[]>>>> =
  {
    inside: {
      free: [
        '<span class="inline-flex min-w-0 max-w-full flex-wrap items-center rounded-full px-2 py-1 text-xs font-medium [overflow-wrap:anywhere] border-page-hair bg-page-pane text-page-muted min-w-0 max-w-full gap-1">',
        '<span class="shrink-0">',
        textNode(PROPERTY_LABELS.claim),
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"·"',
        '<time class="min-w-0 [overflow-wrap:anywhere] max-w-full [overflow-wrap:anywhere]">',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"·"',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        textNode(CONTROL_LABELS.unresponsive),
        '<span class="">',
        textNode(` ${CONTROL_LABELS.unresponsive_since} `),
        '<time class="max-w-full [overflow-wrap:anywhere]">',
        '<span class="">',
        textNode(`, ${CONTROL_LABELS.takeable_now}`),
      ],
      held: [
        '<span class="inline-flex min-w-0 max-w-full flex-wrap items-center rounded-full px-2 py-1 text-xs font-medium [overflow-wrap:anywhere] bg-page-mark text-page-ink min-w-0 max-w-full gap-1">',
        '<span class="shrink-0">',
        textNode(PROPERTY_LABELS.claim),
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"·"',
        '<time class="min-w-0 [overflow-wrap:anywhere] max-w-full [overflow-wrap:anywhere]">',
      ],
      lapsed: [
        '<span class="inline-flex min-w-0 max-w-full flex-wrap items-center rounded-full px-2 py-1 text-xs font-medium [overflow-wrap:anywhere] border-page-hair bg-page-pane text-page-muted min-w-0 max-w-full gap-1">',
        '<span class="shrink-0">',
        textNode(PROPERTY_LABELS.claim),
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"·"',
        '<time class="min-w-0 [overflow-wrap:anywhere] max-w-full [overflow-wrap:anywhere]">',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"·"',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        textNode(CONTROL_LABELS.not_running),
      ],
      unchecked: [
        '<span class="inline-flex min-w-0 max-w-full flex-wrap items-center rounded-full px-2 py-1 text-xs font-medium [overflow-wrap:anywhere] bg-page-mark text-page-ink min-w-0 max-w-full gap-1">',
        '<span class="shrink-0">',
        textNode(PROPERTY_LABELS.claim),
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"·"',
        '<time class="min-w-0 [overflow-wrap:anywhere] max-w-full [overflow-wrap:anywhere]">',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"·"',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        textNode(CONTROL_LABELS.unchecked),
      ],
      waiting: [
        '<span class="inline-flex min-w-0 max-w-full flex-wrap items-center rounded-full px-2 py-1 text-xs font-medium [overflow-wrap:anywhere] bg-page-mark text-page-ink min-w-0 max-w-full gap-1">',
        '<span class="shrink-0">',
        textNode(PROPERTY_LABELS.claim),
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"·"',
        '<time class="min-w-0 [overflow-wrap:anywhere] max-w-full [overflow-wrap:anywhere]">',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"·"',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        textNode(CONTROL_LABELS.unresponsive),
        '<span class="">',
        textNode(` ${CONTROL_LABELS.unresponsive_since} `),
        '<time class="max-w-full [overflow-wrap:anywhere]">',
        '<span class="">',
        textNode(`, ${CONTROL_LABELS.takeable} `),
        '<time class="min-w-0 [overflow-wrap:anywhere]">',
      ],
    },
    outside: {
      free: [
        '<span class="inline-flex min-w-0 max-w-full flex-wrap items-center rounded-full px-2 py-1 text-xs font-medium [overflow-wrap:anywhere] bg-surface-muted text-ink-muted-strong min-w-0 max-w-full gap-1">',
        '<span class="inline-flex min-w-0 max-w-full items-center gap-1 whitespace-nowrap">',
        '<span class="shrink-0">',
        '"Claimed by"',
        '<span class="truncate ">',
        '<span class="min-w-0 [overflow-wrap:anywhere] min-w-0 truncate">',
        '<span class="inline-flex min-w-0 max-w-full flex-wrap items-center gap-1">',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"·"',
        '<time class="min-w-0 [overflow-wrap:anywhere]">',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"·"',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"unresponsive"',
        '<span class="">',
        '" since "',
        '<time class="">',
        '<span class="">',
        '", takeable now"',
      ],
      held: [
        '<span class="inline-flex min-w-0 max-w-full flex-wrap items-center rounded-full px-2 py-1 text-xs font-medium [overflow-wrap:anywhere] bg-surface-muted-strong text-ink-secondary min-w-0 max-w-full gap-1">',
        '<span class="inline-flex min-w-0 max-w-full items-center gap-1 whitespace-nowrap">',
        '<span class="shrink-0">',
        '"Claimed by"',
        '<span class="truncate ">',
        '<span class="min-w-0 [overflow-wrap:anywhere] min-w-0 truncate">',
        '<span class="inline-flex min-w-0 max-w-full flex-wrap items-center gap-1">',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"·"',
        '<time class="min-w-0 [overflow-wrap:anywhere]">',
      ],
      lapsed: [
        '<span class="inline-flex min-w-0 max-w-full flex-wrap items-center rounded-full px-2 py-1 text-xs font-medium [overflow-wrap:anywhere] bg-surface-muted text-ink-muted-strong min-w-0 max-w-full gap-1">',
        '<span class="inline-flex min-w-0 max-w-full items-center gap-1 whitespace-nowrap">',
        '<span class="shrink-0">',
        '"Claimed by"',
        '<span class="truncate ">',
        '<span class="min-w-0 [overflow-wrap:anywhere] min-w-0 truncate">',
        '<span class="inline-flex min-w-0 max-w-full flex-wrap items-center gap-1">',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"·"',
        '<time class="min-w-0 [overflow-wrap:anywhere]">',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"·"',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"not running"',
      ],
      unchecked: [
        '<span class="inline-flex min-w-0 max-w-full flex-wrap items-center rounded-full px-2 py-1 text-xs font-medium [overflow-wrap:anywhere] bg-surface-muted-strong text-ink-secondary min-w-0 max-w-full gap-1">',
        '<span class="inline-flex min-w-0 max-w-full items-center gap-1 whitespace-nowrap">',
        '<span class="shrink-0">',
        '"Claimed by"',
        '<span class="truncate ">',
        '<span class="min-w-0 [overflow-wrap:anywhere] min-w-0 truncate">',
        '<span class="inline-flex min-w-0 max-w-full flex-wrap items-center gap-1">',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"·"',
        '<time class="min-w-0 [overflow-wrap:anywhere]">',
      ],
      waiting: [
        '<span class="inline-flex min-w-0 max-w-full flex-wrap items-center rounded-full px-2 py-1 text-xs font-medium [overflow-wrap:anywhere] bg-surface-muted-strong text-ink-secondary min-w-0 max-w-full gap-1">',
        '<span class="inline-flex min-w-0 max-w-full items-center gap-1 whitespace-nowrap">',
        '<span class="shrink-0">',
        '"Claimed by"',
        '<span class="truncate ">',
        '<span class="min-w-0 [overflow-wrap:anywhere] min-w-0 truncate">',
        '<span class="inline-flex min-w-0 max-w-full flex-wrap items-center gap-1">',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"·"',
        '<time class="min-w-0 [overflow-wrap:anywhere]">',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"·"',
        '<span class="min-w-0 [overflow-wrap:anywhere]">',
        '"unresponsive"',
        '<span class="">',
        '" since "',
        '<time class="">',
        '<span class="">',
        '", takeable "',
        '<time class="">',
      ],
    },
  };

/** The display tokens that make an element a flex or grid box, whose items each keep a line of
 *  their own when they do not fit. */
const BOX_DISPLAYS = ["flex", "inline-flex", "grid", "inline-grid"];

// Inside `NoTooltips` a claim in a row of Details is plain words that wrap between words as a
// sentence does (the prototype's `.frow .fv`): no flex box moves a piece that does not fit whole
// to a line of its own, and a space stands between each two pieces. Outside `NoTooltips`, with
// `inRow` or without, and inside it as the header's pill, the claim's markup is the one recorded
// in `RECORDED_CLAIMS`.
test("inRow draws the claim as a sentence that wraps between words", async () => {
  for (const state of CLAIM_STATES) {
    const read = await readClaim(state, "inside", true, (chip) => {
      const timeAt = (selector: string) => chip.querySelector(selector)?.textContent ?? "";
      const claimed = timeAt(":scope > time");
      const unresponsive = `${CONTROL_LABELS.unresponsive} ${CONTROL_LABELS.unresponsive_since} ${timeAt(
        "[data-testid='issue-claim-unresponsive-since'] > time"
      )},`;
      const pieces: Record<ClaimState, string[]> = {
        free: ["Reviewer", "·", claimed, "·", unresponsive, CONTROL_LABELS.takeable_now],
        held: ["Implementer", "·", claimed],
        lapsed: [CONTROL_LABELS.unnamed_author, "·", claimed, "·", CONTROL_LABELS.not_running],
        unchecked: [CONTROL_LABELS.unnamed_author, "·", claimed, "·", CONTROL_LABELS.unchecked],
        waiting: [
          "Reviewer",
          "·",
          claimed,
          "·",
          unresponsive,
          CONTROL_LABELS.takeable,
          new Date(CLAIM_FREE_FROM).toLocaleString(undefined, {
            dateStyle: "short",
            timeStyle: "short",
          }),
        ],
      };
      return {
        claimed,
        className: classOf(chip),
        sentence: pieces[state].join(" "),
        text: chip.textContent,
      };
    });
    expect(read.claimed).not.toBe("");
    expect(read.className.filter((token) => BOX_DISPLAYS.includes(token))).toEqual([]);
    expect(read.className).toEqual(
      expect.arrayContaining(["max-w-full", "[overflow-wrap:anywhere]"])
    );
    expect(read.text).toBe(read.sentence);
  }

  const drawn: Record<string, readonly string[]> = {};
  const want: Record<string, readonly string[]> = {};
  for (const state of CLAIM_STATES) {
    drawn[`outside ${state}`] = await readClaim(state, "outside", false, claimShape);
    drawn[`outside inRow ${state}`] = await readClaim(state, "outside", true, claimShape);
    drawn[`inside ${state}`] = await readClaim(state, "inside", false, claimShape);
    want[`outside ${state}`] = RECORDED_CLAIMS.outside[state];
    want[`outside inRow ${state}`] = RECORDED_CLAIMS.outside[state];
    want[`inside ${state}`] = RECORDED_CLAIMS.inside[state];
  }
  expect(drawn).toEqual(want);
});

// At a phone's 320 px the claim in a row of Details wraps word by word: inside `NoTooltips`, drawn
// with the most words the chip draws (an unresponsive holder, the heartbeat it was last seen at
// and the moment it comes free, each instant a `<time>`), no piece of the claim carries a class of
// `HOLDS_ITS_LINE` or an inline `flex-shrink: 0` (`holdsItsLine`). The separators between the
// pieces are hidden from a reader and hold no word, and `AgentName`'s state mark is a dot with no
// word in it.
test("in Details' row every word of the claim wraps, and none is held whole against the row", async () => {
  const read = await readClaim("waiting", "inside", true, (chip) => ({
    held: [chip, ...chip.querySelectorAll("*")]
      .filter(
        (element) =>
          element.getAttribute("aria-hidden") !== "true" &&
          !element.matches("[data-agent-name] > [role='img']")
      )
      .flatMap((element) =>
        holdsItsLine(element).map(
          (token) =>
            `<${element.tagName.toLowerCase()} class="${element.getAttribute("class") ?? ""}">${element.textContent}: ${token}`
        )
      ),
    times: chip.querySelectorAll("time").length,
    unresponsive: chip.querySelector("[data-testid='issue-claim-unresponsive']") !== null,
  }));
  expect({ times: read.times, unresponsive: read.unresponsive }).toEqual({
    times: 3,
    unresponsive: true,
  });
  expect(read.held).toEqual([]);
});

// Inside `NoTooltips` the priorities' picker trigger in a row of Details is, from `md`, as tall as
// the controls beside it there (the repository's text and the box it opens, `main`'s input, read
// from a row of Details), and keeps the 44 px below `md`. Outside, it is the 28 px pill of the
// issue header's details row from `md` (INFRA-2947).
test("the priorities' trigger has the height of its siblings in Details", async () => {
  const user = userEvent.setup();
  const repository = draw(
    <RepoControl inRow issueKey="CORE-1" project="CORE" repo="acme/api" resolvedRepo="acme/api" />,
    "inside"
  );
  const siblings = await (async () => {
    try {
      const scope = within(repository.container);
      const text = scope.getByRole("button", { name: "acme/api, Repository of CORE-1" });
      const textHeight = classOf(text).filter((token) => token.startsWith("md:min-h-"));
      await user.click(text);
      const boxHeight = classOf(
        scope.getByRole("combobox", { name: "Repository of CORE-1" })
      ).filter((token) => token.startsWith("md:min-h-"));
      expect(textHeight).toEqual(boxHeight);
      return boxHeight;
    } finally {
      undraw(repository);
    }
  })();
  expect(siblings).toEqual(["md:min-h-7"]);
  for (const surface of ["inside", "outside"] as const) {
    const view = draw(addablePriorityLine(surface), surface);
    try {
      await settleReads();
      const trigger = triggerOf(view, surface);
      if (surface === "inside") {
        expect(classOf(trigger).filter((token) => token.startsWith("md:min-h-"))).toEqual(siblings);
        expect(classOf(trigger)).toEqual(expect.arrayContaining(["min-h-11", "py-2", "md:py-1"]));
      } else {
        // Outside, the trigger is a hit area that draws nothing, 44 px tall and 32 px from `md`
        // as the P0-P3 tag's beside it is, around the bordered square it draws, whose hover and
        // dimming it keys (`group`); on a phone, after a chip, its square stands 8 px after it.
        expect(trigger.getAttribute("class")).toBe(
          "group inline-flex min-h-11 min-w-11 shrink-0 items-center justify-center rounded-lg outline-none focus-visible:ring-2 max-md:relative max-md:[[data-layout-group=advances]:has(>a:last-child)+&]:-ml-3 max-md:[[data-layout-group=advances]:has(>a:last-child)+&]:justify-start max-md:[[data-layout-group=advances]:has(>a:last-child)+&]:pl-2 md:min-h-8 md:min-w-8 focus-visible:ring-focus"
        );
      }
    } finally {
      undraw(view);
    }
  }
});

// `chipClassName` is the chip's whole shape - only what holds a chip on its line is kept - and the
// labels wrap. It acts on every surface; without it the labels keep `main`'s strings. Inside
// `NoTooltips` what holds the chip on its line also breaks a long label rather than keeping it
// whole.
test("chipClassName replaces the chip's class and lets labels wrap", async () => {
  const given = "rounded-[5px] border px-1.5 leading-5";
  // Today's chip wraps a long label inside its box (INFRA-5200), as the new page's does.
  const mainChip =
    "inline-flex min-h-11 max-w-full items-center rounded-full px-3 py-1 text-xs font-medium [overflow-wrap:anywhere] sm:min-h-7 sm:px-2 bg-surface-muted-strong text-ink-secondary";
  // The rail's line wraps on both pages (INFRA-5200): the new page draws it in its Details.
  const mainRail = "relative flex min-w-0 flex-wrap items-center gap-1";
  const labels = (chipClassName: string | undefined) => (
    <IssueLabels
      chipClassName={chipClassName}
      disabled={false}
      externalLinks={[]}
      labels={["api", "frontend"]}
      onSave={async () => undefined}
      project="CORE"
      saving={false}
      variant="rail"
    />
  );

  for (const surface of ["outside", "inside"] as const) {
    const view = draw(labels(given), surface);
    try {
      const rail = within(view.container).getByTestId("issue-labels");
      expect(classOf(rail)).toContain("flex-wrap");
      expect(classOf(rail)).not.toContain("flex-nowrap");
      for (const label of ["api", "frontend"]) {
        const chip = within(rail).getByText(label);
        expect(chip.getAttribute("class")).toBe(
          surface === "outside"
            ? `inline-flex shrink-0 items-center whitespace-nowrap ${given}`
            : `inline-flex max-w-full items-center [overflow-wrap:anywhere] ${given}`
        );
      }
    } finally {
      undraw(view);
    }
  }

  const plain = draw(labels(undefined), "outside");
  try {
    const rail = within(plain.container).getByTestId("issue-labels");
    expect(rail.getAttribute("class")).toBe(mainRail);
    for (const label of ["api", "frontend"]) {
      expect(within(rail).getByText(label).getAttribute("class")).toBe(mainChip);
    }
  } finally {
    undraw(plain);
  }
});

// A label chip stays within its line and breaks a long label anywhere, inside `NoTooltips` with
// `chipClassName` and without it, and outside without it (today's header, INFRA-5200), because a
// chip that kept a 40-character label with no space whole (the longest label `IssueLabels`
// takes) ran past Details and widened the page at 360 px. Outside, a given `chipClassName` keeps
// the prefix it had.
test("inside NoTooltips a label chip wraps a long label and is never cut", () => {
  const given = "rounded-[5px] border px-1.5 leading-5";
  const long = "dispatchissuepagedetailslabelwithnospace";
  expect(long).toHaveLength(40);
  expect(long).not.toMatch(/\s/u);
  const mainChip =
    "inline-flex min-h-11 max-w-full items-center rounded-full px-3 py-1 text-xs font-medium [overflow-wrap:anywhere] sm:min-h-7 sm:px-2 bg-surface-muted-strong text-ink-secondary";
  const wraps = ["[overflow-wrap:anywhere]", "max-w-full"];

  for (const chipClassName of [undefined, given]) {
    for (const variant of ["default", "rail"] as const) {
      for (const surface of ["inside", "outside"] as const) {
        const view = draw(
          <IssueLabels
            chipClassName={chipClassName}
            disabled={false}
            externalLinks={[]}
            labels={[long]}
            onSave={async () => undefined}
            project="CORE"
            saving={false}
            variant={variant}
          />,
          surface
        );
        try {
          const chip = within(view.container).getByText(long);
          const drawn = classOf(chip);
          // Each read names its case, so a failure says which chip was cut.
          const which = { chipClassName, surface, variant };
          if (surface === "inside") {
            expect({
              ...which,
              cuts: holdsItsLine(chip),
              wraps: drawn.filter((token) => wraps.includes(token)).sort(),
            }).toEqual({ ...which, cuts: [], wraps });
          } else {
            expect({ ...which, class: chip.getAttribute("class") }).toEqual({
              ...which,
              class:
                chipClassName === undefined
                  ? mainChip
                  : `inline-flex shrink-0 items-center whitespace-nowrap ${given}`,
            });
          }
        } finally {
          undraw(view);
        }
      }
    }
  }
});

// Inside `NoTooltips` the control of an issue with no label says what it does, as the priority's
// says "Add a priority", because its row of Details already names the property and the
// property's name in the control drew "Labels None Labels". Its accessible name there begins with
// the words it draws and ends with the joining word of `page-words.ts` and the issue's key, as the
// priority's "Add a priority to CORE-1" does, so a voice user says what they read (WCAG 2.5.3
// Label in Name); with no key given it is those words alone. Outside it says `main`'s word and
// keeps `main`'s name, "Edit labels", key or no key. Each name inside is built from the words of
// `page-words.ts`.
test("inside NoTooltips the empty labels control says Add a label", () => {
  for (const variant of ["default", "rail"] as const) {
    for (const surface of ["inside", "outside"] as const) {
      for (const issueKey of ["CORE-1", undefined]) {
        const view = draw(
          <IssueLabels
            disabled={false}
            externalLinks={[]}
            issueKey={issueKey}
            labels={[]}
            onSave={async () => undefined}
            project="CORE"
            saving={false}
            variant={variant}
          />,
          surface
        );
        try {
          const name =
            surface === "outside"
              ? "Edit labels"
              : issueKey === undefined
                ? CONTROL_LABELS.add_label
                : `${CONTROL_LABELS.add_label} ${CONTROL_LABELS.control_name_to} ${issueKey}`;
          const control = within(view.container).getByRole("button", { name });
          const which = { issueKey, surface, variant };
          expect({ ...which, word: control.textContent }).toEqual({
            ...which,
            word: surface === "inside" ? CONTROL_LABELS.add_label : "Labels",
          });
          if (surface === "inside") {
            // Its name begins with the words it draws.
            const drawn = withoutEllipsis((control.textContent ?? "").trim());
            expect({
              ...which,
              nameBeginsWithWord: control.getAttribute("aria-label")?.startsWith(drawn),
            }).toEqual({ ...which, nameBeginsWithWord: true });
            // Neither its words nor any attribute of it says the property's name.
            expect({ ...which, control: control.outerHTML.includes("Labels") }).toEqual({
              ...which,
              control: false,
            });
          }
        } finally {
          undraw(view);
        }
      }
    }
  }
});

// While its labels save, the control inside `NoTooltips` draws the page's `saving_labels` whatever
// it holds, and it stays focusable, marked busy. Its accessible name then begins with those words,
// their ellipsis dropped, and ends with the joining word of `page-words.ts` and the issue's key
// ("Saving labels of CORE-1"), or is those words alone with no key given, so a voice user says
// what they read (WCAG 2.5.3 Label in Name). Outside it draws `main`'s "Saving labels…" and keeps
// `main`'s name, "Edit labels", in every state. Each name and word inside is built from the words
// of `page-words.ts`.
test("inside NoTooltips the saving labels control is named by its visible words", () => {
  const saving = withoutEllipsis(ANSWER_LINES.saving_labels);
  for (const labels of [[], ["api"]]) {
    for (const surface of ["inside", "outside"] as const) {
      for (const issueKey of ["CORE-1", undefined]) {
        const view = draw(
          <IssueLabels
            disabled={false}
            externalLinks={[]}
            issueKey={issueKey}
            labels={labels}
            onSave={async () => undefined}
            project="CORE"
            saving
          />,
          surface
        );
        try {
          const name =
            surface === "outside"
              ? "Edit labels"
              : issueKey === undefined
                ? saving
                : `${saving} ${CONTROL_LABELS.control_name_of} ${issueKey}`;
          const control = within(view.container).getByRole("button", { name });
          const which = { issueKey, labels, surface };
          expect({
            ...which,
            busy: control.getAttribute("aria-disabled"),
            word: control.textContent,
          }).toEqual({
            ...which,
            busy: "true",
            word: surface === "inside" ? ANSWER_LINES.saving_labels : "Saving labels…",
          });
          if (surface === "inside") {
            // Its name begins with the words it draws, their ellipsis dropped.
            const drawn = withoutEllipsis((control.textContent ?? "").trim());
            expect({
              ...which,
              nameBeginsWithWords: control.getAttribute("aria-label")?.startsWith(drawn),
            }).toEqual({ ...which, nameBeginsWithWords: true });
          }
        } finally {
          undraw(view);
        }
      }
    }
  }
});

/** Each actor `useAgentText().author` names, by what the row holds, and what `label` names it. */
function AuthorProbe({
  actors,
}: {
  actors: readonly (readonly [string, Actor | undefined])[];
}): ReactNode {
  const text = useAgentText();
  return (
    <ul>
      {actors.map(([name, actor]) => (
        <li data-case={`author: ${name}`} key={name}>
          <span data-author="">{text.author(actor)}</span>
          <span data-label="">{actor === undefined ? "" : text.label(actor)}</span>
        </li>
      ))}
    </ul>
  );
}

/** What `useAgentText` spells for the session nothing names where the text names the session
 *  rather than says what is drawn: `sessionText`, and the title of the mention picker's option for
 *  that session listed untitled, the `@` text a sent message keeps. */
function SpelledProbe(): ReactNode {
  const text = useAgentText();
  const option = mentionOptions([listed(NAMELESS_SESSION, "")], text).find(
    (each) => each.target === `session:${NAMELESS_SESSION}`
  );
  return (
    <div data-case="spelled, nameless">
      <span data-session-text="">{text.sessionText(NAMELESS_SESSION, undefined)}</span>
      <span data-mention-title="">{option?.title}</span>
    </div>
  );
}

/** How `view` spells the session nothing names: `label`, `sessionText` and the mention option's
 *  title, as `AuthorProbe` and `SpelledProbe` draw them. */
function spelledNames(view: RenderResult): Record<string, string | null | undefined> {
  const spelled = caseOf(view, "spelled, nameless");
  return {
    label: caseOf(view, "author: nameless").querySelector("[data-label]")?.textContent,
    mentionTitle: spelled.querySelector("[data-mention-title]")?.textContent,
    sessionText: spelled.querySelector("[data-session-text]")?.textContent,
  };
}

/** The sentences built of the session nothing names, as `view` draws them, each up to its first
 *  comma: the Unsubscribe dialog's question, opened by its control, and each route marker's words
 *  for a screen reader (`sr-only`). */
async function namelessSentences(view: RenderResult): Promise<(string | undefined)[]> {
  const subscribed = within(caseOf(view, "subscribed, nameless"));
  await userEvent.setup().click(subscribed.getByRole("button", { name: "Unsubscribe" }));
  const dialog = await subscribed.findByRole("dialog", { name: "Unsubscribe" });
  return [
    dialog.querySelector("p"),
    ...caseOf(view, "routes, nameless").querySelectorAll(".sr-only"),
  ].map((element) => element?.textContent?.split(",")[0]);
}

// Inside `NoTooltips`, an author is named by a title - the agent list's, else the one its write
// was stamped with - else the page's word for an agent, and never by the short id that tells no
// two sessions apart; a person's act made through an agent names the agent by what it is. Each
// sentence a reader takes beside a drawn name there (the Unsubscribe dialog's question, a route
// marker's words for a screen reader) names a session as every form of `AgentName` does. Text
// that names a session rather than says what is drawn - `label`, `sessionText`, and the mention a
// sent message keeps - stays `main`'s on both surfaces, since the page's word names nobody.
// Outside, `author` names an actor as `label` does, and those sentences keep `main`'s short id.
test("author names a session by its title and never by its short id", async () => {
  // The page's words for an agent nothing names, for no actor, and for an act made through an
  // agent, as the Verification document reads them.
  expect([
    CONTROL_LABELS.unnamed_author,
    CONTROL_LABELS.unknown_author,
    `, acting through ${AUTHOR_KIND_WORDS.agent}`,
  ]).toEqual(["An agent", "Author unknown", ", acting through an agent"]);
  const throughAgent: Actor = { act: { session: LIVE_SESSION }, id: "alice", kind: "user" };
  const actors: readonly (readonly [string, Actor | undefined])[] = [
    ["listed", { id: LIVE_SESSION, kind: "session" }],
    ["stamped", { id: GONE_SESSION, kind: "session", origin: { session_title: "Old planner" } }],
    ["nameless", { id: NAMELESS_SESSION, kind: "session" }],
    ["through an agent", throughAgent],
    ["no actor", undefined],
  ];
  const node = (
    <>
      <div data-case="actor, listed">
        <AgentName actor={{ id: LIVE_SESSION, kind: "session" }} author />
      </div>
      <div data-case="id, listed">
        <AgentName author sessionId={LIVE_SESSION} storedTitle={undefined} />
      </div>
      <div data-case="actor, stamped">
        <AgentName
          actor={{ id: GONE_SESSION, kind: "session", origin: { session_title: "Old planner" } }}
          author
        />
      </div>
      <div data-case="id, stamped">
        <AgentName author sessionId={GONE_SESSION} storedTitle="Old planner" />
      </div>
      <div data-case="actor, nameless">
        <AgentName actor={{ id: NAMELESS_SESSION, kind: "session" }} author />
      </div>
      <div data-case="id, nameless">
        <AgentName author sessionId={NAMELESS_SESSION} storedTitle={undefined} />
      </div>
      <div data-case="through an agent">
        <AgentName actor={throughAgent} author />
      </div>
      <div data-case="nameless, not an author">
        <AgentName actor={{ id: NAMELESS_SESSION, kind: "session" }} />
      </div>
      <div data-case="subscribed, nameless">
        <SubscribedAgents
          onUnsubscribe={() => undefined}
          ownerLabel="CORE-1"
          subscribers={[
            {
              last_seen: Date.now(),
              live: true,
              removable: true,
              session_id: NAMELESS_SESSION,
              title: "",
              topics: ["notifications.dispatch.issue.CORE-1.>"],
              via: "notifications.dispatch.issue.CORE-1.>",
            },
          ]}
        />
      </div>
      <div data-case="routes, nameless">
        <UnresponsiveRouteMarker
          issue={{
            route: "role:reviewer",
            route_holder: NAMELESS_SESSION,
            route_status: "holder_unresponsive",
            route_status_reason: null,
          }}
        />
        <UnreachableRouteMarker
          issue={{
            route: `session:${NAMELESS_SESSION}`,
            route_holder: null,
            route_status: "no_holder",
            route_status_reason: null,
          }}
        />
      </div>
      <AuthorProbe actors={actors} />
      <SpelledProbe />
    </>
  );

  const inside = draw(node, "inside");
  try {
    await waitFor(() =>
      expect(inside.container.querySelector(`[data-agent-state="running"]`)).not.toBeNull()
    );
    await settleReads();
    const named = (name: string) => caseOf(inside, name).textContent;
    const authored = (name: string) =>
      caseOf(inside, `author: ${name}`).querySelector("[data-author]")?.textContent;
    expect(named("actor, listed")).toBe("Implementer");
    expect(named("id, listed")).toBe("Implementer");
    expect(named("actor, stamped")).toBe("Old planner");
    expect(named("id, stamped")).toBe("Old planner");
    expect(named("actor, nameless")).toBe(CONTROL_LABELS.unnamed_author);
    expect(named("id, nameless")).toBe(CONTROL_LABELS.unnamed_author);
    expect(named("through an agent")).toBe(`alice, acting through ${AUTHOR_KIND_WORDS.agent}`);
    // Without `author` the same session reads the same: inside, every form of `AgentName` names
    // a session nothing names by the page's word.
    expect(named("nameless, not an author")).toBe(CONTROL_LABELS.unnamed_author);

    expect(authored("listed")).toBe("Implementer");
    expect(authored("stamped")).toBe("Old planner");
    expect(authored("nameless")).toBe(CONTROL_LABELS.unnamed_author);
    expect(authored("through an agent")).toBe(`alice, acting through ${AUTHOR_KIND_WORDS.agent}`);
    expect(authored("no actor")).toBe(CONTROL_LABELS.unknown_author);
    // Every sentence built of a session's drawn name says it as `AgentName` draws it, so the
    // Unsubscribe dialog and a route marker's words for a screen reader name no short id.
    expect(await namelessSentences(inside)).toEqual([
      `Unsubscribe ${CONTROL_LABELS.unnamed_author} from CORE-1? They will be told.`,
      `. ${CONTROL_LABELS.unnamed_author} has missed its heartbeats without ending`,
      `. ${CONTROL_LABELS.unnamed_author} is not running right now`,
    ]);
    for (const name of ["subscribed, nameless", "routes, nameless"]) {
      expect(caseOf(inside, name).textContent).not.toContain("session:");
    }
    // The text that names the session keeps `main`'s short id inside too: a mention composed
    // here stores `@session <id>`, never the page's word, which would name nobody.
    expect(spelledNames(inside)).toEqual({
      label: "session:01234567…",
      mentionTitle: "session:01234567…",
      sessionText: "session:01234567…",
    });
  } finally {
    undraw(inside);
  }

  const outside = draw(node, "outside");
  try {
    await waitFor(() =>
      expect(outside.container.querySelector(`[data-agent-state="running"]`)).not.toBeNull()
    );
    await settleReads();
    for (const [name, actor] of actors) {
      const row = caseOf(outside, `author: ${name}`);
      const author = row.querySelector("[data-author]")?.textContent;
      if (actor === undefined) {
        expect(author).toBe("");
      } else {
        expect(author).toBe(row.querySelector("[data-label]")?.textContent ?? "");
        expect(author).not.toBe("");
      }
    }
    // Outside, `main`'s short id names the session nothing names, in `label`, `sessionText`, the
    // mention's title and every sentence.
    expect(spelledNames(outside)).toEqual({
      label: "session:01234567…",
      mentionTitle: "session:01234567…",
      sessionText: "session:01234567…",
    });
    expect(await namelessSentences(outside)).toEqual([
      "Unsubscribe session:01234567… from CORE-1? They will be told.",
      ". session:01234567… has missed its heartbeats without ending",
      ". session:01234567… is not running right now",
    ]);
  } finally {
    undraw(outside);
  }
});

// The components line reads the architecture to name a component by its title only inside
// `NoTooltips`, in a row of Details; everywhere else an explicit set names its ids, as on `main`,
// and reads it only once the picker opens.
test("outside NoTooltips an explicit component set makes no architecture read", async () => {
  const reads = async (inRow: boolean, surface: Surface) => {
    stubs.getArchitecture.mockClear();
    const view = draw(
      <IssueComponentsLine
        inRow={inRow}
        issue={componentsIssue(explicitComponents(["dispatch-server"]))}
      />,
      surface
    );
    try {
      await settleReads();
      // The line is drawn, so a count of no reads is the line's and not an empty mount's.
      expect(within(view.container).getByTestId("issue-components")).toBeInTheDocument();
      return stubs.getArchitecture.mock.calls.length;
    } finally {
      undraw(view);
    }
  };

  expect(await reads(false, "outside")).toBe(0);
  expect(await reads(true, "outside")).toBe(0);
  expect(await reads(false, "inside")).toBe(0);
  expect(await reads(true, "inside")).toBe(1);
});

// At its defaults each shared control draws its recorded classes: `main`'s, or, where a layout
// fix changed a control (each such entry says so), the class that fix draws. Each string
// below is that class, its theme's constants written out from `theme/classes.ts`, for every class
// a shared control builds from a template of its own, and `null` where the element has no class.
// The reason box of Request changes and the answer box of an ask grow with their text
// (`growingField`) on both sides of `NoTooltips`, so that a reason Dispatch wrote after it refused
// an approval for the form of The Spec shows whole. Below `xl` with a coarse pointer, each is
// at least two lines tall, where the touch floor and `field-sizing: content` would otherwise
// draw an empty box one line tall.
test("the default shapes keep their recorded class strings", async () => {
  const want: Record<string, string | null> = {
    "approvalPillClassName approved":
      "inline-flex min-w-0 items-center rounded-full border px-2 py-1 text-center text-xs font-medium [overflow-wrap:anywhere] border-success text-success",
    "approvalPillClassName awaiting":
      "inline-flex min-w-0 items-center rounded-full border px-2 py-1 text-center text-xs font-medium [overflow-wrap:anywhere] border-warning-line text-warning-ink",
    "approvalPillClassName changes_requested":
      "inline-flex min-w-0 items-center rounded-full border px-2 py-1 text-center text-xs font-medium [overflow-wrap:anywhere] border-danger text-danger",
    "approvalPillClassName draft":
      "inline-flex min-w-0 items-center rounded-full border px-2 py-1 text-center text-xs font-medium [overflow-wrap:anywhere] border-dashed border-line-strong text-ink-secondary",
    "approvalPillClassName stale":
      "inline-flex min-w-0 items-center rounded-full border px-2 py-1 text-center text-xs font-medium [overflow-wrap:anywhere] border-warning-line text-warning-ink",
    badgeSelectWrapper:
      "relative inline-flex min-h-11 shrink-0 items-center rounded-sm md:min-h-8 has-focus-visible:ring-2 has-focus-visible:ring-focus",

    "ApprovalSteps list's host": "flex w-full min-w-0 flex-col gap-2",
    "ApprovalSteps list": "flex w-full min-w-0 flex-wrap items-center gap-x-4 gap-y-2",
    // `main`'s features/issue/ApprovalSteps.tsx: a step's `<li>`.
    "ApprovalSteps entry": "flex min-w-0 flex-wrap items-center gap-2",
    "ApprovalSteps step name": "text-xs font-medium text-ink-muted",
    "ApprovalSteps chip":
      "inline-flex min-w-0 items-center rounded-full border px-2 py-1 text-center text-xs font-medium [overflow-wrap:anywhere] border-warning-line text-warning-ink",
    "ApprovalSteps Not requested":
      "inline-flex min-w-0 items-center rounded-full border px-2 py-1 text-center text-xs font-medium [overflow-wrap:anywhere] border-dashed border-line-strong text-ink-secondary",
    "ApprovalSteps Approve":
      "min-h-11 rounded-lg px-3 py-2 text-sm font-medium md:min-h-8 md:py-1 bg-primary text-on-accent not-refused:hover:bg-primary-hover refused:cursor-not-allowed refused:bg-line-strong refused:text-ink-secondary",
    // The header's second action in `secondaryButton`'s look, as the
    // `RefusableButton` it was drew it.
    "ApprovalSteps Request changes":
      "min-h-11 rounded-lg border px-3 py-2 text-sm font-medium border-line-strong text-ink-secondary not-refused:hover:border-accent refused:text-ink-disabled md:min-h-8 md:py-1",
    "ApprovalSteps reason": "min-w-0 text-xs [overflow-wrap:anywhere] text-ink-secondary",

    // `main`'s features/doc/ApprovalChip.tsx: the Reviews dialog's backdrop, its box, its heading,
    // Close, the line it says while the reviews load, once their read failed and with none yet,
    // and a review with its reason.
    "ApprovalChip reviews backdrop": "fixed inset-0 z-40 bg-backdrop/40",
    "ApprovalChip reviews dialog":
      "pointer-events-auto w-full max-w-md space-y-3 rounded-lg border p-4 shadow-xl border-line bg-surface",
    "ApprovalChip reviews heading": "text-sm font-semibold text-ink-secondary",
    "ApprovalChip reviews Close": "text-sm font-medium text-ink-muted",
    "ApprovalChip reviews loading": "text-sm text-ink-muted",
    "ApprovalChip reviews unread": "text-sm text-danger",
    "ApprovalChip no reviews": "text-sm text-ink-muted",
    "ApprovalChip review": "text-sm font-medium text-ink-primary",
    "ApprovalChip review's reason": "mt-1 text-sm text-ink-secondary",
    // The Request changes dialog of features/doc/ApprovalChip.tsx: its backdrop, its box, its
    // heading, its label, the reason box, a refused request's line, Cancel and its Request changes.
    // `growingField` keeps the reason box at least two lines tall below `xl` with a coarse pointer.
    "ApprovalChip request backdrop": "fixed inset-0 z-40 bg-backdrop/40",
    "ApprovalChip request dialog":
      "pointer-events-auto w-full max-w-sm space-y-3 rounded-lg border p-4 shadow-xl border-line bg-surface",
    "ApprovalChip request heading": "text-sm font-semibold text-ink-secondary",
    // The reason box is the shared field (features/conversation/MentionField.tsx), which draws
    // the label around the box, then its own classes and the dialog's text size.
    "ApprovalChip request label": "block text-sm font-medium text-ink-secondary",
    "ApprovalChip request reason box":
      "mt-1 block w-full rounded-lg border px-3 py-2 font-normal outline-none min-h-24 border-line-strong bg-surface-recessed focus:border-focus text-ink-primary text-sm field-sizing-content max-h-[50vh] touch-floor:min-h-[calc(2lh+1rem+2px)]!",
    "ApprovalChip request refused": "text-sm text-danger",
    "ApprovalChip request Cancel":
      "rounded-lg border px-3 py-1.5 text-sm font-medium border-line-strong text-ink-secondary not-refused:hover:border-accent",
    // A `RefusableButton` in its primary look.
    "ApprovalChip request Request changes":
      "rounded-lg px-3 py-2 text-sm font-semibold bg-primary text-on-accent not-refused:hover:bg-primary-hover refused:cursor-not-allowed refused:bg-line-strong refused:text-ink-secondary ",

    "AssigneeControl wrapper":
      "relative inline-flex min-h-11 shrink-0 items-center rounded-sm md:min-h-8 has-focus-visible:ring-2 has-focus-visible:ring-focus ",
    "AssigneeControl badge, assigned":
      "inline-flex items-center rounded-sm px-1.5 py-0.5 text-xs font-semibold bg-badge-info text-badge-info-ink",
    "AssigneeControl badge, unassigned":
      "inline-flex items-center rounded-sm px-1.5 py-0.5 text-xs font-semibold bg-surface-muted text-ink-secondary",
    "PriorityControl wrapper":
      "relative inline-flex min-h-11 shrink-0 items-center rounded-sm md:min-h-8 has-focus-visible:ring-2 has-focus-visible:ring-focus ",
    "PriorityControl badge, P0":
      "inline-flex items-center rounded-sm px-1.5 py-0.5 text-xs font-semibold bg-badge-danger text-badge-danger-ink",
    "PriorityControl badge, P1":
      "inline-flex items-center rounded-sm px-1.5 py-0.5 text-xs font-semibold bg-badge-warning text-warning-ink",
    "PriorityControl badge, none":
      "inline-flex items-center rounded-sm px-1.5 py-0.5 text-xs font-semibold bg-surface-muted text-ink-secondary",

    // features/issue/ClaimChip.tsx outside `NoTooltips` as INFRA-5200 draws it: the pill in the
    // shape that wraps, its Holder group holding its line, where the name ellipsizes, and its
    // Since group, whose parts - the dots, the age, "not running", an unresponsive holder's
    // words - move to the next line whole, so a board card or a table's cell cuts none of them.
    "ClaimChip, held":
      "inline-flex min-w-0 max-w-full flex-wrap items-center rounded-full px-2 py-1 text-xs font-medium [overflow-wrap:anywhere] bg-surface-muted-strong text-ink-secondary min-w-0 max-w-full gap-1",
    "ClaimChip holder group": "inline-flex min-w-0 max-w-full items-center gap-1 whitespace-nowrap",
    "ClaimChip holder": "min-w-0 [overflow-wrap:anywhere] min-w-0 truncate",
    "ClaimChip since group": "inline-flex min-w-0 max-w-full flex-wrap items-center gap-1",
    "ClaimChip dot": "min-w-0 [overflow-wrap:anywhere]",
    "ClaimChip age": "min-w-0 [overflow-wrap:anywhere]",
    "ClaimChip, lapsed":
      "inline-flex min-w-0 max-w-full flex-wrap items-center rounded-full px-2 py-1 text-xs font-medium [overflow-wrap:anywhere] bg-surface-muted text-ink-muted-strong min-w-0 max-w-full gap-1",
    "ClaimChip not running": "min-w-0 [overflow-wrap:anywhere]",
    "ClaimChip lapsed dot": "min-w-0 [overflow-wrap:anywhere]",
    "ClaimChip unresponsive dot": "min-w-0 [overflow-wrap:anywhere]",
    "ClaimChip unresponsive": "min-w-0 [overflow-wrap:anywhere]",

    // features/issue/RepoControl.tsx as today's issue header's Details draws it (INFRA-5200): the
    // line as wide as its row, wrapping so a refusal moves whole under the box (c-review F3), the
    // box's wrapper as wide as its row up to 28 rem with the box filling it, so the clear control
    // laid over the wrapper's right end stays on the box, the box holding the issue's own
    // repository and the box of an inherited one, the clear control, the box's description and
    // the refusal of a value that is not owner/name.
    "RepoControl line":
      "flex w-full min-w-0 flex-wrap items-center gap-2 text-sm text-ink-secondary",
    // The shared list wraps the badge in a trigger and puts the clear action inside the list
    // as Inherit. The trigger has a separate description.
    "RepoControl wrapper":
      "relative inline-flex min-h-11 min-w-0 max-w-full items-center rounded-sm md:min-h-8 has-focus-visible:ring-2 has-focus-visible:ring-focus ",
    "RepoControl box, its own":
      "flex cursor-pointer items-center self-stretch rounded-sm outline-none disabled:cursor-not-allowed md:max-xl:-my-1.5 min-w-0 max-w-full",
    "RepoControl box, inherited":
      "flex cursor-pointer items-center self-stretch rounded-sm outline-none disabled:cursor-not-allowed md:max-xl:-my-1.5 min-w-0 max-w-full",
    "RepoControl clear": null,
    "RepoControl description": "sr-only",
    "RepoControl refusal": "border-t px-3 py-2 text-sm border-line text-danger",

    // features/issue/IssueComponentsLine.tsx as today's Details draws it: a line that wraps, and
    // chips and words that break inside themselves.
    "IssueComponentsLine line":
      "flex min-w-0 flex-wrap items-center gap-2 text-sm text-ink-secondary",
    "IssueComponentsLine chip":
      "inline-flex min-w-0 [overflow-wrap:anywhere] items-center rounded-full px-2 py-0.5 text-xs font-medium bg-badge-info text-badge-info-ink",
    "IssueComponentsLine retired chip":
      "inline-flex min-w-0 [overflow-wrap:anywhere] items-center rounded-full px-2 py-0.5 text-xs font-medium bg-badge-warning text-warning-ink",
    "IssueComponentsLine inherited from": "min-w-0 [overflow-wrap:anywhere] text-xs text-ink-muted",
    "IssueComponentsLine inherited link":
      "dispatch-inline-link underline text-link hover:text-link-hover",
    "IssueComponentsLine not attached": "text-ink-muted",
    // `main`'s features/issue/IssueComponentsLine.tsx: a none attachment with its reason, and a
    // refused save's line.
    "IssueComponentsLine none": "text-ink-muted",
    "IssueComponentsLine refusal": "max-w-full [overflow-wrap:anywhere] text-xs text-danger",

    "IssueLabels line": "relative mt-2 flex flex-wrap items-center gap-2",
    "IssueLabels rail line": "relative flex min-w-0 flex-wrap items-center gap-1",
    "IssueLabels chip":
      "inline-flex min-h-11 max-w-full items-center rounded-full px-3 py-1 text-xs font-medium [overflow-wrap:anywhere] sm:min-h-7 sm:px-2 bg-surface-muted-strong text-ink-secondary",
    "IssueLabels trigger":
      "min-h-11 shrink-0 rounded-lg border px-3 py-1 text-xs font-medium whitespace-nowrap sm:min-h-7 sm:px-2 border-line-strong text-ink-secondary not-refused:hover:border-accent refused:text-ink-disabled",

    // features/priorities/IssuePriorityLine.tsx, outside `NoTooltips`: the line as the value of
    // the Advances row of today's issue header's Details (INFRA-5200), each priority's link and
    // the chip it holds (`PriorityChip.tsx`), an inherited one's, the picker's trigger, a hit area
    // that draws nothing, and the "+" it draws, a square as tall as the chips, bordered as the
    // labels' trigger is and lit and dimmed by the trigger's state (`group`); then the refusal of
    // the priorities' read and that of a save, which wrap within the line, as the row wraps. On a
    // phone the link is the chip's width with its 44 px target drawn round it.
    "IssuePriorityLine line": "flex max-w-full flex-wrap items-center gap-1 max-md:gap-x-3",
    "IssuePriorityLine link":
      "group inline-flex shrink-0 items-center max-md:relative max-md:min-w-0! max-md:after:absolute max-md:after:inset-y-0 max-md:after:left-1/2 max-md:after:w-11 max-md:after:-translate-x-1/2",
    "IssuePriorityLine chip":
      "rounded-sm border px-1.5 py-0.5 text-xs font-semibold tabular-nums whitespace-nowrap group-hover:underline border-transparent bg-badge-info text-badge-info-ink",
    "IssuePriorityLine inherited chip":
      "rounded-sm border px-1.5 py-0.5 text-xs font-semibold tabular-nums whitespace-nowrap group-hover:underline border-dashed border-line-strong text-ink-muted",
    "IssuePriorityLine trigger":
      "group inline-flex min-h-11 min-w-11 shrink-0 items-center justify-center rounded-lg outline-none focus-visible:ring-2 max-md:relative max-md:[[data-layout-group=advances]:has(>a:last-child)+&]:-ml-3 max-md:[[data-layout-group=advances]:has(>a:last-child)+&]:justify-start max-md:[[data-layout-group=advances]:has(>a:last-child)+&]:pl-2 md:min-h-8 md:min-w-8 focus-visible:ring-focus",
    "IssuePriorityLine trigger square":
      "inline-flex size-5.5 items-center justify-center rounded-lg border text-xs leading-none font-medium border-line-strong text-ink-secondary group-not-refused:group-hover:border-accent group-refused:text-ink-disabled",
    "IssuePriorityLine priorities unread":
      "max-w-full [overflow-wrap:anywhere] text-xs text-danger",
    "IssuePriorityLine not saved": "max-w-full [overflow-wrap:anywhere] text-xs text-danger",

    "AgentName link":
      "rounded outline-none focus-visible:ring-2 focus-visible:ring-focus text-link hover:text-link-hover",
    "AgentName inline link":
      "rounded outline-none focus-visible:ring-2 focus-visible:ring-focus text-link hover:text-link-hover dispatch-inline-link underline",
    "AgentName live link":
      "ml-1 px-1 rounded outline-none focus-visible:ring-2 focus-visible:ring-focus text-link hover:text-link-hover",
    "AgentName mark, running":
      "mr-1 inline-block h-2 w-2 shrink-0 rounded-full align-middle bg-dot-success",
    "AgentName mark, unresponsive":
      "mr-1 inline-block h-2 w-2 shrink-0 rounded-full align-middle border-2 border-solid border-dot-warning",
    "AgentName mark, not running":
      "mr-1 inline-block h-2 w-2 shrink-0 rounded-full align-middle border-2 border-solid border-ink-disabled",
    "AgentName mark, unknown":
      "mr-1 inline-block h-2 w-2 shrink-0 rounded-full align-middle border border-dashed border-dot-unknown",
    AgentUnresponsiveNote: "shrink-0 text-xs text-warning-ink",

    RouteReachUnknownMarker: "text-xs text-ink-muted",
    UnresponsiveRouteMarker:
      "inline-flex min-w-0 max-w-full items-center gap-1 text-xs text-ink-muted",
    UnreachableRouteMarker:
      "inline-flex min-w-0 max-w-full items-center gap-1 rounded-full border px-2 py-0.5 text-xs font-semibold border-callout-warning-line bg-callout-warning text-callout-warning-title",

    "GitHubLink link":
      "inline-flex max-w-full items-center gap-2 text-sm underline text-link hover:text-link-hover",
    "GitHubLink state":
      "shrink-0 rounded-full px-2 py-0.5 text-xs bg-surface-muted text-ink-secondary",
    // `main`'s features/issue/GitHubLink.tsx: a pull request's state chip, merged, and its
    // checks chip.
    "GitHubLink state, merged":
      "shrink-0 rounded-full px-2 py-0.5 text-xs bg-surface-muted text-ink-secondary",
    "GitHubLink checks":
      "shrink-0 rounded-full px-2 py-0.5 text-xs bg-surface-muted text-ink-secondary",

    "SubscribedAgents heading": "text-sm font-semibold text-ink-secondary",

    Pill: "inline-flex shrink-0 items-center rounded-full px-2 py-1 text-xs font-medium whitespace-nowrap bg-surface-muted text-ink-muted-strong ",
    "LabelPill, selected":
      "inline-flex shrink-0 items-center rounded-full px-2 py-1 text-xs font-medium whitespace-nowrap bg-surface-muted-strong text-ink-secondary ",
    StatusPill:
      "inline-flex shrink-0 items-center rounded-full px-2 py-1 text-xs font-medium whitespace-nowrap bg-surface-muted text-status-pill-ink gap-1.5 font-semibold tracking-wide uppercase",
    "StatusPill dot": "size-1.5 rounded-full bg-ink-muted",

    // Both boxes from `components/copy-button-classes.ts`: the same
    // tokens as `main`'s, `shrink-0` written after the base box both forms share.
    "CopyButton, icon":
      "inline-flex min-h-11 items-center rounded-lg md:min-h-8 min-w-11 shrink-0 justify-center md:min-w-8 text-link hover:text-link-hover ",
    "CopyButton, labelled":
      "inline-flex min-h-11 items-center rounded-lg md:min-h-8 shrink-0 max-w-full gap-1 px-1 font-mono text-xs font-medium select-text text-link hover:text-link-hover ",
    "CopyButton copied": "ml-1 text-xs font-medium text-success",
    "CopyButton failed": "ml-1 text-xs font-medium text-danger",
    // `main`'s components/CopyButton.tsx: the `<code>` a failed copy prints the value in.
    "CopyButton failed value": "select-all font-mono",

    "PinButton, pinned":
      "flex min-h-11 min-w-11 shrink-0 items-center justify-center rounded-lg disabled:cursor-not-allowed disabled:opacity-50 md:min-h-8 md:min-w-8 bg-primary text-on-accent not-refused:hover:bg-primary-hover ",
    "PinButton, unpinned":
      "flex min-h-11 min-w-11 shrink-0 items-center justify-center rounded-lg disabled:cursor-not-allowed disabled:opacity-50 md:min-h-8 md:min-w-8 border-line-strong text-ink-secondary not-refused:hover:border-accent ",
    "PinButton, quiet":
      "flex min-h-11 min-w-11 shrink-0 items-center justify-center rounded-lg disabled:cursor-not-allowed disabled:opacity-50  text-ink-muted hover:text-ink-secondary ",

    "RefusableButton primary":
      "rounded-lg px-3 py-2 text-sm font-semibold bg-primary text-on-accent not-refused:hover:bg-primary-hover refused:cursor-not-allowed refused:bg-line-strong refused:text-ink-secondary ",
    "RefusableButton secondary-compact":
      "min-h-11 shrink-0 rounded-lg border px-3 py-1 text-xs font-medium whitespace-nowrap sm:min-h-7 sm:px-2 border-line-strong text-ink-secondary not-refused:hover:border-accent refused:text-ink-disabled ",

    "ConnectionDot connected": "h-2.5 w-2.5 rounded-full bg-dot-success",
    "ConnectionDot connecting": "h-2.5 w-2.5 rounded-full bg-dot-warning",
    "ConnectionDot failed": "h-2.5 w-2.5 rounded-full bg-dot-danger",
    "ConnectionDot offline": "h-2.5 w-2.5 rounded-full bg-dot-unknown",
    "ConnectionDot notice": "text-xs text-ink-muted",

    // The default is now the shared list's, from #3729: the trigger's padding comes from its
    // size, and the panel takes its layer from `AnchoredPanel` rather than `z-50`.
    "MultiSelect trigger":
      "rounded-lg border text-sm font-semibold min-h-11 px-3 py-2 border-line bg-surface-muted text-ink-secondary",
    "MultiSelect panel":
      "max-h-72 w-64 max-w-[calc(100vw-1rem)] overflow-auto rounded-lg border shadow-lg border-line bg-surface border-line",
    "MultiSelect search's host": "sticky top-0 border-b p-2 border-line bg-surface",
    "MultiSelect search":
      "block min-h-11 w-full rounded-lg px-3 py-2 text-sm outline-none border-line-strong bg-surface-recessed focus:border-focus",
    "MultiSelect row, active":
      "flex min-h-11 w-full items-center gap-2 border-b px-3 py-2 text-left text-sm last:border-b-0 text-ink-secondary hover:border-accent-soft bg-callout-info border-accent",
    "MultiSelect row":
      "flex min-h-11 w-full items-center gap-2 border-b px-3 py-2 text-left text-sm last:border-b-0 text-ink-secondary hover:border-accent-soft border-line",
    "MultiSelect checkbox":
      "grid size-4 shrink-0 place-items-center rounded border text-xs leading-none border-line-strong",
    "MultiSelect option label": "truncate min-w-0 flex-1",
    "MultiSelect option detail": "shrink-0 text-xs tabular-nums text-ink-muted",
    "MultiSelect empty": "px-3 py-2 text-sm text-ink-muted",
    "MultiSelect refusal": "border-t px-3 py-2 text-sm border-line text-danger",
    "MultiSelect clear's host": "sticky bottom-0 border-t p-2 border-line bg-surface",
    "MultiSelect clear":
      "min-h-11 w-full rounded-lg px-3 py-2 text-sm font-medium bg-surface-muted text-ink-secondary",

    // `main`'s features/doc/ProofDocument.tsx: the open-decisions `<nav>`.
    "ProofDocument open decisions navigator": "flex min-h-11 items-center gap-2 md:h-7 md:min-h-0",
    "ProofDocument open decisions":
      "inline-flex h-6 shrink-0 items-center rounded-full px-2 text-xs font-semibold bg-badge-info text-badge-info-ink",
    "ProofDocument open decision link":
      "block min-w-0 max-w-[90ch] truncate text-sm font-medium underline text-link hover:text-link-hover",
    "ProofDocument Next open decision":
      "ml-auto flex min-h-11 min-w-11 items-center justify-center rounded-full md:min-h-7 md:min-w-7 border-line-strong not-refused:hover:border-accent text-ink-secondary",
    // The count mark centres its number itself because below `xl` with a coarse pointer the
    // unlayered touch floor applies `inline-flex` without `justify-content`.
    "ProofDocument block references":
      "pointer-events-auto absolute right-0 flex min-h-11 min-w-11 items-center justify-center rounded-full text-xs font-semibold bg-badge-info text-badge-info-ink",
    // `main`'s features/doc/ProofDocument.tsx: the line naming what changed since the reader's
    // last read.
    "ProofDocument read line": "text-sm text-ink-secondary",
    "ProofDocument repair refusal": "text-danger",
    "ProofDocument rebuild refusal": "text-danger",
    "ProofDocument Rebuild":
      "min-h-11 rounded-lg border px-3 py-2 text-sm font-medium border-line-strong text-ink-secondary not-refused:hover:border-accent",
    "ProofDocument rebuild failure": "text-danger",
    "ProofDocument load failure": "text-danger",

    // The ask card draws no urgency label, so no room above the card for one.
    "AskCard card":
      "relative rounded-xl border-l-4 shadow-sm px-4 pt-4 pb-4 border-line bg-surface border-l-dot-danger",
    // The ask body's row (dispatch://INFRA-5702/spec#b-r-ask-body, root R34): the bullet, the
    // kind with the asker and the time, and the turn on its own line under the words. The
    // question's words and the first line's end are read by their type and colour where the card
    // is drawn below: the first line stands above the words at every width, which the browser
    // row reads (`expectRow` in `e2e/ask-body-today.e2e.ts`).
    "AskCard bullet": "block size-[7px] rounded-full bg-page-question",
    "AskCard kind": "shrink-0 font-semibold text-page-question",
    "AskCard turn line":
      "mt-1.5 flex min-w-0 items-center gap-x-1.5 text-xs whitespace-nowrap text-ink-muted",
    "AskCard turn": "shrink-0 font-semibold text-ink-secondary",
    // The turn an agent holds.
    "AskCard turn, an agent's": "min-w-0 truncate font-semibold text-ink-secondary",
    "AskCard asker": "flex min-w-0 items-center gap-1 text-ink-muted hover:text-ink-secondary",
    // `main`'s features/inbox/AskCard.tsx: the asker's `AgentName`, its class after `main`'s
    // `AGENT_SPAN_CLASS` (features/refs/SessionName.tsx), as tall as the copy control's box
    // (`--copy-box`) so its name stands on the baseline of the kind and the label beside it.
    "AskCard asker's name":
      "min-w-0 [overflow-wrap:anywhere] flex min-h-(--copy-box) min-w-0 items-center whitespace-pre",
    // The span of the turn line that says who handed the question on (no Asked-of label).
    "AskCard handed on": "shrink-0",
    // The answer box is the shared field (features/conversation/MentionField.tsx): the label
    // around the box, whose name is its `aria-label` while it draws no words, then the box with
    // the field's own classes and the card's weight. `growingField` gives the box a two-line
    // minimum below `xl` with a coarse pointer.
    "AskCard answer label": "block text-sm font-medium text-ink-secondary",
    "AskCard answer box":
      "mt-1 block w-full rounded-lg border px-3 py-2 font-normal outline-none min-h-24 border-line-strong bg-surface-recessed focus:border-focus text-ink-primary font-normal field-sizing-content max-h-[50vh] touch-floor:min-h-[calc(2lh+1rem+2px)]!",
    // components/SplitButton.tsx: the split button's action while nothing is picked, and the
    // Ask back item of the menu its chevron opens.
    "AskCard Answer":
      "min-h-[42px] rounded-l-[7px] pr-3.5 pl-4 text-sm font-semibold refused:cursor-not-allowed refused:text-split-action-refused-ink",
    "AskCard Ask back":
      "group flex min-h-11 w-full items-center justify-between gap-6 rounded-md px-2.5 text-left text-sm outline-none sm:min-h-9 text-ink-secondary not-refused:hover:bg-surface-muted focus-visible:bg-surface-muted refused:cursor-default refused:text-ink-disabled",
    "AskCard Ask back instead":
      "min-h-11 rounded-lg px-3 py-2 text-sm font-semibold bg-primary text-on-accent not-refused:hover:bg-primary-hover refused:cursor-not-allowed refused:bg-line-strong refused:text-ink-secondary",
    "AskCard Answer with it anyway":
      "min-h-11 rounded-lg border px-3 py-2 text-sm font-medium border-line-strong text-ink-secondary not-refused:hover:border-accent refused:text-ink-disabled ",
    "AskCard compact card":
      "relative rounded-xl border-l-4 shadow-sm px-3 pt-3 pb-3 border-line bg-surface border-l-dot-warning",
    "AskCard approval document": "mt-1 text-sm text-link hover:text-link-hover",
    "AskCard reason label": "block text-sm font-medium text-ink-secondary",
    "AskCard submit hint": "text-xs text-ink-muted",
    // `main`'s features/inbox/UnsentText.tsx, as AskCard draws it: the unsent answer's box, its
    // note and its words.
    "AskCard unsent answer": "rounded-xl border p-3 border-line mt-3",
    "AskCard unsent answer note": "text-xs text-ink-muted",
    "AskCard unsent answer words": "mt-1 text-sm whitespace-pre-wrap text-ink-primary",
    // `main`'s features/inbox/UnsentText.tsx as UnsentReply draws it with no `className`.
    "AskThread unsent reply": "rounded-xl border p-3 border-line ",
    "AskThread unsent reply note": "text-xs text-ink-muted",
    "AskThread unsent reply words": "mt-1 text-sm whitespace-pre-wrap text-ink-primary",
    // `main`'s features/inbox/AskCard.tsx: a decision question's "Open in document" line, the
    // warning that the question changed under the reader, and Cancel while an answer is changed.
    "AskCard block link": "mt-2 text-sm text-link hover:text-link-hover",
    "AskCard question changed": "mt-3 text-sm font-medium text-warning-ink",
    "AskCard Cancel, changing an answer":
      "min-h-11 rounded-lg border px-3 py-2 text-sm font-medium border-line-strong text-ink-secondary not-refused:hover:border-accent refused:text-ink-disabled",
    // The ask card's children a press draws, as each draws today:
    // features/inbox/RewriteBadge.tsx's pill in each state, and the button around a pressable
    // one; components/PeoplePicker.tsx's panel, box and people; and
    // features/inbox/DefinePopover.tsx's popover, meaning, link and the asking agent's answer.
    "RewriteBadge Rewriting":
      "inline-flex shrink-0 items-center rounded-full border px-2 py-px text-xs leading-4 font-medium whitespace-nowrap animate-pulse border-transparent bg-surface-muted text-ink-secondary",
    "RewriteBadge Rewritten":
      "inline-flex shrink-0 items-center rounded-full border px-2 py-px text-xs leading-4 font-medium whitespace-nowrap group-focus-visible:ring-2 group-focus-visible:ring-focus border-badge-info-edge bg-badge-info text-badge-info-ink hover:bg-badge-info-hover",
    "RewriteBadge Original":
      "inline-flex shrink-0 items-center rounded-full border px-2 py-px text-xs leading-4 font-medium whitespace-nowrap group-focus-visible:ring-2 group-focus-visible:ring-focus border border-badge-info-outline text-badge-info-ink hover:bg-callout-info",
    "RewriteBadge Rewrite failed":
      "inline-flex shrink-0 items-center rounded-full border px-2 py-px text-xs leading-4 font-medium whitespace-nowrap group-focus-visible:ring-2 group-focus-visible:ring-focus border-transparent bg-badge-danger text-badge-danger-ink hover:bg-badge-danger-hover",
    "RewriteBadge button": "group inline-flex shrink-0 items-center justify-center outline-none",
    "AskHandOnPicker panel":
      "z-50 w-64 rounded-lg border p-1 shadow-lg outline-none border-line bg-surface border-line",
    "AskHandOnPicker box":
      "mb-1 block min-h-9 w-full rounded-md border px-2.5 text-sm outline-none border-line-strong bg-surface-recessed focus:border-focus",
    "AskHandOnPicker person":
      "flex min-h-11 w-full items-center justify-between gap-3 rounded-md px-2.5 text-left text-sm outline-none sm:min-h-9 text-ink-secondary not-refused:hover:bg-surface-muted focus-visible:bg-surface-muted",
    "AskHandOnPicker login": "min-w-0 truncate",
    "AskHandOnPicker assignee": "text-ink-muted",
    "AskHandOnPicker asked of now": "font-semibold text-link",
    "DefinePopover popover":
      "fixed z-50 rounded-xl border p-3 shadow-lg border-line bg-surface border-line",
    "DefinePopover meaning": "text-[13px] leading-5 text-ink-secondary",
    "DefinePopover link":
      "mt-1.5 mr-3 inline-block text-xs font-medium text-link hover:text-link-hover",
    "DefinePopover agent": "mt-2.5 border-t pt-2.5 border-line",
    "DefinePopover agent's name": "flex items-center gap-1.5 text-xs font-medium text-ink-muted",
    "DefinePopover agent's dot": "size-1.5 shrink-0 rounded-full bg-dot-success",
  };

  const read: Record<string, string | null> = {};
  const classAt = (name: string, element: Element | null | undefined) => {
    read[name] = element?.getAttribute("class") ?? null;
  };
  for (const state of ["approved", "awaiting", "changes_requested", "draft", "stale"]) {
    read[`approvalPillClassName ${state}`] = approvalPillClassName(state);
  }
  read.badgeSelectWrapper = badgeSelectWrapper;

  const user = userEvent.setup();
  const view = draw(
    <>
      {/* A gate has two steps, so the verification is drawn once sent back with a reason and
          once with no document, each beside the spec awaiting its review. */}
      <div data-case="approval steps">
        <ApprovalSteps
          entries={[
            specEntry({ latest_version: 1, state: "awaiting", waiting_on: "human" }),
            verificationEntry({
              by: { id: "bob", kind: "user" },
              latest_version: 3,
              reason: "The checks name no command.",
              state: "changes_requested",
              version: 3,
            }),
          ]}
          primaryArtifactId={SPEC_ID}
        />
      </div>
      <div data-case="approval steps, not requested">
        <ApprovalSteps
          entries={[
            specEntry({ latest_version: 1, state: "awaiting", waiting_on: "human" }),
            { document: undefined, label: "Verification", step: "criteria" },
          ]}
          primaryArtifactId={SPEC_ID}
        />
      </div>
      <div data-case="assignee">
        <AssigneeControl assignee="alice@example.com" issueKey="CORE-1" />
      </div>
      <div data-case="unassigned">
        <AssigneeControl assignee={null} issueKey="CORE-2" />
      </div>
      <div data-case="P0">
        <PriorityControl issueKey="CORE-1" priority={issuePriority({ priority: 0 })} />
      </div>
      <div data-case="P1">
        <PriorityEditor
          issueKey="CORE-2"
          write={{ ...idlePriorityWrite, shown: issuePriority({ priority: 1 }) }}
        />
      </div>
      <div data-case="no priority">
        <PriorityControl issueKey="CORE-3" priority={issuePriority({ priority: null })} />
      </div>
      <div data-case="held">
        <ClaimChip claim={sessionClaim(LIVE_SESSION)} />
      </div>
      <div data-case="lapsed">
        <ClaimChip claim={sessionClaim(GONE_SESSION)} />
      </div>
      <div data-case="unresponsive claim">
        <ClaimChip claim={sessionClaim(STALLED_SESSION)} liveness={waitingLiveness()} />
      </div>
      <div data-case="repository">
        <RepoControl issueKey="CORE-1" project="CORE" repo="acme/api" resolvedRepo="acme/api" />
      </div>
      <div data-case="inherited repository">
        <RepoControl issueKey="CORE-2" project="CORE" repo={null} resolvedRepo="acme/web" />
      </div>
      <div data-case="components">
        <IssueComponentsLine
          issue={componentsIssue({
            ids: ["dispatch-server"],
            inherited_from: "CORE-9",
            mode: "explicit",
            reason: null,
            unknown: ["old-queue"],
          })}
        />
      </div>
      <div data-case="not attached">
        <IssueComponentsLine
          issue={componentsIssue(
            { ids: [], inherited_from: null, mode: "inherit", reason: null, unknown: [] },
            "CORE-2"
          )}
        />
      </div>
      <div data-case="labels">
        <IssueLabels
          disabled={false}
          externalLinks={[]}
          labels={["api"]}
          onSave={async () => undefined}
          project="CORE"
          saving={false}
        />
      </div>
      <div data-case="rail labels">
        <IssueLabels
          disabled={false}
          externalLinks={[]}
          labels={["api"]}
          onSave={async () => undefined}
          project="CORE"
          saving={false}
          variant="rail"
        />
      </div>
      <div data-case="priorities">
        <IssuePriorityLine
          disabled={false}
          issue={{
            advances: [
              { id: "rocq-lean", inherited: false },
              { id: "evals-now", inherited: true },
            ],
            advances_revision: 1,
            key: "CORE-1",
          }}
        />
      </div>
      <div data-case="running">
        <AgentName actor={{ id: LIVE_SESSION, kind: "session" }} />
      </div>
      <div data-case="inline">
        <AgentName actor={{ id: LIVE_SESSION, kind: "session" }} inline />
      </div>
      <div data-case="control">
        <AgentName
          actor={{ id: LIVE_SESSION, kind: "session" }}
          control={(name) => <button type="button">{name}</button>}
          kind="control"
        />
      </div>
      <div data-case="unresponsive">
        <AgentName actor={{ id: STALLED_SESSION, kind: "session" }} />
      </div>
      <div data-case="not running">
        <AgentName actor={{ id: GONE_SESSION, kind: "session" }} />
      </div>
      <div data-case="unresponsive note">
        <AgentUnresponsiveNote lastSeen={Date.now() - 10 * 60_000} state="unresponsive" />
      </div>
      <div data-case="route">
        <RouteReachUnknownMarker testId="route-unknown" />
        <UnresponsiveRouteMarker
          issue={{
            route: "role:reviewer",
            route_holder: STALLED_SESSION,
            route_status: "holder_unresponsive",
            route_status_reason: null,
          }}
        />
        <UnreachableRouteMarker
          issue={{
            route: "role:architect",
            route_holder: null,
            route_status: "no_holder",
            route_status_reason: null,
          }}
        />
      </div>
      <div data-case="github">
        <GitHubLink link={{ url: "https://github.com/owner/repository/issues/7" }} />
      </div>
      <div data-case="github pull request">
        <GitHubLink link={{ url: "https://github.com/owner/repository/pull/8" }} />
      </div>
      <div data-case="subscribers">
        <SubscribedAgents
          onUnsubscribe={() => undefined}
          ownerLabel="CORE-1"
          subscribers={[
            {
              last_seen: Date.now(),
              live: true,
              removable: true,
              session_id: LIVE_SESSION,
              title: "Implementer",
              topics: ["notifications.dispatch.issue.CORE-1.>"],
              via: "notifications.dispatch.issue.CORE-1.>",
            },
          ]}
        />
      </div>
      <div data-case="pills">
        <Pill>label</Pill>
        <LabelPill selected>selected</LabelPill>
        <StatusPill>in progress</StatusPill>
      </div>
    </>,
    "outside"
  );
  stubs.listAgents.mockRejectedValueOnce(new Error("Envoy listener unreachable"));
  const unknown = draw(<AgentName actor={{ id: LIVE_SESSION, kind: "session" }} />, "outside");
  try {
    const scope = within(view.container);
    await scope.findByRole("link", { name: /Rocq and Lean/ });
    await scope.findByText("open");
    await within(caseOf(view, "github pull request")).findByText("checks: success");
    await waitFor(() =>
      expect(view.container.querySelector('[data-agent-state="unresponsive"]')).not.toBeNull()
    );
    await waitFor(() =>
      expect(unknown.container.querySelector('[data-agent-state="unknown"]')).not.toBeNull()
    );
    await settleReads();

    const steps = within(caseOf(view, "approval steps"));
    const list = steps.getByRole("list", { name: "Approvals" });
    classAt("ApprovalSteps list's host", list.parentElement);
    classAt("ApprovalSteps list", list);
    classAt(
      "ApprovalSteps entry",
      caseOf(view, "approval steps").querySelector('[data-approval-step="spec"]')
    );
    classAt(
      "ApprovalSteps step name",
      caseOf(view, "approval steps").querySelector('[data-approval-step="spec"] > span')
    );
    classAt("ApprovalSteps chip", steps.getByRole("button", { name: "Awaiting approval" }));
    classAt(
      "ApprovalSteps Not requested",
      within(caseOf(view, "approval steps, not requested")).getByText("Not requested")
    );
    classAt("ApprovalSteps Approve", steps.getByRole("button", { name: "Approve" }));
    classAt(
      "ApprovalSteps Request changes",
      steps.getByRole("button", { name: "Request changes" })
    );
    classAt(
      "ApprovalSteps reason",
      caseOf(view, "approval steps").querySelector('[data-approval-step-reason="criteria"]')
    );

    const assignee = within(caseOf(view, "assignee")).getByRole("button", {
      name: pickNamed("Assignee of CORE-1"),
    });
    classAt("AssigneeControl wrapper", assignee.parentElement);
    classAt("AssigneeControl badge, assigned", assignee.querySelector(":scope > span > span"));
    classAt(
      "AssigneeControl badge, unassigned",
      caseOf(view, "unassigned").querySelector("button > span > span")
    );
    const p0 = within(caseOf(view, "P0")).getByRole("button", {
      name: pickNamed("Priority of CORE-1"),
    });
    classAt("PriorityControl wrapper", p0.parentElement);
    classAt("PriorityControl badge, P0", p0.querySelector(":scope > span > span"));
    classAt("PriorityControl badge, P1", caseOf(view, "P1").querySelector("button > span > span"));
    classAt(
      "PriorityControl badge, none",
      caseOf(view, "no priority").querySelector("button > span > span")
    );

    // The chip's two groups are its children, Holder first and Since last.
    const held = within(caseOf(view, "held")).getByTestId("issue-claim");
    classAt("ClaimChip, held", held);
    classAt("ClaimChip holder group", held.firstElementChild);
    classAt("ClaimChip holder", held.querySelector("[data-agent-name]"));
    classAt("ClaimChip since group", held.lastElementChild);
    classAt(
      "ClaimChip dot",
      held.lastElementChild?.querySelector(":scope > span[aria-hidden='true']")
    );
    classAt("ClaimChip age", held.lastElementChild?.querySelector(":scope > time"));
    const lapsed = within(caseOf(view, "lapsed")).getByTestId("issue-claim");
    classAt("ClaimChip, lapsed", lapsed);
    classAt(
      "ClaimChip lapsed dot",
      lapsed.lastElementChild?.querySelectorAll(":scope > span[aria-hidden='true']")[1]
    );
    classAt(
      "ClaimChip not running",
      within(caseOf(view, "lapsed")).getByTestId("issue-claim-lapsed")
    );
    const unresponsive = within(caseOf(view, "unresponsive claim")).getByTestId("issue-claim");
    classAt(
      "ClaimChip unresponsive dot",
      unresponsive.lastElementChild?.querySelectorAll(":scope > span[aria-hidden='true']")[1]
    );
    classAt("ClaimChip unresponsive", within(unresponsive).getByTestId("issue-claim-unresponsive"));

    const ownRepository = within(caseOf(view, "repository"));
    const repository = ownRepository.getByRole("button", {
      name: pickNamed("Repository of CORE-1"),
    });
    classAt("RepoControl line", repository.parentElement?.parentElement);
    classAt("RepoControl wrapper", repository.parentElement);
    classAt("RepoControl box, its own", repository);
    classAt(
      "RepoControl clear",
      ownRepository.queryByRole("button", { name: "Clear the repository of CORE-1" })
    );
    classAt(
      "RepoControl description",
      document.getElementById(repository.getAttribute("aria-describedby") ?? "")
    );
    const inheritedRepository = within(caseOf(view, "inherited repository"));
    const inherited = inheritedRepository.getByRole("button", {
      name: pickNamed("Repository of CORE-2"),
    });
    classAt("RepoControl box, inherited", inherited);
    // A value that is not owner/name, written with Enter, draws the refusal; the press starts the
    // project list's read, which lands before the next read of the mount.
    await user.click(inherited);
    await user.keyboard("nope{Enter}");
    await settleReads();
    classAt(
      "RepoControl refusal",
      within(panelOf(inherited)).getByText("Write the repository as owner/name.")
    );

    const components = within(caseOf(view, "components"));
    classAt("IssueComponentsLine line", components.getByTestId("issue-components"));
    classAt("IssueComponentsLine chip", components.getByText("dispatch-server"));
    classAt("IssueComponentsLine retired chip", components.getByText("retired: old-queue"));
    const inheritedLink = components.getByRole("link", { name: "CORE-9" });
    classAt("IssueComponentsLine inherited from", inheritedLink.parentElement);
    classAt("IssueComponentsLine inherited link", inheritedLink);
    classAt(
      "IssueComponentsLine not attached",
      within(caseOf(view, "not attached")).getByText("Not attached")
    );

    const labels = within(caseOf(view, "labels"));
    classAt("IssueLabels line", labels.getByTestId("issue-labels"));
    classAt("IssueLabels chip", labels.getByText("api"));
    classAt("IssueLabels trigger", labels.getByRole("button", { name: "Edit labels" }));
    classAt(
      "IssueLabels rail line",
      within(caseOf(view, "rail labels")).getByTestId("issue-labels")
    );

    const advances = within(caseOf(view, "priorities"));
    const priorityLink = advances.getByRole("link", { name: /Rocq and Lean/ });
    classAt("IssuePriorityLine line", advances.getByTestId("issue-advances"));
    classAt("IssuePriorityLine link", priorityLink);
    classAt("IssuePriorityLine chip", priorityLink.firstElementChild);
    classAt(
      "IssuePriorityLine inherited chip",
      advances.getByRole("link", { name: /, inherited$/ }).firstElementChild
    );
    const priorityTrigger = advances.getByRole("button", { name: CONTROL_LABELS.edit_priorities });
    classAt("IssuePriorityLine trigger", priorityTrigger);
    classAt("IssuePriorityLine trigger square", priorityTrigger.firstElementChild);

    classAt("AgentName link", caseOf(view, "running").querySelector("a"));
    classAt("AgentName inline link", caseOf(view, "inline").querySelector("a"));
    classAt(
      "AgentName live link",
      within(caseOf(view, "control")).getByRole("link", { name: /^Open live conversation/ })
    );
    classAt("AgentName mark, running", caseOf(view, "running").querySelector("[role='img']"));
    classAt(
      "AgentName mark, unresponsive",
      caseOf(view, "unresponsive").querySelector("[role='img']")
    );
    classAt(
      "AgentName mark, not running",
      caseOf(view, "not running").querySelector("[role='img']")
    );
    classAt("AgentName mark, unknown", unknown.container.querySelector("[role='img']"));
    classAt(
      "AgentUnresponsiveNote",
      within(caseOf(view, "unresponsive note")).getByTestId("agent-unresponsive")
    );

    const route = within(caseOf(view, "route"));
    classAt("RouteReachUnknownMarker", route.getByTestId("route-unknown"));
    classAt("UnresponsiveRouteMarker", route.getByTestId("issue-route-unresponsive"));
    classAt("UnreachableRouteMarker", route.getByTestId("issue-route-unreachable"));

    const github = within(caseOf(view, "github"));
    classAt("GitHubLink link", github.getByRole("link"));
    classAt("GitHubLink state", github.getByText("open"));
    const pullRequest = within(caseOf(view, "github pull request"));
    classAt("GitHubLink state, merged", pullRequest.getByText("merged"));
    classAt("GitHubLink checks", pullRequest.getByText("checks: success"));

    classAt(
      "SubscribedAgents heading",
      within(caseOf(view, "subscribers")).getByRole("heading", { name: "Subscribed agents" })
    );

    const pills = within(caseOf(view, "pills"));
    classAt("Pill", pills.getByText("label"));
    classAt("LabelPill, selected", pills.getByText("selected"));
    const status = pills.getByText("in progress");
    classAt("StatusPill", status);
    classAt("StatusPill dot", status.querySelector("span[aria-hidden='true']"));
  } finally {
    undraw(view);
    undraw(unknown);
  }

  // The components' own controls, each at its defaults: a copy that lands, one that fails with
  // its value already in its words and one that fails and prints its value, each pin, each look
  // of a refusable button, each connection state and the closed picker.
  const controls = draw(
    <>
      <div data-case="copy, icon">
        <CopyButton value="CORE-1" what="issue key" />
      </div>
      <div data-case="copy, labelled">
        <CopyButton value="session-1" what="session ID">
          session-1
        </CopyButton>
      </div>
      <div data-case="copy, failed value">
        <CopyButton value="CORE-2" what="issue key" />
      </div>
      <div data-case="pins">
        <PinButton label="Unpin CORE-1" onClick={() => undefined} pinned />
        <PinButton label="Pin CORE-1" onClick={() => undefined} pinned={false} />
        <PinButton label="Pin this turn" onClick={() => undefined} pinned={false} quiet />
      </div>
      <div data-case="refusable">
        <RefusableButton refusal="Write a reason first.">Send</RefusableButton>
        <RefusableButton look="secondary-compact" refusal={null}>
          Attach
        </RefusableButton>
      </div>
      <div data-case="connection">
        <ConnectionDot connection="connected" pending={undefined} />
        <ConnectionDot connection="connecting" pending={undefined} />
        <ConnectionDot connection="failed" pending={undefined} />
        <ConnectionDot
          connection="offline"
          pending={{ count: 2, readOnly: false, rebuiltAt: undefined, stored: true }}
        />
      </div>
      <div data-case="closed picker">
        <MultiSelect
          emptyMessage="No labels yet."
          label="Labels"
          onChange={() => undefined}
          onOpenChange={() => undefined}
          open={false}
          options={["api"]}
          searchLabel="Search labels"
          selected={[]}
        />
      </div>
    </>,
    "outside"
  );
  const originalClipboard = navigator.clipboard;
  try {
    const scope = within(controls.container);
    Object.defineProperty(navigator, "clipboard", {
      configurable: true,
      value: { writeText: async () => undefined },
    });
    await user.click(scope.getByRole("button", { name: "Copy issue key CORE-1" }));
    Object.defineProperty(navigator, "clipboard", {
      configurable: true,
      value: { writeText: async () => Promise.reject(new Error("denied")) },
    });
    await user.click(scope.getByRole("button", { name: "Copy session ID session-1" }));
    await user.click(scope.getByRole("button", { name: "Copy issue key CORE-2" }));
    await scope.findByText("Copied");
    await within(caseOf(controls, "copy, labelled")).findByText(/Copy failed/);
    classAt(
      "CopyButton failed value",
      await within(caseOf(controls, "copy, failed value")).findByText("CORE-2", {
        selector: "code",
      })
    );
    classAt("CopyButton, icon", scope.getByRole("button", { name: "Copy issue key CORE-1" }));
    classAt(
      "CopyButton, labelled",
      scope.getByRole("button", { name: "Copy session ID session-1" })
    );
    classAt("CopyButton copied", caseOf(controls, "copy, icon").querySelector("[aria-live]"));
    classAt("CopyButton failed", caseOf(controls, "copy, labelled").querySelector("[aria-live]"));

    classAt("PinButton, pinned", scope.getByRole("button", { name: "Unpin CORE-1" }));
    classAt("PinButton, unpinned", scope.getByRole("button", { name: "Pin CORE-1" }));
    classAt("PinButton, quiet", scope.getByRole("button", { name: "Pin this turn" }));

    classAt("RefusableButton primary", scope.getByRole("button", { name: "Send" }));
    classAt("RefusableButton secondary-compact", scope.getByRole("button", { name: "Attach" }));

    const dots = within(caseOf(controls, "connection")).getAllByRole("status");
    for (const [index, state] of ["connected", "connecting", "failed", "offline"].entries()) {
      classAt(`ConnectionDot ${state}`, dots[index]?.querySelector("span[aria-hidden]"));
    }
    classAt("ConnectionDot notice", dots[3]?.querySelectorAll("span[aria-hidden]")[1]);

    classAt(
      "MultiSelect trigger",
      within(caseOf(controls, "closed picker")).getByRole("button", { name: "Labels" })
    );
  } finally {
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: originalClipboard });
    undraw(controls);
  }

  // The picker open, its popover portalled under `document.body`: a pick, a detail, a refusal
  // and Clear, and a second picker with nothing to pick.
  const pickers = draw(
    <>
      <MultiSelect
        emptyMessage="No labels yet."
        error="Labels must be 1–40 characters."
        label="Labels"
        onChange={() => undefined}
        onOpenChange={() => undefined}
        open
        optionDetail={(value) => (value === "api" ? "3" : undefined)}
        options={["api", "docs"]}
        searchLabel="Search labels"
        selected={["docs"]}
      />
      <MultiSelect
        emptyMessage="No topics yet."
        label="Topics"
        onChange={() => undefined}
        onOpenChange={() => undefined}
        open
        options={[]}
        searchLabel="Search topics"
        selected={[]}
      />
    </>,
    "outside"
  );
  try {
    const body = within(pickers.baseElement);
    const listbox = body.getByRole("listbox", { name: "Labels options" });
    classAt("MultiSelect panel", listbox.parentElement);
    const search = body.getByRole("combobox", { name: "Search labels" });
    classAt("MultiSelect search's host", search.parentElement);
    classAt("MultiSelect search", search);
    const [active, row] = within(listbox).getAllByRole("option");
    classAt("MultiSelect row, active", active);
    classAt("MultiSelect row", row);
    classAt("MultiSelect checkbox", active.querySelector("span[aria-hidden='true']"));
    classAt("MultiSelect option label", within(active).getByText("api"));
    classAt("MultiSelect option detail", within(active).getByText("3"));
    classAt("MultiSelect refusal", body.getByText("Labels must be 1–40 characters."));
    const clear = body.getByRole("button", { name: "Clear labels" });
    classAt("MultiSelect clear's host", clear.parentElement);
    classAt("MultiSelect clear", clear);
    classAt("MultiSelect empty", body.getByText("No topics yet."));
  } finally {
    undraw(pickers);
  }

  // The lines' refusals: an issue whose priorities could not be read, a save of what an issue
  // advances that failed, and a none attachment, whose change the server then refused.
  stubs.listPriorities.mockRejectedValueOnce(new Error("the priorities read failed"));
  const patchIssue = answerIssuePatches().mockRejectedValue(new Error("the connection dropped"));
  const refusals = draw(
    <>
      <div data-case="unread">
        <IssuePriorityLine
          disabled={false}
          issue={{
            advances: [{ id: "priority-1", inherited: false }],
            advances_revision: 1,
            key: "CORE-1",
          }}
        />
      </div>
      <div data-case="not saved">
        <IssuePriorityLine
          disabled={false}
          issue={{
            advances: [{ id: "rocq-lean", inherited: false }],
            advances_revision: 1,
            key: "CORE-2",
          }}
        />
      </div>
      <div data-case="none attached">
        <IssueComponentsLine
          issue={componentsIssue(
            {
              ids: [],
              inherited_from: null,
              mode: "none",
              reason: "A process change",
              unknown: [],
            },
            "CORE-3"
          )}
        />
      </div>
    </>,
    "outside"
  );
  try {
    classAt(
      "IssuePriorityLine priorities unread",
      await within(caseOf(refusals, "unread")).findByText("Could not load the priorities.")
    );
    // The line's own priority, unticked in its picker, which closes, and saves, on an Escape its
    // search box takes.
    const notSaved = within(caseOf(refusals, "not saved"));
    await user.click(notSaved.getByRole("button", { name: CONTROL_LABELS.edit_priorities }));
    await user.click(await within(refusals.baseElement).findByRole("option", { selected: true }));
    await user.keyboard("{Escape}");
    classAt(
      "IssuePriorityLine not saved",
      await notSaved.findByText("Could not save what this issue advances.")
    );
    const none = within(caseOf(refusals, "none attached"));
    // The reason is the renderer's, an element of its own, so the line's own words end at "—".
    classAt("IssueComponentsLine none", none.getByText(/^None —$/));
    await user.click(await none.findByRole("button", { name: "Edit components of CORE-3" }));
    const body = within(refusals.baseElement);
    await user.click(
      await body.findByRole("option", { name: "dispatch-server · Dispatch server" })
    );
    // The picker closes, and saves, on an Escape its search box takes.
    body.getByRole("combobox", { name: "Search components" }).focus();
    await user.keyboard("{Escape}");
    classAt("IssueComponentsLine refusal", await none.findByRole("alert"));
  } finally {
    undraw(refusals);
    patchIssue.mockRestore();
  }

  // The approval chip's two dialogs: its reviews once read, while their read is out, once it
  // failed and with none yet, and a request for changes whose write failed.
  const review: ArtifactReview = {
    actor: { id: "bob", kind: "user" },
    artifact_id: "artifact-reviewed",
    ask_id: null,
    carries_version: null,
    content_sha256: null,
    content_sha256_source: null,
    created_at: "2026-09-11T00:00:00Z",
    id: "review-1",
    kind: "person",
    reason: "Please tighten the intro.",
    state: "changes_requested",
    version: 3,
  };
  const listArtifactReviews = spyOn(api, "listArtifactReviews").mockImplementation((id) => {
    if (id === "artifact-loading") return new Promise<ArtifactReview[]>(() => undefined);
    if (id === "artifact-unread") return Promise.reject(new Error("the reviews read failed"));
    return Promise.resolve(id === "artifact-unreviewed" ? [] : [review]);
  });
  const createArtifactReview = spyOn(api, "createArtifactReview").mockRejectedValue(
    new Error("the connection dropped")
  );
  const approvedV3 = { latest_version: 3, state: "approved", version: 3 } as const;
  const chips = draw(
    <>
      <div data-case="reviewed">
        <ApprovalChip
          artifact={doc("artifact-reviewed", "notes.md", {
            latest_version: 3,
            state: "changes_requested",
            version: 3,
          })}
          variant="header"
        />
      </div>
      <div data-case="reviews loading">
        <ApprovalChip artifact={doc("artifact-loading", "notes.md", approvedV3)} />
      </div>
      <div data-case="reviews unread">
        <ApprovalChip artifact={doc("artifact-unread", "notes.md", approvedV3)} />
      </div>
      <div data-case="reviews unreviewed">
        <ApprovalChip artifact={doc("artifact-unreviewed", "notes.md", approvedV3)} />
      </div>
    </>,
    "outside"
  );
  try {
    const reviewed = within(caseOf(chips, "reviewed"));
    await user.click(reviewed.getByRole("button", { name: "Changes requested" }));
    const reviews = await reviewed.findByRole("dialog", { name: "Reviews" });
    await within(reviews).findByText("Please tighten the intro.");
    classAt("ApprovalChip reviews backdrop", reviews.parentElement?.previousElementSibling);
    classAt("ApprovalChip reviews dialog", reviews);
    classAt(
      "ApprovalChip reviews heading",
      within(reviews).getByRole("heading", { name: "Reviews" })
    );
    const close = within(reviews).getByRole("button", { name: "Close" });
    classAt("ApprovalChip reviews Close", close);
    const entry = within(reviews).getByRole("listitem");
    classAt("ApprovalChip review", entry.firstElementChild);
    classAt("ApprovalChip review's reason", entry.lastElementChild);
    await user.click(close);
    for (const [state, key, words] of [
      ["loading", "ApprovalChip reviews loading", "Loading reviews…"],
      ["unread", "ApprovalChip reviews unread", "Could not load reviews."],
      ["unreviewed", "ApprovalChip no reviews", "No reviews yet."],
    ] as const) {
      const chip = within(caseOf(chips, `reviews ${state}`));
      await user.click(chip.getByRole("button", { name: "Approved v3" }));
      const dialog = await chip.findByRole("dialog", { name: "Reviews" });
      classAt(key, await within(dialog).findByText(words));
      await user.click(within(dialog).getByRole("button", { name: "Close" }));
    }

    await user.click(reviewed.getByRole("button", { name: "Request changes" }));
    const request = await reviewed.findByRole("dialog", { name: "Request changes" });
    const requestScope = within(request);
    classAt("ApprovalChip request backdrop", request.parentElement?.previousElementSibling);
    classAt("ApprovalChip request dialog", request);
    classAt(
      "ApprovalChip request heading",
      requestScope.getByRole("heading", { name: "Request changes" })
    );
    const reason = requestScope.getByRole("textbox", { name: "Reason" });
    classAt("ApprovalChip request label", reason.closest("label"));
    classAt("ApprovalChip request reason box", reason);
    classAt("ApprovalChip request Cancel", requestScope.getByRole("button", { name: "Cancel" }));
    const send = requestScope.getByRole("button", { name: "Request changes" });
    classAt("ApprovalChip request Request changes", send);
    await user.type(reason, "Tighten the intro.");
    await user.click(send);
    classAt("ApprovalChip request refused", await requestScope.findByRole("alert"));
  } finally {
    undraw(chips);
    listArtifactReviews.mockRestore();
    createArtifactReview.mockRestore();
  }

  // The document's own lines and controls: its open decisions, a block's references and the
  // line naming what changed since the reader last read it (version 1, and the spec's one block
  // changed in version 2), then each refusal its admission or its rebuild draws.
  stubs.listIssueAsks.mockResolvedValue([
    blockAsk("ask-b1", "b-1", "Should we ship?"),
    blockAsk("ask-b2", "b-2", "Which region?"),
  ]);
  stubs.getDocumentRead.mockImplementation(async (id) => ({
    artifact_id: id,
    read_at: "2026-09-09T00:00:00Z",
    version: 1,
  }));
  stubs.getReferences.mockImplementation(async (_reference, options) =>
    options?.kind === "part_of"
      ? {
          edges: [
            {
              created_at: "2026-09-10T00:00:00Z",
              direction: "in",
              excerpt: { block_id: "block-1", text: "The live document" },
              kind: "part_of",
              node: graphNode({
                block_id: "block-1",
                changed_version: 2,
                id: "CORE-1/spec#block-1",
                kind: "block",
              }),
              source_seq: null,
            },
          ],
          node: graphNode({ id: specDocument.id, kind: "artifact" }),
        }
      : { edges: [], node: graphNode({ id: "ask-1", kind: "ask" }) }
  );
  const decisions = draw(proofDocument(), "outside");
  try {
    const scope = within(decisions.container);
    const nav = await scope.findByRole("navigation", { name: "Open decisions" });
    classAt("ProofDocument open decisions navigator", nav);
    classAt("ProofDocument open decisions", nav.querySelector("span"));
    classAt("ProofDocument open decision link", within(nav).getByRole("link"));
    classAt(
      "ProofDocument Next open decision",
      within(nav).getByRole("button", { name: "Next open decision" })
    );
    classAt(
      "ProofDocument block references",
      await scope.findByRole("button", { name: "2 references on block" })
    );
    classAt(
      "ProofDocument read line",
      await scope.findByText(/^Changed since you last read version 1:/)
    );
  } finally {
    undraw(decisions);
  }
  stubs.listIssueAsks.mockResolvedValue([]);
  stubs.getDocumentRead.mockImplementation(async (id) => ({
    artifact_id: id,
    read_at: null,
    version: null,
  }));
  stubs.getReferences.mockResolvedValue({
    edges: [],
    node: graphNode({ id: "ask-1", kind: "ask" }),
  });
  // Every read of the document's text is refused, not the first alone: a load that reads the
  // text more than once, as one that reads it before it connects and again when it admits the
  // document does, meets the same refusal each time.
  stubs.getArtifactText.mockRejectedValue(
    new ApiError(409, {
      code: "DOC_SCHEMA",
      error: "The document holds a node outside its schema.",
    })
  );
  const repair = draw(proofDocument(), "outside");
  try {
    classAt(
      "ProofDocument repair refusal",
      await within(repair.container).findByText("The document holds a node outside its schema.")
    );
  } finally {
    undraw(repair);
  }

  stubs.getArtifactText.mockRejectedValue(
    new ApiError(409, { code: "DOCUMENT_UNLOADABLE", error: "The stored history cannot load." })
  );
  const confirm = spyOn(window, "confirm").mockReturnValue(true);
  const rebuildArtifact = spyOn(api, "rebuildArtifact").mockRejectedValue(
    new ApiError(422, { code: "REBUILD_REFUSED", error: "The history cannot be rebuilt now." })
  );
  const rebuild = draw(proofDocument(), "outside");
  try {
    const scope = within(rebuild.container);
    classAt(
      "ProofDocument rebuild refusal",
      await scope.findByText("The stored history cannot load.")
    );
    const rebuildButton = scope.getByRole("button", { name: "Rebuild from the latest version" });
    classAt("ProofDocument Rebuild", rebuildButton);
    await user.click(rebuildButton);
    classAt(
      "ProofDocument rebuild failure",
      await scope.findByText("The history cannot be rebuilt now.")
    );
  } finally {
    undraw(rebuild);
    confirm.mockRestore();
    rebuildArtifact.mockRestore();
  }

  stubs.getArtifactText.mockRejectedValue(
    new ApiError(404, { code: "PROXY_NOT_FOUND", error: "proxy not found" })
  );
  const unloaded = draw(proofDocument(), "outside");
  try {
    classAt(
      "ProofDocument load failure",
      await within(unloaded.container).findByText("This document could not load: proxy not found")
    );
  } finally {
    undraw(unloaded);
  }

  // The card's own elements: a blocking question in full, whose turn is a person's other than
  // the reader, who handed it on, its answer box, its split button and the Ask back of the menu
  // its chevron opens, and the actions a question-shaped answer offers. The card draws no urgency
  // label and hands the question on from its menu, with no picker of its own on the card.
  const question = openAsk({
    asked_of_at: "2026-10-09T00:00:00Z",
    asked_of_by: "bob@example.com",
    waiting_on_person: "carol@example.com",
  });
  const questionCard = draw(
    <AskCard
      ask={question}
      getAskThread={async () => threadOf(question)}
      initialThread={threadOf(question)}
    />,
    "outside"
  );
  try {
    await settleReads();
    const card = within(questionCard.container);
    const article = card.getByRole("article");
    classAt("AskCard card", article);
    // The question's words and the first line's end, which stand in one row, by their type and
    // colour alone (the comment over `want` says why).
    const markdown = article.querySelector(".dispatch-markdown");
    if (markdown === null) throw new Error("the card drew no question");
    const words = parentOf(markdown);
    expect(classOf(words)).toEqual(
      expect.arrayContaining(["text-[15px]", "leading-relaxed", "font-medium", "text-ink-primary"])
    );
    classAt("AskCard bullet", article.querySelector("[data-ask-bullet] > i"));
    const kind = card.getByText("question", { exact: true });
    classAt("AskCard kind", kind);
    // The line's end holds what leads it and who asked in a part of their own, beside the label
    // and the copy control (`CardAskHeader`), so it is found by its own mark.
    const end = kind.closest<HTMLElement>("[data-ask-card-end]");
    if (end === null) throw new Error("the kind stands in no line");
    expect(parentOf(end)).toBe(parentOf(words));
    // Its lines are as tall as the copy control's box (`--copy-box`), so its words stand on one
    // baseline beside it.
    expect(classOf(end)).toEqual(
      expect.arrayContaining(["text-xs", "leading-(--copy-box)", "text-ink-muted"])
    );
    const turn = card.getByTestId("turn-ask-1");
    classAt("AskCard turn", turn);
    classAt("AskCard turn line", turn.parentElement);
    const asker = card.getByRole("button", { expanded: false, name: /Implementer/ });
    classAt("AskCard asker", asker);
    classAt("AskCard asker's name", asker.closest("[data-agent-name]"));
    classAt("AskCard handed on", card.getByText(/^handed on by bob@example\.com/));
    const answerBox = card.getByRole("textbox", { name: "Your answer" });
    classAt("AskCard answer label", answerBox.closest("label"));
    classAt("AskCard answer box", answerBox);
    classAt("AskCard Answer", card.getByRole("button", { name: "Answer" }));
    await user.click(card.getByRole("button", { name: "More actions" }));
    classAt("AskCard Ask back", within(document.body).getByRole("menuitem", { name: "Ask back" }));
    await user.keyboard("{Escape}");
    await user.type(answerBox, "Which one?");
    await user.click(card.getByRole("button", { name: "Answer" }));
    classAt(
      "AskCard Ask back instead",
      await card.findByRole("button", { name: "Ask back instead" })
    );
    classAt(
      "AskCard Answer with it anyway",
      card.getByRole("button", { name: "Answer with it anyway" })
    );
  } finally {
    undraw(questionCard);
  }

  // A turn an agent holds, and the draft typed into the card above, which outlives that card: a
  // card of the same question, closed under the reader since, keeps it as the answer it never
  // sent.
  const agentsTurn = openAsk({ id: "ask-3", waiting_on: "agent" });
  const closed = openAsk({
    resolution: {
      actor: { id: "alice", kind: "user" },
      at: "2026-10-08T03:00:00Z",
      kind: "retracted",
      reason: "A newer question supersedes this one.",
    },
    state: "resolved",
  });
  const laterCards = draw(
    <>
      <div data-case="agent's turn">
        <AskCard
          ask={agentsTurn}
          getAskThread={async () => threadOf(agentsTurn)}
          initialThread={threadOf(agentsTurn)}
        />
      </div>
      <div data-case="unsent">
        <AskCard
          ask={closed}
          getAskThread={async () => threadOf(closed)}
          initialThread={threadOf(closed)}
        />
      </div>
    </>,
    "outside"
  );
  try {
    await settleReads();
    classAt(
      "AskCard turn, an agent's",
      within(caseOf(laterCards, "agent's turn")).getByTestId("turn-ask-3")
    );
    const unsent = within(caseOf(laterCards, "unsent")).getByTestId("ask-unsent-answer");
    classAt("AskCard unsent answer", unsent);
    classAt("AskCard unsent answer note", unsent.querySelector("p"));
    classAt("AskCard unsent answer words", within(unsent).getByText("Which one?"));
  } finally {
    undraw(laterCards);
  }

  // A reply typed under a settled ask that opened again, read-only in the composer's place, with
  // no spacing of a caller's.
  const unsentReply = draw(<UnsentReply text="Ship it after the freeze." />, "outside");
  try {
    const box = within(unsentReply.container).getByTestId("ask-unsent-reply");
    classAt("AskThread unsent reply", box);
    classAt("AskThread unsent reply note", box.querySelector("p"));
    classAt("AskThread unsent reply words", within(box).getByText("Ship it after the freeze."));
  } finally {
    undraw(unsentReply);
  }

  // A compact approval request: its document, and the reason Request changes asks for. The card
  // draws no urgency label, and no label that it asks for an approval, which the question under
  // the document's link begins with.
  const approval = openAsk({
    approval: {
      artifact_id: "artifact-1",
      documents: null,
      name: "spec.md",
      requested_version: 12,
      version: 12,
    },
    approval_artifact: { name: "spec.md", primary: true, project: "CORE", slug: "spec-md" },
    id: "ask-2",
    kind: "approval",
    options: [{ label: "Approve" }, { label: "Request changes" }],
    question: "Approve spec.md (version 12)?",
    urgency: "high",
  });
  const approvalCard = draw(
    <AskCard
      ask={approval}
      getAskThread={async () => threadOf(approval)}
      initialThread={threadOf(approval)}
      variant="compact"
    />,
    "outside"
  );
  try {
    await settleReads();
    const card = within(approvalCard.container);
    const article = card.getByRole("article");
    classAt("AskCard compact card", article);
    classAt("AskCard approval document", card.getByRole("link", { name: /spec\.md/ }).closest("p"));
    await user.click(await card.findByRole("radio", { name: /Request changes/ }));
    classAt("AskCard reason label", await card.findByText("Reason (required)"));
    classAt("AskCard submit hint", card.getByText(/^Add a reason to send/));
  } finally {
    undraw(approvalCard);
  }

  // A decision question's card, a card whose question changed under the answer the reader sent,
  // and a card changing the reader's recorded answer.
  const decision = blockAsk("ask-4", "b-1", "Should we ship?");
  const edited = openAsk({ id: "ask-5" });
  const recorded = openAsk({
    answer: { at: "2026-10-08T01:00:00Z", selected: ["Ship"], text: "First note", user: "alice" },
    id: "ask-6",
    state: "answered",
  });
  const otherCards = draw(
    <>
      <div data-case="decision">
        <AskCard
          ask={decision}
          getAskThread={async () => threadOf(decision)}
          initialThread={threadOf(decision)}
        />
      </div>
      <div data-case="edited">
        <AskCard
          answerAsk={async () => {
            throw new ApiError(409, { code: "ASK_EDITED", error: "question changed" });
          }}
          ask={edited}
          getAskThread={async () => threadOf(edited)}
          initialThread={threadOf(edited)}
        />
      </div>
      <div data-case="changing">
        <AskCard
          ask={recorded}
          getAskThread={async () => threadOf(recorded)}
          initialThread={threadOf(recorded)}
          mode="change"
        />
      </div>
    </>,
    "outside"
  );
  try {
    await settleReads();
    classAt(
      "AskCard block link",
      within(caseOf(otherCards, "decision"))
        .getByRole("link", { name: "Open in document" })
        .closest("p")
    );
    const changed = within(caseOf(otherCards, "edited"));
    await user.click(await changed.findByRole("radio", { name: "Ship" }));
    await user.click(changed.getByRole("button", { name: "Answer" }));
    classAt(
      "AskCard question changed",
      await changed.findByText(/^This question changed while you were answering/)
    );
    classAt(
      "AskCard Cancel, changing an answer",
      await within(caseOf(otherCards, "changing")).findByRole("button", { name: "Cancel" })
    );
  } finally {
    undraw(otherCards);
  }

  // The ask card's children a press draws: its rewrite's badge in each state, its hand-on
  // picker, open under its anchor, and Define, with a meaning, its link and the asking agent's
  // answer. The picker and Define are drawn in the page's body.
  const badges = draw(rewriteBadges(), "outside");
  try {
    const scope = within(badges.container);
    classAt("RewriteBadge Rewriting", scope.getByRole("status"));
    classAt("RewriteBadge Rewritten", scope.getByText("Rewritten"));
    classAt("RewriteBadge Original", scope.getByText("Original"));
    classAt("RewriteBadge Rewrite failed", scope.getByText("Rewrite failed"));
    classAt("RewriteBadge button", scope.getByRole("button", { name: "Rewritten" }));
  } finally {
    undraw(badges);
  }

  const picker = draw(
    <HandOnPickerOpen assignee="bob@example.com" waitingOn="alice@example.com" />,
    "outside"
  );
  try {
    await settleReads();
    const scope = within(picker.baseElement);
    classAt("AskHandOnPicker panel", scope.getByRole("dialog", { name: "Hand this question to" }));
    classAt("AskHandOnPicker box", scope.getByRole("textbox", { name: "Hand this question to" }));
    const assignee = scope.getByRole("button", { name: /^bob@example\.com/ });
    classAt("AskHandOnPicker person", assignee);
    classAt("AskHandOnPicker login", assignee.firstElementChild);
    classAt("AskHandOnPicker assignee", scope.getByText("· assignee"));
    classAt("AskHandOnPicker asked of now", scope.getByRole("img", { name: "Asked of now" }));
  } finally {
    undraw(picker);
  }

  const defineWords = spyOn(api, "defineWords").mockImplementation(async () =>
    definitionOf("release path", {
      agent: {
        answer: "The path that ships on Thursday.",
        session: LIVE_SESSION,
        state: "answered",
      },
      definitions: [
        {
          links: ["https://example.com/notes"],
          meaning: "The way a change reaches production.",
          words: "release path",
        },
      ],
    })
  );
  const defined = draw(definePopover("release path"), "outside");
  try {
    await settleReads();
    const popover = within(defined.baseElement).getByRole("dialog", {
      name: "What “release path” means",
    });
    classAt("DefinePopover popover", popover);
    classAt(
      "DefinePopover meaning",
      within(popover).getByText("The way a change reaches production.")
    );
    classAt("DefinePopover link", within(popover).getByRole("link", { name: /example\.com/ }));
    const agent = popover.querySelector("[data-define-agent]");
    classAt("DefinePopover agent", agent);
    classAt("DefinePopover agent's name", agent?.firstElementChild);
    classAt("DefinePopover agent's dot", agent?.firstElementChild?.firstElementChild);
  } finally {
    undraw(defined);
    defineWords.mockRestore();
  }

  expect(read).toEqual(want);
});

// A value that wraps inside `NoTooltips` keeps `main`'s classes outside it, the two the table
// above does not read among them: a labelled CopyButton's words carry no class, and a route
// marker that names its route, as today's issue header draws it, truncates that name.
test("outside NoTooltips a labelled CopyButton's words and a route marker's route keep main's classes", () => {
  const view = draw(
    <>
      <div data-case="copy">
        <CopyButton value="session-1" what="session ID">
          session-1
        </CopyButton>
      </div>
      <div data-case="route">
        <UnresponsiveRouteMarker
          issue={{
            route: "role:reviewer",
            route_holder: STALLED_SESSION,
            route_status: "holder_unresponsive",
            route_status_reason: null,
          }}
          showRoute
        />
        <UnreachableRouteMarker
          issue={{
            route: "role:architect",
            route_holder: null,
            route_status: "no_holder",
            route_status_reason: null,
          }}
          showRoute
        />
      </div>
    </>,
    "outside"
  );
  try {
    const words = within(caseOf(view, "copy")).getByText("session-1");
    expect(words.tagName).toBe("SPAN");
    expect(words.getAttribute("class")).toBeNull();
    const routes = [...caseOf(view, "route").querySelectorAll("span")].filter((span) =>
      /^role:(reviewer|architect):$/.test(span.textContent ?? "")
    );
    expect(routes.map((span) => span.getAttribute("class"))).toEqual([
      "min-w-0 truncate",
      "min-w-0 truncate",
    ]);
  } finally {
    undraw(view);
  }
});

// ---------------------------------------------------------------------------------------------
// The focus and Escape in the controls' own forms
// ---------------------------------------------------------------------------------------------

/**
 * Stands for Details on a phone around the controls it draws: a sheet of `useDialog` under the
 * application's key registry (`KeymapProvider`), whose Escape is the registry's dialog binding.
 * That binding takes a press inside a field (`inEditable`) and passes over one a handler already
 * marked `defaultPrevented` (`keymap.ts`), which is how a control's own Escape keeps the sheet
 * open. The sheet stays drawn: `onClose` is told of each press that would have closed it.
 */
function EscapeSheet({
  children,
  onClose,
}: {
  children: ReactNode;
  onClose: () => void;
}): ReactNode {
  const { containerRef } = useDialog<HTMLDivElement>({ onClose, open: true });
  return <div ref={containerRef}>{children}</div>;
}

/** Records each Escape pressed while it listens, from `document`'s capture phase, so a case can
 *  read once the press is over whether a handler marked it `defaultPrevented`. */
function recordEscapes(): { readonly presses: KeyboardEvent[]; readonly stop: () => void } {
  const presses: KeyboardEvent[] = [];
  const record = (event: KeyboardEvent) => {
    if (event.key === "Escape") presses.push(event);
  };
  document.addEventListener("keydown", record, true);
  return { presses, stop: () => document.removeEventListener("keydown", record, true) };
}

/** The priority line of an issue that advances none on `surface`: today's header's line outside
 *  `NoTooltips`, and the value of a row of Details inside it. */
function addablePriorityLine(surface: Surface): ReactNode {
  return (
    <IssuePriorityLine
      disabled={false}
      inRow={surface === "inside"}
      issue={{ advances: [], advances_revision: 1, key: "CORE-1" }}
    />
  );
}

/** The name of the line's picker trigger on `surface` while the issue advances none: inside
 *  `NoTooltips`, in a row of Details, the words it draws, then the word list's joining word and
 *  the issue's key; outside, `edit_priorities`. */
function triggerName(surface: Surface): string {
  return surface === "inside"
    ? `${CONTROL_LABELS.add_priority} ${CONTROL_LABELS.control_name_to} CORE-1`
    : CONTROL_LABELS.edit_priorities;
}

/** The line's picker trigger, checked to be the one `surface` draws: the header's "+" outside
 *  `NoTooltips`, and the words of Details inside it. */
function triggerOf(view: RenderResult, surface: Surface): HTMLElement {
  const trigger = within(view.container).getByRole("button", { name: triggerName(surface) });
  expect(trigger.textContent).toBe(surface === "inside" ? CONTROL_LABELS.add_priority : "+");
  return trigger;
}

/** The picker's search box, once the picker is open: its popover is portalled under
 *  `document.body`. */
function pickerOf(view: RenderResult): Promise<HTMLElement> {
  return within(view.baseElement).findByRole("combobox", {
    name: CONTROL_LABELS.priority_to_advance,
  });
}

function pickerShown(view: RenderResult): boolean {
  return (
    within(view.baseElement).queryByRole("combobox", {
      name: CONTROL_LABELS.priority_to_advance,
    }) !== null
  );
}

// Opening the priorities' picker by the keyboard puts the focus in its search box, as every
// `MultiSelect` does, rather than leaving it on the trigger behind the popover. On both sides of
// `NoTooltips`.
test("the priorities' trigger puts the focus in its picker", async () => {
  const user = userEvent.setup();
  for (const surface of ["outside", "inside"] as const) {
    const view = draw(addablePriorityLine(surface), surface);
    try {
      // A keyboard reaches the trigger and presses Enter on it.
      triggerOf(view, surface).focus();
      await user.keyboard("{Enter}");
      expect(document.activeElement).toBe(await pickerOf(view));
    } finally {
      undraw(view);
    }
  }
});

// Escape in the picker is the picker's: it closes the picker, returns the focus to its trigger
// and reaches nothing around the line - neither a listener on `document`, where a panel listens,
// nor the dialog binding that closes Details on a phone. Only a second Escape, pressed on the
// trigger, reaches them.
test("Escape in the priorities' picker closes the picker alone and returns the focus to its trigger", async () => {
  const user = userEvent.setup();
  for (const surface of ["outside", "inside"] as const) {
    // What each Escape reached past the line, in order.
    const reached: string[] = [];
    const onDocument = (event: KeyboardEvent) => {
      if (event.key === "Escape") reached.push("document");
    };
    document.addEventListener("keydown", onDocument);
    const escapes = recordEscapes();
    const view = draw(
      <KeymapProvider>
        <EscapeSheet onClose={() => reached.push("sheet")}>
          {addablePriorityLine(surface)}
        </EscapeSheet>
      </KeymapProvider>,
      surface
    );
    try {
      // The sheet's first focus lands on its one control before the case presses anything.
      await waitFor(() => expect(document.activeElement).toBe(triggerOf(view, surface)));
      await user.click(triggerOf(view, surface));
      expect(document.activeElement).toBe(await pickerOf(view));

      await user.keyboard("{Escape}");
      expect(pickerShown(view)).toBe(false);
      const trigger = triggerOf(view, surface);
      expect(document.activeElement).toBe(trigger);
      expect(reached).toEqual([]);
      expect(escapes.presses.map((event) => event.defaultPrevented)).toEqual([true]);

      await user.keyboard("{Escape}");
      expect(reached).toEqual(["document", "sheet"]);
    } finally {
      escapes.stop();
      document.removeEventListener("keydown", onDocument);
      undraw(view);
    }
  }
});

// Inside `NoTooltips` a row of Details of an issue that resolves to no repository reads "None", as
// every empty row of Details does, and the word is the control that draws the box: a press of it
// by the pointer, by Enter or by Space draws the box in its place with the focus in it. Escape,
// or leaving the box with nothing typed, draws "None" again, Escape with the focus on it; a
// refused draft keeps the box; a repository written with Enter is written once, and the box
// stays while its write is out and gives the row back to "None" once the write lands, since the
// issue still resolves to none.
test("inside NoTooltips the repository row with no repository reads None and opens the box", async () => {
  const user = userEvent.setup();
  const noneName = `${CONTROL_LABELS.none}, Repository of CORE-1`;
  const written = Promise.withResolvers<Issue>();
  const patchIssue = answerIssuePatches().mockImplementation(() => written.promise);
  const view = draw(
    <>
      <RepoControl inRow issueKey="CORE-1" project="CORE" repo={null} resolvedRepo={null} />
      <button type="button">Elsewhere</button>
    </>,
    "inside"
  );
  try {
    await settleReads();
    const scope = within(view.container);
    const box = () => scope.getByRole("combobox", { name: "Repository of CORE-1" });
    const none = () => scope.getByRole("button", { name: noneName });

    // "None" is a button that says the word it is named by first, and carries no title.
    expect(none().textContent).toBe(CONTROL_LABELS.none);
    expect(none().getAttribute("title")).toBeNull();
    expect(scope.queryByRole("combobox")).toBeNull();

    // A click draws the box, with its description and its placeholder, the focus in it.
    await user.click(none());
    expect(document.activeElement).toBe(box());
    expect(box()).toHaveAccessibleDescription(CONTROL_LABELS.no_repository);
    expect(box().getAttribute("placeholder")).toBe("owner/name");
    expect(scope.queryByRole("button", { name: noneName })).toBeNull();

    // Escape draws "None" again, with the focus on it.
    await user.keyboard("{Escape}");
    expect(scope.queryByRole("combobox")).toBeNull();
    expect(document.activeElement).toBe(none());

    // Enter on "None" draws the box; leaving it with nothing typed draws "None" again, and the
    // focus stays where the reader put it.
    await user.keyboard("{Enter}");
    expect(document.activeElement).toBe(box());
    await user.click(scope.getByRole("button", { name: "Elsewhere" }));
    expect(scope.queryByRole("combobox")).toBeNull();
    expect(document.activeElement).toBe(scope.getByRole("button", { name: "Elsewhere" }));

    // Space on "None" draws the box too. A refused draft keeps it, and Escape gives it up.
    await user.tab({ shift: true });
    expect(document.activeElement).toBe(none());
    await user.keyboard(" ");
    expect(document.activeElement).toBe(box());
    await user.keyboard("nope{Enter}");
    expect(scope.getByRole("alert").textContent).toBe("Write the repository as owner/name.");
    expect(document.activeElement).toBe(box());
    await user.keyboard("{Escape}");
    expect(scope.queryByRole("alert")).toBeNull();
    expect(document.activeElement).toBe(none());

    // A repository typed and written with Enter is written once; the box stays while the write
    // is out, and once it lands with the issue still resolving to no repository the row reads
    // "None" again, which takes the focus the box held.
    await user.keyboard("{Enter}");
    await user.keyboard("acme/api{Enter}");
    await waitFor(() =>
      expect(patchIssue).toHaveBeenCalledWith("CORE-1", { repo: "acme/api" }, keyedAttempt)
    );
    expect(document.activeElement).toBe(box());
    written.resolve({} as Issue);
    await settleReads();
    expect(scope.queryByRole("combobox")).toBeNull();
    expect(document.activeElement).toBe(none());
    expect(patchIssue).toHaveBeenCalledTimes(1);
  } finally {
    written.resolve({} as Issue);
    patchIssue.mockRestore();
    undraw(view);
  }
});

test("outside NoTooltips the empty Repository describes the badge and hints the format in its list", async () => {
  const user = userEvent.setup();
  const noneName = `${CONTROL_LABELS.none}, Repository of CORE-1`;
  const view = draw(
    <RepoControl inRow issueKey="CORE-1" project="CORE" repo={null} resolvedRepo={null} />,
    "outside"
  );
  try {
    await settleReads();
    const scope = within(view.container);
    expect(scope.queryByRole("button", { name: noneName })).toBeNull();
    expect(scope.queryByText(CONTROL_LABELS.none)).toBeNull();
    const trigger = scope.getByRole("button", {
      name: "Repository of CORE-1 No repository",
    });
    expect(trigger).toHaveAccessibleDescription(CONTROL_LABELS.no_repository);
    await user.click(trigger);
    const search = within(panelOf(trigger)).getByRole("combobox", { name: "Search repositories" });
    expect(search).toHaveAttribute("placeholder", "owner/name");
  } finally {
    undraw(view);
  }
});

/** A repository of 45 characters with no space in it, which a text box cuts at a phone's width. */
const LONG_REPOSITORY = "acme/a-repository-name-of-exactly-forty-chars";

/** CORE-1's repository row in Details, on the issue as `read` answers it: a write's optimistic
 *  pick and the read after it lands draw the row again, as the page's Details does. */
function ReadRepositoryRow({
  read,
}: {
  read: () => Promise<Pick<Issue, "key" | "repo" | "resolved_repo">>;
}): ReactNode {
  const issue = useQuery({ queryFn: read, queryKey: ["issue", "CORE-1"] });
  return issue.data === undefined ? null : (
    <RepoControl
      inRow
      issueKey={issue.data.key}
      project="CORE"
      repo={issue.data.repo}
      resolvedRepo={issue.data.resolved_repo}
    />
  );
}

// Inside `NoTooltips` a row of Details draws the issue's repository as text that wraps, so a long
// one is whole at every width where a box cuts it: in a row of a phone's 390 px, read by its
// classes, the name breaks anywhere and nothing between it and the row keeps its width or its
// line. The text is a button named by the repository and by what it sets, with no title and the
// author's mark, described as the box is; a press of it by the pointer, by Enter or by Space
// draws the box in its place at the row's full width with the focus in it. Escape draws the text
// again with the focus on it, and leaving the box with nothing typed draws it again with the
// focus where the reader put it. A repository written with Enter is written once, the box stays
// while the write is out, and once it lands the row draws the new repository as text, which
// takes the focus the box held. An inherited repository is text in the quiet words, with the
// page's inherited words beside it. Outside `NoTooltips` the repository is the shared list
// (#3729), whose own behaviour `features/issue/RepoControl.test.tsx` holds.
test("inside NoTooltips a repository row draws a long repository as text that wraps and opens the box at the row's width", async () => {
  const user = userEvent.setup();
  const textName = `${LONG_REPOSITORY}, Repository of CORE-1`;
  const stored = { repo: LONG_REPOSITORY };
  const read = mock(async () => ({
    key: "CORE-1",
    repo: stored.repo,
    resolved_repo: stored.repo,
  }));
  const written = Promise.withResolvers<Issue>();
  const patchIssue = answerIssuePatches().mockImplementation(() => written.promise);
  const view = draw(
    <>
      <div data-case="row" style={{ width: "390px" }}>
        <ReadRepositoryRow read={read} />
      </div>
      <button type="button">Elsewhere</button>
    </>,
    "inside"
  );
  try {
    const scope = within(view.container);
    const box = () =>
      scope.getByRole("combobox", { name: "Repository of CORE-1" }) as HTMLInputElement;
    const text = () => scope.getByRole("button", { name: textName });
    await scope.findByRole("button", { name: textName });
    await settleReads();

    // The text is the whole repository, in the ink with the author's mark and no title, and
    // the box's one description describes it. No box is drawn.
    expect(text().textContent).toBe(LONG_REPOSITORY);
    expect(text().getAttribute("title")).toBeNull();
    expect(text().hasAttribute(AUTHOR_TEXT_ATTRIBUTE)).toBe(true);
    expect(classOf(text())).toEqual(expect.arrayContaining(tokens(pageInkText)));
    expect(text()).toHaveAccessibleDescription(LONG_REPOSITORY);
    const described = text().getAttribute("aria-describedby");
    expect(document.querySelectorAll(`[id="${described}"]`)).toHaveLength(1);
    expect(scope.queryByRole("combobox")).toBeNull();
    // It breaks anywhere and keeps within its line, and nothing up to the row holds it whole.
    expect(classOf(text())).toEqual(
      expect.arrayContaining(["[overflow-wrap:anywhere]", "min-w-0", "max-w-full"])
    );
    const row = caseOf(view, "row");
    const holding: string[] = [];
    for (let outer = text().parentElement; outer !== null && outer !== row; ) {
      holding.push(...holdsItsLine(outer));
      expect(classOf(outer)).not.toContain("w-[200px]");
      outer = outer.parentElement;
    }
    expect(holding).toEqual([]);

    // A click draws the box in its place at the row's full width, with the focus in it and the
    // same one description.
    await user.click(text());
    expect(document.activeElement).toBe(box());
    expect(box().value).toBe(LONG_REPOSITORY);
    expect(classOf(parentOf(box()))).toContain("w-full");
    expect(classOf(parentOf(box()))).not.toContain("w-[200px]");
    expect(box().getAttribute("aria-describedby")).toBe(described);
    expect(document.querySelectorAll(`[id="${described}"]`)).toHaveLength(1);
    expect(scope.queryByRole("button", { name: textName })).toBeNull();

    // Escape draws the text again, with the focus on it.
    await user.keyboard("{Escape}");
    expect(scope.queryByRole("combobox")).toBeNull();
    expect(document.activeElement).toBe(text());

    // Enter on the text draws the box; leaving it with nothing typed draws the text again, and
    // the focus stays where the reader put it.
    await user.keyboard("{Enter}");
    expect(document.activeElement).toBe(box());
    await user.click(scope.getByRole("button", { name: "Elsewhere" }));
    expect(scope.queryByRole("combobox")).toBeNull();
    expect(document.activeElement).toBe(scope.getByRole("button", { name: "Elsewhere" }));

    // Space on the text draws the box too. A repository typed in it and written with Enter is
    // written once; the box stays while the write is out, and once it lands the row draws the
    // new repository as text, which takes the focus the box held.
    await user.tab({ shift: true });
    expect(document.activeElement).toBe(text());
    await user.keyboard(" ");
    expect(document.activeElement).toBe(box());
    await user.clear(box());
    await user.keyboard("acme/api{Enter}");
    await waitFor(() =>
      expect(patchIssue).toHaveBeenCalledWith("CORE-1", { repo: "acme/api" }, keyedAttempt)
    );
    expect(document.activeElement).toBe(box());
    stored.repo = "acme/api";
    written.resolve({} as Issue);
    await settleReads();
    expect(scope.queryByRole("combobox")).toBeNull();
    const landed = scope.getByRole("button", { name: "acme/api, Repository of CORE-1" });
    expect(landed.textContent).toBe("acme/api");
    expect(document.activeElement).toBe(landed);
    expect(patchIssue).toHaveBeenCalledTimes(1);
  } finally {
    written.resolve({} as Issue);
    patchIssue.mockRestore();
    undraw(view);
  }

  // An inherited repository is text in the quiet words, with the page's inherited words beside
  // it, hidden from a reader since the text's description says them.
  const inherited = draw(
    <RepoControl inRow issueKey="CORE-2" project="CORE" repo={null} resolvedRepo="acme/web" />,
    "inside"
  );
  try {
    const scope = within(inherited.container);
    const text = scope.getByRole("button", { name: "acme/web, Repository of CORE-2" });
    expect(text.textContent).toBe("acme/web");
    expect(classOf(text)).toEqual(expect.arrayContaining(tokens(pageQuietText)));
    expect(classOf(text)).not.toContain(pageInkText);
    expect(document.getElementById(text.getAttribute("aria-describedby") ?? "")?.textContent).toBe(
      `acme/web, ${CONTROL_LABELS.repository_inherited}`
    );
    const words = scope.getByText(CONTROL_LABELS.repository_inherited);
    expect(words.getAttribute("aria-hidden")).toBe("true");
    expect(words.hasAttribute(PAGE_CHROME_ATTRIBUTE)).toBe(true);
    expect(parentOf(words).contains(text)).toBe(true);
    expect(scope.queryByRole("combobox")).toBeNull();
  } finally {
    undraw(inherited);
  }
});

// Inside `NoTooltips` the box a repository row opens fills the row's value at every width. Details
// draws the value as a flex row, in which the control's line is only as wide as what it holds
// unless it is as wide as the value, and the box's own `w-full` then fills no more than that,
// which cuts a name the value has room for. Read by classes, since happy-dom lays nothing out:
// the line is as wide as the value, every element from the box up to the value is too, and none
// keeps a width of its own or its line. The box draws no datalist arrow, which Chromium draws in a
// box with a list and which takes some of a narrow row's room from the name, shrinks within its
// place, and keeps no right padding for the clear control: the control is not laid over the box
// but drawn after it in the box's place, which wraps, so it goes onto the line under the box.
// Outside `NoTooltips` the repository is the shared list (#3729), whose own behaviour
// `features/issue/RepoControl.test.tsx` holds.
test("inside NoTooltips the repository box fills its row's value and keeps no room a name needs", async () => {
  const user = userEvent.setup();
  const noArrow = "[&::-webkit-calendar-picker-indicator]:hidden";
  const view = draw(
    <div className="flex min-w-0 flex-wrap items-center" data-case="value">
      <RepoControl
        inRow
        issueKey="CORE-1"
        project="CORE"
        repo="cybermonklabs/legion"
        resolvedRepo="cybermonklabs/legion"
      />
    </div>,
    "inside"
  );
  try {
    const scope = within(view.container);
    const value = caseOf(view, "value");
    const line = value.firstElementChild;
    if (line === null) throw new Error("the value holds no control");
    const box = () => scope.getByRole("combobox", { name: "Repository of CORE-1" });
    // The press of the repository's text draws the box in its place.
    await user.click(
      scope.getByRole("button", { name: "cybermonklabs/legion, Repository of CORE-1" })
    );
    expect(document.activeElement).toBe(box());
    expect(classOf(line)).toContain("w-full");
    const narrower: string[] = [];
    const held: string[] = [];
    for (let outer: Element | null = box(); outer !== null && outer !== value; ) {
      if (!classOf(outer).includes("w-full")) narrower.push(outer.tagName);
      held.push(...holdsItsLine(outer));
      expect(classOf(outer)).not.toContain("w-[200px]");
      outer = outer.parentElement;
    }
    expect(narrower).toEqual([]);
    expect(held).toEqual([]);
    expect(classOf(box())).toEqual(expect.arrayContaining([noArrow, "min-w-0", "pr-1.5"]));
    expect(classOf(box())).not.toContain("pr-8");
    // The clear control follows the box inside the box's place, in its flow, and the place
    // wraps, so the control goes onto the line under the box.
    const place = box().parentElement;
    if (place === null) throw new Error("the box has no place");
    const clear = scope.getByRole("button", { name: "Clear the repository of CORE-1" });
    const following: Element[] = [];
    for (let next = box().nextElementSibling; next !== null; next = next.nextElementSibling) {
      following.push(next);
    }
    expect(following).toContain(clear);
    expect(classOf(clear)).not.toContain("absolute");
    expect(classOf(place)).toEqual(expect.arrayContaining(["relative", "flex-wrap"]));
  } finally {
    undraw(view);
  }
});

/** A repository row's two texts in Details, each by the name its button answers to and the
 *  repository the issue holds and resolves to: "None", and the repository. */
const ROW_TEXTS = [
  [`${CONTROL_LABELS.none}, Repository of CORE-1`, null],
  ["acme/api, Repository of CORE-1", "acme/api"],
] as const;

// Inside `NoTooltips` Escape in a repository row's box is the box's, as in the route box: opened
// from the row's text by Enter, the repository's or "None", the box is given up by Escape, which
// draws the text again with the focus on it, and the press, marked `defaultPrevented`, passes by
// the dialog binding of Details, a sheet on a phone that closes on Escape too. A second Escape,
// pressed on the text, closes the sheet, so the binding the first press passed is one that would
// have closed it. Outside `NoTooltips` the repository is the shared list (#3729): the sheet's
// first focus lands on the list's trigger, Enter opens the list, and what is typed goes into the
// list's own text box. Escape there is the list's: marked as well, it closes the list and what was
// typed with it and puts the focus back on the trigger, closing nothing around it; a second
// Escape, on the trigger, closes the sheet.
test("inside NoTooltips Escape in the repository box closes the box and not the sheet around it", async () => {
  const user = userEvent.setup();
  for (const surface of ["inside", "outside"] as const) {
    for (const [name, repo] of ROW_TEXTS) {
      // What each Escape closed, in order.
      const closed: string[] = [];
      const escapes = recordEscapes();
      const view = draw(
        <KeymapProvider>
          <EscapeSheet onClose={() => closed.push("sheet")}>
            <RepoControl inRow issueKey="CORE-1" project="CORE" repo={repo} resolvedRepo={repo} />
          </EscapeSheet>
        </KeymapProvider>,
        surface
      );
      try {
        const scope = within(view.container);
        const box = () =>
          scope.getByRole("combobox", { name: "Repository of CORE-1" }) as HTMLInputElement;
        if (surface === "outside") {
          const trigger = () =>
            scope.getByRole("button", { name: pickNamed("Repository of CORE-1") });
          const listBox = () =>
            within(document.body).queryByRole("combobox", { name: "Search repositories" });
          await waitFor(() => expect(document.activeElement).toBe(trigger()));
          await settleReads();
          await user.keyboard("{Enter}");
          await user.keyboard("x");
          expect((listBox() as HTMLInputElement).value).not.toBe(repo ?? "");

          await user.keyboard("{Escape}");
          expect(listBox()).toBeNull();
          expect(document.activeElement).toBe(trigger());
          expect(closed).toEqual([]);
          expect(escapes.presses.map((event) => event.defaultPrevented)).toEqual([true]);

          await user.keyboard("{Escape}");
          expect(closed).toEqual(["sheet"]);
          continue;
        }
        const text = () => scope.getByRole("button", { name });
        // The sheet's first focus lands on the row's text before the case presses anything.
        await waitFor(() => expect(document.activeElement).toBe(text()));
        await settleReads();
        await user.keyboard("{Enter}");
        expect(document.activeElement).toBe(box());

        await user.keyboard("{Escape}");
        expect(scope.queryByRole("combobox")).toBeNull();
        expect(document.activeElement).toBe(text());
        expect(closed).toEqual([]);
        expect(escapes.presses.map((event) => event.defaultPrevented)).toEqual([true]);

        await user.keyboard("{Escape}");
        expect(closed).toEqual(["sheet"]);
      } finally {
        escapes.stop();
        undraw(view);
      }
    }
  }
});

// Inside `NoTooltips` Escape on the box's clear control is the box's as well, the control being
// part of the box's place in a row of Details: the box, opened by Enter from the text of an issue
// with a repository of its own, gives the focus to the control by Tab, and Escape there draws the
// text again with the focus on it and writes nothing. The press, marked `defaultPrevented`, passes
// by the dialog binding of Details, a sheet on a phone that closes on Escape too; a second Escape,
// pressed on the text, closes the sheet, so the binding the first press passed is one that would
// have closed it. Outside `NoTooltips` the repository is the shared list (#3729), whose own
// behaviour `features/issue/RepoControl.test.tsx` holds.
test("inside NoTooltips Escape on the repository box's clear control closes the box and not the sheet around it", async () => {
  const user = userEvent.setup();
  const unemulate = emulateChromiumFocusFixup();
  const patchIssue = answerIssuePatches();
  // What each Escape closed, in order.
  const closed: string[] = [];
  const escapes = recordEscapes();
  const view = draw(
    <KeymapProvider>
      <EscapeSheet onClose={() => closed.push("sheet")}>
        <ReadRepositoryRow
          read={async () => ({ key: "CORE-1", repo: "acme/api", resolved_repo: "acme/api" })}
        />
      </EscapeSheet>
    </KeymapProvider>,
    "inside"
  );
  try {
    const scope = within(view.container);
    const box = () => scope.getByRole("combobox", { name: "Repository of CORE-1" });
    const clearName = "Clear the repository of CORE-1";
    const clear = () => scope.getByRole("button", { name: clearName });
    const textName = "acme/api, Repository of CORE-1";
    const text = () => scope.getByRole("button", { name: textName });
    await scope.findByRole("button", { name: textName });
    await settleReads();
    await act(async () => text().focus());
    await user.keyboard("{Enter}");
    expect(document.activeElement).toBe(box());
    await user.tab();
    expect(document.activeElement).toBe(clear());

    await user.keyboard("{Escape}");
    expect(closed).toEqual([]);
    expect(escapes.presses.map((event) => event.defaultPrevented)).toEqual([true]);
    expect(scope.queryByRole("combobox")).toBeNull();
    expect(scope.queryByRole("button", { name: clearName })).toBeNull();
    expect(document.activeElement).toBe(text());
    expect(patchIssue).not.toHaveBeenCalled();

    await user.keyboard("{Escape}");
    expect(closed).toEqual(["sheet"]);
  } finally {
    escapes.stop();
    patchIssue.mockRestore();
    unemulate();
    undraw(view);
  }
});

// Inside `NoTooltips` the box's clear control is part of the box in a row of Details. Opened from
// the text of an issue with a repository of its own, the box gives the focus to the control by
// Tab, both still drawn and nothing written, since nothing was typed; Shift+Tab takes it back to
// the box, both drawn all along. Tab from the control on to a control after the row gives the row
// back to the text, the focus staying where Tab put it. Enter on the control writes the clear
// once; while the write is out the control has left the page and the focus is in the box, as a
// pointer press leaves it, and once it lands the row reads what the issue then resolves to, which
// takes the focus.
test("inside NoTooltips the repository box's clear control is reached by Tab in a row of Details", async () => {
  const user = userEvent.setup();
  const unemulate = emulateChromiumFocusFixup();
  const stored: Pick<Issue, "repo" | "resolved_repo"> = {
    repo: "acme/api",
    resolved_repo: "acme/api",
  };
  const read = mock(async () => ({ key: "CORE-1", ...stored }));
  const written = Promise.withResolvers<Issue>();
  const patchIssue = answerIssuePatches().mockImplementation(() => written.promise);
  const view = draw(
    <>
      <ReadRepositoryRow read={read} />
      <button type="button">After the row</button>
    </>,
    "inside"
  );
  try {
    const scope = within(view.container);
    const textName = "acme/api, Repository of CORE-1";
    const text = () => scope.getByRole("button", { name: textName });
    const box = () => scope.getByRole("combobox", { name: "Repository of CORE-1" });
    const clear = () => scope.getByRole("button", { name: "Clear the repository of CORE-1" });
    const after = scope.getByRole("button", { name: "After the row" });
    await scope.findByRole("button", { name: textName });
    await settleReads();

    // Tab from the box opened from the text puts the focus on the clear control, and both stay.
    await user.click(text());
    expect(document.activeElement).toBe(box());
    await user.tab();
    expect(document.activeElement).toBe(clear());
    expect(box()).toBeInTheDocument();
    expect(patchIssue).not.toHaveBeenCalled();

    // Shift+Tab takes the focus back to the box, and both stay.
    await user.tab({ shift: true });
    expect(document.activeElement).toBe(box());
    expect(clear()).toBeInTheDocument();

    // Tab from the control on past the row draws the text again, the focus where Tab put it.
    await user.tab();
    expect(document.activeElement).toBe(clear());
    await user.tab();
    expect(document.activeElement).toBe(after);
    expect(scope.queryByRole("combobox")).toBeNull();
    expect(text()).toBeInTheDocument();
    expect(patchIssue).not.toHaveBeenCalled();

    // Enter on the control writes the clear once. While the write is out the control has left
    // the page and the focus is in the box. Once it lands the row reads the repository the issue
    // then inherits, and its text takes the focus the box held.
    await user.click(text());
    expect(document.activeElement).toBe(box());
    await user.tab();
    expect(document.activeElement).toBe(clear());
    await user.keyboard("{Enter}");
    await waitFor(() =>
      expect(patchIssue).toHaveBeenCalledWith("CORE-1", { repo: null }, keyedAttempt)
    );
    expect(scope.queryByRole("button", { name: "Clear the repository of CORE-1" })).toBeNull();
    expect(document.activeElement).not.toBe(document.body);
    expect(document.activeElement).toBe(box());
    stored.repo = null;
    stored.resolved_repo = "acme/web";
    written.resolve({} as Issue);
    await settleReads();
    expect(scope.queryByRole("combobox")).toBeNull();
    const landed = scope.getByRole("button", { name: "acme/web, Repository of CORE-1" });
    expect(document.activeElement).not.toBe(document.body);
    expect(document.activeElement).toBe(landed);
    expect(patchIssue).toHaveBeenCalledTimes(1);
  } finally {
    written.resolve({} as Issue);
    patchIssue.mockRestore();
    unemulate();
    undraw(view);
  }
});

// The row's text and the box that takes its place hand the focus on only where it fell to the
// document with the one that left: a press of "None" or of the repository's text by a click that
// focuses no button, as a click does in some browsers, with the focus then moved to another
// control before the box is drawn, leaves the focus on that control.
test("inside NoTooltips a focus moved elsewhere as a repository row opens its box stays there", async () => {
  for (const [name, repo] of ROW_TEXTS) {
    const view = draw(
      <>
        <RepoControl inRow issueKey="CORE-1" project="CORE" repo={repo} resolvedRepo={repo} />
        <button type="button">Elsewhere</button>
      </>,
      "inside"
    );
    try {
      await settleReads();
      const scope = within(view.container);
      const pressed = scope.getByRole("button", { name });
      const elsewhere = scope.getByRole("button", { name: "Elsewhere" });
      await act(async () => {
        pressed.click();
        elsewhere.focus();
      });
      expect(scope.getByRole("combobox", { name: "Repository of CORE-1" })).toBeInTheDocument();
      expect(document.activeElement).toBe(elsewhere);
    } finally {
      undraw(view);
    }
  }
});

// The box opened from the row's text stays while it holds a draft of the reader's: a value that
// is not owner/name, typed in the box opened from "None" or from the repository's text, is refused
// as the box is left, and the box stays with the draft in it and the refusal beside it.
test("inside NoTooltips a repository row keeps the box and its refused draft when the box is left", async () => {
  const user = userEvent.setup();
  for (const [name, repo] of ROW_TEXTS) {
    const view = draw(
      <>
        <RepoControl inRow issueKey="CORE-1" project="CORE" repo={repo} resolvedRepo={repo} />
        <button type="button">Elsewhere</button>
      </>,
      "inside"
    );
    try {
      await settleReads();
      const scope = within(view.container);
      await user.click(scope.getByRole("button", { name }));
      const box = scope.getByRole("combobox", { name: "Repository of CORE-1" }) as HTMLInputElement;
      expect(document.activeElement).toBe(box);
      await user.clear(box);
      await user.keyboard("nope");
      await user.click(scope.getByRole("button", { name: "Elsewhere" }));
      await settleReads();
      expect(scope.getByRole("combobox", { name: "Repository of CORE-1" })).toBe(box);
      expect(box.value).toBe("nope");
      expect(scope.getByRole("alert").textContent).toBe("Write the repository as owner/name.");
      expect(scope.queryByRole("button", { name })).toBeNull();
      expect(document.activeElement).toBe(scope.getByRole("button", { name: "Elsewhere" }));
    } finally {
      undraw(view);
    }
  }
});

/** Blurs `holder` as a switch to another tab or window blurs the control that holds the focus:
 *  the document has no focus then, no control takes it, and the document keeps it on `holder`. */
async function blurWithTheWindow(holder: HTMLElement): Promise<void> {
  const hasFocus = spyOn(document, "hasFocus").mockReturnValue(false);
  try {
    fireEvent.blur(holder);
  } finally {
    hasFocus.mockRestore();
  }
  await settleReads();
}

// A switch to another tab or window is not the reader leaving the box opened from a repository
// row's text: inside `NoTooltips` the box stays drawn, opened from "None" or from the
// repository's text, and the focus stays on it, or on its clear control where the reader had
// moved it, for the reader's return.
test("inside NoTooltips a repository box keeps itself and its focus when the window loses the focus", async () => {
  const user = userEvent.setup();
  const clearName = "Clear the repository of CORE-1";
  for (const [name, repo] of ROW_TEXTS) {
    const view = draw(
      <RepoControl inRow issueKey="CORE-1" project="CORE" repo={repo} resolvedRepo={repo} />,
      "inside"
    );
    try {
      await settleReads();
      const scope = within(view.container);
      await user.click(scope.getByRole("button", { name }));
      const box = scope.getByRole("combobox", { name: "Repository of CORE-1" });
      expect(document.activeElement).toBe(box);

      await blurWithTheWindow(box);
      expect(scope.queryByRole("combobox", { name: "Repository of CORE-1" })).toBe(box);
      expect(scope.queryByRole("button", { name })).toBeNull();
      expect(document.activeElement).toBe(box);
      if (repo === null) continue;

      await user.tab();
      const clear = scope.getByRole("button", { name: clearName });
      expect(document.activeElement).toBe(clear);
      await blurWithTheWindow(clear);
      expect(scope.queryByRole("combobox", { name: "Repository of CORE-1" })).toBe(box);
      expect(scope.queryByRole("button", { name: clearName })).toBe(clear);
      expect(scope.queryByRole("button", { name })).toBeNull();
      expect(document.activeElement).toBe(clear);
    } finally {
      undraw(view);
    }
  }
});

// A close of the priorities' picker that changed the set writes it, and the trigger takes back
// the focus the picker held. The trigger is `aria-disabled` while that write is out, on both
// sides of `NoTooltips`, so it keeps the focus and a press of it opens no picker; inside
// `NoTooltips` it stays so until the read of the issue after the write is drawn as well: there
// the write returns its reads, and it stops pending only once they land. Outside, the write stops
// pending as it lands, before its read, as on `main`. A write that fails leaves the set as it was
// and says why on the line. On both sides the focus is on the trigger once the read is drawn, and
// a focus the reader moved elsewhere while the write was out stays where they put it.
test("inside NoTooltips a close of the priorities' picker keeps the focus on its trigger until the issue is read", async () => {
  const user = userEvent.setup();
  for (const surface of ["inside", "outside"] as const) {
    for (const reader of ["waits", "moves on"] as const) {
      for (const write of ["lands", "fails"] as const) {
        const unemulate = emulateChromiumFocusFixup();
        const reads = issueReads([]);
        const written = Promise.withResolvers<Issue>();
        const patchIssue = answerIssuePatches().mockImplementation(() => written.promise);
        const view = draw(
          <>
            <button type="button">Elsewhere</button>
            <ReadPriorityLine inRow={surface === "inside"} read={reads.read} />
          </>,
          surface
        );
        try {
          const scope = within(view.container);
          await scope.findByRole("button", { name: triggerName(surface) });
          const trigger = triggerOf(view, surface);
          trigger.focus();
          await user.keyboard("{Enter}");
          await pickerOf(view);
          const listbox = within(view.baseElement).getByRole("listbox", {
            name: "Priorities options",
          });
          await waitFor(() => expect(within(listbox).getAllByRole("option")).toHaveLength(2));
          // Enter ticks the active row, the first priority, and Escape closes the picker.
          await user.keyboard("{Enter}");
          await user.keyboard("{Escape}");
          await waitFor(() => expect(patchIssue).toHaveBeenCalledTimes(1));
          expect(patchIssue.mock.calls[0]?.[1].advances).toEqual(["evals-now"]);
          await settleReads();
          expect(pickerShown(view)).toBe(false);
          expectRefusedHoldingFocus(trigger);
          await user.keyboard("{Enter}");
          await settleReads();
          expect(pickerShown(view)).toBe(false);
          expectRefusedHoldingFocus(trigger);
          const elsewhere = scope.getByRole("button", { name: "Elsewhere" });
          if (reader === "moves on") elsewhere.focus();

          // The write lands, or fails, and the read after it is held.
          const answerReread = await landHeld(reads.read, () => {
            if (write === "fails") {
              written.reject(new Error("the connection dropped"));
              return;
            }
            reads.advances = ["evals-now"];
            written.resolve({} as Issue);
          });
          expect(trigger.isConnected).toBe(true);
          if (surface === "inside" && reader === "waits") {
            // A press while the read is out opens no picker, and the trigger is still refused.
            await user.keyboard("{Enter}");
            await settleReads();
            expect(pickerShown(view)).toBe(false);
            expectRefusedHoldingFocus(trigger);
          } else if (surface === "outside") {
            // The write stopped pending as it landed, before its read.
            expect(trigger.hasAttribute("aria-disabled")).toBe(false);
            expect(document.activeElement).toBe(reader === "waits" ? trigger : elsewhere);
          }

          answerReread(reads.answer());
          if (write === "lands") {
            await scope.findByRole("link", { name: "#1 Evals collecting data now" });
          } else {
            await scope.findByRole("alert");
          }
          await settleReads();
          expect(trigger.isConnected).toBe(true);
          expect(trigger.hasAttribute("aria-disabled")).toBe(false);
          expect(trigger.hasAttribute("disabled")).toBe(false);
          expect(document.activeElement).toBe(reader === "waits" ? trigger : elsewhere);
          expect(patchIssue).toHaveBeenCalledTimes(1);
        } finally {
          written.resolve({} as Issue);
          patchIssue.mockRestore();
          undraw(view);
          unemulate();
        }
      }
    }
  }
});

// The line's own `disabled`, which today's header sets on a closed issue, disables the picker's
// trigger on both sides of `NoTooltips`. `aria-disabled` holds the trigger only while a write of
// the line is out, and never stands in for the line's `disabled`: a press opens no picker.
test("inside NoTooltips the trigger of a disabled priority line is disabled and opens no picker", async () => {
  const user = userEvent.setup();
  for (const surface of ["inside", "outside"] as const) {
    const view = draw(
      <IssuePriorityLine
        disabled
        inRow={surface === "inside"}
        issue={{ advances: [], advances_revision: 1, key: "CORE-1" }}
      />,
      surface
    );
    try {
      const trigger = triggerOf(view, surface);
      expect(trigger).toBeDisabled();
      expect(trigger.hasAttribute("aria-disabled")).toBe(false);
      await user.click(trigger);
      await settleReads();
      expect(pickerShown(view)).toBe(false);
    } finally {
      undraw(view);
    }
  }
});

/** A document header's approval chip, on the document as `ProofDocument` reads it: an approval
 *  invalidates that read, and the chip draws the document the read answers next. */
function ReadApprovalChip({ id }: { id: string }): ReactNode {
  const read = useQuery({ queryFn: () => api.getArtifact(id), queryKey: ["artifact", id] });
  return read.data === undefined ? null : <ApprovalChip artifact={read.data} variant="header" />;
}

/** The spec as the chip's read answers it before the reader reviews it: awaiting their approval. */
function awaitingSpec(): Artifact {
  return doc(SPEC_ID, "spec.md", { latest_version: 2, state: "awaiting", waiting_on: "human" });
}

/** The reader's review of the spec's version 2, as Dispatch answers it. */
function specReview(state: ArtifactReview["state"], reason: string | null = null): ArtifactReview {
  return {
    actor: { id: "alice", kind: "user" },
    artifact_id: SPEC_ID,
    ask_id: null,
    carries_version: null,
    content_sha256: null,
    content_sha256_source: null,
    created_at: "2026-09-11T00:00:00Z",
    id: "review-1",
    kind: "person",
    reason,
    state,
    version: 2,
  };
}

/** A read a case holds, answering `Answer`: a `spyOn` of an `api` read, or the `read` of
 *  `IssueReads` or `AskReads`. */
interface ReadStub<Answer> {
  readonly mock: { readonly calls: readonly unknown[] };
  mockImplementation(read: () => Promise<Answer>): unknown;
}

/** Lets a write `land` while every call of `read` from here on is held, and waits until the read
 *  the write's invalidation makes has started. Returns what answers the held reads. */
async function landHeld<Answer>(
  read: ReadStub<Answer>,
  land: () => void
): Promise<(answer: Answer) => void> {
  const made = read.mock.calls.length;
  const reread = Promise.withResolvers<Answer>();
  read.mockImplementation(() => reread.promise);
  land();
  await waitFor(() => expect(read).toHaveBeenCalledTimes(made + 1));
  await settleReads();
  return reread.resolve;
}

/** Inside `NoTooltips`, `control` holds the focus and refuses with `aria-disabled`, never
 *  `disabled`. The focus is read first: with `emulateChromiumFocusFixup` installed, a `disabled`
 *  control has dropped it to the body, which is what a reader in Chromium loses. */
function expectRefusedHoldingFocus(control: HTMLElement): void {
  expect(document.activeElement).toBe(control);
  expect(control.getAttribute("aria-disabled")).toBe("true");
  expect(control.hasAttribute("disabled")).toBe(false);
}

/** Outside `NoTooltips`, `control` refuses with `disabled` alone, as on `main`. */
function expectDisabledAsOnMain(control: HTMLElement): void {
  expect(control.hasAttribute("disabled")).toBe(true);
  expect(control.hasAttribute("aria-disabled")).toBe(false);
}

// Approve is refused while its write is out, and inside `NoTooltips` until the read after it is
// drawn as well: there the write returns its reads, and it stops pending only once they land.
// On both sides Approve is `aria-disabled` in place of `disabled`, which drops the focus to the
// body in a browser, so it keeps the focus and a press sends no second approval while the write is
// out: a reader whose approval Dispatch refuses for the form of The Spec meets the refusal with the
// focus where they pressed. Outside `NoTooltips` the write stops pending as it lands, before its
// read. Once that read draws the approval approved, Approve leaves the page: inside, the focus that
// fell with it goes to the chip that replaces it; outside, it falls to the body, and nothing moves
// it.
test("inside NoTooltips Approve pressed by Enter keeps the focus until the approval is read, then hands it to the chip", async () => {
  const user = userEvent.setup();
  const approved = doc(SPEC_ID, "spec.md", { latest_version: 2, state: "approved", version: 2 });
  for (const surface of ["inside", "outside"] as const) {
    const unemulate = emulateChromiumFocusFixup();
    stubs.getArtifact.mockResolvedValue(awaitingSpec());
    const written = Promise.withResolvers<ArtifactReview>();
    const createArtifactReview = spyOn(api, "createArtifactReview").mockImplementation(
      () => written.promise
    );
    const view = draw(<ReadApprovalChip id={SPEC_ID} />, surface);
    try {
      const scope = within(view.container);
      const approve = (await scope.findByRole("button", {
        name: "Approve",
      })) as HTMLButtonElement;
      approve.focus();
      await user.keyboard("{Enter}");
      await waitFor(() => expect(createArtifactReview).toHaveBeenCalledTimes(1));
      await settleReads();
      expectRefusedHoldingFocus(approve);
      await user.keyboard("{Enter}");
      await settleReads();
      expect(createArtifactReview).toHaveBeenCalledTimes(1);

      // The approval lands, and the read after it is held.
      const answerReread = await landHeld(stubs.getArtifact, () =>
        written.resolve(specReview("approved"))
      );
      expect(approve.isConnected).toBe(true);
      if (surface === "inside") {
        // A press while the read is out sends no second approval, and Approve is still refused.
        await user.keyboard("{Enter}");
        await settleReads();
        expect(createArtifactReview).toHaveBeenCalledTimes(1);
        expectRefusedHoldingFocus(approve);
      } else {
        // The write stopped pending as it landed, before its read, and Approve kept the focus.
        expect(approve.hasAttribute("aria-disabled")).toBe(false);
        expect(approve.hasAttribute("disabled")).toBe(false);
        expect(document.activeElement).toBe(approve);
      }

      answerReread(approved);
      const chip = await scope.findByRole("button", { name: "Approved v2" });
      await settleReads();
      expect(approve.isConnected).toBe(false);
      expect(document.activeElement).toBe(surface === "inside" ? chip : document.body);
      expect(createArtifactReview).toHaveBeenCalledTimes(1);
    } finally {
      written.reject(new Error("the connection dropped"));
      createArtifactReview.mockRestore();
      undraw(view);
      unemulate();
    }
  }
});

// A refused approval leaves Approve on the page. Approve held the focus all along, since it was
// never `disabled`, keeps it once the write fails, and takes the next press, which sends the
// approval again, inside `NoTooltips` and outside.
test("inside NoTooltips Approve keeps the focus when its write fails and takes the next press", async () => {
  const user = userEvent.setup();
  for (const surface of ["inside", "outside"] as const) {
    const unemulate = emulateChromiumFocusFixup();
    stubs.getArtifact.mockResolvedValue(awaitingSpec());
    const written = Promise.withResolvers<ArtifactReview>();
    const createArtifactReview = spyOn(api, "createArtifactReview").mockImplementation(
      () => written.promise
    );
    const view = draw(<ReadApprovalChip id={SPEC_ID} />, surface);
    try {
      const scope = within(view.container);
      const approve = (await scope.findByRole("button", {
        name: "Approve",
      })) as HTMLButtonElement;
      approve.focus();
      await user.keyboard("{Enter}");
      await waitFor(() => expect(createArtifactReview).toHaveBeenCalledTimes(1));
      await settleReads();
      expectRefusedHoldingFocus(approve);

      written.reject(new Error("the connection dropped"));
      await waitFor(() => expect(approve.hasAttribute("aria-disabled")).toBe(false));
      await settleReads();
      expect(approve.isConnected).toBe(true);
      expect(approve.hasAttribute("aria-disabled")).toBe(false);
      expect(approve.hasAttribute("disabled")).toBe(false);
      expect(document.activeElement).toBe(approve);

      await user.keyboard("{Enter}");
      await waitFor(() => expect(createArtifactReview).toHaveBeenCalledTimes(2));
    } finally {
      createArtifactReview.mockRestore();
      undraw(view);
      unemulate();
    }
  }
});

// The chip takes the focus from the body alone. A reader who moves on while Approve's write is out
// keeps the focus where they put it once the approval and the read after it land and Approve
// leaves the page, on both sides of `NoTooltips`.
test("inside NoTooltips Approve leaves a focus the reader moved elsewhere where it is", async () => {
  const user = userEvent.setup();
  const approved = doc(SPEC_ID, "spec.md", { latest_version: 2, state: "approved", version: 2 });
  for (const surface of ["inside", "outside"] as const) {
    const unemulate = emulateChromiumFocusFixup();
    stubs.getArtifact.mockResolvedValue(awaitingSpec());
    const written = Promise.withResolvers<ArtifactReview>();
    const createArtifactReview = spyOn(api, "createArtifactReview").mockImplementation(
      () => written.promise
    );
    const view = draw(
      <>
        <ReadApprovalChip id={SPEC_ID} />
        <button type="button">Elsewhere</button>
      </>,
      surface
    );
    try {
      const scope = within(view.container);
      const approve = await scope.findByRole("button", { name: "Approve" });
      approve.focus();
      await user.keyboard("{Enter}");
      await waitFor(() => expect(createArtifactReview).toHaveBeenCalledTimes(1));
      const elsewhere = scope.getByRole("button", { name: "Elsewhere" });
      elsewhere.focus();

      const answerReread = await landHeld(stubs.getArtifact, () =>
        written.resolve(specReview("approved"))
      );
      expect(document.activeElement).toBe(elsewhere);
      answerReread(approved);
      await scope.findByRole("button", { name: "Approved v2" });
      await settleReads();
      expect(approve.isConnected).toBe(false);
      expect(document.activeElement).toBe(elsewhere);
    } finally {
      written.reject(new Error("the connection dropped"));
      createArtifactReview.mockRestore();
      undraw(view);
      unemulate();
    }
  }
});

// A dialog that drops its focus to the body is a keyboard trap broken open. While a change request
// is out, and inside `NoTooltips` until the read after it is drawn as well, the Request changes
// dialog refuses. Inside, its text box is read-only and its Request changes `aria-disabled`, in
// place of the `disabled` that drops the focus in a browser: the focus stays where it is and a
// press sends no second request. Its Cancel reads Close then and is not refused, since a press of
// it closes the dialog as Escape does and leaves the write going. Once the new approval is read
// the dialog closes and gives the focus back to the header's Request changes, which opened it and
// is `aria-disabled` too while the write is out. Outside `NoTooltips` the dialog's Request
// changes, a `RefusableButton`, is held by its `busy` while the write is out
// (`components/held-press.ts`): `aria-disabled`, never `disabled`, it keeps the focus, and a
// press of it sends no second request. The text box, Cancel and the header's Request changes
// are held then too, never `disabled`, and Escape closes the dialog, as on `main`.
test("inside NoTooltips the Request changes dialog keeps its focus until the change request is read", async () => {
  const user = userEvent.setup();
  const reason = "The plan names no owner";
  const changesRequested = doc(SPEC_ID, "spec.md", {
    latest_version: 2,
    state: "changes_requested",
    version: 2,
  });
  for (const surface of ["inside", "outside"] as const) {
    const unemulate = emulateChromiumFocusFixup();
    stubs.getArtifact.mockResolvedValue(awaitingSpec());
    const written = Promise.withResolvers<ArtifactReview>();
    const createArtifactReview = spyOn(api, "createArtifactReview").mockImplementation(
      () => written.promise
    );
    // The registry's dialog binding is what Escape reaches the dialog by.
    const view = draw(
      <KeymapProvider>
        <ReadApprovalChip id={SPEC_ID} />
      </KeymapProvider>,
      surface
    );
    try {
      const scope = within(view.container);
      const requestChanges = await scope.findByRole("button", { name: "Request changes" });
      requestChanges.focus();
      await user.keyboard("{Enter}");
      const dialog = within(await scope.findByRole("dialog", { name: "Request changes" }));
      const box = dialog.getByRole("textbox", { name: "Reason" });
      await user.type(box, reason);
      const submit = dialog.getByRole("button", { name: "Request changes" });
      const cancel = dialog.getByRole("button", { name: "Cancel" });
      act(() => {
        submit.focus();
      });
      await user.keyboard("{Enter}");
      await waitFor(() => expect(createArtifactReview).toHaveBeenCalledTimes(1));
      await waitFor(() => expect(submit.textContent).toBe("Submitting…"));
      await settleReads();

      if (surface === "outside") {
        for (const [control, name] of [
          [box, "the reason box"],
          [submit, "the dialog's Request changes"],
          [cancel, "Cancel"],
          [requestChanges, "the header's Request changes"],
        ] as const) {
          expect(heldNotDisabled(control as HTMLButtonElement, name)).toBe(true);
        }
        expect(box.hasAttribute("readonly")).toBe(true);
        expect(document.activeElement).toBe(submit);
        expectRefusedHoldingFocus(submit);
        await user.keyboard("{Enter}");
        await settleReads();
        expect(createArtifactReview).toHaveBeenCalledTimes(1);
        expectRefusedHoldingFocus(submit);
        await user.keyboard("{Escape}");
        await waitFor(() => expect(scope.queryByRole("dialog")).toBeNull());
        continue;
      }

      expect(box.hasAttribute("disabled")).toBe(false);
      expect(box.hasAttribute("readonly")).toBe(true);
      expect(dialog.queryByRole("button", { name: "Cancel" })).toBeNull();
      const close = dialog.getByRole("button", { name: "Close" });
      expect(close).toBe(cancel);
      expect(close.hasAttribute("aria-disabled")).toBe(false);
      expect(close.hasAttribute("disabled")).toBe(false);
      expect(requestChanges.getAttribute("aria-disabled")).toBe("true");
      expect(requestChanges.hasAttribute("disabled")).toBe(false);
      expectRefusedHoldingFocus(submit);
      await user.keyboard("{Enter}");
      await settleReads();
      expect(createArtifactReview).toHaveBeenCalledTimes(1);
      expectRefusedHoldingFocus(submit);
      expect(requestChanges.getAttribute("aria-disabled")).toBe("true");
      expect(scope.queryByRole("dialog")).not.toBeNull();

      // The change request lands, and the read after it is held.
      submit.focus();
      const answerReread = await landHeld(stubs.getArtifact, () =>
        written.resolve(specReview("changes_requested", reason))
      );
      expect(scope.queryByRole("dialog")).not.toBeNull();
      // A press while the read is out sends no second change request, and the dialog's Request
      // changes is still refused.
      await user.keyboard("{Enter}");
      await settleReads();
      expect(createArtifactReview).toHaveBeenCalledTimes(1);
      expect(submit.textContent).toBe("Submitting…");
      expectRefusedHoldingFocus(submit);

      answerReread(changesRequested);
      await scope.findByRole("button", { name: "Changes requested" });
      await waitFor(() => expect(scope.queryByRole("dialog")).toBeNull());
      await settleReads();
      expect(document.activeElement).toBe(requestChanges);
      expect(requestChanges.hasAttribute("aria-disabled")).toBe(false);
      expect(createArtifactReview).toHaveBeenCalledTimes(1);
    } finally {
      written.reject(new Error("the connection dropped"));
      createArtifactReview.mockRestore();
      undraw(view);
      unemulate();
    }
  }
});

/** Opens the Request changes dialog from the header's Request changes, types `reason` and sends it
 *  by a press of the dialog's own Request changes, then waits until `createArtifactReview`, which
 *  the case stubs, has been called. Returns the chip's Approve, or null where it draws none, and
 *  its Request changes; the dialog is still open. */
async function sendChangeRequest(
  user: UserEvent,
  view: RenderResult,
  createArtifactReview: Mock<typeof api.createArtifactReview>,
  reason: string
): Promise<{ approve: HTMLElement | null; requestChanges: HTMLElement }> {
  const scope = within(view.container);
  const requestChanges = await scope.findByRole("button", { name: "Request changes" });
  const approve = scope.queryByRole("button", { name: "Approve" });
  requestChanges.focus();
  await user.keyboard("{Enter}");
  const dialog = within(await scope.findByRole("dialog", { name: "Request changes" }));
  await user.type(dialog.getByRole("textbox", { name: "Reason" }), reason);
  act(() => {
    dialog.getByRole("button", { name: "Request changes" }).focus();
  });
  await user.keyboard("{Enter}");
  await waitFor(() => expect(createArtifactReview).toHaveBeenCalledTimes(1));
  await settleReads();
  return { approve, requestChanges };
}

/** A refusal Dispatch gives a review: the version it would record has moved on. */
function reviewVersionMoved(): ApiError {
  return new ApiError(409, {
    code: "REVIEW_VERSION_MOVED",
    error: "The review would record version 3; read it first.",
  });
}

// A write keeps trying until Dispatch decides it, and a dialog that refused to close while it did
// would hold the reader behind its focus trap, away from the shell's Stop trying. Inside
// `NoTooltips` Escape closes the Request changes dialog while its change request is out and leaves
// the write going: the dialog gives the focus back to the header's Request changes, which stays
// `aria-disabled` beside Approve, a press of either doing nothing, until the change request lands
// and its read is drawn, and one change request goes out in all. Outside `NoTooltips` Escape
// closes the dialog and lets go of the write, so Approve and Request changes take a press again,
// as on `main`.
test("inside NoTooltips Escape closes the Request changes dialog while its change request is out and leaves the write going", async () => {
  const user = userEvent.setup();
  const reason = "The plan names no owner";
  const changesRequested = doc(SPEC_ID, "spec.md", {
    latest_version: 2,
    state: "changes_requested",
    version: 2,
  });
  for (const surface of ["inside", "outside"] as const) {
    const unemulate = emulateChromiumFocusFixup();
    stubs.getArtifact.mockResolvedValue(awaitingSpec());
    const written = Promise.withResolvers<ArtifactReview>();
    const createArtifactReview = spyOn(api, "createArtifactReview").mockImplementation(
      () => written.promise
    );
    const view = draw(
      <KeymapProvider>
        <ReadApprovalChip id={SPEC_ID} />
      </KeymapProvider>,
      surface
    );
    try {
      const scope = within(view.container);
      const { approve, requestChanges } = await sendChangeRequest(
        user,
        view,
        createArtifactReview,
        reason
      );
      if (approve === null) throw new Error("the chip draws no Approve");
      await user.keyboard("{Escape}");
      await waitFor(() => expect(scope.queryByRole("dialog")).toBeNull());
      await settleReads();

      if (surface === "outside") {
        for (const control of [approve, requestChanges]) {
          expect(control.hasAttribute("disabled")).toBe(false);
          expect(control.hasAttribute("aria-disabled")).toBe(false);
        }
        continue;
      }

      expectRefusedHoldingFocus(requestChanges);
      await user.keyboard("{Enter}");
      await settleReads();
      expect(scope.queryByRole("dialog")).toBeNull();
      expectRefusedHoldingFocus(requestChanges);
      approve.focus();
      expectRefusedHoldingFocus(approve);
      await user.keyboard("{Enter}");
      await settleReads();
      expectRefusedHoldingFocus(approve);
      expect(createArtifactReview).toHaveBeenCalledTimes(1);

      // The change request lands, and the read after it is held: both are still refused.
      requestChanges.focus();
      const answerReread = await landHeld(stubs.getArtifact, () =>
        written.resolve(specReview("changes_requested", reason))
      );
      await user.keyboard("{Enter}");
      await settleReads();
      expect(scope.queryByRole("dialog")).toBeNull();
      expectRefusedHoldingFocus(requestChanges);
      expect(approve.getAttribute("aria-disabled")).toBe("true");

      answerReread(changesRequested);
      await scope.findByRole("button", { name: "Changes requested" });
      await waitFor(() => expect(requestChanges.hasAttribute("aria-disabled")).toBe(false));
      await settleReads();
      expect(document.activeElement).toBe(requestChanges);
      expect(approve.hasAttribute("aria-disabled")).toBe(false);
      expect(scope.queryByRole("dialog")).toBeNull();
      expect(createArtifactReview).toHaveBeenCalledTimes(1);
    } finally {
      written.reject(new Error("the connection dropped"));
      createArtifactReview.mockRestore();
      undraw(view);
      unemulate();
    }
  }
});

// Inside `NoTooltips`, while a change request is out, the Request changes dialog's Cancel reads
// Close and closes the dialog as Escape does, by Enter and by the pointer alike, and leaves the
// write going: the dialog gives the focus back to the header's Request changes, which stays
// `aria-disabled` beside Approve, a press of either doing nothing, until the change request lands
// and its read is drawn, and one change request goes out in all. Once the write has ended, the
// dialog opened next reads Cancel again. Outside `NoTooltips` the button reads Cancel and is
// `disabled` while the write is out, as on `main`.
test("inside NoTooltips the Request changes dialog's Close closes it while its change request is out and leaves the write going", async () => {
  const user = userEvent.setup();
  const reason = "The plan names no owner";
  const changesRequested = doc(SPEC_ID, "spec.md", {
    latest_version: 2,
    state: "changes_requested",
    version: 2,
  });
  for (const press of ["Enter", "click", "outside"] as const) {
    const unemulate = emulateChromiumFocusFixup();
    stubs.getArtifact.mockResolvedValue(awaitingSpec());
    const written = Promise.withResolvers<ArtifactReview>();
    const createArtifactReview = spyOn(api, "createArtifactReview").mockImplementation(
      () => written.promise
    );
    const view = draw(
      <KeymapProvider>
        <ReadApprovalChip id={SPEC_ID} />
      </KeymapProvider>,
      press === "outside" ? "outside" : "inside"
    );
    try {
      const scope = within(view.container);
      const { approve, requestChanges } = await sendChangeRequest(
        user,
        view,
        createArtifactReview,
        reason
      );
      if (approve === null) throw new Error("the chip draws no Approve");
      const dialog = within(scope.getByRole("dialog", { name: "Request changes" }));

      if (press === "outside") {
        expect(dialog.queryByRole("button", { name: "Close" })).toBeNull();
        const cancel = dialog.getByRole("button", { name: "Cancel" }) as HTMLButtonElement;
        expect(heldNotDisabled(cancel, "Cancel")).toBe(true);
        continue;
      }

      expect(dialog.queryByRole("button", { name: "Cancel" })).toBeNull();
      const close = dialog.getByRole("button", { name: "Close" });
      expect(close.hasAttribute("aria-disabled")).toBe(false);
      expect(close.hasAttribute("disabled")).toBe(false);
      if (press === "Enter") {
        close.focus();
        await user.keyboard("{Enter}");
      } else {
        await user.click(close);
      }
      await waitFor(() => expect(scope.queryByRole("dialog")).toBeNull());
      await settleReads();

      // The write goes on: the review was not let go of, so both actions are still refused.
      expectRefusedHoldingFocus(requestChanges);
      await user.keyboard("{Enter}");
      await settleReads();
      expect(scope.queryByRole("dialog")).toBeNull();
      expectRefusedHoldingFocus(requestChanges);
      approve.focus();
      expectRefusedHoldingFocus(approve);
      await user.keyboard("{Enter}");
      await settleReads();
      expectRefusedHoldingFocus(approve);
      expect(createArtifactReview).toHaveBeenCalledTimes(1);

      // The change request lands, and the read after it is held: both are still refused.
      requestChanges.focus();
      const answerReread = await landHeld(stubs.getArtifact, () =>
        written.resolve(specReview("changes_requested", reason))
      );
      await user.keyboard("{Enter}");
      await settleReads();
      expect(scope.queryByRole("dialog")).toBeNull();
      expectRefusedHoldingFocus(requestChanges);
      expect(approve.getAttribute("aria-disabled")).toBe("true");

      answerReread(changesRequested);
      await scope.findByRole("button", { name: "Changes requested" });
      await waitFor(() => expect(requestChanges.hasAttribute("aria-disabled")).toBe(false));
      await settleReads();
      expect(document.activeElement).toBe(requestChanges);
      expect(approve.hasAttribute("aria-disabled")).toBe(false);
      expect(scope.queryByRole("dialog")).toBeNull();
      expect(createArtifactReview).toHaveBeenCalledTimes(1);

      // With the write ended, the dialog opened next reads Cancel again.
      await user.keyboard("{Enter}");
      const next = within(await scope.findByRole("dialog", { name: "Request changes" }));
      await settleReads();
      expect(next.getByRole("button", { name: "Cancel" }).hasAttribute("aria-disabled")).toBe(
        false
      );
      expect(next.queryByRole("button", { name: "Close" })).toBeNull();
    } finally {
      written.reject(new Error("the connection dropped"));
      createArtifactReview.mockRestore();
      undraw(view);
      unemulate();
    }
  }
});

// A change request Dispatch refuses while its dialog is open leaves the dialog open with its error
// and the reason the reader wrote. On both sides of `NoTooltips` nothing in it was `disabled`:
// inside the dialog refuses with `aria-disabled`, and outside its Request changes, a
// `RefusableButton`, is held by its `busy` while the write is out, as
// `main` holds a press (`components/held-press.ts`). So the focus stays on its Request changes,
// and the next press there sends the change request again. Once nothing is out Escape closes the
// dialog and gives the focus back to the header's Request changes.
test("inside NoTooltips a refused change request keeps its dialog, its error and its focus", async () => {
  const user = userEvent.setup();
  const reason = "The plan names no owner";
  for (const surface of ["inside", "outside"] as const) {
    const unemulate = emulateChromiumFocusFixup();
    stubs.getArtifact.mockResolvedValue(awaitingSpec());
    const refuse: ((error: Error) => void)[] = [];
    const createArtifactReview = spyOn(api, "createArtifactReview").mockImplementation(() => {
      const written = Promise.withResolvers<ArtifactReview>();
      refuse.push(written.reject);
      return written.promise;
    });
    const view = draw(
      <KeymapProvider>
        <ReadApprovalChip id={SPEC_ID} />
      </KeymapProvider>,
      surface
    );
    try {
      const scope = within(view.container);
      const { requestChanges } = await sendChangeRequest(user, view, createArtifactReview, reason);
      const box = scope.getByRole("dialog", { name: "Request changes" });
      const dialog = within(box);
      const submit = dialog.getByRole("button", { name: "Submitting…" });
      for (const sent of [1, 2]) {
        if (sent === 2) {
          await user.keyboard("{Enter}");
          await waitFor(() => expect(createArtifactReview).toHaveBeenCalledTimes(2));
          await settleReads();
        }
        expect(dialog.queryByRole("alert")).toBeNull();
        refuse.at(-1)?.(reviewVersionMoved());
        const alert = await dialog.findByRole("alert");
        await settleReads();
        expect(alert.textContent).toBe("Could not request changes. Try again.");
        expect(scope.getByRole("dialog", { name: "Request changes" })).toBe(box);
        expect(dialog.getByRole("textbox", { name: "Reason" })).toHaveValue(reason);
        expect(submit.hasAttribute("disabled")).toBe(false);
        expect(submit.hasAttribute("aria-disabled")).toBe(false);
        expect(document.activeElement).toBe(submit);
      }

      await user.keyboard("{Escape}");
      await waitFor(() => expect(scope.queryByRole("dialog")).toBeNull());
      await settleReads();
      expect(document.activeElement).toBe(requestChanges);
      expect(requestChanges.hasAttribute("disabled")).toBe(false);
      expect(requestChanges.hasAttribute("aria-disabled")).toBe(false);
      expect(createArtifactReview).toHaveBeenCalledTimes(2);
    } finally {
      createArtifactReview.mockRestore();
      undraw(view);
      unemulate();
    }
  }
});

// A change request refused after the reader closed its dialog leaves nothing refused. Inside
// `NoTooltips` the refusal moves no focus: it stays on the header's Request changes, where the
// dialog gave it back, and Request changes opens the dialog again, which shows the refusal, as
// `main`'s dialog shows any refusal of a review left over. Outside `NoTooltips` Escape let go of
// the write, and the dialog opens again with no error, as on `main`.
test("inside NoTooltips a change request refused after its dialog closed lets the dialog open again", async () => {
  const user = userEvent.setup();
  for (const surface of ["inside", "outside"] as const) {
    const unemulate = emulateChromiumFocusFixup();
    stubs.getArtifact.mockResolvedValue(awaitingSpec());
    const written = Promise.withResolvers<ArtifactReview>();
    const createArtifactReview = spyOn(api, "createArtifactReview").mockImplementation(
      () => written.promise
    );
    const view = draw(
      <KeymapProvider>
        <ReadApprovalChip id={SPEC_ID} />
      </KeymapProvider>,
      surface
    );
    try {
      const scope = within(view.container);
      const { approve, requestChanges } = await sendChangeRequest(
        user,
        view,
        createArtifactReview,
        "The plan names no owner"
      );
      await user.keyboard("{Escape}");
      await waitFor(() => expect(scope.queryByRole("dialog")).toBeNull());
      await settleReads();
      written.reject(reviewVersionMoved());
      await waitFor(() => expect(requestChanges.hasAttribute("aria-disabled")).toBe(false));
      await settleReads();
      expect(document.activeElement).toBe(requestChanges);
      for (const control of [approve, requestChanges]) {
        expect(control?.hasAttribute("disabled")).toBe(false);
        expect(control?.hasAttribute("aria-disabled")).toBe(false);
      }

      await user.keyboard("{Enter}");
      const dialog = within(await scope.findByRole("dialog", { name: "Request changes" }));
      await settleReads();
      expect(dialog.getByRole("textbox", { name: "Reason" })).toHaveValue("");
      expect(dialog.queryByRole("alert")?.textContent).toBe(
        surface === "inside" ? "Could not request changes. Try again." : undefined
      );
      await user.keyboard("{Escape}");
      await waitFor(() => expect(scope.queryByRole("dialog")).toBeNull());
      await settleReads();
      expect(document.activeElement).toBe(requestChanges);
      expect(createArtifactReview).toHaveBeenCalledTimes(1);
    } finally {
      createArtifactReview.mockRestore();
      undraw(view);
      unemulate();
    }
  }
});

// While Approve's write is out, and inside `NoTooltips` until the read after it is drawn as well,
// Request changes is refused too. Inside it is `aria-disabled` in place of `disabled`, which
// refuses no press by itself, so the button's own press does nothing then: no dialog opens over a
// write that is out, and the focus stays on the button, where the approval's read leaves it.
// Outside `NoTooltips` it is held the same way while the write is out, never `disabled`.
test("inside NoTooltips Request changes opens no dialog while Approve's write is out", async () => {
  const user = userEvent.setup();
  const approved = doc(SPEC_ID, "spec.md", { latest_version: 2, state: "approved", version: 2 });
  for (const surface of ["inside", "outside"] as const) {
    const unemulate = emulateChromiumFocusFixup();
    stubs.getArtifact.mockResolvedValue(awaitingSpec());
    const written = Promise.withResolvers<ArtifactReview>();
    const createArtifactReview = spyOn(api, "createArtifactReview").mockImplementation(
      () => written.promise
    );
    const view = draw(<ReadApprovalChip id={SPEC_ID} />, surface);
    try {
      const scope = within(view.container);
      const approve = await scope.findByRole("button", { name: "Approve" });
      approve.focus();
      await user.keyboard("{Enter}");
      await waitFor(() => expect(createArtifactReview).toHaveBeenCalledTimes(1));
      await settleReads();
      const requestChanges = scope.getByRole("button", { name: "Request changes" });
      if (surface === "outside") {
        expect(heldNotDisabled(requestChanges as HTMLButtonElement, "Request changes")).toBe(true);
        continue;
      }

      requestChanges.focus();
      expectRefusedHoldingFocus(requestChanges);
      await user.keyboard("{Enter}");
      await settleReads();
      expect(scope.queryByRole("dialog")).toBeNull();
      expectRefusedHoldingFocus(requestChanges);

      // The approval lands and the read after it is held: a press then opens no dialog either.
      const answerReread = await landHeld(stubs.getArtifact, () =>
        written.resolve(specReview("approved"))
      );
      expect(document.activeElement).toBe(requestChanges);
      await user.keyboard("{Enter}");
      await settleReads();
      expect(scope.queryByRole("dialog")).toBeNull();
      expectRefusedHoldingFocus(requestChanges);

      answerReread(approved);
      await scope.findByRole("button", { name: "Approved v2" });
      await settleReads();
      expect(requestChanges.hasAttribute("aria-disabled")).toBe(false);
      expect(document.activeElement).toBe(requestChanges);
      expect(scope.queryByRole("dialog")).toBeNull();
      expect(createArtifactReview).toHaveBeenCalledTimes(1);
    } finally {
      written.reject(new Error("the connection dropped"));
      createArtifactReview.mockRestore();
      undraw(view);
      unemulate();
    }
  }
});

/** The chip as a header that draws its actions only while its request waits draws it, as the new
 *  page's header does: the read after a review then removes Approve and Request changes. */
function ReadWaitingApprovalChip({ id }: { id: string }): ReactNode {
  const read = useQuery({ queryFn: () => api.getArtifact(id), queryKey: ["artifact", id] });
  return read.data === undefined ? null : (
    <ApprovalChip
      artifact={read.data}
      showActions={read.data.approval?.state === "awaiting"}
      variant="header"
    />
  );
}

// Where the read after a change request removes Request changes, the dialog has no opener to give
// the focus back to. Inside `NoTooltips` the chip's one hand-over then goes to the chip, as it does
// once an approval removes Approve, and not to the body. Outside `NoTooltips` the chip moves no
// focus, as on `main`.
test("inside NoTooltips a change request whose read removes Request changes hands the focus to the chip", async () => {
  const user = userEvent.setup();
  const changesRequested = doc(SPEC_ID, "spec.md", {
    latest_version: 2,
    state: "changes_requested",
    version: 2,
  });
  for (const surface of ["inside", "outside"] as const) {
    let read = awaitingSpec();
    stubs.getArtifact.mockImplementation(async () => read);
    const createArtifactReview = spyOn(api, "createArtifactReview").mockImplementation(async () => {
      read = changesRequested;
      return specReview("changes_requested", "The plan names no owner");
    });
    const view = draw(<ReadWaitingApprovalChip id={SPEC_ID} />, surface);
    try {
      const scope = within(view.container);
      const requestChanges = await scope.findByRole("button", { name: "Request changes" });
      requestChanges.focus();
      await user.keyboard("{Enter}");
      const dialog = within(await scope.findByRole("dialog", { name: "Request changes" }));
      await user.type(dialog.getByRole("textbox", { name: "Reason" }), "The plan names no owner");
      act(() => {
        dialog.getByRole("button", { name: "Request changes" }).focus();
      });
      await user.keyboard("{Enter}");
      const chip = await scope.findByRole("button", { name: "Changes requested" });
      await waitFor(() => expect(scope.queryByRole("dialog")).toBeNull());
      await settleReads();
      expect(createArtifactReview).toHaveBeenCalledTimes(1);
      expect(scope.queryByRole("button", { name: "Request changes" })).toBeNull();
      expect(document.activeElement).toBe(surface === "inside" ? chip : document.body);
    } finally {
      createArtifactReview.mockRestore();
      undraw(view);
    }
  }
});

// A change request whose dialog the reader closed while it was out had the focus given back to
// Request changes at once. Inside `NoTooltips`, once the change request lands and its read removes
// Request changes, the chip's one hand-over takes the focus that fell to the body, as it does when
// the dialog stays open to the end. Outside `NoTooltips` the chip moves no focus, as on `main`.
test("inside NoTooltips a change request whose dialog was closed hands the focus to the chip once its read removes Request changes", async () => {
  const user = userEvent.setup();
  const reason = "The plan names no owner";
  const changesRequested = doc(SPEC_ID, "spec.md", {
    latest_version: 2,
    state: "changes_requested",
    version: 2,
  });
  for (const surface of ["inside", "outside"] as const) {
    const unemulate = emulateChromiumFocusFixup();
    stubs.getArtifact.mockResolvedValue(awaitingSpec());
    const written = Promise.withResolvers<ArtifactReview>();
    const createArtifactReview = spyOn(api, "createArtifactReview").mockImplementation(
      () => written.promise
    );
    const view = draw(
      <KeymapProvider>
        <ReadWaitingApprovalChip id={SPEC_ID} />
      </KeymapProvider>,
      surface
    );
    try {
      const scope = within(view.container);
      const { requestChanges } = await sendChangeRequest(user, view, createArtifactReview, reason);
      await user.keyboard("{Escape}");
      await waitFor(() => expect(scope.queryByRole("dialog")).toBeNull());
      await settleReads();
      expect(document.activeElement).toBe(requestChanges);

      const answerReread = await landHeld(stubs.getArtifact, () =>
        written.resolve(specReview("changes_requested", reason))
      );
      answerReread(changesRequested);
      const chip = await scope.findByRole("button", { name: "Changes requested" });
      await waitFor(() => expect(requestChanges.isConnected).toBe(false));
      await settleReads();
      expect(document.activeElement).toBe(surface === "inside" ? chip : document.body);
      expect(createArtifactReview).toHaveBeenCalledTimes(1);
    } finally {
      written.reject(new Error("the connection dropped"));
      createArtifactReview.mockRestore();
      undraw(view);
      unemulate();
    }
  }
});

/** Runs `run` with `copyText`'s fallback as a browser runs it: `document.execCommand` copies, and
 *  each command it is given is recorded in `copied`; the temporary text box's `select()` takes the
 *  focus. The clipboard a case sets (`setClipboard`) is put back after. */
async function withCopyFallback(run: (copied: string[]) => Promise<void>): Promise<void> {
  const originalClipboard = navigator.clipboard;
  const originalExecCommand = document.execCommand;
  const copied: string[] = [];
  Object.defineProperty(document, "execCommand", {
    configurable: true,
    value: (command: string) => {
      copied.push(command);
      return true;
    },
  });
  // A browser's `select()` focuses the text box; happy-dom's only selects its text.
  const select = spyOn(HTMLTextAreaElement.prototype, "select").mockImplementation(function (
    this: HTMLTextAreaElement
  ) {
    this.focus();
  });
  try {
    await run(copied);
  } finally {
    select.mockRestore();
    setClipboard(originalClipboard);
    Object.defineProperty(document, "execCommand", {
      configurable: true,
      value: originalExecCommand,
    });
  }
}

/** Gives the page `clipboard`: `undefined`, as on an origin that is not secure, or a clipboard
 *  whose `writeText` answers as the case says. */
function setClipboard(clipboard: Pick<Clipboard, "writeText"> | undefined): void {
  Object.defineProperty(navigator, "clipboard", { configurable: true, value: clipboard });
}

// Where the clipboard is missing (an origin that is not secure) or refuses, `copyText` copies
// through a temporary text box that takes the focus and leaves the page, and gives the focus back
// to the element that had it. On either surface the focus is on the copy button after each copy:
// at once where the clipboard is missing, and once the copy settles where the clipboard refused,
// on a second press made while the first copy's "Copied" still shows too.
test("inside NoTooltips a copy pressed by Enter keeps the focus on its button", async () => {
  const user = userEvent.setup();
  await withCopyFallback(async (copied) => {
    for (const surface of ["inside", "outside"] as const) {
      for (const clipboard of ["missing", "refusing"] as const) {
        setClipboard(
          clipboard === "missing"
            ? undefined
            : { writeText: async () => Promise.reject(new Error("denied")) }
        );
        copied.length = 0;
        const view = draw(<CopyButton value="CORE-1" what="issue key" />, surface);
        try {
          const scope = within(view.container);
          const button = scope.getByRole("button", { name: "Copy issue key CORE-1" });
          for (let press = 0; press < 2; press += 1) {
            // The second press is made within the first copy's 1.5 s, while its "Copied" shows.
            if (press > 0) expect(scope.queryByText("Copied")).not.toBeNull();
            button.focus();
            await user.keyboard("{Enter}");
            await scope.findByText("Copied");
            await settleReads();
            expect(copied).toHaveLength(press + 1);
            const focus =
              document.activeElement === button
                ? "the copy button"
                : document.activeElement === document.body
                  ? "the body"
                  : document.activeElement?.outerHTML;
            expect({ clipboard, focus, press, surface }).toEqual({
              clipboard,
              focus: "the copy button",
              press,
              surface,
            });
          }
        } finally {
          undraw(view);
        }
      }
    }
  });
});

// A reader who moves the focus to another control while a copy is out keeps it there: the
// clipboard refuses after the move, and the fallback's text box takes the focus and gives it back
// to where the reader put it, not to the copy button, on either surface.
test("inside NoTooltips a copy leaves a focus the reader moved elsewhere where it is", async () => {
  const user = userEvent.setup();
  await withCopyFallback(async (copied) => {
    for (const surface of ["inside", "outside"] as const) {
      const refused = Promise.withResolvers<void>();
      setClipboard({ writeText: () => refused.promise });
      copied.length = 0;
      const view = draw(
        <>
          <CopyButton value="CORE-1" what="issue key" />
          <button type="button">Elsewhere</button>
        </>,
        surface
      );
      try {
        const scope = within(view.container);
        const button = scope.getByRole("button", { name: "Copy issue key CORE-1" });
        const elsewhere = scope.getByRole("button", { name: "Elsewhere" });
        button.focus();
        await user.keyboard("{Enter}");
        await settleReads();
        // The copy is out: the clipboard has not answered, and the fallback has not run.
        expect(copied).toEqual([]);
        expect(document.activeElement).toBe(button);

        elsewhere.focus();
        refused.reject(new Error("denied"));
        await scope.findByText("Copied");
        await settleReads();
        expect(copied).toEqual(["copy"]);
        expect(document.activeElement, surface).toBe(elsewhere);
      } finally {
        undraw(view);
      }
    }
  });
});

// A copy's write to the clipboard is the button's write: inside `NoTooltips` a press while it is
// out does nothing, so a second Enter makes no second write and draws no "Copied" before the first
// write lands, and the focus stays on the button, which says it is refused (`aria-disabled`) until
// the write lands and no longer after. Once the write lands, a press made while "Copied" shows
// copies again. Outside `NoTooltips` each press writes and the button is never marked refused, as
// on `main`.
test("inside NoTooltips a copy pressed again by Enter while its write is out makes no second write", async () => {
  const user = userEvent.setup();
  const originalClipboard = navigator.clipboard;
  const writes: { resolve: () => void }[] = [];
  setClipboard({
    writeText: () => {
      const write = Promise.withResolvers<void>();
      writes.push(write);
      return write.promise;
    },
  });
  try {
    for (const surface of ["inside", "outside"] as const) {
      writes.length = 0;
      const view = draw(<CopyButton value="CORE-1" what="issue key" />, surface);
      try {
        const scope = within(view.container);
        const button = scope.getByRole("button", { name: "Copy issue key CORE-1" });
        button.focus();
        await user.keyboard("{Enter}");
        await waitFor(() => expect(writes).toHaveLength(1));
        await user.keyboard("{Enter}");
        await settleReads();
        expect(writes).toHaveLength(surface === "inside" ? 1 : 2);
        if (surface === "inside") {
          expect(scope.queryByText("Copied")).toBeNull();
          expect(document.activeElement).toBe(button);
          expect(button.getAttribute("aria-disabled")).toBe("true");
        } else {
          expect(button.hasAttribute("aria-disabled")).toBe(false);
        }
        for (const write of writes) write.resolve();
        await scope.findByText("Copied");
        // The mark goes in the render after the one that draws Copied, so the case waits for it.
        await waitFor(() => expect(button.hasAttribute("aria-disabled")).toBe(false));
        if (surface === "inside") {
          await user.keyboard("{Enter}");
          await waitFor(() => expect(writes).toHaveLength(2));
          expect(document.activeElement).toBe(button);
          expect(button.getAttribute("aria-disabled")).toBe("true");
        }
      } finally {
        for (const write of writes) write.resolve();
        undraw(view);
      }
    }
  } finally {
    setClipboard(originalClipboard);
  }
});

/** CORE-1's priority line on the issue as `read` answers it: a write of what the issue advances
 *  invalidates that read, and the line draws what the read answers next. `inRow` is the line's. */
function ReadPriorityLine({
  inRow = false,
  read,
}: {
  inRow?: boolean;
  read: () => Promise<Pick<Issue, "advances" | "advances_revision" | "key">>;
}): ReactNode {
  const issue = useQuery({ queryFn: read, queryKey: ["issue", "CORE-1"] });
  return issue.data === undefined ? null : (
    <IssuePriorityLine disabled={false} inRow={inRow} issue={issue.data} />
  );
}

/** CORE-1's reads, as `ReadPriorityLine` makes them (`read`). Until `landHeld` holds `read`, each
 *  answers `answer()`: the issue advancing, as its own, what `advances` holds as it answers. */
interface IssueReads {
  advances: readonly string[];
  readonly answer: () => Pick<Issue, "advances" | "advances_revision" | "key">;
  readonly read: Mock<() => Promise<Pick<Issue, "advances" | "advances_revision" | "key">>>;
}

function issueReads(advances: readonly string[]): IssueReads {
  const reads: IssueReads = {
    advances,
    answer: () => ({
      advances: reads.advances.map((id) => ({ id, inherited: false })),
      advances_revision: 1,
      key: "CORE-1",
    }),
    read: mock(async () => reads.answer()),
  };
  return reads;
}

/** What Dispatch answers a rebuild that restored the document's latest saved version. */
const rebuiltReport: ArtifactRebuildReport = {
  head: 1,
  removed_checkpoints: 0,
  removed_snapshots: 0,
  removed_updates: 3,
  source_version: 1,
  validation_error: "decode live document: unexpected end of input",
};

// Rebuild is refused while its write is out, and inside `NoTooltips` until the read of the
// document after it is drawn as well: there the rebuild returns its reads, and it stops pending
// only once they land. Inside, it says so with `aria-disabled` in place of `disabled`, which drops
// the focus in a browser, so it keeps its focus, and a press then asks nothing and sends no second
// rebuild, while the rebuild is out and while its read is. Once the text reads, the offer leaves
// the page with Rebuild, which hands its focus to nothing: that is the page's own to place. A
// focus the reader moved elsewhere while the rebuild was out stays where they put it. Outside
// `NoTooltips` Rebuild is `disabled` while the rebuild alone is out, as on `main`.
test("inside NoTooltips Rebuild keeps its focus until the rebuilt document is read", async () => {
  const user = userEvent.setup();
  const confirm = spyOn(window, "confirm").mockReturnValue(true);
  try {
    for (const surface of ["inside", "outside"] as const) {
      for (const reader of ["waits", "moves on"] as const) {
        confirm.mockClear();
        const unemulate = emulateChromiumFocusFixup();
        // Every text read is refused, however many the load makes.
        stubs.getArtifactText.mockRejectedValue(
          new ApiError(409, {
            code: "DOCUMENT_UNLOADABLE",
            error: "The stored history cannot load.",
          })
        );
        const rebuilt = Promise.withResolvers<ArtifactRebuildReport>();
        const rebuildArtifact = spyOn(api, "rebuildArtifact").mockImplementation(
          () => rebuilt.promise
        );
        const view = draw(
          <>
            <button type="button">Elsewhere</button>
            {proofDocument()}
          </>,
          surface
        );
        try {
          const scope = within(view.container);
          const rebuild = await scope.findByRole("button", {
            name: "Rebuild from the latest version",
          });
          rebuild.focus();
          await user.keyboard("{Enter}");
          await waitFor(() => expect(rebuildArtifact).toHaveBeenCalledTimes(1));
          await waitFor(() => expect(rebuild.textContent).toBe("Rebuilding…"));
          await settleReads();
          if (surface === "inside") {
            expectRefusedHoldingFocus(rebuild);
            await user.keyboard("{Enter}");
            await settleReads();
            expectRefusedHoldingFocus(rebuild);
          } else {
            expectDisabledAsOnMain(rebuild);
            expect(document.activeElement).toBe(document.body);
          }
          expect(confirm).toHaveBeenCalledTimes(1);
          expect(rebuildArtifact).toHaveBeenCalledTimes(1);
          const elsewhere = scope.getByRole("button", { name: "Elsewhere" });
          if (reader === "moves on") elsewhere.focus();

          // The rebuild lands, and the read of the document's text after it is held.
          const answerReread = await landHeld(stubs.getArtifactText, () =>
            rebuilt.resolve(rebuiltReport)
          );
          expect(rebuild.isConnected).toBe(true);
          if (surface === "inside" && reader === "waits") {
            // A press while the read is out asks nothing and sends no second rebuild, and
            // Rebuild is still refused.
            await user.keyboard("{Enter}");
            await settleReads();
            expect(confirm).toHaveBeenCalledTimes(1);
            expect(rebuildArtifact).toHaveBeenCalledTimes(1);
            expectRefusedHoldingFocus(rebuild);
          }
          if (surface === "inside") {
            expect(rebuild.textContent).toBe("Rebuilding…");
          } else {
            // The rebuild stopped pending as it landed, before its read.
            expect(rebuild.hasAttribute("disabled")).toBe(false);
            expect(rebuild.textContent).toBe("Rebuild from the latest version");
          }

          answerReread({
            markdown: "The live document",
            token: "sha256:spec-text",
            version: null,
            unsettled: true,
          });
          await waitFor(() => expect(rebuild.isConnected).toBe(false));
          await settleReads();
          expect(document.activeElement).toBe(reader === "waits" ? document.body : elsewhere);
          expect(confirm).toHaveBeenCalledTimes(1);
          expect(rebuildArtifact).toHaveBeenCalledTimes(1);
        } finally {
          rebuilt.reject(
            new ApiError(422, {
              code: "REBUILD_REFUSED",
              error: "The history cannot be rebuilt now.",
            })
          );
          undraw(view);
          rebuildArtifact.mockRestore();
          unemulate();
        }
      }
    }
  } finally {
    confirm.mockRestore();
  }
});

/** An issue the identity block's typed editors edit: the margin fixture's issue, with no
 *  documents, as `shared-writes.test.ts` builds its own. */
const fieldIssue: IssueDetails = {
  ...marginIssue,
  artifacts: [],
  last_seq: 250,
  primary_artifact_id: "",
  status: "todo",
};

const fieldState: UserIssueState = { dismissed: [], last_read_seq: 0, pinned: false, seq: 0 };

/** The identity block's editor of `field`, open as the page opens it: on the drafts of the
 *  page's `useIssueHeaderWrites`, and closed by its `onClose`, which `onClose` here is told of. */
function OpenFieldForm({ field, onClose }: { field: IssueField; onClose: () => void }): ReactNode {
  const writes = useIssueHeaderWrites(fieldIssue, fieldState);
  const [open, setOpen] = useState<IssueField | null>(field);
  return (
    <IssueFieldForms
      field={open}
      isClosed={false}
      issue={fieldIssue}
      onClose={() => {
        onClose();
        setOpen(null);
      }}
      writes={writes}
    />
  );
}

/** Presses Escape in the `field` box, open in Details on a phone, and checks that the press
 *  closed the box alone: the box is gone, its `onClose` ran, and the press, marked
 *  `defaultPrevented`, passed the sheet's dialog binding by. A second Escape, with the box gone,
 *  closes the sheet, so the binding the first press passed is one that would have closed it. */
async function escapeInFieldBox(field: IssueField, label: string): Promise<void> {
  const user = userEvent.setup();
  // What each Escape closed, in order.
  const closed: string[] = [];
  const escapes = recordEscapes();
  const view = draw(
    <KeymapProvider>
      <EscapeSheet onClose={() => closed.push("sheet")}>
        <OpenFieldForm field={field} onClose={() => closed.push("box")} />
      </EscapeSheet>
    </KeymapProvider>,
    "inside"
  );
  try {
    const box = within(view.container).getByRole("textbox", { name: label });
    await waitFor(() => expect(document.activeElement).toBe(box));

    await user.keyboard("{Escape}");
    expect(within(view.container).queryByRole("textbox", { name: label })).toBeNull();
    expect(closed).toEqual(["box"]);
    expect(escapes.presses.map((event) => event.defaultPrevented)).toEqual([true]);

    await user.keyboard("{Escape}");
    expect(closed).toEqual(["box", "sheet"]);
  } finally {
    escapes.stop();
    undraw(view);
  }
}

// An editor's Escape is the editor's: it closes the box, and Details, a sheet on a phone that
// closes on Escape too, stays open around it.
test("Escape in the route box closes the box and leaves Details open", async () => {
  await escapeInFieldBox("route", PROPERTY_LABELS.route);
});

test("Escape in the parent box closes the box and leaves Details open", async () => {
  await escapeInFieldBox("parent", PROPERTY_LABELS.parent);
});

/** An editor's two buttons in a form of its own, whose save is out from a submit until `saved`
 *  settles: `saving` and `waiting` hold then, as an editor that draws its refusal in itself holds
 *  them. `onSubmit` and `onCancel` hear each submit of the form and each cancel. */
function HeldSaveForm({
  onCancel,
  onSubmit,
  saved,
}: {
  onCancel: () => void;
  onSubmit: () => void;
  saved: Promise<void>;
}): ReactNode {
  const [out, setOut] = useState(false);
  return (
    <form
      onSubmit={(event) => {
        event.preventDefault();
        onSubmit();
        setOut(true);
        void saved.then(() => setOut(false));
      }}
    >
      <input aria-label={PROPERTY_LABELS.route} />
      <FormActions
        cancel={onCancel}
        saveLabel={CONTROL_LABELS.save_route}
        saving={out}
        waiting={out}
      />
    </form>
  );
}

// An editor's Save and Cancel refuse a press with `aria-disabled` while its save is out, never
// `disabled`, which drops the focus to the body in a browser: Save, pressed by Enter, keeps the
// focus, and neither Enter on it again nor Enter in the box, which clicks it too, submits again;
// Cancel, while the editor waits for that save, keeps the focus as well and cancels nothing. Once
// the save lands both take a press again. The editors are drawn only on the new issue page, so
// the case is drawn inside `NoTooltips` alone.
test("inside NoTooltips an editor's Save and Cancel keep the focus while its save is out", async () => {
  const user = userEvent.setup();
  const unemulate = emulateChromiumFocusFixup();
  const saved = Promise.withResolvers<void>();
  let submits = 0;
  let cancels = 0;
  const view = draw(
    <HeldSaveForm
      onCancel={() => {
        cancels += 1;
      }}
      onSubmit={() => {
        submits += 1;
      }}
      saved={saved.promise}
    />,
    "inside"
  );
  try {
    const scope = within(view.container);
    const save = scope.getByRole("button", { name: CONTROL_LABELS.save_route });
    const cancel = scope.getByRole("button", { name: CONTROL_LABELS.cancel });
    const box = scope.getByRole("textbox", { name: PROPERTY_LABELS.route });
    save.focus();
    await user.keyboard("{Enter}");
    await settleReads();
    expect(submits).toBe(1);
    expectRefusedHoldingFocus(save);
    await user.keyboard("{Enter}");
    await settleReads();
    expect(submits).toBe(1);
    expectRefusedHoldingFocus(save);

    box.focus();
    await user.keyboard("{Enter}");
    await settleReads();
    expect(submits).toBe(1);
    expect(document.activeElement).toBe(box);

    cancel.focus();
    expectRefusedHoldingFocus(cancel);
    await user.keyboard("{Enter}");
    await settleReads();
    expect(cancels).toBe(0);
    expectRefusedHoldingFocus(cancel);

    saved.resolve();
    await waitFor(() => expect(cancel.hasAttribute("aria-disabled")).toBe(false));
    expect(save.hasAttribute("aria-disabled")).toBe(false);
    await user.keyboard("{Enter}");
    expect(cancels).toBe(1);
  } finally {
    saved.resolve();
    undraw(view);
    unemulate();
  }
});

/** The identity block's two editors, each by the property's word its box is named by and the
 *  word on its Save. */
const FIELD_EDITORS = [
  ["route", PROPERTY_LABELS.route, CONTROL_LABELS.save_route],
  ["parent", PROPERTY_LABELS.parent, CONTROL_LABELS.save_parent],
] as const;

// An editor's Escape is the editor's from its buttons as well as from its box: Escape on Save or
// on Cancel closes the editor once, and the press, marked `defaultPrevented`, passes by the dialog
// binding of Details, a sheet on a phone that closes on Escape too. A second Escape, with the
// editor gone, closes the sheet, so the binding the first press passed is one that would have
// closed it. The editors are drawn only on the new issue page, so the case is drawn inside
// `NoTooltips` alone.
test("inside NoTooltips Escape on an editor's Save or Cancel closes the editor and not the sheet around it", async () => {
  const user = userEvent.setup();
  for (const [field, label, saveLabel] of FIELD_EDITORS) {
    for (const pressed of [saveLabel, CONTROL_LABELS.cancel]) {
      // What each Escape closed, in order.
      const closed: string[] = [];
      const escapes = recordEscapes();
      const view = draw(
        <KeymapProvider>
          <EscapeSheet onClose={() => closed.push("sheet")}>
            <OpenFieldForm field={field} onClose={() => closed.push("editor")} />
          </EscapeSheet>
        </KeymapProvider>,
        "inside"
      );
      try {
        const scope = within(view.container);
        const box = scope.getByRole("textbox", { name: label });
        await waitFor(() => expect(document.activeElement).toBe(box));
        const button = scope.getByRole("button", { name: pressed });
        await act(async () => button.focus());
        expect(document.activeElement).toBe(button);

        await user.keyboard("{Escape}");
        expect(closed).toEqual(["editor"]);
        expect(escapes.presses.map((event) => event.defaultPrevented)).toEqual([true]);
        expect(scope.queryByRole("textbox", { name: label })).toBeNull();

        await user.keyboard("{Escape}");
        expect(closed).toEqual(["editor", "sheet"]);
      } finally {
        escapes.stop();
        undraw(view);
      }
    }
  }
});

/** A control a reader types or picks a draft in, as Details on a phone draws it. */
interface DraftControl {
  readonly surface: Surface;
  /** The control as the page draws it, open or not yet. */
  readonly node: ReactNode;
  /** What the reader types or picks in the control's field. */
  readonly draft: string;
  /** Opens the control if it is not open, puts `draft` in its field, and answers that field,
   *  which holds the focus. */
  readonly open: (view: RenderResult, user: UserEvent, draft: string) => Promise<HTMLInputElement>;
  /** The control's field while the control is open, else null. */
  readonly fieldOf: (view: RenderResult) => HTMLElement | null;
}

/** Each control a reader types or picks a draft in that its own Escape closes: the route and
 *  parent editors inside `NoTooltips`, and the shared Repository list outside it. The repository
 *  box a row of Details draws inside `NoTooltips` takes the same keys in `RepoControl.test.tsx`,
 *  marked either way. */
const DRAFT_CONTROLS: readonly DraftControl[] = [
  ...FIELD_EDITORS.map(
    ([field, label]): DraftControl => ({
      draft: field === "route" ? "role:reviewer" : "CORE-12",
      fieldOf: (view) => within(view.container).queryByRole("textbox", { name: label }),
      node: <OpenFieldForm field={field} onClose={() => undefined} />,
      open: async (view, user, draft) => {
        const box = within(view.container).getByRole("textbox", {
          name: label,
        }) as HTMLInputElement;
        await waitFor(() => expect(document.activeElement).toBe(box));
        await user.clear(box);
        await user.keyboard(draft);
        return box;
      },
      surface: "inside",
    })
  ),
  {
    draft: "acme/web",
    fieldOf: (view) =>
      within(view.baseElement).queryByRole("combobox", { name: "Search repositories" }),
    node: <RepoControl issueKey="CORE-1" project="CORE" repo={null} resolvedRepo={null} />,
    open: async (view, user, draft) => {
      const trigger = within(view.container).getByRole("button", {
        name: pickNamed("Repository of CORE-1"),
      });
      await waitFor(() => expect(document.activeElement).toBe(trigger));
      await settleReads();
      await user.keyboard("{Enter}");
      const box = within(panelOf(trigger)).getByRole<HTMLInputElement>("combobox", {
        name: "Search repositories",
      });
      expect(document.activeElement).toBe(box);
      await user.keyboard(draft);
      return box;
    },
    surface: "outside",
  },
];

// An Escape that ends an IME composition gives up what the reader was composing, not the control
// they compose in: each control a reader types or picks a draft in stays open with the draft and
// the focus in its field, and the press goes on unmarked and unstopped, as the key registry
// leaves it, so it closes nothing around the control either - neither Details, a sheet on a phone
// that closes on Escape, nor a panel listening on `document`. A plain Escape then closes the
// control and not the sheet, as before.
test("an Escape that ends an IME composition leaves each open control and its draft", async () => {
  const user = userEvent.setup();
  for (const control of DRAFT_CONTROLS) {
    // What each Escape closed, in order.
    const closed: string[] = [];
    // Each Escape that went on past the control to `document`, where a panel listens.
    const reached: KeyboardEvent[] = [];
    const onDocument = (event: KeyboardEvent) => {
      if (event.key === "Escape") reached.push(event);
    };
    document.addEventListener("keydown", onDocument);
    const escapes = recordEscapes();
    const view = draw(
      <KeymapProvider>
        <EscapeSheet onClose={() => closed.push("sheet")}>{control.node}</EscapeSheet>
      </KeymapProvider>,
      control.surface
    );
    try {
      const field = await control.open(view, user, control.draft);
      expect(field.value).toBe(control.draft);
      expect(document.activeElement).toBe(field);

      pressInputMethodKey(field, "Escape", COMPOSING);
      await settleReads();
      expect(control.fieldOf(view)).toBe(field);
      expect(field.value).toBe(control.draft);
      expect(document.activeElement).toBe(field);
      expect(escapes.presses.map((event) => event.defaultPrevented)).toEqual([false]);
      expect(reached).toHaveLength(1);
      expect(closed).toEqual([]);

      await user.keyboard("{Escape}");
      expect(control.fieldOf(view)).toBeNull();
      expect(escapes.presses.map((event) => event.defaultPrevented)).toEqual([false, true]);
      expect(reached).toHaveLength(1);
      expect(closed).toEqual([]);
    } finally {
      escapes.stop();
      document.removeEventListener("keydown", onDocument);
      undraw(view);
    }
  }
});

/** The form an editor's box sits in. */
function formOf(box: HTMLElement): HTMLFormElement {
  const form = box.closest("form");
  if (form === null) throw new Error("the box is in no form");
  return form;
}

// The identity block's editors are drawn in a row of Details on the new issue page alone, so each
// draws the page's colours, read here inside `NoTooltips`. The box is the page's field, as the
// repository box in Details is: a border in the page's hairline rule, its paper and its ink, with
// `main`'s focus ring, the application's one focus indicator, and none of the colours of `main`'s
// field (`inputClasses`) but its focus rule. Save is the page's bordered action and Cancel its
// quiet act, each with that focus ring. Every colour a class of the form names, the route's
// refusal of a draft Dispatch would not take among them, is the page's or that focus indicator.
test("the route and parent editors draw the page's field, with a border and a focus ring", async () => {
  const user = userEvent.setup();
  const mainField = tokens(inputClasses(true)).filter(
    (token) => !splitToken(token).variants.some((variant) => FOCUS_VARIANTS.includes(variant))
  );
  for (const [field, label, saveLabel] of FIELD_EDITORS) {
    const view = draw(<OpenFieldForm field={field} onClose={() => undefined} />, "inside");
    try {
      const scope = within(view.container);
      const box = scope.getByRole("textbox", { name: label });
      await waitFor(() => expect(document.activeElement).toBe(box));
      expect(classOf(box)).toEqual(
        expect.arrayContaining([
          "border",
          "focus-visible:ring-2",
          ...tokens(pageHairBorder),
          ...tokens(pagePaperBg),
          ...tokens(pageInkText),
          ...tokens(focusVisibleRing),
        ])
      );
      expect(classOf(box).filter((token) => mainField.includes(token))).toEqual([]);
      expect(classOf(scope.getByRole("button", { name: saveLabel }))).toEqual(
        expect.arrayContaining([
          "border",
          ...tokens(pageLineBorder),
          ...tokens(pagePaperBg),
          ...tokens(pageMutedText),
          "not-refused:hover:text-page-ink",
          "focus-visible:ring-2",
          ...tokens(focusVisibleRing),
        ])
      );
      expect(classOf(scope.getByRole("button", { name: CONTROL_LABELS.cancel }))).toEqual(
        expect.arrayContaining([
          ...tokens(pageQuietText),
          "not-refused:hover:text-page-muted",
          "focus-visible:ring-2",
          ...tokens(focusVisibleRing),
        ])
      );
      if (field === "route") {
        await user.clear(box);
        await user.type(box, "nobody");
        const refusal = document.getElementById(box.getAttribute("aria-describedby") ?? "");
        if (refusal === null) throw new Error("the route box names no description");
        expect(classOf(refusal)).toEqual(expect.arrayContaining(tokens(pageFailedText)));
      }
      const form = formOf(box);
      const read = offPageColours(`the ${field} editor`, [form, ...form.querySelectorAll("*")]);
      expect(read.offenders).toEqual([]);
      // A walk that found no colour would pass with nothing read.
      expect(read.colours).toBeGreaterThan(0);
    } finally {
      undraw(view);
    }
  }
});

/** The words of each text node inside `root` that a reader sees: none inside an element drawn
 *  for a screen reader alone (`sr-only`). */
function seenWords(root: Element): string[] {
  const seen: string[] = [];
  const walk = (node: Node) => {
    if (node.nodeType === node.TEXT_NODE) {
      const words = node.textContent?.trim() ?? "";
      if (words !== "") seen.push(words);
    } else if (!(node instanceof Element && classOf(node).includes("sr-only"))) {
      for (const child of node.childNodes) walk(child);
    }
  };
  walk(root);
  return seen;
}

// Each editor is drawn in the row of Details that draws its property's label, so the editor's own
// label is for a screen reader alone (`sr-only`): the box keeps the property's word as its name,
// and no word of the form a reader sees is that label again.
test("the route and parent editors name their box without drawing the row's label again", async () => {
  for (const [field, label, saveLabel] of FIELD_EDITORS) {
    const view = draw(<OpenFieldForm field={field} onClose={() => undefined} />, "inside");
    try {
      const box = within(view.container).getByRole("textbox", { name: label });
      await waitFor(() => expect(document.activeElement).toBe(box));
      const labels = [...view.container.querySelectorAll(`label[for="${box.id}"]`)];
      expect(labels.map((element) => element.textContent)).toEqual([label]);
      expect(labels.map((element) => classOf(element).includes("sr-only"))).toEqual([true]);
      const seen = seenWords(formOf(box));
      expect(seen).not.toContain(label);
      // The walk reads the words the form draws: its two buttons'.
      expect(seen).toEqual(expect.arrayContaining([saveLabel, CONTROL_LABELS.cancel]));
    } finally {
      undraw(view);
    }
  }
});

/** An AskCard's queries, as a case reads them (`within`'s). */
type CardScope = BoundFunctions<typeof queries>;

/** The reader's answer to `ask`, as Dispatch answers the write that `sent` it. */
function answeredWith(ask: Ask, sent: AnswerAskInput | undefined): Ask {
  return {
    ...ask,
    answer: {
      at: "2026-10-08T02:00:00Z",
      selected: sent?.selected ?? null,
      text: sent?.text ?? null,
      user: "alice",
    },
    state: "answered",
  };
}

/** The reader's answer to the case's question, recorded, which a card drawn to change it seeds
 *  its form with. */
const RECORDED_ANSWER: Partial<Ask> = {
  answer: { at: "2026-10-08T01:00:00Z", selected: ["Ship"], text: "First note", user: "alice" },
  state: "answered",
};

/** A control of an open AskCard that its answer or its clarification refuses while that write is
 *  out, and how a reader reaches it by the keyboard. */
interface AskCardControl {
  /** The control, as its case names it. */
  readonly name: string;
  /** What the card's question holds besides `openAsk`'s. */
  readonly ask?: Partial<Ask>;
  /** Whether the card is drawn changing the reader's recorded answer (`mode="change"`). */
  readonly changing?: boolean;
  /** The write the press sends. */
  readonly write: "answer" | "clarification";
  /** Whether the control is still drawn, and drawn refusing with its reason, once its write has
   *  landed: a `RefusableButton` refused stays in the tab order, so it
   *  keeps the focus the press gave it, on both sides of `NoTooltips`. */
  readonly keepsFocusOnLanding?: boolean;
  /** Outside `NoTooltips`, the send its `busy` holds while the write is out, given the pressed
   *  control: a `RefusableButton`, held as `main` holds a press (`components/held-press.ts`),
   *  `aria-disabled` and never `disabled`, a press of it sending nothing. Absent where the pressed
   *  control is no such send: the form's refusal holds that one, on both sides of `NoTooltips`,
   *  and it keeps the focus the press gave it. */
  readonly heldOutside?: (scope: CardScope, pressed: HTMLElement) => HTMLElement;
  /** Brings the card to the press, sends the write by the keyboard, and answers the control,
   *  which holds the focus then. */
  readonly press: (scope: CardScope, user: UserEvent) => Promise<HTMLElement>;
  /** Presses the control again, as a reader would while its write is out. */
  readonly again: (scope: CardScope, user: UserEvent, control: HTMLElement) => Promise<void>;
}

function answerBoxOf(scope: CardScope): HTMLTextAreaElement {
  return scope.getByRole("textbox", { name: "Your answer" }) as HTMLTextAreaElement;
}

async function radioOf(scope: CardScope, name: string): Promise<HTMLInputElement> {
  return (await scope.findByRole("radio", { name })) as HTMLInputElement;
}

/** The card's Ask back: the item of the menu its split button's chevron opens, which the menu
 *  draws in a panel of the page's body, out of the card's scope. Pressing it turns the split
 *  button's action into Ask back, which sends the question back; answers that action. */
async function askBackOf(scope: CardScope, user: UserEvent): Promise<HTMLElement> {
  await user.click(scope.getByRole("button", { name: "More actions" }));
  await user.click(within(document.body).getByRole("menuitem", { name: "Ask back" }));
  return scope.getByRole("button", { name: "Ask back" });
}

/** Types a question-shaped answer and sends it from the box, which offers to ask it back
 *  instead; answers the choice's two actions once drawn. */
async function offerToAskBack(
  scope: CardScope,
  user: UserEvent
): Promise<{ anyway: HTMLElement; instead: HTMLElement }> {
  await user.type(answerBoxOf(scope), "Which path is safer?");
  await user.keyboard("{Control>}{Enter}{/Control}");
  const instead = await scope.findByRole("button", { name: "Ask back instead" });
  // Ask back instead takes the focus as it is drawn, on both sides of `NoTooltips`.
  expect(document.activeElement).toBe(instead);
  return { anyway: scope.getByRole("button", { name: "Answer with it anyway" }), instead };
}

async function pressEnter(_scope: CardScope, user: UserEvent): Promise<void> {
  await user.keyboard("{Enter}");
}

/** Presses Enter in an option, which submits the form as a browser's implicit submission does,
 *  and picks the option `other` with a click that moves no focus: neither changes the pick. */
async function pressOptionAgain(
  scope: CardScope,
  user: UserEvent,
  control: HTMLElement,
  other: string
): Promise<void> {
  await user.keyboard("{Enter}");
  const picked = control as HTMLInputElement;
  (await radioOf(scope, other)).click();
  await settleReads();
  expect(picked.checked).toBe(true);
  expect((await radioOf(scope, other)).checked).toBe(false);
}

const ASK_CARD_CONTROLS: readonly AskCardControl[] = [
  {
    again: async (scope, user, control) => {
      await user.keyboard("more");
      expect(answerBoxOf(scope).value).toBe("Ship it after the freeze");
      await user.keyboard("{Control>}{Enter}{/Control}");
      expect(document.activeElement).toBe(control);
    },
    ask: { options: [] },
    name: "answer box",
    press: async (scope, user) => {
      const box = answerBoxOf(scope);
      await user.type(box, "Ship it after the freeze");
      await user.keyboard("{Control>}{Enter}{/Control}");
      return box;
    },
    write: "answer",
  },
  {
    again: pressEnter,
    heldOutside: (_scope, pressed) => pressed,
    name: "Answer",
    press: async (scope, user) => {
      await user.click(await radioOf(scope, "Ship"));
      const answer = scope.getByRole("button", { name: "Answer" });
      answer.focus();
      await user.keyboard("{Enter}");
      return answer;
    },
    write: "answer",
  },
  {
    again: pressEnter,
    ask: RECORDED_ANSWER,
    changing: true,
    heldOutside: (_scope, pressed) => pressed,
    name: "Save answer",
    press: async (scope, user) => {
      const save = await scope.findByRole("button", { name: "Save answer" });
      save.focus();
      await user.keyboard("{Enter}");
      return save;
    },
    write: "answer",
  },
  {
    again: pressEnter,
    ask: RECORDED_ANSWER,
    changing: true,
    // Save answer is held by its `busy` while the reader stands on Cancel, which the form's
    // refusal holds with the focus on it.
    heldOutside: (scope) => scope.getByRole("button", { name: "Saving…" }),
    name: "Cancel of a change",
    // Save answer sends the change, and the reader moves to Cancel while it is out.
    press: async (scope, user) => {
      const save = await scope.findByRole("button", { name: "Save answer" });
      const cancel = scope.getByRole("button", { name: "Cancel" });
      save.focus();
      await user.keyboard("{Enter}");
      cancel.focus();
      return cancel;
    },
    write: "answer",
  },
  {
    again: pressEnter,
    heldOutside: (_scope, pressed) => pressed,
    // The clarification empties the box, and Ask back then refuses for want of text.
    keepsFocusOnLanding: true,
    name: "Ask back",
    press: async (scope, user) => {
      await user.type(answerBoxOf(scope), "Stage it before the release");
      const askBack = await askBackOf(scope, user);
      act(() => {
        askBack.focus();
      });
      await user.keyboard("{Enter}");
      return askBack;
    },
    write: "clarification",
  },
  {
    again: pressEnter,
    name: "Ask back instead",
    press: async (scope, user) => {
      const { instead } = await offerToAskBack(scope, user);
      await user.keyboard("{Enter}");
      return instead;
    },
    write: "clarification",
  },
  {
    again: pressEnter,
    heldOutside: (_scope, pressed) => pressed,
    name: "Answer with it anyway",
    press: async (scope, user) => {
      const { anyway } = await offerToAskBack(scope, user);
      anyway.focus();
      await user.keyboard("{Enter}");
      return anyway;
    },
    write: "answer",
  },
  {
    again: (scope, user, control) => pressOptionAgain(scope, user, control, "Hold"),
    name: "option",
    press: async (scope, user) => {
      const ship = await radioOf(scope, "Ship");
      await user.click(ship);
      await user.keyboard("{Enter}");
      return ship;
    },
    write: "answer",
  },
  {
    again: (scope, user, control) => pressOptionAgain(scope, user, control, "Ship"),
    name: "Other",
    press: async (scope, user) => {
      const other = await radioOf(scope, "Other");
      await user.click(other);
      await user.type(answerBoxOf(scope), "Stage it first");
      act(() => {
        other.focus();
      });
      await user.keyboard("{Enter}");
      return other;
    },
    write: "answer",
  },
];

/** The AskCard control holds the focus and is refused without `disabled`: the answer box is
 *  `readOnly`, an option says it by its group's `aria-disabled`, and every other control by its
 *  own. */
function expectAskControlRefusedHoldingFocus(control: HTMLElement): void {
  if (control instanceof HTMLTextAreaElement) {
    expect(document.activeElement).toBe(control);
    expect(control.hasAttribute("readonly")).toBe(true);
    expect(control.hasAttribute("disabled")).toBe(false);
    return;
  }
  if (control instanceof HTMLInputElement) {
    expect(document.activeElement).toBe(control);
    expect(control.closest("fieldset")?.getAttribute("aria-disabled")).toBe("true");
    expect(control.hasAttribute("disabled")).toBe(false);
    return;
  }
  expectRefusedHoldingFocus(control);
}

/** Once its write has failed, the AskCard control is still drawn and takes a press again. */
function expectAskControlFree(control: HTMLElement): void {
  expect(control.isConnected).toBe(true);
  expect(control.hasAttribute("disabled")).toBe(false);
  expect(control.hasAttribute("aria-disabled")).toBe(false);
  expect(control.hasAttribute("readonly")).toBe(false);
  expect(control.closest("fieldset")?.hasAttribute("aria-disabled") ?? false).toBe(false);
}

/** `ask`'s card in a row the focus can land on, as the Inbox draws its row: the element the
 *  card's own hand-off gives the focus to when a control holding it leaves the page. Each read of
 *  the ask's thread is answered at once with the open ask, unless the case reads it itself. */
function AskRow({
  ask,
  changing = false,
  getAskThread = async () => threadOf(ask),
}: {
  ask: Ask;
  changing?: boolean;
  getAskThread?: (id: string) => Promise<AskRead>;
}): ReactNode {
  return (
    <div data-testid="ask-row" tabIndex={-1}>
      <AskCard
        ask={ask}
        getAskThread={getAskThread}
        initialThread={threadOf(ask)}
        mode={changing ? "change" : "answer"}
      />
    </div>
  );
}

// While the card's answer or its clarification is out, every control of its form is refused, on
// both sides of `NoTooltips`. Each is `aria-disabled` in place of `disabled`, which drops the
// focus to the body in a browser (the answer box is `readOnly`, an option is refused by its
// group): the one the reader pressed keeps the focus, and a press of it sends no second write and
// changes nothing. Once the write lands, and inside `NoTooltips` once the read of the ask that a
// clarification starts is drawn as well, what it takes off the page - the form, which the answer
// replaces with its record, or the choice a question-shaped answer offers - hands the focus on as
// it goes, to the row the card is drawn in; a clarification that empties the box leaves Ask back
// refusing with its reason, in the tab order, so it keeps the focus (`keepsFocusOnLanding`); once
// the write fails, the pressed control is still drawn and kept the focus all along. A send that
// is a `RefusableButton` - Answer, Save answer, Ask back, Answer with it anyway - is held by its
// `busy` as well while the write is out (`components/held-press.ts`), which the case reads
// outside `NoTooltips` too (`heldOutside`): `aria-disabled`, never `disabled`.
for (const control of ASK_CARD_CONTROLS) {
  test(`AskCard's ${control.name} keeps the focus while its write is out, then the card hands it to the row unless the control stays drawn`, async () => {
    const user = userEvent.setup();
    for (const surface of ["inside", "outside"] as const) {
      for (const write of ["lands", "fails"] as const) {
        const unemulate = emulateChromiumFocusFixup();
        const ask = openAsk({ ...control.ask, id: `ask-${surface}-${write}` });
        const answered = Promise.withResolvers<Ask>();
        const answerAsk = spyOn(api, "answerAsk").mockImplementation(() => answered.promise);
        const said = Promise.withResolvers<Comment>();
        const createComment = spyOn(api, "createComment").mockImplementation(() => said.promise);
        const sent = control.write === "answer" ? answerAsk : createComment;
        const view = draw(<AskRow ask={ask} changing={control.changing} />, surface);
        try {
          const scope = within(view.container);
          const row = scope.getByTestId("ask-row");
          await settleReads();
          const pressed = await control.press(scope, user);
          await waitFor(() => expect(sent).toHaveBeenCalledTimes(1));
          await settleReads();
          expectAskControlRefusedHoldingFocus(pressed);
          await control.again(scope, user, pressed);
          await settleReads();
          expect(sent).toHaveBeenCalledTimes(1);
          expectAskControlRefusedHoldingFocus(pressed);
          // The send `main` holds by its `busy` outside `NoTooltips` is held there on this
          // branch too, with every other control of the form.
          const held = surface === "outside" ? control.heldOutside?.(scope, pressed) : undefined;
          if (held !== undefined) {
            expect(heldNotDisabled(held as HTMLButtonElement, control.name)).toBe(true);
          }

          if (write === "fails") {
            const failure = new Error("the connection dropped");
            if (control.write === "answer") answered.reject(failure);
            else said.reject(failure);
            await scope.findByRole("alert");
            await settleReads();
            expectAskControlFree(pressed);
            expect(document.activeElement).toBe(pressed);
            continue;
          }
          if (control.write === "answer") {
            answered.resolve(answeredWith(ask, answerAsk.mock.calls[0]?.[1]));
            await waitFor(() =>
              expect(view.container.querySelector("[data-ask-answer]")).toBeNull()
            );
          } else {
            said.resolve({} as Comment);
            await waitFor(() => expect(answerBoxOf(scope).value).toBe(""));
          }
          await settleReads();
          expect(document.activeElement).toBe(control.keepsFocusOnLanding === true ? pressed : row);
          expect(sent).toHaveBeenCalledTimes(1);
        } finally {
          answerAsk.mockRestore();
          createComment.mockRestore();
          undraw(view);
          unemulate();
        }
      }
    }
  });
}

// The card hands off a focus its form holds alone. A reader who moves on while Answer's write is
// out keeps the focus where they put it once the answer lands and the form leaves the page, on
// both sides of `NoTooltips`.
test("inside NoTooltips AskCard's Answer leaves a focus the reader moved elsewhere where it is", async () => {
  const user = userEvent.setup();
  for (const surface of ["inside", "outside"] as const) {
    const unemulate = emulateChromiumFocusFixup();
    const ask = openAsk({ id: `ask-${surface}` });
    const answered = Promise.withResolvers<Ask>();
    const answerAsk = spyOn(api, "answerAsk").mockImplementation(() => answered.promise);
    const view = draw(
      <>
        <AskRow ask={ask} />
        <button type="button">Elsewhere</button>
      </>,
      surface
    );
    try {
      const scope = within(view.container);
      await settleReads();
      await user.click(await radioOf(scope, "Ship"));
      const answer = scope.getByRole("button", { name: "Answer" });
      answer.focus();
      await user.keyboard("{Enter}");
      await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(1));
      const elsewhere = scope.getByRole("button", { name: "Elsewhere" });
      elsewhere.focus();

      answered.resolve(answeredWith(ask, answerAsk.mock.calls[0]?.[1]));
      await waitFor(() => expect(view.container.querySelector("[data-ask-answer]")).toBeNull());
      await settleReads();
      expect(answer.isConnected).toBe(false);
      expect(document.activeElement).toBe(elsewhere);
      expect(answerAsk).toHaveBeenCalledTimes(1);
    } finally {
      answerAsk.mockRestore();
      undraw(view);
      unemulate();
    }
  }
});

/** The reads of an ask's thread a case answers itself (`read`): until `landHeld` holds `read`,
 *  each answers the open ask's read at once. */
interface AskReads {
  readonly read: Mock<() => Promise<AskRead>>;
}

function askReads(ask: Ask): AskReads {
  return { read: mock(async () => threadOf(ask)) };
}

/** Each element the focus lands on from `start` until `stop`. */
interface FocusMoves {
  readonly moved: EventTarget[];
  readonly start: () => void;
  readonly stop: () => void;
}

function recordFocusMoves(): FocusMoves {
  const moved: EventTarget[] = [];
  const record = (event: FocusEvent) => {
    if (event.target !== null) moved.push(event.target);
  };
  return {
    moved,
    start: () => document.addEventListener("focusin", record),
    stop: () => document.removeEventListener("focusin", record),
  };
}

/** Once the ask is read again, the focus moved once, to `row`. */
function expectOneMoveToRow(focus: FocusMoves, row: HTMLElement): void {
  expect(document.activeElement).toBe(row);
  expect(focus.moved).toHaveLength(1);
  expect(focus.moved[0]).toBe(row);
}

/** Inside `NoTooltips`, while the card refuses, its answer box is `readOnly` and not `disabled`,
 *  which would drop the focus in a browser. */
function expectAnswerBoxReadOnly(scope: CardScope): void {
  const box = answerBoxOf(scope);
  expect(box.hasAttribute("readonly")).toBe(true);
  expect(box.hasAttribute("disabled")).toBe(false);
}

// An answer Dispatch made and lost its answer to (`409 KEY_COMMITTED`) lands with no body: the
// card has no record to draw, so it reads the ask again, and until that read is drawn the form
// stays on the page with its option still picked. While the write is out Answer keeps the focus
// and is `aria-disabled`, and a press of it sends no second answer, on both sides of
// `NoTooltips`: by the card's refusal and by Answer's `busy` (`components/held-press.ts`).
// Inside `NoTooltips` the card stays refused until the read is drawn: Answer keeps the focus and
// is `aria-disabled`, the box is read-only, and a press of Answer sends no second answer, which
// Dispatch would refuse, the ask being closed. Outside the card stops refusing as the write
// lands, before its read, and Answer keeps the focus. Once the read draws the recorded answer,
// the form leaves the page and hands the focus to the row, the one move of the focus, on both
// sides.
test("inside NoTooltips an answer that lands with no answer body keeps the ask card refused until the ask is read again", async () => {
  const user = userEvent.setup();
  for (const surface of ["inside", "outside"] as const) {
    const unemulate = emulateChromiumFocusFixup();
    const focus = recordFocusMoves();
    const ask = openAsk({ id: `ask-${surface}` });
    const reads = askReads(ask);
    const answered = Promise.withResolvers<Ask>();
    const answerAsk = spyOn(api, "answerAsk").mockImplementation(() => answered.promise);
    const view = draw(<AskRow ask={ask} getAskThread={reads.read} />, surface);
    try {
      const scope = within(view.container);
      const row = scope.getByTestId("ask-row");
      await settleReads();
      await user.click(await radioOf(scope, "Ship"));
      const answer = scope.getByRole("button", { name: "Answer" });
      answer.focus();
      await user.keyboard("{Enter}");
      await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(1));
      await settleReads();
      expectRefusedHoldingFocus(answer);
      await user.keyboard("{Enter}");
      await settleReads();
      expect(answerAsk).toHaveBeenCalledTimes(1);
      expectRefusedHoldingFocus(answer);

      // The answer lands with no body, and the read of the ask after it is held.
      focus.start();
      const answerReread = await landHeld(reads.read, () =>
        answered.reject(new ApiError(409, { code: "KEY_COMMITTED", error: "made" }))
      );
      expect(answer.isConnected).toBe(true);
      expect((await radioOf(scope, "Ship")).checked).toBe(true);
      if (surface === "inside") {
        // A press while the read is out sends no second answer, and Answer is still refused, the
        // box with it.
        await user.keyboard("{Enter}");
        await settleReads();
        expect(answerAsk).toHaveBeenCalledTimes(1);
        expectRefusedHoldingFocus(answer);
        expectAnswerBoxReadOnly(scope);
      } else {
        // The write stopped pending as it landed, before its read, and Answer kept the focus.
        expect(answer.hasAttribute("disabled")).toBe(false);
        expect(answer.hasAttribute("aria-disabled")).toBe(false);
        expect(document.activeElement).toBe(answer);
      }
      expect(focus.moved).toHaveLength(0);

      answerReread(threadOf(answeredWith(ask, answerAsk.mock.calls[0]?.[1])));
      await scope.findByText(/Answered by/);
      await settleReads();
      expect(answer.isConnected).toBe(false);
      expectOneMoveToRow(focus, row);
      expect(answerAsk).toHaveBeenCalledTimes(1);
    } finally {
      answerAsk.mockRestore();
      focus.stop();
      undraw(view);
      unemulate();
    }
  }
});

// A clarification empties the box as it lands and reads the ask again. While the write is out Ask
// back keeps the focus and is `aria-disabled`, and a press of it sends nothing, on both sides of
// `NoTooltips`: by the card's refusal and by its `busy` (`components/held-press.ts`). Inside,
// until the read is drawn, Ask back is drawn as it stood at the press: refused with
// `aria-disabled`, and not refused for the text the landing took; it keeps the focus, and a press
// of it sends nothing; the box stays read-only. Outside the landing ends the refusal. Once the
// read is drawn Ask back, with no text to send, refuses and says why, as it does on both sides: a
// `RefusableButton` that stays in the tab order, never `disabled`. So it keeps the focus the
// press gave it, on both sides, and nothing moves the focus at all.
test("inside NoTooltips Ask back keeps the focus until the ask is read again", async () => {
  const user = userEvent.setup();
  for (const surface of ["inside", "outside"] as const) {
    const unemulate = emulateChromiumFocusFixup();
    const focus = recordFocusMoves();
    const ask = openAsk({ id: `ask-${surface}` });
    const reads = askReads(ask);
    const said = Promise.withResolvers<Comment>();
    const createComment = spyOn(api, "createComment").mockImplementation(() => said.promise);
    const view = draw(<AskRow ask={ask} getAskThread={reads.read} />, surface);
    try {
      const scope = within(view.container);
      await settleReads();
      await user.type(answerBoxOf(scope), "Stage it before the release");
      const askBack = await askBackOf(scope, user);
      act(() => {
        askBack.focus();
      });
      await user.keyboard("{Enter}");
      await waitFor(() => expect(createComment).toHaveBeenCalledTimes(1));
      await settleReads();
      expectRefusedHoldingFocus(askBack);
      await user.keyboard("{Enter}");
      await settleReads();
      expect(createComment).toHaveBeenCalledTimes(1);
      expectRefusedHoldingFocus(askBack);

      // The clarification lands and empties the box, and the read of the ask after it is held.
      focus.start();
      const answerReread = await landHeld(reads.read, () => said.resolve({} as Comment));
      expect(answerBoxOf(scope).value).toBe("");
      if (surface === "inside") {
        expectRefusedHoldingFocus(askBack);
        await user.keyboard("{Enter}");
        await settleReads();
        expect(createComment).toHaveBeenCalledTimes(1);
        expectRefusedHoldingFocus(askBack);
        expectAnswerBoxReadOnly(scope);
        expect(focus.moved).toHaveLength(0);
      } else {
        // Outside the landing ends the write, and Ask back, with no text to send, refuses and
        // says why at once, `aria-disabled` and not `disabled`; it keeps
        // the focus.
        expect(askBack.hasAttribute("disabled")).toBe(false);
        expect(askBack.getAttribute("aria-disabled")).toBe("true");
        expect(askBack.hasAttribute("readonly")).toBe(false);
        expect(askBack.closest("fieldset")?.hasAttribute("aria-disabled") ?? false).toBe(false);
        expect(document.activeElement).toBe(askBack);
      }

      answerReread(threadOf(ask));
      await waitFor(() => expect(askBack.getAttribute("aria-describedby")).not.toBeNull());
      await settleReads();
      // After Ask back lands the split button's action returns to Answer, which refuses the
      // empty card with Answer's reason while keeping the reader's focus.
      expect(askBack.hasAttribute("disabled")).toBe(false);
      expect(askBack.getAttribute("aria-disabled")).toBe("true");
      expect(
        document.getElementById(askBack.getAttribute("aria-describedby") ?? "")?.textContent
      ).toBe(ASK_FORM_WORDS.refused.answer);
      expect(document.activeElement).toBe(askBack);
      expect(focus.moved).toHaveLength(0);
      expect(createComment).toHaveBeenCalledTimes(1);
    } finally {
      createComment.mockRestore();
      focus.stop();
      undraw(view);
      unemulate();
    }
  }
});

// A clarification sent by Ask back instead closes the choice a question-shaped answer offers as
// it lands, and reads the ask again. While the write is out Ask back instead keeps the focus and
// is `aria-disabled`, on both sides of `NoTooltips`. Inside `NoTooltips`, until that read is
// drawn, the choice stays on the page with both its actions refused and the box read-only: Ask
// back instead keeps the focus and a press of it sends nothing. Once the read is drawn the choice
// leaves the page and the card hands the focus to the row. Outside `NoTooltips` the card stops
// refusing as the clarification lands, so the choice leaves then, and the card hands the focus to
// the row at the landing. Either way that is the one move of the focus.
test("inside NoTooltips Ask back instead keeps the focus until the ask is read again", async () => {
  const user = userEvent.setup();
  for (const surface of ["inside", "outside"] as const) {
    const unemulate = emulateChromiumFocusFixup();
    const focus = recordFocusMoves();
    const ask = openAsk({ id: `ask-${surface}` });
    const reads = askReads(ask);
    const said = Promise.withResolvers<Comment>();
    const createComment = spyOn(api, "createComment").mockImplementation(() => said.promise);
    const view = draw(<AskRow ask={ask} getAskThread={reads.read} />, surface);
    try {
      const scope = within(view.container);
      const row = scope.getByTestId("ask-row");
      await settleReads();
      const { anyway, instead } = await offerToAskBack(scope, user);
      await user.keyboard("{Enter}");
      await waitFor(() => expect(createComment).toHaveBeenCalledTimes(1));
      await settleReads();
      expectRefusedHoldingFocus(instead);

      // The clarification lands and closes the choice, and the read of the ask after it is held.
      focus.start();
      const answerReread = await landHeld(reads.read, () => said.resolve({} as Comment));
      expect(answerBoxOf(scope).value).toBe("");
      if (surface === "inside") {
        expect(anyway.isConnected).toBe(true);
        expect(anyway.getAttribute("aria-disabled")).toBe("true");
        expect(anyway.hasAttribute("disabled")).toBe(false);
        expectRefusedHoldingFocus(instead);
        await user.keyboard("{Enter}");
        await settleReads();
        expect(createComment).toHaveBeenCalledTimes(1);
        expectRefusedHoldingFocus(instead);
        expectAnswerBoxReadOnly(scope);
        expect(focus.moved).toHaveLength(0);
      } else {
        expect(instead.isConnected).toBe(false);
        expect(document.activeElement).toBe(row);
        expect(focus.moved).toHaveLength(1);
      }

      answerReread(threadOf(ask));
      await waitFor(() => expect(instead.isConnected).toBe(false));
      await settleReads();
      expect(anyway.isConnected).toBe(false);
      expectOneMoveToRow(focus, row);
      expect(createComment).toHaveBeenCalledTimes(1);
    } finally {
      createComment.mockRestore();
      focus.stop();
      undraw(view);
      unemulate();
    }
  }
});

// Outside `NoTooltips` the card never waits for a read of the ask. A question back empties the
// box as it lands, leaves the option the reader picked still picked, and reads the ask again:
// while that read is out nothing of the form is refused, and Answer pressed then sends the answer
// at once, as on `main`. Inside, the same press sends nothing while the read is out, and Answer
// pressed once the read is drawn sends the answer: on both sides the first press comes while the
// read is out.
test("outside NoTooltips AskCard sends an answer pressed while the ask is read again after a question back", async () => {
  const user = userEvent.setup();
  for (const surface of ["inside", "outside"] as const) {
    const ask = openAsk({ id: `ask-${surface}` });
    const reads = askReads(ask);
    const said = Promise.withResolvers<Comment>();
    const createComment = spyOn(api, "createComment").mockImplementation(() => said.promise);
    const answered = Promise.withResolvers<Ask>();
    const answerAsk = spyOn(api, "answerAsk").mockImplementation(() => answered.promise);
    const view = draw(<AskRow ask={ask} getAskThread={reads.read} />, surface);
    try {
      const scope = within(view.container);
      await settleReads();
      await user.click(await radioOf(scope, "Ship"));
      await user.type(answerBoxOf(scope), "Stage it before the release");
      await user.click(await askBackOf(scope, user));
      await waitFor(() => expect(createComment).toHaveBeenCalledTimes(1));
      await settleReads();

      // The question back lands and empties the box, and the read of the ask after it is held.
      const answerReread = await landHeld(reads.read, () => said.resolve({} as Comment));
      expect(answerBoxOf(scope).value).toBe("");
      expect((await radioOf(scope, "Ship")).checked).toBe(true);
      const answer = scope.getByRole("button", { name: "Answer" });
      if (surface === "inside") {
        // A press while the read is out sends nothing; once the read is drawn, a press sends.
        await user.click(answer);
        await settleReads();
        expect(answerAsk).not.toHaveBeenCalled();
        expect(answer.getAttribute("aria-disabled")).toBe("true");
        answerReread(threadOf(ask));
        await waitFor(() => expect(answer.hasAttribute("aria-disabled")).toBe(false));
        await settleReads();
        await user.click(answer);
        await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(1));
      } else {
        // Nothing refuses while the read is out, and a press sends the answer then.
        expect(answer.hasAttribute("disabled")).toBe(false);
        expect(answer.hasAttribute("aria-disabled")).toBe(false);
        expect(answerBoxOf(scope).hasAttribute("readonly")).toBe(false);
        await user.click(answer);
        await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(1));
        answerReread(threadOf(ask));
        await settleReads();
      }
      expect(answerAsk.mock.calls[0]?.[1]).toMatchObject({ selected: ["Ship"] });

      answered.resolve(answeredWith(ask, answerAsk.mock.calls[0]?.[1]));
      await scope.findByText(/Answered by/);
      await settleReads();
      expect(answerAsk).toHaveBeenCalledTimes(1);
      expect(createComment).toHaveBeenCalledTimes(1);
    } finally {
      answerAsk.mockRestore();
      createComment.mockRestore();
      undraw(view);
    }
  }
});

// A reply the reader typed under a settled ask that opened again is drawn inside `NoTooltips` in
// the page's colours rather than `main`'s, and its words are the reader's, a value that breaks
// anywhere: a long run with no space wraps inside the box rather than run past it.
test("inside NoTooltips an unsent reply draws in the page's colours, and its words break anywhere", () => {
  const typed = "x".repeat(200);
  const view = draw(<UnsentReply text={typed} />, "inside");
  try {
    const box = within(view.container).getByTestId("ask-unsent-reply");
    expect(classOf(box)).toEqual(expect.arrayContaining(tokens(pageLineBorder)));
    expect(classOf(box).filter((token) => tokens(borderDefault).includes(token))).toEqual([]);
    const note = classOf(within(box).getByText(/^This question opened again before you sent/));
    expect(note).toEqual(expect.arrayContaining(tokens(pageQuietText)));
    expect(note.filter((token) => tokens(textMutedOnSurface).includes(token))).toEqual([]);
    const words = classOf(within(box).getByText(typed));
    expect(words).toEqual(
      expect.arrayContaining([...tokens(pageInkText), "max-w-full", "[overflow-wrap:anywhere]"])
    );
    expect(words.filter((token) => tokens(textPrimaryOnSurface).includes(token))).toEqual([]);
  } finally {
    undraw(view);
  }
});

// An answer the reader typed under a question that closed before they sent it is drawn inside
// `NoTooltips` in the page's colours rather than `main`'s, as the unsent reply is, and its words
// are the reader's, a value that breaks anywhere: a long run with no space wraps inside the box.
test("inside NoTooltips an unsent answer draws in the page's colours, and its words break anywhere", async () => {
  const user = userEvent.setup();
  const typed = "y".repeat(200);
  const open = openAsk({ id: "ask-unsent-inside" });
  const openCard = draw(
    <AskCard ask={open} getAskThread={async () => threadOf(open)} initialThread={threadOf(open)} />,
    "inside"
  );
  try {
    await settleReads();
    await user.click(within(openCard.container).getByRole("textbox", { name: "Your answer" }));
    await user.paste(typed);
  } finally {
    undraw(openCard);
  }
  const closed = openAsk({
    id: "ask-unsent-inside",
    resolution: {
      actor: { id: "alice", kind: "user" },
      at: "2026-10-08T03:00:00Z",
      kind: "retracted",
      reason: "A newer question supersedes this one.",
    },
    state: "resolved",
  });
  const closedCard = draw(
    <AskCard
      ask={closed}
      getAskThread={async () => threadOf(closed)}
      initialThread={threadOf(closed)}
    />,
    "inside"
  );
  try {
    await settleReads();
    const box = within(closedCard.container).getByTestId("ask-unsent-answer");
    expect(classOf(box)).toEqual(expect.arrayContaining(tokens(pageLineBorder)));
    expect(classOf(box).filter((token) => tokens(borderDefault).includes(token))).toEqual([]);
    const note = classOf(within(box).getByText(/^This question closed before you sent/));
    expect(note).toEqual(expect.arrayContaining(tokens(pageQuietText)));
    expect(note.filter((token) => tokens(textMutedOnSurface).includes(token))).toEqual([]);
    const words = classOf(within(box).getByText(typed));
    expect(words).toEqual(
      expect.arrayContaining([...tokens(pageInkText), "max-w-full", "[overflow-wrap:anywhere]"])
    );
    expect(words.filter((token) => tokens(textPrimaryOnSurface).includes(token))).toEqual([]);
  } finally {
    undraw(closedCard);
  }
});
