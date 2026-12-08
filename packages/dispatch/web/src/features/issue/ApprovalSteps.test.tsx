import { beforeAll, expect, test } from "bun:test";
import { screen, waitFor, within } from "@testing-library/react";

import { countEngineParses, displayTree } from "../../__tests__/display-trees";
import { renderWithQueries } from "../../__tests__/query-provider";
import type { ArtifactApprovalWithTrees, ArtifactWithTrees } from "../../api/types";
import { warmMarkdownRenderer } from "../refs/markdown-engine";
import { ApprovalSteps } from "./ApprovalSteps";
import type { StepEntry } from "./gated-steps";

beforeAll(async () => {
  await warmMarkdownRenderer();
});

const SPEC_ID = "artifact-spec";
const VERIFICATION_ID = "artifact-verification";

/** An approval as a case writes it for `doc`, which gives it `carries_version` null: the latest
 *  review of no document these cases draw is a carry. */
type UncarriedApproval = Omit<ArtifactApprovalWithTrees, "carries_version">;

function doc(id: string, name: string, approval?: UncarriedApproval): ArtifactWithTrees {
  return {
    created_at: "2026-09-09T00:00:00Z",
    created_by: { id: "alice", kind: "user" },
    id,
    issue_key: "CORE-1",
    kind: "doc",
    name,
    primary: id === SPEC_ID,
    project: "CORE",
    ref_key: `CORE-1/${name}`,
    session_id: null,
    slug: name.replace(".", "-"),
    versions: [],
    ...(approval === undefined ? {} : { approval: { ...approval, carries_version: null } }),
  };
}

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

function renderSteps(entries: StepEntry[]) {
  return renderWithQueries(<ApprovalSteps entries={entries} primaryArtifactId={SPEC_ID} />);
}

function stepItem(view: { container: HTMLElement }, step: string): HTMLElement {
  const item = view.container.querySelector(`[data-approval-step="${step}"]`);
  if (item === null) {
    throw new Error(`no step item for ${step}`);
  }
  return item as HTMLElement;
}

test("lists one named item per entry, in the entries' order, under one Approvals list", () => {
  const view = renderSteps([
    specEntry({ latest_version: 2, state: "approved", version: 2 }),
    verificationEntry({ latest_version: 1, state: "awaiting" }),
  ]);
  try {
    const list = screen.getByRole("list", { name: "Approvals" });
    expect(list.dataset.testid).toBe("issue-approval-steps");
    const steps = [...view.container.querySelectorAll("[data-approval-step]")].map(
      (item) => (item as HTMLElement).dataset.approvalStep
    );
    expect(steps).toEqual(["spec", "criteria"]);
    expect(
      within(list)
        .getAllByRole("listitem")
        .map((item) => item.textContent)
    ).toEqual([
      // The primary document keeps the header's actions; an approved document offers only one.
      "SpecApproved v2Request changes",
      "VerificationAwaiting approval",
    ]);
  } finally {
    view.unmount();
  }
});

test("each approval state reads as that step's state", () => {
  const cases: Array<[UncarriedApproval, string]> = [
    [{ latest_version: 1, state: "draft" }, "Not requested"],
    [{ latest_version: 1, state: "awaiting" }, "Awaiting approval"],
    [{ latest_version: 3, state: "approved", version: 3 }, "Approved v3"],
    [{ latest_version: 4, state: "stale", version: 3 }, "Approved v3 · changed since"],
    [{ latest_version: 2, state: "changes_requested", version: 2 }, "Changes requested"],
  ];
  for (const [approval, label] of cases) {
    const view = renderSteps([verificationEntry(approval)]);
    try {
      expect(within(stepItem(view, "criteria")).getByText(label)).not.toBeNull();
    } finally {
      view.unmount();
    }
  }
});

test("a step with no document and a document with no approval both read Not requested", () => {
  const view = renderSteps([
    { document: undefined, label: "Verification", step: "criteria" },
    specEntry(undefined),
  ]);
  try {
    expect(within(stepItem(view, "criteria")).getByText("Not requested")).not.toBeNull();
    expect(within(stepItem(view, "spec")).getByText("Not requested")).not.toBeNull();
    // Nothing to open: no review was ever given on either document.
    expect(screen.queryAllByRole("button")).toHaveLength(0);
  } finally {
    view.unmount();
  }
});

test("the primary document's entry carries the actions and no other entry does", () => {
  const view = renderSteps([
    verificationEntry({ latest_version: 1, state: "awaiting" }),
    specEntry({ latest_version: 1, state: "awaiting" }),
  ]);
  try {
    const spec = within(stepItem(view, "spec"));
    expect(spec.getByRole("button", { name: "Approve" })).not.toBeNull();
    expect(spec.getByRole("button", { name: "Request changes" })).not.toBeNull();
    const verification = within(stepItem(view, "criteria"));
    expect(verification.queryByRole("button", { name: "Approve" })).toBeNull();
    expect(verification.queryByRole("button", { name: "Request changes" })).toBeNull();
    // One Approve and one Request changes in the header, as before the list.
    expect(screen.getAllByRole("button", { name: "Approve" })).toHaveLength(1);
    expect(screen.getAllByRole("button", { name: "Request changes" })).toHaveLength(1);
  } finally {
    view.unmount();
  }
});

test("a draft primary document reads `Not requested` and carries no actions", () => {
  // `ApprovalChip` draws nothing at all for a draft, actions included, so the primary
  // document's step reads the dashed pill and no action sits beside it, exactly as the
  // header's one chip does today.
  const view = renderSteps([specEntry({ latest_version: 1, state: "draft" })]);
  try {
    expect(within(stepItem(view, "spec")).getByText("Not requested")).not.toBeNull();
    expect(screen.queryByRole("button", { name: "Approve" })).toBeNull();
    expect(screen.queryByRole("button", { name: "Request changes" })).toBeNull();
  } finally {
    view.unmount();
  }
});

test("a changes-requested step says who sent it back, on which version, and why", async () => {
  const view = renderSteps([
    verificationEntry({
      by: { id: "alice", kind: "user" },
      latest_version: 3,
      reason: "Name the rollback step.",
      state: "changes_requested",
      version: 2,
    }),
    specEntry({ latest_version: 1, state: "awaiting" }),
  ]);
  try {
    const line = view.container.querySelector('[data-approval-step-reason="criteria"]');
    // The reason is the reviewer's own text, drawn by the renderer once its engine has answered.
    await waitFor(() =>
      expect(line?.textContent).toBe(
        "Verification: alice requested changes on v2 · Name the rollback step."
      )
    );
    // The whole reason is readable on a phone: no tooltip standing in for clipped text.
    expect(line?.getAttribute("title")).toBeNull();
    // Only the step that was sent back gets a line.
    expect(view.container.querySelector('[data-approval-step-reason="spec"]')).toBeNull();
  } finally {
    view.unmount();
  }
});

test("a reason line leaves out an absent reason and an absent reviewer", async () => {
  const view = renderSteps([
    verificationEntry({
      by: { id: "alice", kind: "user" },
      latest_version: 2,
      state: "changes_requested",
      version: 2,
    }),
    specEntry({
      latest_version: 4,
      reason: "Split the rollout.",
      state: "changes_requested",
      version: 4,
    }),
  ]);
  try {
    expect(
      view.container.querySelector('[data-approval-step-reason="criteria"]')?.textContent
    ).toBe("Verification: alice requested changes on v2");
    await waitFor(() =>
      expect(view.container.querySelector('[data-approval-step-reason="spec"]')?.textContent).toBe(
        "Spec: Changes requested on v4 · Split the rollout."
      )
    );
  } finally {
    view.unmount();
  }
});

// The reason is markdown its reviewer wrote, and the Reviews dialog draws it by the renderer: so
// does this line, where a link in it is a link and its words are the words. Drawn as the
// characters it is, the line ends `· See [the plan](https://example.test/plan) **first**.`.
test("a reason that holds markdown is drawn by the renderer", async () => {
  const view = renderSteps([
    specEntry({
      latest_version: 4,
      reason: "See [the plan](https://example.test/plan) **first**.",
      state: "changes_requested",
      version: 4,
    }),
  ]);
  try {
    const line = view.container.querySelector('[data-approval-step-reason="spec"]');
    await waitFor(() =>
      expect(line?.textContent).toBe("Spec: Changes requested on v4 · See the plan first.")
    );
    expect(within(line as HTMLElement).getByRole("link", { name: "the plan" })).toHaveAttribute(
      "href",
      "https://example.test/plan"
    );
  } finally {
    view.unmount();
  }
});

// The reason is a stored text, and the issue read sends the reading the server made of it
// (`reason_tree`): the line draws that tree and parses nothing on the page's thread. The tree
// here reads differently from the markdown beside it, so a line drawn from a parse of the
// markdown would end `the rollback step.` and count a parse.
test("a changes-requested step's reason is drawn from the tree the issue read sends", async () => {
  const tree = displayTree("Name the **rollback** step, as v1 had it.");
  const parses = countEngineParses();
  const view = renderSteps([
    specEntry({
      latest_version: 2,
      reason: "Name the **rollback** step.",
      reason_tree: tree,
      state: "changes_requested",
      version: 2,
    }),
  ]);
  try {
    const line = view.container.querySelector('[data-approval-step-reason="spec"]');
    await waitFor(() =>
      expect(line?.textContent).toBe(
        "Spec: Changes requested on v2 · Name the rollback step, as v1 had it."
      )
    );
    expect(line?.querySelector("strong")?.textContent).toBe("rollback");
    expect(parses.count()).toBe(0);
  } finally {
    parses.restore();
    view.unmount();
  }
});
