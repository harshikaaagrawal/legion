import { beforeAll, expect, spyOn, test } from "bun:test";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { act, render, screen, waitFor, within } from "@testing-library/react";
import userEvent, { type UserEvent } from "@testing-library/user-event";
import { MemoryRouter } from "react-router-dom";
import { graphNode } from "../../__tests__/graph-fixture";
import { listOf, pickNamed, textBoxes } from "../../__tests__/list-picks";
import { api } from "../../api/client";
import type { Artifact, ArtifactVersionContent } from "../../api/types";
import { warmMarkdownRenderer } from "../refs/markdown-engine";
import { ArtifactDetails } from "./ArtifactDetails";

// A Referenced-by excerpt is drawn by the shared renderer (`ReferencedBy`), which draws nothing
// until the lazy Markdown engine has loaded, and the rows read the excerpt as soon as its region
// shows. So the file loads the engine before its first row, in whatever order the rows run.
beforeAll(async () => {
  await warmMarkdownRenderer();
});

const artifact = {
  created_at: "2026-09-09T00:00:00Z",
  created_by: { id: "alice", kind: "user" },
  id: "artifact-1",
  issue_key: "CORE-1",
  project: "CORE",
  kind: "image",
  name: "diagram.png",
  primary: false,
  ref_key: "CORE-1/diagram-png",
  session_id: null,
  slug: "diagram-png",
  versions: [
    {
      authors: [{ id: "alice", kind: "user" }],
      created_at: "2026-09-09T00:00:00Z",
      mime: "image/png",
      named: false,
      number: 1,
      sha256: "first-sha",
      size: 10,
      summary: null,
    },
    {
      authors: [{ id: "alice", kind: "user" }],
      created_at: "2026-09-09T01:00:00Z",
      mime: "image/png",
      named: false,
      number: 2,
      sha256: "second-sha",
      size: 20,
      summary: null,
    },
  ],
  // `satisfies`, not an annotation: the tests below map over `artifact.versions`, which the
  // route table's `Version[] | null` would not let them.
} satisfies Artifact;

function renderDetails(target: Artifact) {
  const queryClient = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  return render(
    <MemoryRouter>
      <QueryClientProvider client={queryClient}>
        <ArtifactDetails artifact={target} />
      </QueryClientProvider>
    </MemoryRouter>
  );
}

/** The graph's answer for an artifact nothing cites: the details panel reads this on every
 *  render, so a test that is not about references answers it with no edges. */
function noReferences(target: Artifact) {
  // A project document has no issue, and its reference names its project instead.
  const owner = target.issue_key ?? target.project;
  return spyOn(api, "getReferences").mockResolvedValue({
    edges: [],
    node: graphNode({
      id: target.id,
      issue_key: target.issue_key ?? undefined,
      kind: "artifact",
      project: target.project,
      ref: `dispatch://${owner}/artifact/${target.slug}`,
    }),
  });
}

/** Picks the version named `version` on one side of the compare, the list labelled `side`
 *  (`Compare <name> from`, `Compare <name> to`): opens that side's list and presses its option.
 *  The list is portalled onto the body, so it is reached from the screen. */
async function pickCompared(user: UserEvent, side: string, version: string): Promise<void> {
  await user.click(screen.getByRole("button", { name: pickNamed(side) }));
  await user.click(
    within(screen.getByRole("listbox", { name: `${side} options` })).getByRole("option", {
      name: version,
    })
  );
}

test("ArtifactDetails compares selected blob versions side by side", async () => {
  const user = userEvent.setup();
  const getArtifact = spyOn(api, "getArtifact").mockResolvedValue({
    ...artifact,
  });
  const getReferences = noReferences(artifact);

  try {
    const view = renderDetails(artifact);

    // The comparison is a deliberate action: nothing to pick from until it is opened.
    expect(screen.queryByLabelText("Compare diagram.png from")).not.toBeInTheDocument();
    await user.click(screen.getByRole("button", { name: "Show comparison" }));
    // Version 1 and Version 2 are each side's own default, which a list picks as it picks any
    // other version.
    await pickCompared(user, "Compare diagram.png from", "Version 1");
    await pickCompared(user, "Compare diagram.png to", "Version 2");

    const comparison = await screen.findByLabelText("Blob version comparison");
    expect(comparison.textContent).toContain("Version 1");
    expect(comparison.textContent).toContain("10 B");
    expect(comparison.textContent).toContain("first-sha");
    expect(comparison.textContent).toContain("Version 2");
    expect(comparison.textContent).toContain("20 B");
    expect(comparison.textContent).toContain("second-sha");
    await pickCompared(user, "Compare diagram.png to", "Version 1");
    expect(await screen.findByText("Identical blobs.")).not.toBeNull();
    view.unmount();
  } finally {
    getArtifact.mockRestore();
    getReferences.mockRestore();
  }
});

// INFRA-3135, R3: "Every list of options a reader picks from holds a text box that narrows the
// options." The compare's From and To are such lists: their options are every version of the
// document, which grow as it is written. Each one, opened, holds a text box of its own, a word
// typed into it leaves only the versions that match, and a pick sets that side of the compare
// with the focus back on its control.
test("the compare's From and To lists each hold a text box that narrows their versions", async () => {
  const user = userEvent.setup();
  const getReferences = noReferences(artifact);
  const view = renderDetails(artifact);

  try {
    await user.click(screen.getByRole("button", { name: "Show comparison" }));
    const sides = [
      { side: "Compare diagram.png from", word: "2", kept: "Version 2", gone: "Version 1" },
      { side: "Compare diagram.png to", word: "1", kept: "Version 1", gone: "Version 2" },
    ];
    for (const { side, word, kept, gone } of sides) {
      const before = new Set(textBoxes());
      await user.click(screen.getByLabelText(side));
      await waitFor(() =>
        expect(screen.queryAllByRole("option", { name: gone }).length).toBeGreaterThan(0)
      );
      const own = textBoxes().filter((box) => !before.has(box));
      expect(own, `the ${side} list holds no text box of its own`).toHaveLength(1);
      const list = listOf(own[0] as HTMLElement);
      await user.type(own[0] as HTMLElement, word);
      await waitFor(() =>
        expect(
          within(list).queryAllByRole("option", { name: gone }),
          `"${word}" leaves ${gone} in the ${side} list`
        ).toHaveLength(0)
      );
      await user.click(within(list).getByRole("option", { name: kept }));
      expect(screen.queryByRole("listbox")).not.toBeInTheDocument();
      expect(screen.getByLabelText(side)).toHaveFocus();
    }
    // From is now Version 2 and To Version 1, the other way round from where they started.
    const comparison = await screen.findByLabelText("Blob version comparison");
    expect(comparison.textContent).toContain("From · Version 2");
    expect(comparison.textContent).toContain("To · Version 1");
    view.unmount();
  } finally {
    getReferences.mockRestore();
  }
});

// A document version's line names its stored markdown's size, as a file version's names its bytes;
// a document carries no SHA-256, so its line names none.
test("ArtifactDetails names each document version's stored size", async () => {
  const user = userEvent.setup();
  const doc: Artifact = {
    ...artifact,
    id: "artifact-doc",
    kind: "doc",
    name: "spec.md",
    slug: "spec-md",
    versions: artifact.versions.map(({ mime: _mime, sha256: _sha256, ...version }) => ({
      ...version,
      size: version.number === 1 ? 512 : 1_048_475,
    })),
  };

  const getReferences = noReferences(doc);
  const view = renderDetails(doc);
  try {
    await user.click(screen.getByRole("button", { name: "Show all versions" }));
    const versions = screen.getByRole("region", { name: "Versions for spec.md" });
    expect(versions.textContent).toContain("512 B");
    expect(versions.textContent).toContain("1023.9 KB");
    expect(versions.textContent).not.toContain("SHA-256");
  } finally {
    view.unmount();
    getReferences.mockRestore();
  }
});

test("ArtifactDetails links each inbound source to the record that cites it", async () => {
  const getReferences = spyOn(api, "getReferences").mockResolvedValue({
    edges: [
      {
        created_at: "2026-09-09T01:00:00Z",
        direction: "in",
        excerpt: { text: "See dispatch://CORE-1/artifact/diagram-png before deciding." },
        kind: "mentions",
        node: graphNode({
          id: "comment-1",
          issue_key: "CORE-1",
          kind: "comment",
          project: "CORE",
          ref: "dispatch://CORE-1/comment/comment-1",
        }),
        source_seq: 1,
      },
      {
        created_at: "2026-09-09T00:30:00Z",
        direction: "in",
        excerpt: { text: "Source artifact" },
        kind: "mentions",
        node: graphNode({
          id: "artifact-source",
          issue_key: "CORE-1",
          kind: "artifact",
          project: "CORE",
          ref: "dispatch://CORE-1/artifact/source-doc",
        }),
        source_seq: 2,
      },
    ],
    node: graphNode({
      id: "artifact-1",
      issue_key: "CORE-1",
      kind: "artifact",
      project: "CORE",
      ref: "dispatch://CORE-1/artifact/diagram-png",
    }),
  });
  // The citing comment's excerpt is the head of its body, which the renderer draws, so the
  // reference in it reads its issue's summary for the document's name.
  const getIssueSummary = spyOn(api, "getIssueSummary").mockResolvedValue({
    documents: [],
    key: "CORE-1",
    project: "CORE",
    status: "in_progress",
    title: "Fix the thing",
  });

  try {
    const view = renderDetails(artifact);

    expect(
      (await screen.findByRole("link", { name: "Comment · CORE-1" })).getAttribute("href")
    ).toBe("/issues/CORE-1/comments/comment-1");
    // A citing document navigates to that document, never to its owning issue.
    expect(screen.getByRole("link", { name: "Artifact · CORE-1" }).getAttribute("href")).toBe(
      "/issues/CORE-1/artifacts/source-doc"
    );
    view.unmount();
  } finally {
    getIssueSummary.mockRestore();
    getReferences.mockRestore();
  }
});

test("ArtifactDetails groups a source's edges into one card and expands its clamped excerpt", async () => {
  const user = userEvent.setup();
  const long = `${"A cited passage that runs well past the clamp. ".repeat(8)}End of block.`;
  const getReferences = spyOn(api, "getReferences").mockResolvedValue({
    edges: [
      {
        created_at: "2026-09-09T01:00:00Z",
        direction: "in",
        excerpt: { block_id: "b-1", text: long },
        kind: "mentions",
        node: graphNode({
          id: "artifact-source",
          issue_key: "CORE-1",
          kind: "artifact",
          project: "CORE",
          ref: "dispatch://CORE-1/artifact/source-doc",
        }),
        source_seq: 3,
      },
      {
        created_at: "2026-09-09T00:30:00Z",
        direction: "in",
        excerpt: { text: "spec.md" },
        kind: "anchored_to",
        node: graphNode({
          id: "artifact-source",
          issue_key: "CORE-1",
          kind: "artifact",
          project: "CORE",
          ref: "dispatch://CORE-1/artifact/source-doc",
        }),
        source_seq: null,
      },
    ],
    node: graphNode({
      id: "artifact-1",
      issue_key: "CORE-1",
      kind: "artifact",
      project: "CORE",
      ref: "dispatch://CORE-1/artifact/diagram-png",
    }),
  });

  try {
    const view = renderDetails(artifact);

    // The region is drawn at once, saying `Loading references…`, so its cards are waited for.
    const references = await screen.findByRole("region", { name: "Referenced by" });
    // One source, two edges: one card carrying both, not two cards repeating the source.
    expect(
      await within(references).findAllByRole("link", { name: "Artifact · CORE-1" })
    ).toHaveLength(1);
    expect(within(references).getByText("Anchored item")).toBeTruthy();

    const excerpt = within(references).getByText(long);
    expect(excerpt.className).toContain("line-clamp-3");
    await user.click(within(references).getByRole("button", { name: "Show more" }));
    expect(within(references).getByText(long).className).not.toContain("line-clamp-3");
    expect(within(references).getByRole("button", { name: "Show less" })).toBeTruthy();
    view.unmount();
  } finally {
    getReferences.mockRestore();
  }
});

test("ArtifactDetails fetches and renders a document diff only after the reader opens the comparison", async () => {
  const user = userEvent.setup();
  const doc: Artifact = {
    ...artifact,
    id: "artifact-doc",
    kind: "doc",
    name: "spec.md",
    slug: "spec-md",
    versions: artifact.versions.map(
      ({ mime: _mime, sha256: _sha256, size: _size, ...version }) => version
    ),
  };
  const getArtifact = spyOn(api, "getArtifact").mockResolvedValue(doc);
  const getReferences = noReferences(doc);
  const getArtifactVersion = spyOn(api, "getArtifactVersion").mockImplementation(
    async (_id, version) => ({
      authors: [],
      created_at: "2026-09-14T00:00:00Z",
      markdown: version === 1 ? "Before\n" : "After\n",
      named: false,
      number: version,
      summary: null,
    })
  );

  try {
    const view = renderDetails(doc);
    await screen.findByRole("button", { name: "Show comparison" });
    expect(getArtifactVersion).not.toHaveBeenCalled();
    expect(screen.queryByLabelText("Compare spec.md from")).not.toBeInTheDocument();

    await user.click(screen.getByRole("button", { name: "Show comparison" }));
    expect(await screen.findByLabelText("Compare spec.md from")).not.toBeNull();
    await screen.findByText("After", { exact: false });
    expect(getArtifactVersion).toHaveBeenCalledTimes(2);

    await user.click(screen.getByRole("button", { name: "Hide comparison" }));
    expect(screen.queryByLabelText("Compare spec.md from")).not.toBeInTheDocument();
    view.unmount();
  } finally {
    getArtifact.mockRestore();
    getReferences.mockRestore();
    getArtifactVersion.mockRestore();
  }
});

// A document keeps the versions of the file it was before a Markdown upload made it one, and the
// read of such a version answers the file's bytes, no text (`getArtifactVersion`). The compare
// says it is loading only while a read is out: once a side has answered bytes there is nothing to
// diff, and it says it could not load them. A version whose text is "" is text, and its compare
// is the change view.
test("ArtifactDetails's document compare stops loading at a version kept from a file, and diffs an empty version", async () => {
  const user = userEvent.setup();
  const doc: Artifact = {
    ...artifact,
    id: "artifact-doc",
    kind: "doc",
    name: "plan.md",
    slug: "plan-md",
    versions: [1, 2, 3].map((number) => ({
      authors: [{ id: "alice", kind: "user" as const }],
      created_at: `2026-09-09T0${number}:00:00Z`,
      named: false,
      number,
      summary: null,
    })),
  };
  const fileRead = Promise.withResolvers<ArtifactVersionContent>();
  const getReferences = noReferences(doc);
  const getArtifactVersion = spyOn(api, "getArtifactVersion").mockImplementation(
    async (_id, version) =>
      version === 1
        ? fileRead.promise
        : {
            authors: [],
            created_at: "2026-09-14T00:00:00Z",
            markdown: version === 2 ? "" : "After\n",
            named: false,
            number: version,
            summary: null,
          }
  );

  try {
    const view = renderDetails(doc);
    await user.click(screen.getByRole("button", { name: "Show comparison" }));
    // Each side's own default: From version 2, whose text is "", To version 3.
    expect(await screen.findByTestId("change-view")).toHaveTextContent("After");

    await pickCompared(user, "Compare plan.md from", "Version 1");
    expect(screen.getByText("Loading versions to compare…")).toBeInTheDocument();
    expect(screen.queryByTestId("change-view")).not.toBeInTheDocument();

    await act(async () => {
      fileRead.resolve({
        blob: new Blob(['{"markdown":""}'], { type: "application/json" }),
        mime: "application/json",
        version: 1,
      });
    });
    expect(await screen.findByText("Could not load versions to compare.")).toBeInTheDocument();
    expect(screen.queryByText("Loading versions to compare…")).not.toBeInTheDocument();
    expect(screen.queryByTestId("change-view")).not.toBeInTheDocument();
    view.unmount();
  } finally {
    getReferences.mockRestore();
    getArtifactVersion.mockRestore();
  }
});

// A block id is a uuid only by default: a markdown author sets their own with `:::ask{#id}`, so
// one carrying a space or a percent reaches the deep link. Every other `#b-` producer encodes it
// and `ProofDocument` decodes it, so an unencoded fragment misses the block or throws there.
test("ArtifactDetails encodes an author-set block id in the source deep link", async () => {
  const getReferences = spyOn(api, "getReferences").mockResolvedValue({
    edges: [
      {
        created_at: "2026-09-09T01:00:00Z",
        direction: "in",
        excerpt: { block_id: "two words%", text: "A decision block cites this." },
        kind: "mentions",
        node: graphNode({
          id: "artifact-source",
          issue_key: "CORE-1",
          kind: "artifact",
          project: "CORE",
          ref: "dispatch://CORE-1/artifact/source-doc",
        }),
        source_seq: 3,
      },
    ],
    node: graphNode({
      id: "artifact-1",
      issue_key: "CORE-1",
      kind: "artifact",
      project: "CORE",
      ref: "dispatch://CORE-1/artifact/diagram-png",
    }),
  });

  try {
    const view = renderDetails(artifact);
    const references = await screen.findByRole("region", { name: "Referenced by" });
    const source = await within(references).findByRole("link", { name: "Artifact · CORE-1" });
    expect(source.getAttribute("href")).toContain("#b-two%20words%25");
    view.unmount();
  } finally {
    getReferences.mockRestore();
  }
});
