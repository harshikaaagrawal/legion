import { afterEach, beforeAll, beforeEach, expect, jest, type Mock, spyOn, test } from "bun:test";
import type { ChangeDecorations } from "@legion/proof-editor";
import type { ProseMirrorNode } from "@legion/proof-editor/display";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
// biome-ignore lint/style/noRestrictedImports: a file pasted, which user-event has no form for
import { act, fireEvent, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { type ReactNode, useEffect } from "react";
import { MemoryRouter } from "react-router-dom";

import { quietConsoleError } from "../../__tests__/act-warnings";
import { commentDeliveryFields } from "../../__tests__/comment-fixture";
import { type FakeDocumentRuntime, fakeDocumentRuntime } from "../../__tests__/document-runtime";
import { realClock, tick } from "../../__tests__/fake-clock";
import { pickIn } from "../../__tests__/issue-picks";
import { messageCorrectionFields } from "../../__tests__/message-fixture";
import { installResizeObserver } from "../../__tests__/scroll-box";
import { ApiError, api } from "../../api/client";
import type {
  Agent,
  Anchor,
  Artifact,
  ArtifactVersionText,
  Ask,
  AskAnchorArtifact,
  AskSnooze,
  Comment,
  DisplayTree,
  InboxRow,
  IssueDetails,
  Message,
  MessageRead,
  MyReplyRow,
  MyReplyThreadRow,
  Version,
} from "../../api/types";
import { CHANGED_BLOCK_CLASS, type ChangeBaseline, changeMarksAgainst } from "../doc/change-marks";
import type { CreateEditor, EditorHandle } from "../doc/editor";
import { DOCUMENT_DRAWN_ATTRIBUTE } from "../doc/ProofDocument";
import { DocumentRuntime } from "../doc/runtime";
import { MarginProvider } from "../margin/margin-context";
import { loadedEngine, warmMarkdownRenderer } from "../refs/markdown-engine";
import { agentRow, plannerAgentRow } from "../threads/replies-fixture";
import { SendStoppedError } from "../writes/keyed-write";
import { AskAssignWritesProvider } from "./AssignToMe";
import { SnoozeWrites } from "./ask-snooze-fixture";
import { installInboxApiMocks, issueAsk, mockAskReads } from "./inbox-fixture";
import { AskAnswerWritesContext, useOutstandingAnswerWrites } from "./outstanding-answers";
import { DOCUMENT_SETTLE_MS } from "./PaneDocument";
import { ReadingPane } from "./ReadingPane";
import { ReadingViewSlotsContext } from "./reading-view-slots";
import { AskHandOnWritesContext, useAskHandOnWrites } from "./useAskHandOn";

// The rows draw through the shared renderer, whose Markdown engine loads lazily, and they run in
// random order, so the file loads the engine before its first row, whichever row that is.
beforeAll(async () => {
  await warmMarkdownRenderer();
});

installInboxApiMocks();

let getArtifact: Mock<typeof api.getArtifact>;
let defaultGetArtifactVersion: Mock<typeof api.getArtifactVersion>;
let getArtifactText: Mock<typeof api.getArtifactText>;
let getArtifactTextWithBlocks: Mock<typeof api.getArtifactTextWithBlocks>;
let getIssue: Mock<typeof api.getIssue>;

beforeEach(() => {
  getArtifact = spyOn(api, "getArtifact").mockRejectedValue(new Error("no document seeded"));
  defaultGetArtifactVersion = spyOn(api, "getArtifactVersion").mockRejectedValue(
    new Error("no version seeded")
  );
  getArtifactText = spyOn(api, "getArtifactText").mockResolvedValue({
    markdown: "",
    token: "",
    version: null,
    unsettled: true,
  });
  // A decision block's card drawn in the column's place reads the block's own question from its
  // document (`block-question.ts`); with no document seeded it draws the ask's question.
  getArtifactTextWithBlocks = spyOn(api, "getArtifactTextWithBlocks").mockRejectedValue(
    new Error("no document seeded")
  );
  // The pane reads one field of the issue: whether it is closed, which it hands the document.
  getIssue = spyOn(api, "getIssue").mockResolvedValue({
    closed_at: null,
  } as unknown as IssueDetails);
});

afterEach(() => {
  getArtifact.mockRestore();
  defaultGetArtifactVersion.mockRestore();
  getArtifactText.mockRestore();
  getArtifactTextWithBlocks.mockRestore();
  getIssue.mockRestore();
});

function version(number: number): Version {
  return {
    authors: [{ id: "alice", kind: "user" }],
    created_at: "2026-10-02T00:00:00Z",
    named: false,
    number,
    summary: null,
  };
}

function document(overrides: Partial<Artifact> = {}): Artifact {
  return {
    created_at: "2026-10-01T00:00:00Z",
    created_by: { id: "alice", kind: "user" },
    id: "artifact-1",
    issue_key: "CORE-1",
    kind: "doc",
    name: "spec.md",
    primary: true,
    project: "CORE",
    ref_key: "CORE-1/spec",
    session_id: null,
    slug: "spec",
    versions: [],
    ...overrides,
  };
}

/** The issue's second document, beside its spec (`document()`). */
function talkDocument(): Artifact {
  return document({
    id: "artifact-2",
    name: "talk.md",
    primary: false,
    ref_key: "CORE-1/talk-md",
    slug: "talk-md",
  });
}

function createQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: { queries: { retry: false, staleTime: Number.POSITIVE_INFINITY } },
  });
}

/** Every read the pane and the document make of one artifact, answered from the cache under the
 *  document page's own keys, so a test's render reaches the network for nothing. */
function seedDocument(
  client: QueryClient,
  artifact: Artifact,
  versions: Readonly<Record<number, string>> = {}
): void {
  client.setQueryData(["artifact", artifact.id], artifact);
  client.setQueryData(["artifact", artifact.id, "text"], {
    markdown: "",
    version: null,
    unsettled: true,
  });
  client.setQueryData(["artifact", artifact.id, "blocks"], []);
  client.setQueryData(["artifact", artifact.id, "asks"], []);
  if (artifact.issue_key !== null) {
    client.setQueryData(["asks", artifact.issue_key], []);
  }
  for (const [number, markdown] of Object.entries(versions)) {
    client.setQueryData(
      ["artifact", artifact.id, "version", Number(number)],
      versionText(Number(number), markdown)
    );
  }
}

/** The document the headless engine builds for `markdown`: what the editor would hold, which is
 *  what the version marks its baseline against. */
function renderedDocument(markdown: string): ProseMirrorNode {
  const parsed = loadedEngine()?.parse(markdown);
  if (parsed === undefined) throw new Error(`the engine rendered nothing for "${markdown}"`);
  return parsed;
}

/** The reading of `markdown` the server sends beside it, which is what the pane marks against
 *  and what the version view draws rather than parsing the markdown again. */
function treeOf(markdown: string): DisplayTree {
  return renderedDocument(markdown).toJSON() as DisplayTree;
}

/** The baseline the pane carries into the version it draws: the approved version's own stored
 *  text, with the reading the server sent of it. */
function baselineOf(markdown: string): ChangeBaseline {
  return { markdown, tree: treeOf(markdown) };
}

/** The same baseline as a pod of the build before this one answers it: the stored text, and no
 *  reading at all. */
function baselineWithoutTree(markdown: string): ChangeBaseline {
  return { markdown, tree: undefined };
}

/** The first question block of `markdown`, as the engine parses it: the node the editor's own
 *  `ask` node view is constructed from. */
function askNodeOf(markdown: string): ProseMirrorNode {
  let found: ProseMirrorNode | undefined;
  renderedDocument(markdown).descendants((node) => {
    if (found === undefined && node.type.name === "ask") {
      found = node;
    }
    return found === undefined;
  });
  if (found === undefined) throw new Error(`the engine parsed no question block in "${markdown}"`);
  return found;
}

/** Draws the question block of `markdown` in the version's editor, as the real editor draws one
 *  for every `ask` node of the text it holds: the fake editor installs the host's node views but
 *  constructs none itself, so the test constructs the one the version needs (`Inbox.test.tsx`
 *  does the same for a live document). The block is appended as the text lands, under whichever
 *  write puts it there: a version draws the reading the server sent (`setDocumentJSON`), and one
 *  that arrived with no reading writes its own markdown instead (`setMarkdown`), which is the
 *  fallback this change gives the version view. Either replaces everything in the editor's
 *  root. `serverAttrs` are the server-owned attributes the block's opening line holds in the
 *  version, which the server's reading carries and the read-only parse of the markdown drops. */
function drawAskBlock(
  markdown: string,
  serverAttrs: Readonly<Record<string, unknown>> = {}
): (inner: CreateEditor) => CreateEditor {
  const drawnNode = (): ProseMirrorNode => {
    const node = askNodeOf(markdown);
    return node.type.create({ ...node.attrs, ...serverAttrs }, node.content, node.marks);
  };
  return (inner) => async (root, options) => {
    const handle: EditorHandle = await inner(root, options);
    const nodeViews = handle.view.props.nodeViews as Record<
      string,
      (node: ProseMirrorNode) => { dom: HTMLElement; destroy(): void }
    >;
    const construct = nodeViews.ask;
    if (construct === undefined) throw new Error("the ask node view was not installed");
    const writtenMarkdown = handle.setMarkdown;
    handle.setMarkdown = (text: string) => {
      writtenMarkdown(text);
      root.append(construct(drawnNode()).dom);
    };
    const writtenDocument = handle.setDocumentJSON;
    handle.setDocumentJSON = (json) => {
      writtenDocument(json);
      root.append(construct(drawnNode()).dom);
    };
    return handle;
  };
}

/** Records what the version draws over its rendered document, and gives the fake handle the
 *  document the real editor would hold: the fake view's state carries none (`VersionView.test`).
 *  With `paintMarks`, it also puts a marked block into the editor's root where the version drew
 *  any, as the real editor's decorations would: the head reads the drawn document to decide
 *  whether there is a change to step to. */
function recordMarks(
  markdown: string,
  drawn: ChangeDecorations[],
  { paintMarks = false }: { paintMarks?: boolean } = {}
): (inner: CreateEditor) => CreateEditor {
  return (inner) => async (root, options) => {
    const handle: EditorHandle = await inner(root, options);
    const state = handle.view.state as unknown as { doc: ProseMirrorNode };
    state.doc = renderedDocument(markdown);
    handle.setChangeDecorations = (decorations) => {
      drawn.push(decorations);
      if (!paintMarks || decorations.text.length === 0) return;
      const block = globalThis.document.createElement("p");
      block.className = CHANGED_BLOCK_CLASS;
      block.textContent = "The plan ships behind a canary today.";
      root.append(block);
    };
    return handle;
  };
}

/** Gives the fake editor the blocks a real one would draw, each stamped with its block id as
 *  `@legion/proof-editor` stamps them: the pane reads its section off the drawn document. */
function drawBlocks(blocks: string): (inner: CreateEditor) => CreateEditor {
  return (inner) => async (root, options) => {
    const handle: EditorHandle = await inner(root, options);
    root.innerHTML = blocks;
    return handle;
  };
}

/** The decision block `ship_it` under the heading `rollout`, as the editor draws them. */
const SHIP_IT_UNDER_ROLLOUT =
  '<h2 data-block-id="rollout">Rollout</h2>' +
  '<section data-block-id="ship_it">Ship behind a flag?</section>';

/** The decision block `ship_it` before any heading, as the editor draws it. */
const SHIP_IT_BEFORE_ANY_HEADING =
  '<p data-block-id="context">How it goes out.</p>' +
  '<section data-block-id="ship_it">Ship behind a flag?</section>' +
  '<h2 data-block-id="rollout">Rollout</h2>';

/** The fake's runtime, with its editor wrapped in `createEditor` where a row gives one. */
function runtimeWith(
  fake: FakeDocumentRuntime,
  createEditor: ((inner: CreateEditor) => CreateEditor) | undefined
) {
  return {
    ...fake.runtime,
    createEditor:
      createEditor === undefined
        ? fake.runtime.createEditor
        : createEditor(fake.runtime.createEditor),
  };
}

/** Provides the Inbox's hand-on writes and reports each set of pending ask IDs to `onOut`. */
function HandOnWrites({
  children,
  onOut,
}: {
  children: ReactNode;
  onOut: (out: ReadonlySet<string>) => void;
}): ReactNode {
  const writes = useAskHandOnWrites();
  useEffect(() => {
    onOut(writes.out);
  }, [onOut, writes.out]);
  return <AskHandOnWritesContext value={writes}>{children}</AskHandOnWritesContext>;
}

function AnswerWrites({ children }: { children: ReactNode }): ReactNode {
  const writes = useOutstandingAnswerWrites();
  return <AskAnswerWritesContext value={writes}>{children}</AskAnswerWritesContext>;
}

/** Portal targets for the phone's strip and More, kept outside the pane as in the reading view. */
function PhoneSlots({
  children,
  slots,
}: {
  children: ReactNode;
  slots: { mark: HTMLElement; menu: HTMLElement };
}) {
  const { mark, menu } = slots;
  useEffect(() => {
    globalThis.document.body.append(mark, menu);
    return () => {
      mark.remove();
      menu.remove();
    };
  }, [mark, menu]);
  return (
    <ReadingViewSlotsContext
      value={{ closeMenu: () => {}, holdPanels: () => () => {}, mark, menu }}
    >
      {children}
    </ReadingViewSlotsContext>
  );
}

function renderPane({
  ask,
  createEditor,
  seed = () => {},
  slots = false,
}: {
  ask: InboxRow;
  createEditor?: (inner: CreateEditor) => CreateEditor;
  seed?: (client: QueryClient) => void;
  slots?: boolean;
}) {
  const fake = fakeDocumentRuntime({ text: "The live document" });
  /** Each document the column opened a room for, in the order it opened them. */
  const opened: string[] = [];
  const runtime = {
    ...runtimeWith(fake, createEditor),
    loadTransport: async () => {
      const connect = await fake.runtime.loadTransport();
      return (artifactId: string, callbacks: Parameters<typeof connect>[1]) => {
        opened.push(artifactId);
        return connect(artifactId, callbacks);
      };
    },
  };
  const client = createQueryClient();
  client.setQueryData(["whoami"], { event_head: "0", kind: "user", login: "alice" });
  seed(client);
  const answered: string[] = [];
  // Record the sets of pending ask IDs in the order each provider reports them.
  const snoozesOut: string[][] = [];
  const handOnsOut: string[][] = [];
  const recordOut = (out: ReadonlySet<string>) => {
    snoozesOut.push([...out]);
  };
  const recordHandOnsOut = (out: ReadonlySet<string>) => {
    handOnsOut.push([...out]);
  };
  const targets = slots
    ? {
        mark: globalThis.document.createElement("span"),
        menu: globalThis.document.createElement("div"),
      }
    : undefined;
  const tree = (row: InboxRow) => {
    const pane = (
      <ReadingPane
        onAnswered={(id) => answered.push(id)}
        row={{ ask: row, kind: "ask" }}
        viewer="alice"
      />
    );
    return (
      <MemoryRouter>
        <QueryClientProvider client={client}>
          <DocumentRuntime.Provider value={runtime}>
            <MarginProvider>
              <AnswerWrites>
                <HandOnWrites onOut={recordHandOnsOut}>
                  <SnoozeWrites onOut={recordOut}>
                    {/* The head reads the Inbox's Assign to me state for the ask. */}
                    <AskAssignWritesProvider>
                      {targets === undefined ? (
                        pane
                      ) : (
                        <PhoneSlots slots={targets}>{pane}</PhoneSlots>
                      )}
                    </AskAssignWritesProvider>
                  </SnoozeWrites>
                </HandOnWrites>
              </AnswerWrites>
            </MarginProvider>
          </DocumentRuntime.Provider>
        </QueryClientProvider>
      </MemoryRouter>
    );
  };
  const view = render(tree(ask));
  return {
    answered,
    client,
    handOnsOut,
    opened,
    rerender: (row: InboxRow) => view.rerender(tree(row)),
    runtime: fake,
    snoozesOut,
    targets,
    view,
  };
}

function decisionAsk(overrides: Partial<InboxRow> = {}): InboxRow {
  return issueAsk({
    block_artifact: { id: "artifact-1", primary: true, slug: "spec" },
    block_id: "ship_it",
    question: "Ship behind a flag?",
    ...overrides,
  });
}

/** The approval request for `spec.md` at version 4; `approved` is the approval it follows, which
 *  a first request has none of, and `overrides` tells two requests on one document apart. */
function approvalAsk(
  approved?: { at: string; by: { id: string; kind: "user" }; version: number },
  overrides: Partial<InboxRow> = {}
): InboxRow {
  return issueAsk({
    approval: {
      approved,
      artifact_id: "artifact-1",
      documents: null,
      name: "spec.md",
      requested_version: 4,
      version: 4,
    },
    approval_artifact: { name: "spec.md", primary: true, project: "CORE", slug: "spec" },
    kind: "approval",
    question: "Approve spec.md at version 4?",
    ...overrides,
  });
}

const EARLIER_APPROVAL = {
  at: "2026-10-01T00:00:00Z",
  by: { id: "alice", kind: "user" as const },
  version: 3,
};

test("a decision block draws the document in pane mode, with Skip to the answer at the head", async () => {
  const { opened, runtime, view } = renderPane({
    ask: decisionAsk(),
    seed: (client) => seedDocument(client, document()),
  });

  try {
    await waitFor(() => expect(runtime.connections).toHaveLength(1));
    expect(opened).toEqual(["artifact-1"]);
    runtime.sync();
    await waitFor(() => expect(runtime.editors).toHaveLength(1));
    // What `surface="pane"` means where the editor is built: no presence, and no edits.
    expect(runtime.editors[0]?.options).toMatchObject({ access: "read", awareness: null });
    expect(await screen.findByRole("button", { name: "Skip to the answer" })).toBeDefined();
  } finally {
    view.unmount();
  }
});

test("a decision block's column marks the section from its heading down to the block", async () => {
  const { runtime, view } = renderPane({
    ask: decisionAsk(),
    createEditor: drawBlocks(
      '<h1 data-block-id="title">Plan</h1><h2 data-block-id="rollout">Rollout</h2>' +
        '<p data-block-id="context">How it goes out.</p>' +
        '<section data-block-id="ship_it">Ship behind a flag?</section>'
    ),
    seed: (client) => seedDocument(client, document()),
  });

  try {
    await waitFor(() => expect(runtime.connections).toHaveLength(1));
    runtime.sync();
    expect(await screen.findByTestId("pane-section-bar")).toBeDefined();
  } finally {
    view.unmount();
  }
});

test("a decision block before any heading sits in no section, so no bar is drawn", async () => {
  const { runtime, view } = renderPane({
    ask: decisionAsk(),
    createEditor: drawBlocks(SHIP_IT_BEFORE_ANY_HEADING),
    seed: (client) => seedDocument(client, document()),
  });

  try {
    await waitFor(() => expect(runtime.connections).toHaveLength(1));
    runtime.sync();
    await waitFor(() => expect(runtime.editors).toHaveLength(1));
    await waitFor(() =>
      expect(screen.getByTestId("inbox-pane")).toHaveTextContent("Ship behind a flag?")
    );
    expect(screen.queryByTestId("pane-section-bar")).not.toBeInTheDocument();
  } finally {
    view.unmount();
  }
});

test("an approval draws the latest version marked against the version it follows", async () => {
  await warmMarkdownRenderer();
  const baseline = "# Plan\n\nThe plan ships behind a flag today.\n\nThe old note.\n";
  const latest = "# Plan\n\nThe plan ships behind a canary today.\n";
  const drawn: ChangeDecorations[] = [];
  const { view } = renderPane({
    ask: approvalAsk(EARLIER_APPROVAL),
    createEditor: recordMarks(latest, drawn),
    seed: (client) =>
      seedDocument(
        client,
        document({
          approval: { carries_version: null, latest_version: 4, state: "awaiting", version: 3 },
          versions: [version(3), version(4)],
        }),
        { 3: baseline, 4: latest }
      ),
  });

  try {
    expect(await screen.findByRole("button", { name: "Approve" })).toBeDefined();
    expect(screen.getByRole("button", { name: "Request changes" })).toBeDefined();
    // The latest version, which is the version Approve approves.
    expect(await screen.findByLabelText("Document version 4")).toBeDefined();
    await waitFor(() => expect(drawn).toHaveLength(1));
    const marks = changeMarksAgainst(baselineOf(baseline), renderedDocument(latest));
    expect(marks.text.length).toBeGreaterThan(0);
    expect(drawn[0]).toEqual(marks);
  } finally {
    view.unmount();
  }
});

// A pod of the build before this one answers the baseline version with its markdown and no
// reading, for as long as a rollout takes, and the server builds no tree for an empty text at
// all. Read as a tree alone, such an answer left the approver with an unmarked document and a
// "Next change" control with nothing to step to: the text is the baseline either way.
test("an approval marks the version against a baseline answered with no reading", async () => {
  await warmMarkdownRenderer();
  const baseline = "# Plan\n\nThe plan ships behind a flag today.\n\nThe old note.\n";
  const latest = "# Plan\n\nThe plan ships behind a canary today.\n";
  const drawn: ChangeDecorations[] = [];
  const { view } = renderPane({
    ask: approvalAsk(EARLIER_APPROVAL),
    createEditor: recordMarks(latest, drawn, { paintMarks: true }),
    seed: (client) => {
      seedDocument(
        client,
        document({
          approval: { carries_version: null, latest_version: 4, state: "awaiting", version: 3 },
          versions: [version(3), version(4)],
        }),
        { 4: latest }
      );
      client.setQueryData(
        ["artifact", "artifact-1", "version", 3],
        versionTextWithoutTree(3, baseline)
      );
    },
  });

  try {
    expect(await screen.findByLabelText("Document version 4")).toBeDefined();
    await waitFor(() => expect(drawn).toHaveLength(1));
    const marks = changeMarksAgainst(baselineWithoutTree(baseline), renderedDocument(latest));
    expect(marks.text.length).toBeGreaterThan(0);
    expect(drawn[0]).toEqual(marks);
    // The marked blocks are what the head offers to step through.
    expect(await screen.findByRole("button", { name: "Next change" })).toBeDefined();
  } finally {
    view.unmount();
  }
});

test("an approval of a document nobody has approved marks nothing and offers no Next change", async () => {
  await warmMarkdownRenderer();
  const latest = "# Plan\n\nThe plan ships behind a canary today.\n";
  const drawn: ChangeDecorations[] = [];
  const { view } = renderPane({
    ask: approvalAsk(),
    createEditor: recordMarks(latest, drawn),
    seed: (client) =>
      seedDocument(
        client,
        document({
          approval: { carries_version: null, latest_version: 4, state: "awaiting" },
          versions: [version(4)],
        }),
        { 4: latest }
      ),
  });

  try {
    expect(await screen.findByLabelText("Document version 4")).toBeDefined();
    await waitFor(() => expect(screen.queryByText("Loading version…")).not.toBeInTheDocument());
    expect(drawn).toEqual([]);
    expect(screen.queryByRole("button", { name: "Next change" })).not.toBeInTheDocument();
  } finally {
    view.unmount();
  }
});

// "Next change" steps the blocks the version marked. The marks are drawn only once the headless
// markdown engine has warmed; an engine that never warms, or one that refuses the baseline,
// leaves `changeMarksAgainst` marking nothing (`change-marks.ts`), and the button then had
// nothing to step and did nothing. These two rows pin the offer on the marks that were drawn
// rather than on a baseline that merely loaded.
test("an approval whose version drew marks offers Next change", async () => {
  await warmMarkdownRenderer();
  const baseline = "# Plan\n\nThe plan ships behind a flag today.\n";
  const latest = "# Plan\n\nThe plan ships behind a canary today.\n";
  const drawn: ChangeDecorations[] = [];
  const { view } = renderPane({
    ask: approvalAsk(EARLIER_APPROVAL),
    createEditor: recordMarks(latest, drawn, { paintMarks: true }),
    seed: (client) =>
      seedDocument(
        client,
        document({
          approval: { carries_version: null, latest_version: 4, state: "awaiting", version: 3 },
          versions: [version(3), version(4)],
        }),
        { 3: baseline, 4: latest }
      ),
  });

  try {
    expect(await screen.findByRole("button", { name: "Next change" })).toBeDefined();
  } finally {
    view.unmount();
  }
});

test("an approval whose baseline loaded but whose marks never drew offers no Next change", async () => {
  await warmMarkdownRenderer();
  const baseline = "# Plan\n\nThe plan ships behind a flag today.\n";
  const latest = "# Plan\n\nThe plan ships behind a canary today.\n";
  const drawn: ChangeDecorations[] = [];
  const { view } = renderPane({
    ask: approvalAsk(EARLIER_APPROVAL),
    // The marks are computed and handed over, and nothing of them reaches the drawn document.
    createEditor: recordMarks(latest, drawn),
    seed: (client) =>
      seedDocument(
        client,
        document({
          approval: { carries_version: null, latest_version: 4, state: "awaiting", version: 3 },
          versions: [version(3), version(4)],
        }),
        { 3: baseline, 4: latest }
      ),
  });

  try {
    expect(await screen.findByLabelText("Document version 4")).toBeDefined();
    await waitFor(() => expect(drawn).toHaveLength(1));
    expect(drawn[0]?.text.length).toBeGreaterThan(0);
    expect(screen.queryByRole("button", { name: "Next change" })).not.toBeInTheDocument();
  } finally {
    view.unmount();
  }
});

test("an approved document shows the approval it follows in place of the actions, and its version", async () => {
  await warmMarkdownRenderer();
  const baseline = "# Plan\n\nThe plan ships behind a flag today.\n";
  const latest = "# Plan\n\nThe plan ships behind a canary today.\n";
  const drawn: ChangeDecorations[] = [];
  const { view } = renderPane({
    ask: approvalAsk(EARLIER_APPROVAL),
    createEditor: recordMarks(latest, drawn),
    seed: (client) =>
      seedDocument(
        client,
        document({
          approval: { carries_version: null, latest_version: 4, state: "approved", version: 4 },
          versions: [version(3), version(4)],
        }),
        { 3: baseline, 4: latest }
      ),
  });

  try {
    expect(await screen.findByLabelText("Document version 4")).toBeDefined();
    expect(screen.queryByRole("button", { name: "Approve" })).not.toBeInTheDocument();
    expect(screen.getByText(/Approved at version 3 on/)).toBeDefined();
  } finally {
    view.unmount();
  }
});

/** The issue's Verification document, beside its spec (`document()`). */
function verificationDocument(overrides: Partial<Artifact> = {}): Artifact {
  return document({
    id: "artifact-v",
    name: "verification.md",
    primary: false,
    ref_key: "CORE-1/verification-md",
    role: "verification",
    slug: "verification-md",
    ...overrides,
  });
}

/** The Verification document's new version moves the request from version 1 to version 2
 *  and stamps its revision. */
function twoDocumentApproval(
  approved?: NonNullable<InboxRow["approval"]>["approved"],
  specVersion = 4
): InboxRow {
  return approvalAsk(undefined, {
    approval: {
      approved,
      artifact_id: "artifact-1",
      documents: [
        {
          artifact_id: "artifact-1",
          name: "spec.md",
          requested_version: specVersion,
          version: specVersion,
        },
        { artifact_id: "artifact-v", name: "verification.md", requested_version: 1, version: 2 },
      ],
      name: "spec.md",
      requested_version: specVersion,
      version: specVersion,
    },
    edited_at: "2026-10-02T09:00:00Z",
    question: `Approve spec.md (version ${specVersion}) and verification.md (version 1)?`,
  });
}

/** The spec is approved and the Verification document is waiting at version 2. */
function seedTwoDocuments(client: QueryClient, specVersion = 4): void {
  seedDocument(
    client,
    document({
      approval: {
        carries_version: null,
        latest_version: specVersion,
        state: "approved",
        version: specVersion,
      },
      versions: [version(specVersion)],
    }),
    { [specVersion]: "# Spec\n\nThe spec.\n" }
  );
  seedDocument(
    client,
    verificationDocument({
      approval: { ask_id: "ask-1", carries_version: null, latest_version: 2, state: "awaiting" },
      versions: [version(1), version(2)],
    })
  );
}

function renderPhonePane(options: Omit<Parameters<typeof renderPane>[0], "slots">) {
  const pane = renderPane({ ...options, slots: true });
  if (pane.targets === undefined) throw new Error("the phone slots were not created");
  return { ...pane, ...pane.targets };
}

function phoneSpec(state: "approved" | "awaiting"): Artifact {
  return document({
    approval:
      state === "approved"
        ? { carries_version: null, latest_version: 4, state, version: 4 }
        : { carries_version: null, latest_version: 4, state },
    versions: [version(4)],
  });
}

function seedPhoneSpec(client: QueryClient, state: "approved" | "awaiting"): void {
  seedDocument(client, phoneSpec(state), { 3: "# Earlier spec\n", 4: "# Spec\n" });
}

function expectMore(
  menu: HTMLElement,
  { approve, earlier }: { approve: boolean; earlier: boolean }
) {
  expect(within(menu).queryAllByRole("button", { name: "Approve" })).toHaveLength(approve ? 1 : 0);
  expect(within(menu).queryAllByText(/^Approved at version 3 on/)).toHaveLength(earlier ? 1 : 0);
}

function expectApprovedSpecChip(container: HTMLElement, version = 4): void {
  const chip = within(container).getByRole("button", { name: `Approved v${version}` });
  expect(chip).toHaveAttribute("aria-haspopup", "dialog");
}

/** The box under the request's question and its replies that holds the request's state and the
 *  document (`FloorHeld`, `[data-approval-held]`). */
function approvalItem(): HTMLElement {
  const item = screen.getByTestId("inbox-pane").querySelector<HTMLElement>("[data-approval-held]");
  if (item === null) throw new Error("the question has no box under it");
  return item;
}

function expectNoApprovalState(container: HTMLElement): void {
  expect(container.querySelector("[data-request-awaits]")).toBeNull();
  expect(container.querySelector('button[aria-haspopup="dialog"]')).toBeNull();
}

function expectWaitingState(item: HTMLElement, label: string, readOut = label): HTMLElement {
  const pill = within(item).getByText(label);
  expect(pill).toHaveAttribute("data-request-awaits");
  expect(pill).toHaveAttribute("title", readOut);
  expect(pill.textContent).toBe(readOut);
  expect(item.querySelector('button[aria-haspopup="dialog"]')).toBeNull();
  return pill;
}

function expectUnknownSecondDocument(menu: HTMLElement): void {
  const list = within(menu).getByRole("list", { name: "Documents of this request" });
  expect(
    within(list)
      .getAllByRole("listitem")
      .map((item) => item.textContent)
  ).toEqual(["spec.md v4 · Approved", "verification.md v2"]);
}

test("on a phone the item shows no approval state until its document is read", async () => {
  const read = Promise.withResolvers<Artifact>();
  getArtifact.mockReturnValue(read.promise);
  const { mark, menu, view } = renderPhonePane({
    ask: approvalAsk(EARLIER_APPROVAL),
    seed: (client) => {
      client.setQueryData(["artifact", "artifact-1", "version", 3], versionText(3, "# Earlier"));
      client.setQueryData(["artifact", "artifact-1", "version", 4], versionText(4, "# Spec"));
    },
  });
  try {
    await waitFor(() => expect(getArtifact).toHaveBeenCalledWith("artifact-1"));
    const item = approvalItem();
    expectNoApprovalState(item);
    expectNoApprovalState(mark);
    expectMore(menu, { approve: false, earlier: false });
    expect(within(menu).queryByRole("list", { name: "Documents of this request" })).toBeNull();
    expect(menu.querySelector('button[aria-haspopup="dialog"]')).toBeNull();
    await act(async () => read.resolve(phoneSpec("approved")));
    await within(item).findByRole("button", { name: "Approved v4" });
    expectNoApprovalState(mark);
  } finally {
    view.unmount();
    read.resolve(phoneSpec("approved"));
  }
});

test("on a phone the item of a one-document request shows a chip that opens the document's reviews", async () => {
  const { mark, menu, view } = renderPhonePane({
    ask: approvalAsk(EARLIER_APPROVAL),
    seed: (client) => {
      seedPhoneSpec(client, "awaiting");
      client.setQueryData(["artifact-reviews", "artifact-1"], []);
    },
  });
  try {
    expectMore(menu, { approve: true, earlier: false });
    const headerChip = within(menu).getByRole("button", { name: "Awaiting approval" });
    expect(headerChip).toHaveAttribute("aria-haspopup", "dialog");
    expect(headerChip).not.toHaveAttribute("title");
    const item = approvalItem();
    const chip = await within(item).findByRole("button", { name: "Awaiting approval" });
    expect(chip).toHaveAttribute("aria-haspopup", "dialog");
    expect(chip).not.toHaveAttribute("title");
    expect(item.querySelector("[data-request-awaits]")).toBeNull();
    expectNoApprovalState(mark);
    await userEvent.setup().click(chip);
    expect(screen.getByRole("dialog", { name: "Reviews" })).toHaveTextContent("No reviews yet.");
  } finally {
    view.unmount();
  }
});

test("on a phone the item of an approved one-document request shows its chip", async () => {
  const { mark, menu, view } = renderPhonePane({
    ask: approvalAsk(EARLIER_APPROVAL),
    seed: (client) => seedPhoneSpec(client, "approved"),
  });
  try {
    const item = approvalItem();
    await within(item).findByRole("button", { name: "Approved v4" });
    expectApprovedSpecChip(item);
    expectNoApprovalState(mark);
    expectMore(menu, { approve: false, earlier: true });
  } finally {
    view.unmount();
  }
});

test("on a phone the item shows no approval state while the second document is still being read", async () => {
  const read = Promise.withResolvers<Artifact>();
  const verification = verificationDocument({
    approval: { carries_version: null, latest_version: 2, state: "awaiting" },
    versions: [version(2)],
  });
  getArtifact.mockReturnValue(read.promise);
  const { mark, menu, view } = renderPhonePane({
    ask: twoDocumentApproval(EARLIER_APPROVAL),
    seed: (client) => seedPhoneSpec(client, "approved"),
  });
  try {
    await waitFor(() => expect(getArtifact).toHaveBeenCalledWith("artifact-v"));
    const item = approvalItem();
    await within(item).findByLabelText("Document version 4");
    expectUnknownSecondDocument(menu);
    expectNoApprovalState(item);
    expectNoApprovalState(mark);
    expectMore(menu, { approve: false, earlier: false });

    await act(async () => read.resolve(verification));
    await within(item).findByText("Verification v2");
    expectWaitingState(item, "Verification v2", "Verification v2 awaits you");
    expectNoApprovalState(mark);
    expectMore(menu, { approve: true, earlier: false });
    expectApprovedSpecChip(menu);
  } finally {
    view.unmount();
    read.resolve(verification);
  }
});

test("on a phone the item names the waiting lead document while the second is still being read", async () => {
  const read = Promise.withResolvers<Artifact>();
  getArtifact.mockReturnValue(read.promise);
  const { mark, menu, view } = renderPhonePane({
    ask: twoDocumentApproval(EARLIER_APPROVAL),
    seed: (client) => seedPhoneSpec(client, "awaiting"),
  });
  try {
    await waitFor(() => expect(getArtifact).toHaveBeenCalledWith("artifact-v"));
    const item = approvalItem();
    await within(item).findByText("Spec v4");
    expectWaitingState(item, "Spec v4", "Spec v4 awaits you");
    expectNoApprovalState(mark);
    expectMore(menu, { approve: true, earlier: false });
  } finally {
    view.unmount();
    read.resolve(verificationDocument());
  }
});

test("on a phone the item shows Verification v2, not Approved, when the spec is approved at v1", async () => {
  const { mark, menu, view } = renderPhonePane({
    ask: twoDocumentApproval(undefined, 1),
    seed: (client) => seedTwoDocuments(client, 1),
  });
  try {
    const item = approvalItem();
    expect(screen.getByTestId("pane-approval-question")).toHaveTextContent(
      "Approve spec.md (version 1) and verification.md (version 1)?"
    );
    const drawn = await within(item).findByLabelText("Document version 1");
    const pill = expectWaitingState(item, "Verification v2", "Verification v2 awaits you");
    expect(pill.compareDocumentPosition(drawn) & Node.DOCUMENT_POSITION_FOLLOWING).toBeGreaterThan(
      0
    );
    expect(item).not.toHaveTextContent("Approved");
    expectNoApprovalState(mark);
    expectMore(menu, { approve: true, earlier: false });
    expectApprovedSpecChip(menu, 1);
  } finally {
    view.unmount();
  }
});

test("on a phone the item counts the documents that wait", async () => {
  const { mark, menu, view } = renderPhonePane({
    ask: twoDocumentApproval(EARLIER_APPROVAL),
    seed: (client) => {
      seedTwoDocuments(client);
      seedPhoneSpec(client, "awaiting");
    },
  });
  try {
    const item = approvalItem();
    await within(item).findByText("2 await you");
    expectWaitingState(item, "2 await you");
    expectNoApprovalState(mark);
    expectMore(menu, { approve: true, earlier: false });
  } finally {
    view.unmount();
  }
});

test("on a phone the item shows the lead chip when all documents are approved", async () => {
  const { mark, menu, view } = renderPhonePane({
    ask: twoDocumentApproval(EARLIER_APPROVAL),
    seed: (client) => {
      seedPhoneSpec(client, "approved");
      seedDocument(
        client,
        verificationDocument({
          approval: { carries_version: null, latest_version: 2, state: "approved", version: 2 },
        })
      );
    },
  });
  try {
    const item = approvalItem();
    await within(item).findByRole("button", { name: "Approved v4" });
    expectApprovedSpecChip(item);
    expect(item.querySelector("[data-request-awaits]")).toBeNull();
    expectNoApprovalState(mark);
    expectMore(menu, { approve: false, earlier: true });
  } finally {
    view.unmount();
  }
});

test("on a phone the item shows no approval state when the second read fails, but More offers Approve", async () => {
  const quiet = quietConsoleError();
  getArtifact.mockRejectedValue(new Error("Verification could not be read"));
  const { client, mark, menu, view } = renderPhonePane({
    ask: twoDocumentApproval(EARLIER_APPROVAL),
    seed: (client) => seedPhoneSpec(client, "approved"),
  });
  try {
    await waitFor(() =>
      expect(client.getQueryState(["artifact", "artifact-v"])?.status).toBe("error")
    );
    expectUnknownSecondDocument(menu);
    const item = approvalItem();
    await within(item).findByLabelText("Document version 4");
    expectNoApprovalState(item);
    expect(item).not.toHaveTextContent("Approved");
    expectNoApprovalState(mark);
    await within(menu).findByRole("button", { name: "Approve" });
    expectMore(menu, { approve: true, earlier: false });
  } finally {
    view.unmount();
    quiet.mockRestore();
  }
});

test("on a phone the item keeps its waiting state while an edited approval is read again", async () => {
  const refusal = Promise.withResolvers<Ask>();
  const answerAsk = spyOn(api, "answerAsk").mockReturnValue(refusal.promise);
  const spec = Promise.withResolvers<Artifact>();
  const verification = Promise.withResolvers<Artifact>();
  getArtifact.mockImplementation((id) =>
    id === "artifact-1" ? spec.promise : verification.promise
  );
  const getArtifactVersion = spyOn(api, "getArtifactVersion").mockResolvedValue(
    versionText(4, "# Spec")
  );
  const { client, mark, menu, view } = renderPhonePane({
    ask: twoDocumentApproval(),
    seed: seedTwoDocuments,
  });
  try {
    const item = approvalItem();
    await within(item).findByText("Verification v2");
    expectWaitingState(item, "Verification v2", "Verification v2 awaits you");
    expectNoApprovalState(mark);
    expectMore(menu, { approve: true, earlier: false });
    await userEvent.setup().click(within(menu).getByRole("button", { name: "Approve" }));
    await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(1));
    await act(async () => {
      refusal.reject(new ApiError(409, { code: "ASK_EDITED", error: "Approval request edited" }));
    });
    const alert = await within(menu).findByRole("alert");
    expect(alert).toHaveTextContent(
      "Nothing was approved: a document of this request changed after it was drawn here. Read the versions it names now, then approve again."
    );
    for (const id of ["artifact-1", "artifact-v"]) {
      expect(getArtifact).toHaveBeenCalledWith(id);
      expect(client.getQueryState(["artifact", id])?.fetchStatus).toBe("fetching");
    }
    expectWaitingState(item, "Verification v2", "Verification v2 awaits you");
    expectNoApprovalState(mark);
    expectMore(menu, { approve: true, earlier: false });
  } finally {
    view.unmount();
    spec.resolve(phoneSpec("approved"));
    verification.resolve(verificationDocument());
    answerAsk.mockRestore();
    getArtifactVersion.mockRestore();
  }
});

// The spec, the request's first document, stays approved while its Verification document waits.
test("an approval of two documents whose spec stays approved draws Approve", async () => {
  await warmMarkdownRenderer();
  const { view } = renderPane({ ask: twoDocumentApproval(), seed: seedTwoDocuments });

  try {
    // Approve first: a head that read the spec alone drew none for this request.
    expect(await screen.findByRole("button", { name: "Approve" })).toBeDefined();
    expect(screen.getAllByRole("button", { name: "Approve" })).toHaveLength(1);
    const documents = screen.getByRole("list", { name: "Documents of this request" });
    await waitFor(() =>
      expect(
        within(documents)
          .getAllByRole("listitem")
          .map((item) => item.textContent)
      ).toEqual(["spec.md v4 · Approved", "verification.md v2 · Awaiting approval"])
    );
  } finally {
    view.unmount();
  }
});

test("an approval of two documents answers the ask at the revision shown", async () => {
  await warmMarkdownRenderer();
  const answerAsk = spyOn(api, "answerAsk").mockResolvedValue({} as Ask);
  // The approval's refresh reads the open document's version again: it answers the seeded text.
  const getArtifactVersion = spyOn(api, "getArtifactVersion").mockImplementation(
    async (_artifactId: string, number: number) => versionText(number, "# Spec\n\nThe spec.\n")
  );
  const ask = twoDocumentApproval();
  const { answered, client, view } = renderPane({ ask, seed: seedTwoDocuments });
  const invalidateQueries = spyOn(client, "invalidateQueries");

  try {
    const approve = await screen.findByRole("button", { name: "Approve" });
    await userEvent.setup().click(approve);
    await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(1));
    // The request's own answer, as Dashboard sends it: one write for both documents, at the
    // revision the column drew, which a new version of either document would have moved.
    expect(answerAsk.mock.calls[0]?.[0]).toBe(ask.id);
    expect(answerAsk.mock.calls[0]?.[1]).toEqual({
      expected_edited_at: "2026-10-02T09:00:00Z",
      selected: ["Approve"],
    });
    await waitFor(() => expect(answered).toEqual([ask.id]));
    // The refresh's reads land before the stubs go, so none reaches the network.
    await waitFor(() => expect(client.isFetching()).toBe(0));
    const keys = invalidateQueries.mock.calls.map(([filters]) => filters?.queryKey);
    const expected = [
      ["inbox"],
      ["asks", "CORE-1"],
      ["issue", "CORE-1"],
      ["issues"],
      ["artifacts", "CORE-1"],
      ["artifact", "artifact-1"],
      ["artifact", "artifact-v"],
      ["artifact-reviews", "artifact-1"],
      ["artifact-reviews", "artifact-v"],
    ];
    expect(keys).toHaveLength(expected.length);
    expect(keys).toEqual(expect.arrayContaining(expected));
  } finally {
    // The view goes before the stubs: a refresh it starts after `isFetching` read 0 then has no
    // observer to run for, where with the stubs gone first it read the version from the network.
    view.unmount();
    answerAsk.mockRestore();
    getArtifactVersion.mockRestore();
    invalidateQueries.mockRestore();
  }
});

test("an Inbox approval refreshes the project document list and reference card", async () => {
  const answerAsk = spyOn(api, "answerAsk").mockResolvedValue({} as Ask);
  // The approval's refresh reads the open document's version again: it answers the seeded text.
  const getArtifactVersion = spyOn(api, "getArtifactVersion").mockImplementation(
    async (_artifactId: string, number: number) => versionText(number, "# Spec\n\nThe spec.\n")
  );
  const spec = document({
    approval: { carries_version: null, latest_version: 4, state: "approved", version: 4 },
    issue_key: null,
    ref_key: "CORE/spec",
    versions: [version(4)],
  });
  const verification = verificationDocument({
    approval: { ask_id: "ask-1", carries_version: null, latest_version: 2, state: "awaiting" },
    issue_key: null,
    ref_key: "CORE/verification-md",
    versions: [version(1), version(2)],
  });
  const ask = {
    ...twoDocumentApproval(),
    artifact_id: spec.id,
    document: { name: spec.name, project: spec.project, slug: spec.slug },
    issue: undefined,
    issue_key: null,
  };
  const projectList = ["project", spec.project, "artifacts"];
  const referenceCard = ["artifact-ref", spec.ref_key];
  const { answered, client, view } = renderPane({
    ask,
    seed: (client) => {
      seedDocument(client, spec, { 4: "# Spec\n\nThe spec.\n" });
      seedDocument(client, verification);
      client.setQueryData(projectList, [spec, verification]);
      client.setQueryData(referenceCard, spec);
    },
  });
  const invalidateQueries = spyOn(client, "invalidateQueries");

  try {
    await userEvent.setup().click(await screen.findByRole("button", { name: "Approve" }));
    await waitFor(() => expect(answered).toEqual([ask.id]));
    // The refresh's reads land before the stubs go, so none reaches the network.
    await waitFor(() => expect(client.isFetching()).toBe(0));
    expect({
      projectList: client.getQueryState(projectList)?.isInvalidated,
      referenceCard: client.getQueryState(referenceCard)?.isInvalidated,
    }).toEqual({ projectList: true, referenceCard: true });
    const keys = invalidateQueries.mock.calls.map(([filters]) => filters?.queryKey);
    const expected = [
      ["inbox"],
      ["projects"],
      projectList,
      referenceCard,
      ["artifact-ref", verification.ref_key],
      ["artifact", spec.id],
      ["artifact", verification.id],
      ["artifact-reviews", spec.id],
      ["artifact-reviews", verification.id],
    ];
    expect(keys).toHaveLength(expected.length);
    expect(keys).toEqual(expect.arrayContaining(expected));
  } finally {
    view.unmount();
    answerAsk.mockRestore();
    getArtifactVersion.mockRestore();
    invalidateQueries.mockRestore();
  }
});

test("a form refusal is shown once when the lead document has an older copy of the request", async () => {
  const words = "Verification is missing a check for the approval rule.";
  const answerAsk = spyOn(api, "answerAsk").mockRejectedValue(
    new ApiError(409, { code: "SPEC_FORM", error: words })
  );
  const ask = twoDocumentApproval();
  const { view } = renderPane({
    ask,
    seed: (client) => {
      seedTwoDocuments(client);
      seedDocument(
        client,
        document({
          approval: {
            ask_id: ask.id,
            carries_version: null,
            documents: [
              { artifact_id: "artifact-1", name: "spec.md", requested_version: 4, version: 4 },
              {
                artifact_id: "artifact-v",
                name: "verification.md",
                requested_version: 1,
                version: 1,
              },
            ],
            latest_version: 4,
            state: "awaiting",
          },
          versions: [version(4)],
        }),
        { 4: "# Spec\n\nThe spec.\n" }
      );
    },
  });

  try {
    await userEvent.setup().click(await screen.findByRole("button", { name: "Approve" }));
    expect(await screen.findByRole("alert")).toHaveTextContent(words);
    expect(screen.getAllByRole("alert")).toHaveLength(1);
  } finally {
    view.unmount();
    answerAsk.mockRestore();
  }
});

test("a stopped approval says it may have been recorded", async () => {
  const answerAsk = spyOn(api, "answerAsk").mockRejectedValue(new SendStoppedError());
  const { view } = renderPane({ ask: twoDocumentApproval(), seed: seedTwoDocuments });

  try {
    await userEvent.setup().click(await screen.findByRole("button", { name: "Approve" }));
    const alert = await screen.findByRole("alert");
    expect(alert).toHaveTextContent(
      "Dispatch has not confirmed your approval: it may have been recorded. Pressing Approve again sends a new approval."
    );
    expect(screen.queryByText("Could not send your approval.")).not.toBeInTheDocument();
  } finally {
    view.unmount();
    answerAsk.mockRestore();
  }
});

test("a same-tick double click on Approve sends only one answer", async () => {
  const answer = Promise.withResolvers<Ask>();
  const answerAsk = spyOn(api, "answerAsk").mockReturnValue(answer.promise);
  // The approval's refresh reads the open document's version again: it answers the seeded text.
  const getArtifactVersion = spyOn(api, "getArtifactVersion").mockImplementation(
    async (_artifactId: string, number: number) => versionText(number, "# Spec\n\nThe spec.\n")
  );
  const ask = twoDocumentApproval();
  const { answered, client, view } = renderPane({ ask, seed: seedTwoDocuments });

  try {
    const approve = await screen.findByRole("button", { name: "Approve" });
    await act(async () => {
      approve.click();
      approve.click();
    });
    await act(async () => answer.resolve({} as Ask));
    await waitFor(() => expect(answered).toContain(ask.id));
    expect(answerAsk).toHaveBeenCalledTimes(1);
    // The approval's refresh reads the open document's version again some time after the answer
    // lands; the row waits for that read and for every read to settle before the stubs go, so
    // none reaches the network.
    await waitFor(() => expect(getArtifactVersion).toHaveBeenCalled());
    await waitFor(() => expect(client.isFetching()).toBe(0));
  } finally {
    view.unmount();
    answer.resolve({} as Ask);
    answerAsk.mockRestore();
    getArtifactVersion.mockRestore();
  }
});

// The approval's documents read their versions some hundreds of milliseconds after the pane
// draws, once their own reads answer. A row that runs that long, as each row does on a loaded
// machine, must answer those reads: "a same-tick double click on Approve sends only one answer"
// sends GET /api/v1/artifacts/artifact-1/versions/4 unanswered when the machine is slow. The wait
// below stands for that machine.
test("an approval pane's document reads ask nothing the test does not answer", async () => {
  const answer = Promise.withResolvers<Ask>();
  const answerAsk = spyOn(api, "answerAsk").mockReturnValue(answer.promise);
  const ask = twoDocumentApproval();
  const { answered, view } = renderPane({ ask, seed: seedTwoDocuments });
  try {
    const approve = await screen.findByRole("button", { name: "Approve" });
    await act(async () => {
      approve.click();
    });
    await act(async () => answer.resolve({} as Ask));
    await waitFor(() => expect(answered).toContain(ask.id));
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 300));
    });
  } finally {
    view.unmount();
    answer.resolve({} as Ask);
    answerAsk.mockRestore();
  }
});

test("a whole-request approval stays pending when the reader leaves its pane and comes back", async () => {
  const answer = Promise.withResolvers<Ask>();
  const answerAsk = spyOn(api, "answerAsk").mockReturnValue(answer.promise);
  const ask = twoDocumentApproval();
  const next = approvalAsk(undefined, SECOND_REQUEST);
  const { answered, client, rerender, view } = renderPane({
    ask,
    seed: (client) => {
      seedTwoDocuments(client);
      client.setQueryData(["inbox"], [ask, next]);
    },
  });

  try {
    await userEvent.setup().click(await screen.findByRole("button", { name: "Approve" }));
    await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(1));
    expect(client.getQueryData<InboxRow[]>(["inbox"])).toEqual([next]);

    rerender(next);
    expect(screen.queryByRole("button", { name: "Approving…" })).not.toBeInTheDocument();
    rerender(ask);
    expect(await screen.findByRole("button", { name: "Approving…" })).toHaveAttribute(
      "aria-disabled",
      "true"
    );
    await act(async () => {
      answer.reject(new ApiError(403, { code: "FORBIDDEN", error: "Not a reviewer." }));
    });
    expect(await screen.findByRole("alert")).toHaveTextContent("Not a reviewer.");
    expect(client.getQueryData<InboxRow[]>(["inbox"])).toEqual([ask, next]);
    expect(answered).toEqual([]);
  } finally {
    view.unmount();
    answer.resolve(ask);
    answerAsk.mockRestore();
  }
});

test("an approval draws the request's own question above the document, inside the scroller", async () => {
  await warmMarkdownRenderer();
  const latest = "# Plan\n\nThe plan ships behind a canary today.\n";
  const { view } = renderPane({
    ask: approvalAsk(),
    seed: (client) =>
      seedDocument(
        client,
        document({
          approval: { carries_version: null, latest_version: 4, state: "awaiting" },
          versions: [version(4)],
        }),
        { 4: latest }
      ),
  });

  try {
    // The block is drawn before the document's own reads land, so it is on screen beside the
    // skeleton as well as beside the version.
    const block = await screen.findByTestId("pane-approval-question");
    expect(block).toHaveTextContent("Approve spec.md at version 4?");
    const drawn = await screen.findByLabelText("Document version 4");
    expect(block.compareDocumentPosition(drawn) & Node.DOCUMENT_POSITION_FOLLOWING).toBeGreaterThan(
      0
    );
    // Inside the one scroller, so the document holds the whole column again once the reader
    // has scrolled past the question.
    expect(screen.getByTestId("inbox-pane-scroller").contains(block)).toBe(true);
  } finally {
    view.unmount();
  }
});

/** A reply on the approval request's own ask, as the Inbox row's thread carries it. */
function approvalReply(id: string, author: InboxRow["author"], body: string, at: string) {
  return {
    ...commentDeliveryFields(),
    anchor: null,
    ask_id: "ask-a",
    author,
    body,
    created_at: at,
    edited_at: null,
    id,
    issue_key: "CORE-1",
    reply_to: null,
    resolved: false,
    resolved_at: null,
    resolved_by: null,
    suggestion: null,
    turn: null,
  };
}

const PERSON_REPLY = "Does the canary hold the old flag for a day?";
const AGENT_REPLY = "It does: the flag stays on until the canary has run a full day.";

test("an approval draws the replies on its ask from the row's own thread, with its reply box and no read of its own", async () => {
  await warmMarkdownRenderer();
  const latest = "# Plan\n\nThe plan ships behind a canary today.\n";
  // The row carries the ask's thread, as the Inbox's one list read hydrates every row's: the
  // column draws it from there, and a read of the ask's thread is a request it never makes.
  const getAsk = spyOn(api, "getAsk").mockRejectedValue(new Error("the column read the thread"));
  const row = approvalAsk();
  const { view } = renderPane({
    ask: {
      ...row,
      thread: {
        ...row.thread,
        replies: [
          approvalReply(
            "reply-person",
            { id: "bob", kind: "user" },
            PERSON_REPLY,
            "2026-09-11T01:00:00Z"
          ),
          approvalReply(
            "reply-agent",
            { id: "session-1", kind: "session" },
            AGENT_REPLY,
            "2026-09-11T02:00:00Z"
          ),
        ],
      },
    },
    seed: (client) =>
      seedDocument(
        client,
        document({
          approval: { carries_version: null, latest_version: 4, state: "awaiting" },
          versions: [version(4)],
        }),
        { 4: latest }
      ),
  });

  try {
    const question = await screen.findByTestId("pane-approval-question");
    const thread = await screen.findByTestId("thread-ask-a");
    expect(await within(thread).findByText(PERSON_REPLY)).toBeDefined();
    expect(await within(thread).findByText(AGENT_REPLY)).toBeDefined();
    // The box a reply is written in, with the button that sends it, under the replies.
    expect(within(thread).getByRole("textbox", { name: "Reply" })).toBeDefined();
    expect(within(thread).getByRole("button", { name: "Reply" })).toBeDefined();
    // Under the question, and above the version the request asks about, in the one scroller.
    expect(
      question.compareDocumentPosition(thread) & Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeGreaterThan(0);
    const drawn = await screen.findByLabelText("Document version 4");
    expect(
      thread.compareDocumentPosition(drawn) & Node.DOCUMENT_POSITION_FOLLOWING
    ).toBeGreaterThan(0);
    expect(screen.getByTestId("inbox-pane-scroller").contains(thread)).toBe(true);
    // The question is the column's own block, and the card's parts draw it nowhere else.
    expect(screen.getAllByText("Approve spec.md at version 4?")).toHaveLength(1);
    expect(getAsk).not.toHaveBeenCalled();
  } finally {
    view.unmount();
    getAsk.mockRestore();
  }
});

test("an approval that falls back to the card draws the question once, as the card's own", async () => {
  // The question is Markdown (`MarkdownBody`), empty until the lazy Markdown engine loads.
  await warmMarkdownRenderer();
  const { view } = renderPane({ ask: approvalAsk() });

  try {
    // `getArtifact` is refused by default, so the column never reads a version to show.
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    expect(screen.queryByTestId("pane-approval-question")).not.toBeInTheDocument();
    expect(screen.getAllByText("Approve spec.md at version 4?")).toHaveLength(1);
  } finally {
    view.unmount();
  }
});

// The one scroller is the column's, not the row's: it outlives every question the reader steps
// through. These four rows pin where an approval request leaves it.

const SECOND_REQUEST: Partial<InboxRow> = {
  id: "ask-b",
  question: "Approve spec.md at version 4, after the rewrite?",
};

test("a second approval request opens the column at its own start, wherever the first was left", async () => {
  await warmMarkdownRenderer();
  const latest = "# Plan\n\nThe plan ships behind a canary today.\n";
  // Both requests are about this one document at this one version, so the column keeps the
  // version it drew and only the question above it changes.
  const { rerender, view } = renderPane({
    ask: approvalAsk(),
    seed: (client) =>
      seedDocument(
        client,
        document({
          approval: { carries_version: null, latest_version: 4, state: "awaiting" },
          versions: [version(4)],
        }),
        { 4: latest }
      ),
  });

  try {
    expect(await screen.findByLabelText("Document version 4")).toBeDefined();
    const scroller = screen.getByTestId("inbox-pane-scroller");
    // Where this reader read down to, which the next question would otherwise open at.
    scroller.scrollTop = 240;
    expect(scroller.scrollTop).toBe(240);

    rerender(approvalAsk(undefined, SECOND_REQUEST));

    await waitFor(() => expect(scroller.scrollTop).toBe(0));
    expect(await screen.findByTestId("pane-approval-question")).toHaveTextContent(
      "Approve spec.md at version 4, after the rewrite?"
    );
    // The same element throughout: the column was scrolled, not rebuilt.
    expect(screen.getByTestId("inbox-pane-scroller")).toBe(scroller);
  } finally {
    view.unmount();
  }
});

/** A request on a document this harness cannot read, so the column falls back to its card and
 *  writes nothing: what the reader steps through on the way back to the first request. */
const UNREADABLE_REQUEST: Partial<InboxRow> = {
  approval: {
    approved: undefined,
    artifact_id: "artifact-2",
    documents: null,
    name: "runbook.md",
    requested_version: 1,
    version: 1,
  },
  approval_artifact: { name: "runbook.md", primary: false, project: "CORE", slug: "runbook" },
  id: "ask-b",
  question: "Approve runbook.md at version 1?",
};

test("a request the reader comes back to opens at the start of the column again", async () => {
  await warmMarkdownRenderer();
  const latest = "# Plan\n\nThe plan ships behind a canary today.\n";
  const first = approvalAsk();
  const { rerender, view } = renderPane({
    ask: first,
    seed: (client) =>
      seedDocument(
        client,
        document({
          approval: { carries_version: null, latest_version: 4, state: "awaiting" },
          versions: [version(4)],
        }),
        { 4: latest }
      ),
  });

  try {
    expect(await screen.findByLabelText("Document version 4")).toBeDefined();
    const scroller = screen.getByTestId("inbox-pane-scroller");

    // A request between the two that the column cannot draw: it falls back to the card and
    // writes nothing, and the reader reads down that card.
    rerender(approvalAsk(undefined, UNREADABLE_REQUEST));
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    scroller.scrollTop = 240;

    // The first request again is a request the pane shows anew, so its version is drawn from
    // the start of the column rather than at the offset the card between them left.
    rerender(first);
    expect(await screen.findByLabelText("Document version 4")).toBeDefined();
    await waitFor(() => expect(scroller.scrollTop).toBe(0));
    expect(screen.getByTestId("inbox-pane-scroller")).toBe(scroller);
  } finally {
    view.unmount();
  }
});

test("a later version of the document under approval leaves the column where the reader is", async () => {
  await warmMarkdownRenderer();
  const four = "# Plan\n\nThe plan ships behind a canary today.\n";
  const five = "# Plan\n\nThe plan ships behind a canary today, and the flag is gone.\n";
  // The version read is answered here rather than seeded, so version 5 is pending for a render
  // and the request's own answer goes and lands again, which is what moves the write's key.
  const landing = Promise.withResolvers<void>();
  const getArtifactVersion = spyOn(api, "getArtifactVersion").mockImplementation(
    async (_artifactId: string, number: number) => {
      if (number === 5) {
        await landing.promise;
      }
      return versionText(number, number === 5 ? five : four);
    }
  );
  const { client, view } = renderPane({
    ask: approvalAsk(),
    seed: (seeded) =>
      seedDocument(
        seeded,
        document({
          approval: { carries_version: null, latest_version: 4, state: "awaiting" },
          versions: [version(4)],
        })
      ),
  });

  try {
    expect(await screen.findByLabelText("Document version 4")).toBeDefined();
    const scroller = screen.getByTestId("inbox-pane-scroller");
    await waitFor(() => expect(scroller.scrollTop).toBe(0));
    // Where this reader has read down to in the version the request is about.
    scroller.scrollTop = 240;

    // A new version of the document under approval: the version read moves to another key, so
    // its answer is undefined for a render and lands again, for the one request. The column is
    // written when the request changes and not when the version does (R2), so it is written
    // once and the reader keeps the text they were on.
    act(() => {
      client.setQueryData(
        ["artifact", "artifact-1"],
        document({
          approval: { carries_version: null, latest_version: 5, state: "awaiting" },
          versions: [version(4), version(5)],
        })
      );
    });
    landing.resolve();

    expect(await screen.findByLabelText("Document version 5")).toBeDefined();
    expect(scroller.scrollTop).toBe(240);
    // The same element throughout: nothing rebuilt the column under the reader.
    expect(screen.getByTestId("inbox-pane-scroller")).toBe(scroller);
  } finally {
    view.unmount();
    getArtifactVersion.mockRestore();
  }
});

test("an approval on a document that cannot be read leaves the column where the reader left it", async () => {
  // `getArtifact` is refused by default, so the column reads no version and falls back to the
  // card: there is no version drawn to put the reader at the start of.
  const { rerender, view } = renderPane({ ask: approvalAsk() });

  try {
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    const scroller = screen.getByTestId("inbox-pane-scroller");
    scroller.scrollTop = 240;

    rerender(approvalAsk(undefined, SECOND_REQUEST));

    await screen.findByText("Approve spec.md at version 4, after the rewrite?");
    expect(scroller.scrollTop).toBe(240);
  } finally {
    view.unmount();
  }
});

test("an approval whose document read fails and then lands holds the box it then draws", async () => {
  // `getArtifact` is refused by default, so the column first falls back to the card and draws no
  // box under the question; the box mounts only when the document lands on a later read.
  const resizing = installResizeObserver();
  let client: QueryClient | undefined;
  const { view } = renderPane({
    ask: approvalAsk(),
    seed: (seeded) => {
      client = seeded;
    },
  });

  try {
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    const landing = client;
    if (landing === undefined) throw new Error("renderPane seeded no query client");
    act(() =>
      seedDocument(
        landing,
        document({
          approval: { carries_version: null, latest_version: 4, state: "awaiting" },
          versions: [version(4)],
        }),
        { 4: "# Plan\n\nThe plan ships behind a canary today.\n" }
      )
    );
    const box = await waitFor(() => {
      const held = screen.getByTestId("inbox-pane").querySelector("[data-approval-held]");
      if (held === null) throw new Error("the question has no box under it");
      return held;
    });
    // The replies and their reply box stand between the question and the held box, outside it.
    const under = screen.getByTestId("pane-approval-question").nextElementSibling;
    expect(under).not.toBe(box);
    expect(under?.contains(await screen.findByRole("textbox", { name: "Reply" }))).toBe(true);
    await waitFor(() =>
      expect(resizing.observed().some((watched) => box.contains(watched))).toBe(true)
    );
  } finally {
    view.unmount();
    resizing.restore();
  }
});

test("an approval's floor rises inside its observer's notification and comes down only on the next frame", async () => {
  // A floor raised to what the block draws changes no size, so it lands at once, before anything
  // can lay out a shorter box. A floor lowered after a width the reader set shrinks the box,
  // which can take the column's scrollbar away and widen the watched block; written inside the
  // notification, that can end the browser's observer loop with an error on the window. The
  // browser layers run with scrollbars that take no room, so this row holds the timing itself:
  // it says what the block draws, and it holds the frames the pane asks for until it lets them go.
  const resizing = installResizeObserver();
  const { view } = renderPane({
    ask: approvalAsk(),
    seed: (client) =>
      seedDocument(
        client,
        document({
          approval: { carries_version: null, latest_version: 4, state: "awaiting" },
          versions: [version(4)],
        }),
        { 4: "# Plan\n\nThe plan ships behind a canary today.\n" }
      ),
  });
  const frames = new Map<number, FrameRequestCallback>();
  let nextFrame = 0;
  const requestFrame = spyOn(window, "requestAnimationFrame").mockImplementation((callback) => {
    nextFrame += 1;
    frames.set(nextFrame, callback);
    return nextFrame;
  });
  const cancelFrame = spyOn(window, "cancelAnimationFrame").mockImplementation((id) => {
    frames.delete(id);
  });

  try {
    const box = await waitFor(() => {
      const held = screen
        .getByTestId("inbox-pane")
        .querySelector<HTMLElement>("[data-approval-held]");
      if (held === null) throw new Error("the question has no box under it");
      return held;
    });
    const drawn = box.firstElementChild;
    if (drawn === null) throw new Error("the box holds no block");
    await waitFor(() => expect(resizing.observed()).toContain(drawn));
    let size = new DOMRect(0, 0, 300, 500);
    spyOn(drawn, "getBoundingClientRect").mockImplementation(() => size);

    resizing.resize(drawn);
    expect(box.style.minHeight).toBe("500px");

    // The reader widens the column: the block draws shorter at the new width.
    size = new DOMRect(0, 0, 400, 200);
    resizing.resize(drawn);
    await Promise.resolve();
    expect(box.style.minHeight).toBe("500px");
    // A newer reading before the frame replaces the lowering it had asked for.
    size = new DOMRect(0, 0, 400, 260);
    resizing.resize(drawn);
    await Promise.resolve();
    expect(box.style.minHeight).toBe("500px");
    expect(frames.size).toBe(1);

    act(() => {
      for (const callback of [...frames.values()]) callback(0);
      frames.clear();
    });
    expect(box.style.minHeight).toBe("260px");
  } finally {
    view.unmount();
    requestFrame.mockRestore();
    cancelFrame.mockRestore();
    resizing.restore();
  }
});

test("an approval whose version cannot be read leaves the column where the reader left it", async () => {
  const getArtifactVersion = spyOn(api, "getArtifactVersion").mockRejectedValue(
    new Error("VERSION_UNREADABLE")
  );
  // The document reads, and the version it names does not: nothing is seeded under the version
  // key, so both readers of it take the refusal.
  const { rerender, view } = renderPane({
    ask: approvalAsk(),
    seed: (client) =>
      seedDocument(
        client,
        document({
          approval: { carries_version: null, latest_version: 4, state: "awaiting" },
          versions: [version(4)],
        })
      ),
  });

  try {
    expect(await screen.findByText("Could not load this document version.")).toBeDefined();
    const scroller = screen.getByTestId("inbox-pane-scroller");
    scroller.scrollTop = 240;

    rerender(approvalAsk(undefined, SECOND_REQUEST));

    await screen.findByText("Approve spec.md at version 4, after the rewrite?");
    expect(scroller.scrollTop).toBe(240);
  } finally {
    view.unmount();
    getArtifactVersion.mockRestore();
  }
});

/** The version text the read answers with, as the server answers it: the markdown and the
 *  reading the server made of it, which is what the version view draws rather than parsing the
 *  markdown again. The page's own reading of that text is the same document, so a row that
 *  needs no reading of its own takes this one. */
function versionText(number: number, markdown: string): ArtifactVersionText {
  return {
    authors: [{ id: "alice", kind: "user" }],
    created_at: "2026-10-02T00:00:00Z",
    markdown,
    markdown_tree: treeOf(markdown),
    named: false,
    number,
    summary: null,
  };
}

/** The same answer from a pod of the build before this one: the version's markdown, and no
 *  reading of it at all. The server leaves `markdown_tree` out for a caller it does not read
 *  trees for and for a text it builds none of (`text_trees.go`), so a reader on either side of
 *  a rollout can be answered this way. */
function versionTextWithoutTree(number: number, markdown: string): ArtifactVersionText {
  return { ...versionText(number, markdown), markdown_tree: undefined };
}

/** An approval request whose version read is held, so a row decides when the column can be
 *  written: the question is drawn from the first frame, and the document settles and its own
 *  reads land before the version does. */
async function openingApproval(landing: Promise<void>) {
  // The version's reading (`treeOf`) throws until the lazy Markdown engine loads.
  await warmMarkdownRenderer();
  const getArtifactVersion = spyOn(api, "getArtifactVersion").mockImplementation(async () => {
    await landing;
    return versionText(4, "# Plan\n\nThe plan ships behind a canary today.\n");
  });
  const pane = renderPane({
    ask: approvalAsk(),
    seed: (client) =>
      seedDocument(
        client,
        document({
          approval: { carries_version: null, latest_version: 4, state: "awaiting" },
          versions: [version(4)],
        })
      ),
  });
  return { ...pane, getArtifactVersion };
}

test("an approval request the reader scrolls while it opens keeps the place they moved to", async () => {
  const landing = Promise.withResolvers<void>();
  const { getArtifactVersion, view } = await openingApproval(landing.promise);

  try {
    // The request's own question stands while the version is read, so there is text to scroll.
    expect(await screen.findByTestId("pane-approval-question")).toBeDefined();
    const scroller = screen.getByTestId("inbox-pane-scroller");
    scroller.scrollTop = 240;
    // The reader's own wheel in the column, dispatched rather than driven: user-event has no
    // form for a wheel, and what the hold reads is the event reaching the column.
    scroller.dispatchEvent(new Event("wheel", { bubbles: true }));

    landing.resolve();
    expect(await screen.findByLabelText("Document version 4")).toBeDefined();
    expect(scroller.scrollTop).toBe(240);
  } finally {
    view.unmount();
    getArtifactVersion.mockRestore();
  }
});

test("an approval request nobody has scrolled opens at the start of the column", async () => {
  const landing = Promise.withResolvers<void>();
  const { getArtifactVersion, view } = await openingApproval(landing.promise);

  try {
    expect(await screen.findByTestId("pane-approval-question")).toBeDefined();
    const scroller = screen.getByTestId("inbox-pane-scroller");
    scroller.scrollTop = 240;

    landing.resolve();
    expect(await screen.findByLabelText("Document version 4")).toBeDefined();
    await waitFor(() => expect(scroller.scrollTop).toBe(0));
  } finally {
    view.unmount();
    getArtifactVersion.mockRestore();
  }
});

test("an approval draws the ask card of a question block in the version it shows", async () => {
  await warmMarkdownRenderer();
  const latest = '# Plan\n\n:::ask{urgency="high"}\nShip behind a flag?\n:::\n';
  const { view } = renderPane({
    ask: approvalAsk(),
    createEditor: drawAskBlock(latest),
    seed: (client) =>
      seedDocument(
        client,
        document({
          approval: { carries_version: null, latest_version: 4, state: "awaiting" },
          versions: [version(4)],
        }),
        { 4: latest }
      ),
  });

  try {
    const drawn = await screen.findByLabelText("Document version 4");
    // The card the block's own node view hosts, drawn as a stored version draws it: the urgency
    // the block carries, with no composer under it.
    expect(await within(drawn).findByText("Decision")).toBeDefined();
    expect(drawn.querySelector('[data-dispatch-ask-pill="high"]')).not.toBeNull();
  } finally {
    view.unmount();
  }
});

// A version this build writes of an answered ask keeps on the block's opening line its state and
// who answered it when, and never the words or the options chosen (the server's `keptAskState`).
// The approver reads the decided ask in the pane before approving, so the card draws the answer
// from the server's read of the ask, as the document page's version view does
// (`ProofDocument.decisions.test.tsx`, "a saved version of an answered ask draws who answered and
// the answer"). A line elsewhere in the version that quotes the block's opener in fenced code is
// the document's own text, not a record of the answer, and changes nothing of that.
const answeredVersion =
  '# Plan\n\n:::ask{#b-1 urgency="high" multiple="false" state="answered" answered_by="bob" answered_at="2026-11-16T09:00:00Z"}\nShould we ship?\n\n- Ship: Release it\n- Hold\n:::\n';
test.each([
  { markdown: answeredVersion, suffix: "" },
  {
    markdown: `${answeredVersion}\nAn opener, quoted:\n\n\`\`\`\n:::ask{#b-1 state="open"}\n\`\`\`\n`,
    suffix: ", beside a fenced code block that quotes its opener",
  },
])(
  "an approval draws the answer of an answered ask in a version this build wrote$suffix",
  async ({ markdown: latest }) => {
    await warmMarkdownRenderer();
    const answered: Ask = {
      anchor: null,
      answer: {
        at: "2026-11-16T09:00:00Z",
        selected: ["Ship"],
        text: "Ship on Friday.",
        user: "bob",
      },
      author: {
        id: "01a086ad",
        kind: "session",
        origin: { session_title: "Architect for CORE-1" },
      },
      artifact_id: null,
      asked_of: null,
      asked_of_at: null,
      asked_of_by: null,
      block_artifact: { id: "artifact-1", primary: true, slug: "spec" },
      block_id: "b-1",
      created_at: "2026-11-16T08:00:00Z",
      edited_at: null,
      id: "ask-b-1",
      issue_key: "CORE-1",
      kind: "question",
      multiple: false,
      opened_event_id: 1,
      options: [{ description: "Release it", label: "Ship" }, { label: "Hold" }],
      question: "Should we ship?",
      state: "answered",
      urgency: "high",
    };
    // The server's read of the ask, cached under the document page's keys and answered by the
    // network too, whichever of the owner's reads the pane takes it from.
    const listIssueAsks = spyOn(api, "listIssueAsks").mockResolvedValue([
      { ...answered, last_reply: null },
    ]);
    const listArtifactAsks = spyOn(api, "listArtifactAsks").mockResolvedValue([answered]);
    const { view } = renderPane({
      ask: approvalAsk(),
      createEditor: drawAskBlock(latest, {
        answered_at: "2026-11-16T09:00:00Z",
        answered_by: "bob",
        state: "answered",
      }),
      seed: (client) => {
        seedDocument(
          client,
          document({
            approval: { carries_version: null, latest_version: 4, state: "awaiting" },
            versions: [version(4)],
          }),
          { 4: latest }
        );
        client.setQueryData(["asks", "CORE-1"], [answered]);
        client.setQueryData(["artifact", "artifact-1", "asks"], [answered]);
      },
    });

    try {
      const drawn = await screen.findByLabelText("Document version 4");
      expect(await within(drawn).findByText("Answered by bob")).toBeDefined();
      await waitFor(() =>
        expect(drawn.querySelector("[data-dispatch-ask-answer]")?.textContent).toBe(
          "Ship on Friday."
        )
      );
    } finally {
      view.unmount();
      listIssueAsks.mockRestore();
      listArtifactAsks.mockRestore();
    }
  }
);

// The same version as the row above, answered the way a pod of the build before this one
// answers it: its markdown, and no reading. The column draws it by parsing that text
// (`VersionView`), and the question block in it is hosted and carded as it is for a drawn
// reading, so an approver mid-rollout reads the decision rather than a message about a document
// the answer carried.
test("an approval draws the ask card of a version answered with no reading", async () => {
  await warmMarkdownRenderer();
  const latest = '# Plan\n\n:::ask{urgency="high"}\nShip behind a flag?\n:::\n';
  const { view } = renderPane({
    ask: approvalAsk(),
    createEditor: drawAskBlock(latest),
    seed: (client) => {
      seedDocument(
        client,
        document({
          approval: { carries_version: null, latest_version: 4, state: "awaiting" },
          versions: [version(4)],
        })
      );
      client.setQueryData(
        ["artifact", "artifact-1", "version", 4],
        versionTextWithoutTree(4, latest)
      );
    },
  });

  try {
    const drawn = await screen.findByLabelText("Document version 4");
    expect(await within(drawn).findByText("Decision")).toBeDefined();
    expect(drawn.querySelector('[data-dispatch-ask-pill="high"]')).not.toBeNull();
    expect(screen.queryByText("Could not load this document version.")).toBeNull();
  } finally {
    view.unmount();
  }
});

// The pane reads the server's read of a version's asks, the owner's asks and the live text, only
// for a version that holds an ask block, by the server's test of a text (docs.holdsAskOpener): it
// holds `:ask{`. A plan document's version holds `:::plan_task{`, whose `ask{` opens no ask
// block, so an approval of one starts neither read.
test("an approval of a plan document's version starts neither the owner's asks read nor the live text read", async () => {
  await warmMarkdownRenderer();
  const latest = "# Plan\n\n:::plan_task{#t1}\nRead the version.\n:::\n";
  const listIssueAsks = spyOn(api, "listIssueAsks").mockResolvedValue([]);
  const { view } = renderPane({
    ask: approvalAsk(),
    seed: (client) => {
      seedDocument(
        client,
        document({
          approval: { carries_version: null, latest_version: 4, state: "awaiting" },
          versions: [version(4)],
        }),
        { 4: latest }
      );
      // Neither read is answered from the cache, so one that starts reaches the network, where
      // the spies see it.
      client.removeQueries({ exact: true, queryKey: ["asks", "CORE-1"] });
      client.removeQueries({ exact: true, queryKey: ["artifact", "artifact-1", "text"] });
    },
  });

  try {
    expect(await screen.findByLabelText("Document version 4")).toBeDefined();
    expect(listIssueAsks).not.toHaveBeenCalled();
    expect(getArtifactText).not.toHaveBeenCalled();
  } finally {
    view.unmount();
    listIssueAsks.mockRestore();
  }
});

test("an anchored question is today's card", async () => {
  const { opened, view } = renderPane({
    ask: issueAsk({
      anchor: {
        artifact_id: "artifact-1",
        block_id: "ship_it",
        mark_id: "mark-1",
        orphaned: false,
        quote: "behind a flag",
        version: 4,
      },
      anchor_artifact: { name: "spec.md", primary: true, project: "CORE", slug: "spec" },
    }),
  });

  try {
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    expect(opened).toEqual([]);
  } finally {
    view.unmount();
  }
});

test("a question in no document is today's card", async () => {
  const { opened, view } = renderPane({ ask: issueAsk() });

  try {
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    expect(opened).toEqual([]);
  } finally {
    view.unmount();
  }
});

test("the head's Snooze writes through the list's snooze writes, so the list keeps the row the column is on", async () => {
  const user = userEvent.setup();
  const held = Promise.withResolvers<AskSnooze>();
  const snoozeAsk = spyOn(api, "snoozeAsk").mockImplementation(() => held.promise);
  const { snoozesOut, view } = renderPane({ ask: issueAsk() });

  try {
    const snooze = await screen.findByLabelText("Snooze CORE-1: Which approach?");
    await pickIn(user, () => snooze, "Tomorrow");
    // The optimistic snooze folds the row into Later and the column follows the list, so the
    // head goes with the row it wrote about. The list holds the write, and keeps the row while
    // the write is out.
    await waitFor(() => expect(snoozesOut.at(-1)).toEqual(["ask-a"]));
  } finally {
    held.resolve({ snoozed_until: "2026-10-31T09:00:00Z" });
    view.unmount();
    snoozeAsk.mockRestore();
  }
});

test("the column's card hands on through the list's hand-on writes, so the list keeps the row the column is on", async () => {
  const user = userEvent.setup();
  // Handed to alice on an issue bob holds, so handing it back to bob takes it out of her list.
  const row = issueAsk({
    asked_of: "alice",
    issue: { assignee: "bob", key: "CORE-1", title: "Bob's issue" },
  });
  const held = Promise.withResolvers<InboxRow>();
  const handAskTo = spyOn(api, "handAskTo").mockImplementation(() => held.promise);
  // The picker reads the people as it opens, bob among them.
  const listUsers = spyOn(api, "listUsers").mockResolvedValue([
    { login: "alice" },
    { login: "bob" },
  ]);
  const { handOnsOut, view } = renderPane({ ask: row });

  try {
    // The card's menu holds Hand this question to…, which opens the people picker.
    await user.click(await screen.findByRole("button", { name: "More actions" }));
    await user.click(await screen.findByRole("menuitem", { name: "Hand this question to…" }));
    const picker = await screen.findByRole("dialog", { name: "Hand this question to" });
    await user.click(await within(picker).findByRole("button", { name: /^bob/ }));
    await waitFor(() => expect(handAskTo).toHaveBeenCalled());
    // The control sits in the card, not in the head, so the write reaches the list through the
    // context the Inbox provides rather than through a prop of this column's: the optimistic
    // `waiting_on_person` takes the row out of that list as the write starts, and the list
    // holds the write, and keeps the row while it is out.
    await waitFor(() => expect(handOnsOut.at(-1)).toEqual(["ask-a"]));
  } finally {
    held.resolve({ ...row, asked_of: null, waiting_on_person: "bob" });
    view.unmount();
    handAskTo.mockRestore();
    listUsers.mockRestore();
  }
});

test("a project document's head names the project and the document, and opens it at the section", async () => {
  const { runtime, view } = renderPane({
    ask: decisionAsk({
      document: { name: "Design notes", project: "CORE", slug: "design-notes" },
      issue: undefined,
      issue_key: null,
    }),
    createEditor: drawBlocks(SHIP_IT_UNDER_ROLLOUT),
    seed: (client) =>
      seedDocument(
        client,
        document({ issue_key: null, name: "Design notes", primary: false, slug: "design-notes" })
      ),
  });

  try {
    expect(await screen.findByText("CORE · Design notes")).toBeDefined();
    // Neither applies to a project document: it has no priority and nobody is assigned to it.
    expect(screen.queryByRole("button", { name: /^Priority of / })).not.toBeInTheDocument();
    expect(screen.queryByRole("button", { name: /^Assign / })).not.toBeInTheDocument();
    await waitFor(() => expect(runtime.connections).toHaveLength(1));
    runtime.sync();
    await waitFor(() =>
      expect(screen.getByRole("link", { name: "Open page" })).toHaveAttribute(
        "href",
        "/projects/CORE/documents/design-notes#b-rollout"
      )
    );
  } finally {
    view.unmount();
  }
});

// ---------------------------------------------------------------------------------------------
// Where the head's Open page goes: one row for each kind of question the column draws, and for
// each kind of Reply thread.
// ---------------------------------------------------------------------------------------------

/** The head's **Open page**, in the column. */
function openPage(): HTMLElement {
  return within(screen.getByTestId("inbox-pane")).getByRole("link", { name: "Open page" });
}

/** `talk.md` as an ask row names the document its quote or its approval is of. */
const TALK_NAMED: AskAnchorArtifact = {
  name: "talk.md",
  primary: false,
  project: "CORE",
  slug: "talk-md",
};

/** The project document `design-notes` as an ask row names it. */
const DESIGN_NOTES_NAMED: AskAnchorArtifact = {
  name: "Design notes",
  primary: false,
  project: "CORE",
  slug: "design-notes",
};

/** A question in the project document `design-notes`: it has no issue, and `askIssueKey` reads
 *  `issue` before `issue_key`, so both go. */
const IN_DESIGN_NOTES: Partial<InboxRow> = {
  document: { name: "Design notes", project: "CORE", slug: "design-notes" },
  issue: undefined,
  issue_key: null,
};

/** The decision block `ship_it` in `talk.md`. */
function talkDecisionAsk(): InboxRow {
  return decisionAsk({ block_artifact: { id: "artifact-2", primary: false, slug: "talk-md" } });
}

/** An approval request for the document `artifactId` at version 4: `approval` and
 *  `approval_artifact` name the same document, as the server sends them. */
function documentApprovalAsk(
  artifactId: string,
  named: AskAnchorArtifact,
  overrides: Partial<InboxRow> = {}
): InboxRow {
  return approvalAsk(undefined, {
    approval: {
      artifact_id: artifactId,
      documents: null,
      name: named.name,
      requested_version: 4,
      version: 4,
    },
    approval_artifact: named,
    ...overrides,
  });
}

/** The Reply row of `ask`'s thread on `CORE-1`. */
function askThread(ask: InboxRow): MyReplyThreadRow {
  return threadRow({
    issue: { key: "CORE-1", title: "Fix the thing" },
    kind: "ask",
    ref: `/issues/CORE-1/asks/${ask.id}`,
    thread_id: ask.id,
  });
}

/** Syncs the room the column opened and waits for the editor to draw `blockId` in it. */
async function drawnAt(runtime: FakeDocumentRuntime, blockId: string): Promise<void> {
  await waitFor(() => expect(runtime.connections).toHaveLength(1));
  runtime.sync();
  await waitFor(() =>
    expect(
      screen.getByTestId("inbox-pane").querySelector(`[data-block-id="${blockId}"]`)
    ).not.toBeNull()
  );
}

test("Open page of a decision block in a second document opens that document at its section heading", async () => {
  const { runtime, view } = renderPane({
    ask: talkDecisionAsk(),
    createEditor: drawBlocks(SHIP_IT_UNDER_ROLLOUT),
    seed: (client) => seedDocument(client, talkDocument()),
  });

  try {
    await drawnAt(runtime, "ship_it");
    await waitFor(() =>
      expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/artifacts/talk-md#b-rollout")
    );
  } finally {
    view.unmount();
  }
});

test("Open page of a decision block in a second document opens that document at the block while the editor has drawn nothing", async () => {
  const { runtime, view } = renderPane({
    ask: talkDecisionAsk(),
    createEditor: drawBlocks(SHIP_IT_UNDER_ROLLOUT),
    seed: (client) => seedDocument(client, talkDocument()),
  });

  try {
    // The document is read and its room is open; the room has not synced, so the editor has
    // drawn no block and the heading above `ship_it` is not found yet.
    await waitFor(() => expect(runtime.connections).toHaveLength(1));
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/artifacts/talk-md#b-ship%5Fit");
  } finally {
    view.unmount();
  }
});

test("Open page of a decision block in a second document opens that document at the block before the column settles on it", () => {
  const { opened, view } = renderPane({
    ask: talkDecisionAsk(),
    createEditor: drawBlocks(SHIP_IT_UNDER_ROLLOUT),
    seed: (client) => seedDocument(client, talkDocument()),
  });

  try {
    // The first draw, before the settle: the column has opened no room yet.
    expect(opened).toEqual([]);
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/artifacts/talk-md#b-ship%5Fit");
  } finally {
    view.unmount();
  }
});

test("Open page of a decision block in the spec opens the spec at its section heading", async () => {
  const { runtime, view } = renderPane({
    ask: decisionAsk(),
    createEditor: drawBlocks(SHIP_IT_UNDER_ROLLOUT),
    seed: (client) => seedDocument(client, document()),
  });

  try {
    await drawnAt(runtime, "ship_it");
    await waitFor(() =>
      expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/spec#b-rollout")
    );
  } finally {
    view.unmount();
  }
});

test("Open page of a decision block with no heading above it in a second document opens that document at the block", async () => {
  const { runtime, view } = renderPane({
    ask: talkDecisionAsk(),
    createEditor: drawBlocks(SHIP_IT_BEFORE_ANY_HEADING),
    seed: (client) => seedDocument(client, talkDocument()),
  });

  try {
    await drawnAt(runtime, "ship_it");
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/artifacts/talk-md#b-ship%5Fit");
  } finally {
    view.unmount();
  }
});

test("Open page of a decision block in a second document the column cannot read opens that document at the block", async () => {
  getArtifact.mockRejectedValue(new Error("DOCUMENT_UNLOADABLE"));
  const { view } = renderPane({ ask: talkDecisionAsk() });

  try {
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/artifacts/talk-md#b-ship%5Fit");
  } finally {
    view.unmount();
  }
});

test("Open page of an approval request for a second document opens that document, with no fragment", async () => {
  const { view } = renderPane({ ask: documentApprovalAsk("artifact-2", TALK_NAMED) });

  try {
    await screen.findByTestId("inbox-pane");
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/artifacts/talk-md");
  } finally {
    view.unmount();
  }
});

test("Open page of an approval request for the spec opens the spec, with no fragment", async () => {
  const { view } = renderPane({ ask: approvalAsk() });

  try {
    await screen.findByTestId("inbox-pane");
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/spec");
  } finally {
    view.unmount();
  }
});

test("Open page of a question on text quoted from a second document opens that document at the quote's block", async () => {
  const { view } = renderPane({
    ask: issueAsk({
      anchor: anchor({ artifact_id: "artifact-2", block_id: "quoted" }),
      anchor_artifact: TALK_NAMED,
    }),
  });

  try {
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/artifacts/talk-md#b-quoted");
  } finally {
    view.unmount();
  }
});

test("Open page of a question on text quoted from the spec opens the spec at the quote's block", async () => {
  const { view } = renderPane({
    ask: issueAsk({
      anchor: anchor({ block_id: "quoted" }),
      anchor_artifact: { name: "spec.md", primary: true, project: "CORE", slug: "spec" },
    }),
  });

  try {
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/spec#b-quoted");
  } finally {
    view.unmount();
  }
});

test("Open page of a question on a quote that names no block opens the quoted document, with no fragment", async () => {
  const { view } = renderPane({
    ask: issueAsk({
      anchor: anchor({ artifact_id: "artifact-2", block_id: null }),
      anchor_artifact: TALK_NAMED,
    }),
  });

  try {
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/artifacts/talk-md");
  } finally {
    view.unmount();
  }
});

test("Open page of a question in no document opens the issue page", async () => {
  const { view } = renderPane({ ask: issueAsk() });

  try {
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1");
  } finally {
    view.unmount();
  }
});

test("Open page of a decision block whose row names no document opens the issue page", async () => {
  const { view } = renderPane({ ask: issueAsk({ block_id: "ship_it" }) });

  try {
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1");
  } finally {
    view.unmount();
  }
});

test("Open page of a question on quoted text whose row names no document opens the issue page", async () => {
  const { view } = renderPane({ ask: issueAsk({ anchor: anchor({ block_id: "quoted" }) }) });

  try {
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1");
  } finally {
    view.unmount();
  }
});

test("Open page of an approval request whose row names no document opens the issue page", async () => {
  const { view } = renderPane({ ask: approvalAsk(undefined, { approval_artifact: undefined }) });

  try {
    // `getArtifact` is refused by default, so the column falls back to the card.
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1");
  } finally {
    view.unmount();
  }
});

test("Open page of an approval request for a project document opens the document, with no fragment", async () => {
  const { view } = renderPane({
    ask: documentApprovalAsk("artifact-1", DESIGN_NOTES_NAMED, IN_DESIGN_NOTES),
  });

  try {
    await screen.findByTestId("inbox-pane");
    expect(openPage()).toHaveAttribute("href", "/projects/CORE/documents/design-notes");
  } finally {
    view.unmount();
  }
});

test("Open page of a question on text quoted from a project document opens the document at the quote's block", async () => {
  const { view } = renderPane({
    ask: issueAsk({
      ...IN_DESIGN_NOTES,
      anchor: anchor({ block_id: "quoted" }),
      anchor_artifact: DESIGN_NOTES_NAMED,
    }),
  });

  try {
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    expect(openPage()).toHaveAttribute("href", "/projects/CORE/documents/design-notes#b-quoted");
  } finally {
    view.unmount();
  }
});

test("Open page of a question in a project document with no block and no quote opens the document", async () => {
  const { view } = renderPane({ ask: issueAsk({ ...IN_DESIGN_NOTES, artifact_id: "artifact-1" }) });

  try {
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    expect(openPage()).toHaveAttribute("href", "/projects/CORE/documents/design-notes");
  } finally {
    view.unmount();
  }
});

test("Open page of a decision block's Reply thread in a second document opens that document at its section heading, as o does", async () => {
  const ask = talkDecisionAsk();
  const getAsk = mockAskReads([ask]);
  const { runtime, view } = renderThread(askThread(ask), {
    createEditor: drawBlocks(SHIP_IT_UNDER_ROLLOUT),
    seed: (client) => seedDocument(client, talkDocument()),
  });

  try {
    await drawnAt(runtime, "ship_it");
    await waitFor(() =>
      expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/artifacts/talk-md#b-rollout")
    );
    // The link `o` follows on a thread row (`Inbox.tsx`).
    expect(openPage()).toHaveAttribute("data-inbox-owner");
  } finally {
    view.unmount();
    getAsk.mockRestore();
  }
});

test("Open page of a decision block's Reply thread in the spec opens the spec at its section heading", async () => {
  const ask = decisionAsk();
  const getAsk = mockAskReads([ask]);
  const { runtime, view } = renderThread(askThread(ask), {
    createEditor: drawBlocks(SHIP_IT_UNDER_ROLLOUT),
    seed: (client) => seedDocument(client, document()),
  });

  try {
    await drawnAt(runtime, "ship_it");
    await waitFor(() =>
      expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/spec#b-rollout")
    );
  } finally {
    view.unmount();
    getAsk.mockRestore();
  }
});

test("Open page of a decision block's Reply thread with no heading above it in a second document opens that document at the block", async () => {
  const ask = talkDecisionAsk();
  const getAsk = mockAskReads([ask]);
  const { runtime, view } = renderThread(askThread(ask), {
    createEditor: drawBlocks(SHIP_IT_BEFORE_ANY_HEADING),
    seed: (client) => seedDocument(client, talkDocument()),
  });

  try {
    await drawnAt(runtime, "ship_it");
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/artifacts/talk-md#b-ship%5Fit");
  } finally {
    view.unmount();
    getAsk.mockRestore();
  }
});

test("Open page of a decision block's Reply thread opens its document at the block once the document is read and before the editor draws it", async () => {
  const ask = talkDecisionAsk();
  const getAsk = mockAskReads([ask]);
  const { runtime, view } = renderThread(askThread(ask), {
    createEditor: drawBlocks(SHIP_IT_UNDER_ROLLOUT),
    seed: (client) => seedDocument(client, talkDocument()),
  });

  try {
    // The room is open and has not synced, so the editor has drawn no block.
    await waitFor(() => expect(runtime.connections).toHaveLength(1));
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/artifacts/talk-md#b-ship%5Fit");
  } finally {
    view.unmount();
    getAsk.mockRestore();
  }
});

test("Open page of a decision block's Reply thread whose document cannot be read opens the thread's own page", async () => {
  getArtifact.mockRejectedValue(new Error("DOCUMENT_UNLOADABLE"));
  const ask = talkDecisionAsk();
  const getAsk = mockAskReads([ask]);
  const { view } = renderThread(askThread(ask));

  try {
    await waitFor(() =>
      expect(
        screen.getByTestId("inbox-pane").querySelector("[data-inbox-pane-fallback]")
      ).not.toBeNull()
    );
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/asks/ask-a");
  } finally {
    view.unmount();
    getAsk.mockRestore();
  }
});

test("Open page of a decision block's Reply thread opens the thread's own page while its document is being read", async () => {
  getArtifact.mockImplementation(() => new Promise(() => {}));
  const ask = talkDecisionAsk();
  const getAsk = mockAskReads([ask]);
  const { view } = renderThread(askThread(ask));

  try {
    await waitFor(() => expect(getArtifact).toHaveBeenCalledWith("artifact-2"));
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/asks/ask-a");
  } finally {
    view.unmount();
    getAsk.mockRestore();
  }
});

test("Open page of a decision block's Reply thread opens the thread's own page while its ask is being read", async () => {
  const getAsk = spyOn(api, "getAsk").mockImplementation(() => new Promise(() => {}));
  const { view } = renderThread(askThread(talkDecisionAsk()));

  try {
    await waitFor(() => expect(getAsk.mock.calls.map(([id]) => id)).toContain("ask-a"));
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/asks/ask-a");
  } finally {
    view.unmount();
    getAsk.mockRestore();
  }
});

test("Open page of a decision block's Reply thread in a project document opens the thread's own page at its section heading", async () => {
  const notes = document({
    issue_key: null,
    name: "Design notes",
    primary: false,
    slug: "design-notes",
  });
  const ask = decisionAsk({
    ...IN_DESIGN_NOTES,
    block_artifact: { id: notes.id, primary: false, slug: "design-notes" },
  });
  const getAsk = mockAskReads([ask]);
  const thread = threadRow({
    document: { name: "Design notes", project: "CORE", slug: "design-notes" },
    kind: "ask",
    ref: "/projects/CORE/documents/design-notes?ask=ask-a",
    thread_id: "ask-a",
  });
  const { runtime, view } = renderThread(thread, {
    createEditor: drawBlocks(SHIP_IT_UNDER_ROLLOUT),
    seed: (client) => {
      seedDocument(client, notes);
      // The thread's own body reads a thread in a project document under the document's id,
      // which it finds by `project/slug`.
      client.setQueryData(["artifact-ref", "CORE/design-notes"], notes);
    },
  });

  try {
    await drawnAt(runtime, "ship_it");
    await waitFor(() =>
      expect(openPage()).toHaveAttribute(
        "href",
        "/projects/CORE/documents/design-notes?ask=ask-a#b-rollout"
      )
    );
  } finally {
    view.unmount();
    getAsk.mockRestore();
  }
});

test("Open page of an approval request's Reply thread opens the thread's own page", async () => {
  const ask = approvalAsk();
  const getAsk = mockAskReads([ask]);
  const { view } = renderThread(askThread(ask));

  try {
    await waitFor(() => expect(screen.getByTestId("ask-ask-a")).toBeTruthy());
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/asks/ask-a");
  } finally {
    view.unmount();
    getAsk.mockRestore();
  }
});

test("Open page of the Reply thread of a question on quoted text opens the thread's own page", async () => {
  const ask = issueAsk({
    anchor: anchor({ artifact_id: "artifact-2", block_id: "quoted" }),
    anchor_artifact: TALK_NAMED,
  });
  const getAsk = mockAskReads([ask]);
  const { view } = renderThread(askThread(ask));

  try {
    await waitFor(() => expect(screen.getByTestId("ask-ask-a")).toBeTruthy());
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/asks/ask-a");
  } finally {
    view.unmount();
    getAsk.mockRestore();
  }
});

test("Open page of the Reply thread of a question in no document opens the thread's own page", async () => {
  const ask = issueAsk();
  const getAsk = mockAskReads([ask]);
  const { view } = renderThread(askThread(ask));

  try {
    await waitFor(() => expect(screen.getByTestId("ask-ask-a")).toBeTruthy());
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1/asks/ask-a");
  } finally {
    view.unmount();
    getAsk.mockRestore();
  }
});

test("Open page of a comment thread anchored in a project document opens the thread's own page at its section heading", async () => {
  const listArtifactComments = spyOn(api, "listArtifactComments").mockResolvedValue([]);
  const thread = threadRow({
    anchor: anchor(),
    document: { name: "spec.md", project: "CORE", slug: "spec" },
    ref: "/projects/CORE/documents/spec?comment=comment-1",
  });
  const { runtime, view } = renderThread(thread, {
    // The fake editor's view has no schema to install the thread's anchored block views over
    // (`installTypedBlocks`), and it draws the blocks as HTML rather than through node views, so
    // it is built without the anchored block.
    createEditor: (inner) =>
      drawBlocks(
        '<h2 data-block-id="rollout">Rollout</h2>' +
          '<p data-block-id="b-1">Three attempts, then stop.</p>'
      )((root, options) => inner(root, { ...options, anchoredBlock: undefined })),
    seed: (client) => seedDocument(client, document({ issue_key: null, versions: [version(1)] })),
  });

  try {
    await drawnAt(runtime, "b-1");
    await waitFor(() =>
      expect(openPage()).toHaveAttribute(
        "href",
        "/projects/CORE/documents/spec?comment=comment-1#b-rollout"
      )
    );
  } finally {
    view.unmount();
    listArtifactComments.mockRestore();
  }
});

test("a document that cannot be read falls back to the card, with Open page at the head", async () => {
  getArtifact.mockRejectedValue(new Error("DOCUMENT_UNLOADABLE"));
  const { opened, view } = renderPane({ ask: decisionAsk() });

  try {
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    expect(screen.getByRole("link", { name: "Open page" })).toBeDefined();
    // Never the document page's own repair or rebuild prompt: the column opened no document.
    expect(opened).toEqual([]);
    expect(screen.queryByText(/Rebuild from the latest version/)).not.toBeInTheDocument();
  } finally {
    view.unmount();
  }
});

test("a document the editor is refused admission to leaves the column on the card, with no prompt", async () => {
  // The column's own read of the text was answered from the cache (seeded below) and the read
  // the document makes for its own admission is the one the server refuses. Two things then say
  // the document cannot be opened: the document's report (`onUnavailable`, which
  // `ProofDocument.admission.test.tsx` covers on its own) and the error that refusal leaves on
  // the text query both columns share. Either way the column ends on the card and draws neither
  // of the page's prompts, which is what this test pins.
  getArtifactText.mockRejectedValue(
    new ApiError(409, { code: "DOC_SCHEMA", error: "This document is outside the Proof schema." })
  );
  const { opened, view } = renderPane({
    ask: decisionAsk(),
    seed: (client) => seedDocument(client, document()),
  });

  try {
    expect(await screen.findByRole("article", { name: "Urgency: Medium" })).toBeDefined();
    expect(screen.getByRole("link", { name: "Open page" })).toBeDefined();
    expect(
      screen.queryByText(/Upload markdown to replace and repair this document/)
    ).not.toBeInTheDocument();
    expect(screen.queryByText(/Rebuild from the latest version/)).not.toBeInTheDocument();
    expect(screen.queryByText(/This document is outside the Proof schema/)).not.toBeInTheDocument();
    // The refusal is what closed the editor: no room was ever opened.
    expect(opened).toEqual([]);
  } finally {
    view.unmount();
  }
});

test("a selection changed twice inside the settle opens the second document alone", async () => {
  // On the fake clock from the first render, so the settle of the first selection is a timer this
  // test moves the clock past rather than a wait of its own.
  jest.useFakeTimers();
  const { opened, rerender, runtime, view } = renderPane({
    ask: decisionAsk({ id: "ask-1" }),
    seed: (client) => {
      seedDocument(client, document());
      seedDocument(client, document({ id: "artifact-2", name: "notes.md", slug: "notes" }));
    },
  });

  try {
    rerender(
      decisionAsk({
        block_artifact: { id: "artifact-2", primary: false, slug: "notes" },
        block_id: "later",
        id: "ask-2",
      })
    );
    await waitFor(() => expect(opened).toEqual(["artifact-2"]));
    await waitFor(() => expect(runtime.connections).toHaveLength(1));
    // Long past the settle, the first selection has still opened nothing.
    await tick(DOCUMENT_SETTLE_MS * 2);
    expect(opened).toEqual(["artifact-2"]);
  } finally {
    realClock();
    view.unmount();
  }
});

// ---------------------------------------------------------------------------------------------
// The four thread bodies: what the column shows for a Reply or an Agent row.
// ---------------------------------------------------------------------------------------------

function threadRow(overrides: Partial<MyReplyThreadRow>): MyReplyThreadRow {
  return {
    kind: "comment",
    read_through: "2026-10-12T00:30:00Z",
    ref: "/issues/CORE-1?comment=comment-1",
    reply: {
      author: { id: "bob", kind: "user" },
      created_at: "2026-10-12T01:00:00Z",
      first_line: "Agreed.",
      id: "comment-2",
      kind: "reply",
    },
    subject: "The retry budget",
    thread_id: "comment-1",
    unread: true,
    unread_count: 1,
    version: 1,
    priority_from: null,
    resolved_priority: null,
    ...overrides,
  };
}

/** The anchor a comment thread in a project document carries. */
function anchor(overrides: Partial<Anchor> = {}): Anchor {
  return {
    artifact_id: "artifact-1",
    block_id: "b-1",
    mark_id: "mark-1",
    orphaned: false,
    quote: "three attempts",
    version: 2,
    ...overrides,
  };
}

function renderThread(
  thread: MyReplyRow,
  {
    createEditor,
    seed = () => {},
  }: {
    createEditor?: (inner: CreateEditor) => CreateEditor;
    seed?: (client: QueryClient) => void;
  } = {}
) {
  const fake = fakeDocumentRuntime({ text: "The live document" });
  const runtime = runtimeWith(fake, createEditor);
  const client = createQueryClient();
  client.setQueryData(["whoami"], { event_head: "0", kind: "user", login: "alice" });
  seed(client);
  const tree = (row: MyReplyRow) => (
    <MemoryRouter>
      <QueryClientProvider client={client}>
        <DocumentRuntime.Provider value={runtime}>
          <MarginProvider>
            <ReadingPane
              onAnswered={() => {}}
              row={{ kind: "thread", thread: row }}
              viewer="alice"
            />
          </MarginProvider>
        </DocumentRuntime.Provider>
      </QueryClientProvider>
    </MemoryRouter>
  );
  const view = render(tree(thread));
  return {
    client,
    /** The column moved to another row, as the Inbox moves it: the same column, drawn again. */
    rerender: (row: MyReplyRow) => view.rerender(tree(row)),
    runtime: fake,
    view,
  };
}

/** Which of the column's four thread bodies is drawn. */
async function paneBody(): Promise<HTMLElement> {
  const pane = await screen.findByTestId("inbox-pane");
  const body = pane.querySelector<HTMLElement>("[data-inbox-pane-body]");
  if (body === null) throw new Error("the column drew no thread body");
  return body;
}

test("a comment thread on an issue shows the issue and the thread, with no document", async () => {
  const listComments = spyOn(api, "listComments").mockResolvedValue([]);
  const { view } = renderThread(threadRow({ issue: { key: "CORE-1", title: "Fix the thing" } }));
  try {
    const body = await paneBody();
    expect(body).toHaveAttribute("data-inbox-pane-body", "issue");
    // The head names the owner and opens the thread's own page.
    const pane = screen.getByTestId("inbox-pane");
    expect(within(pane).getByText("CORE-1")).toBeTruthy();
    expect(within(pane).getByRole("link", { name: "Open page" })).toHaveAttribute(
      "href",
      "/issues/CORE-1?comment=comment-1"
    );
    await waitFor(() => expect(listComments).toHaveBeenCalled());
  } finally {
    view.unmount();
    listComments.mockRestore();
  }
});

// The column's subject line prints the thread's root in one line: a root its author deleted has
// no subject left and reads as the deleted line, an edited one carries ` · edited`, and one that
// stands unedited carries neither.
test("a thread's subject line reads as deleted for a deleted root and marks an edited one", async () => {
  const listComments = spyOn(api, "listComments").mockResolvedValue([]);
  const subject = async (overrides: Partial<MyReplyThreadRow>) => {
    const { view } = renderThread(
      threadRow({ issue: { key: "CORE-1", title: "Fix the thing" }, ...overrides })
    );
    try {
      const body = await paneBody();
      return body.querySelector("[data-inbox-thread-subject]")?.textContent;
    } finally {
      view.unmount();
    }
  };
  try {
    expect(await subject({ edited_at: "2026-10-12T00:20:00Z" })).toBe("The retry budget · edited");
    expect(await subject({})).toBe("The retry budget");
    // The deleted root was edited first, so ` · edited` can be drawn, and only the column's own
    // reading of the delete keeps it off.
    const deleted = await subject({
      deleted_at: "2026-10-12T00:40:00Z",
      deleted_by: { id: "alice", kind: "user" },
      edited_at: "2026-10-12T00:20:00Z",
      subject: "",
    });
    expect(deleted).toContain("Deleted by alice");
    expect(deleted).not.toContain("edited");
  } finally {
    listComments.mockRestore();
  }
});

test("an issue message conversation reads the issue's messages", async () => {
  const listIssueMessages = spyOn(api, "listIssueMessages").mockResolvedValue([]);
  const { view } = renderThread(
    threadRow({
      issue: { key: "CORE-1", title: "Fix the thing" },
      kind: "message",
      thread_id: "message-1",
    })
  );
  try {
    expect(await paneBody()).toHaveAttribute("data-inbox-pane-body", "issue");
    expect(openPage()).toHaveAttribute("href", "/issues/CORE-1?comment=comment-1");
    await waitFor(() =>
      expect(listIssueMessages.mock.calls.map(([key]) => key)).toContain("CORE-1")
    );
  } finally {
    view.unmount();
    listIssueMessages.mockRestore();
  }
});

test("an Agent row shows the session's name and reads that session's messages", async () => {
  const listAgentMessages = spyOn(api, "listAgentMessages").mockResolvedValue([]);
  const listAgents = spyOn(api, "listAgents").mockResolvedValue([]);
  const { view } = renderThread(plannerAgentRow());
  try {
    expect(await paneBody()).toHaveAttribute("data-inbox-pane-body", "agent");
    const pane = screen.getByTestId("inbox-pane");
    expect(within(pane).getByText("Planner")).toBeTruthy();
    // An Agent row has no reference, so the head draws no copy control at all.
    expect(pane.querySelector("[data-copy-ref]")).toBeNull();
    expect(within(pane).getByRole("link", { name: "Open page" })).toHaveAttribute(
      "href",
      "/agents/planner/live"
    );
    await waitFor(() =>
      expect(listAgentMessages.mock.calls.map(([id]) => id)).toContain("planner")
    );
  } finally {
    view.unmount();
    listAgentMessages.mockRestore();
    listAgents.mockRestore();
  }
});

test("an ask's thread shows the ask's own card", async () => {
  const row = issueAsk({ id: "ask-a" });
  const getAsk = mockAskReads([row]);
  const { view } = renderThread(
    threadRow({
      issue: { key: "CORE-1", title: "Fix the thing" },
      kind: "ask",
      ref: "/issues/CORE-1/asks/ask-a",
      thread_id: "ask-a",
    })
  );
  try {
    expect(await paneBody()).toHaveAttribute("data-inbox-pane-body", "ask");
    await waitFor(() => expect(screen.getByTestId("ask-ask-a")).toBeTruthy());
    expect(getAsk.mock.calls.map(([id]) => id)).toContain("ask-a");
  } finally {
    view.unmount();
    getAsk.mockRestore();
  }
});

test("a comment thread in a document opens that document at its block", async () => {
  const listArtifactComments = spyOn(api, "listArtifactComments").mockResolvedValue([]);
  const thread = threadRow({
    anchor: anchor(),
    document: { name: "spec.md", project: "CORE", slug: "spec" },
    ref: "/projects/CORE/documents/spec?comment=comment-1",
  });
  const { runtime, view } = renderThread(thread, {
    seed: (client) => seedDocument(client, document({ issue_key: null, versions: [version(1)] })),
  });
  try {
    expect(await paneBody()).toHaveAttribute("data-inbox-pane-body", "document");
    // The live document is opened, not a card: the column connects a room for it.
    await waitFor(() => expect(runtime.connections).toHaveLength(1));
    expect(screen.getByTestId("inbox-pane").querySelector("[data-inbox-pane-fallback]")).toBeNull();
  } finally {
    view.unmount();
    listArtifactComments.mockRestore();
  }
});

test("an orphaned anchor falls back to the thread alone, with its quote", async () => {
  // On the fake clock from before the first render, so the settle the pane starts there is a
  // timer this test moves the clock past rather than a wait of its own.
  jest.useFakeTimers();
  const listArtifactComments = spyOn(api, "listArtifactComments").mockResolvedValue([]);
  const thread = threadRow({
    anchor: anchor({ orphaned: true }),
    document: { name: "spec.md", project: "CORE", slug: "spec" },
    ref: "/projects/CORE/documents/spec?comment=comment-1",
  });
  const { runtime, view } = renderThread(thread, {
    seed: (client) => seedDocument(client, document({ issue_key: null, versions: [version(1)] })),
  });
  try {
    const body = await paneBody();
    expect(body).toHaveAttribute("data-inbox-pane-body", "document");
    expect(body.hasAttribute("data-inbox-pane-fallback")).toBe(true);
    expect(body.querySelector("[data-inbox-thread-quote]")?.textContent).toBe("three attempts");
    expect(openPage()).toHaveAttribute("href", "/projects/CORE/documents/spec?comment=comment-1");
    // Nothing opened the document: an anchor nothing can be placed at opens no room.
    await tick(DOCUMENT_SETTLE_MS * 2);
    expect(runtime.connections).toHaveLength(0);
  } finally {
    realClock();
    view.unmount();
    listArtifactComments.mockRestore();
  }
});

test("a comment thread in a document does not fall back while earlier batches are drawn without its block, and falls back once the whole build finishes without it", async () => {
  const listArtifactComments = spyOn(api, "listArtifactComments").mockResolvedValue([]);
  const thread = threadRow({
    anchor: anchor(),
    document: { name: "spec.md", project: "CORE", slug: "spec" },
    ref: "/projects/CORE/documents/spec?comment=comment-1",
  });
  const build = Promise.withResolvers<void>();
  const { runtime, view } = renderThread(thread, {
    createEditor: (inner) => async (root, options) => {
      const handle: EditorHandle = await inner(root, { ...options, anchoredBlock: undefined });
      // First batch: earlier blocks stand in the column while the build has not reached `b-1` yet
      // and `createEditor` has not resolved its handle.
      root.innerHTML =
        '<h2 data-block-id="intro">Intro</h2><p data-block-id="b-0">Earlier batch.</p>';
      await build.promise;
      return handle;
    },
    seed: (client) => seedDocument(client, document({ issue_key: null, versions: [version(1)] })),
  });
  try {
    await waitFor(() => expect(runtime.connections).toHaveLength(1));
    runtime.sync();
    await waitFor(() =>
      expect(screen.getByTestId("inbox-pane").querySelector('[data-block-id="b-0"]')).not.toBeNull()
    );
    // Flush microtasks/renders so a premature fallback would have committed by now.
    await act(async () => {});
    expect(
      screen.getByTestId("inbox-pane").querySelector(`[${DOCUMENT_DRAWN_ATTRIBUTE}]`)
    ).toBeNull();
    expect(screen.getByTestId("inbox-pane").querySelector("[data-inbox-pane-fallback]")).toBeNull();

    // Once the whole build finishes without `b-1`, the document is marked drawn and the column
    // falls back to the thread alone.
    build.resolve();
    const fallback = await waitFor(() => {
      const el = screen.getByTestId("inbox-pane").querySelector("[data-inbox-pane-fallback]");
      expect(el).not.toBeNull();
      return el;
    });
    expect(fallback?.querySelector("[data-inbox-thread-quote]")?.textContent).toBe(
      "three attempts"
    );
  } finally {
    build.resolve();
    view.unmount();
    listArtifactComments.mockRestore();
  }
});

// ---------------------------------------------------------------------------------------------
// One column for one thread after another: a write made in one thread's body is that thread's,
// and the next thread is drawn with none of it.
// ---------------------------------------------------------------------------------------------

// The column draws a card for one ask's thread after another. An answer Dispatch refused on the
// first is that ask's: the next ask's card, drawn at once from the thread read it already holds,
// shows no refusal of it, so no Retry that would answer the first ask from the second's screen,
// and the Retry it does show is of its own answer, to its own ask.
test("the next ask's card shows no answer refused on the ask before it, and its Retry answers its own ask", async () => {
  const first = issueAsk({ id: "ask-x" });
  const next = issueAsk({
    id: "ask-y",
    issue: { assignee: "alice", key: "CORE-2", title: "Other issue" },
    issue_key: "CORE-2",
    question: "Which format?",
  });
  const getAsk = mockAskReads([first, next]);
  const answerAsk = spyOn(api, "answerAsk").mockRejectedValue(
    new ApiError(400, { error: "Dispatch refused this answer." })
  );
  const user = userEvent.setup();
  const { rerender, view } = renderThread(
    threadRow({
      issue: { key: "CORE-1", title: "Fix the thing" },
      kind: "ask",
      ref: "/issues/CORE-1/asks/ask-x",
      thread_id: "ask-x",
      unread: false,
    }),
    {
      // The second ask's thread is read already, as it is once the reader has been on its row,
      // so the column draws its card at once, with no skeleton between the two.
      seed: (client) => client.setQueryData(["ask-thread", next.id], { ask: next, ...next.thread }),
    }
  );
  try {
    const card = await screen.findByTestId("ask-ask-x");
    await user.click(within(card).getByLabelText("Your answer"));
    await user.paste("JSON");
    await user.click(within(card).getByRole("button", { name: "Answer" }));
    expect((await within(card).findByRole("alert")).textContent).toContain(
      "Could not save your answer."
    );

    rerender(
      threadRow({
        issue: { key: "CORE-2", title: "Other issue" },
        kind: "ask",
        ref: "/issues/CORE-2/asks/ask-y",
        thread_id: "ask-y",
        unread: false,
      })
    );
    const nextCard = screen.getByTestId("ask-ask-y");
    expect(within(nextCard).queryByRole("alert")).toBeNull();

    await user.click(within(nextCard).getByLabelText("Your answer"));
    await user.paste("YAML");
    await user.click(within(nextCard).getByRole("button", { name: "Answer" }));
    await user.click(await within(nextCard).findByRole("button", { name: "Retry" }));
    await waitFor(() => expect(answerAsk).toHaveBeenCalledTimes(3));
    expect(answerAsk.mock.calls.map(([askId]) => askId)).toEqual(["ask-x", "ask-y", "ask-y"]);
  } finally {
    view.unmount();
    answerAsk.mockRestore();
    getAsk.mockRestore();
  }
});

/** A thread's root comment on `issueKey`, as the issue's comments read answers it. */
function rootComment(id: string, issueKey: string): Comment {
  return {
    ...commentDeliveryFields(),
    anchor: null,
    ask_id: null,
    author: { id: "bob", kind: "user" },
    body: "The retry budget is too small.",
    created_at: "2026-10-12T00:00:00Z",
    edited_at: null,
    id,
    issue_key: issueKey,
    reply_to: null,
    resolved: false,
    resolved_at: null,
    resolved_by: null,
    suggestion: null,
    turn: null,
  };
}

/** A picture pasted into a reply. */
const shot = new File(["bytes"], "shot.png", { type: "image/png" });

// The column draws a reply box for one comment thread after another. An upload Dispatch refused
// in the first thread's box is that thread's: the next thread's box, drawn at once from the
// comments already read, shows no refusal of it, so no Retry that would upload the file to the
// first thread's issue, and the Retry it does show is of its own upload, to its own issue.
test("the next thread's reply box shows no upload refused in the thread before it, and its Retry uploads to its own issue", async () => {
  const listAgents = spyOn(api, "listAgents").mockResolvedValue([]);
  const uploadArtifact = spyOn(api, "uploadArtifact").mockRejectedValue(
    new ApiError(413, { code: "FILE_TOO_LARGE", error: "That file is too large." })
  );
  const { rerender, view } = renderThread(
    threadRow({ issue: { key: "CORE-1", title: "Fix the thing" }, unread: false }),
    {
      seed: (client) => {
        client.setQueryData(["comments", "CORE-1"], [rootComment("comment-1", "CORE-1")]);
        // The second thread's comments are read already, as they are once the reader has been
        // on its row, so the column draws its box at once, with no skeleton between the two.
        client.setQueryData(["comments", "CORE-2"], [rootComment("comment-9", "CORE-2")]);
      },
    }
  );
  try {
    // user-event's paste carries text, never the file this field uploads.
    fireEvent.paste(await screen.findByRole("textbox", { name: "Reply" }), {
      clipboardData: { files: [shot] },
    });
    await within(screen.getByTestId("inbox-pane")).findByRole("alert");

    rerender(
      threadRow({
        issue: { key: "CORE-2", title: "Other issue" },
        ref: "/issues/CORE-2?comment=comment-9",
        thread_id: "comment-9",
        unread: false,
      })
    );
    const pane = screen.getByTestId("inbox-pane");
    expect(pane.querySelector('[data-inbox-thread="comment-9"]')).not.toBeNull();
    expect(within(pane).queryByRole("alert")).toBeNull();

    // user-event's paste carries text, never the file this field uploads.
    fireEvent.paste(within(pane).getByRole("textbox", { name: "Reply" }), {
      clipboardData: { files: [shot] },
    });
    await userEvent.setup().click(await within(pane).findByRole("button", { name: "Retry" }));
    await waitFor(() => expect(uploadArtifact).toHaveBeenCalledTimes(3));
    expect(uploadArtifact.mock.calls.map(([owner]) => owner)).toEqual([
      { issue: "CORE-1" },
      { issue: "CORE-2" },
      { issue: "CORE-2" },
    ]);
  } finally {
    view.unmount();
    listAgents.mockRestore();
    uploadArtifact.mockRestore();
  }
});

// Text typed in a thread's reply box and not sent is that thread's. The column draws the next
// thread's box without it, and back on the first thread its box holds the text again.
test("text typed and not sent in a thread's reply box waits there for the reader's return, and never shows in another thread's", async () => {
  const listAgents = spyOn(api, "listAgents").mockResolvedValue([]);
  const first = threadRow({ issue: { key: "CORE-1", title: "Fix the thing" }, unread: false });
  const { rerender, view } = renderThread(first, {
    seed: (client) => {
      client.setQueryData(["comments", "CORE-1"], [rootComment("comment-1", "CORE-1")]);
      // The second thread's comments are read already, as they are once the reader has been on
      // its row, so the column draws its box at once, with no skeleton between the two.
      client.setQueryData(["comments", "CORE-2"], [rootComment("comment-9", "CORE-2")]);
    },
  });
  try {
    const user = userEvent.setup();
    await user.click(await screen.findByRole("textbox", { name: "Reply" }));
    await user.paste("Half a reply");

    rerender(
      threadRow({
        issue: { key: "CORE-2", title: "Other issue" },
        ref: "/issues/CORE-2?comment=comment-9",
        thread_id: "comment-9",
        unread: false,
      })
    );
    const pane = screen.getByTestId("inbox-pane");
    expect(pane.querySelector('[data-inbox-thread="comment-9"]')).not.toBeNull();
    expect(within(pane).getByRole<HTMLTextAreaElement>("textbox", { name: "Reply" }).value).toBe(
      ""
    );

    rerender(first);
    expect(pane.querySelector('[data-inbox-thread="comment-1"]')).not.toBeNull();
    expect(within(pane).getByRole<HTMLTextAreaElement>("textbox", { name: "Reply" }).value).toBe(
      "Half a reply"
    );
  } finally {
    view.unmount();
    listAgents.mockRestore();
  }
});

/** The Planner session, live, which takes a Send. */
const planner: Agent = {
  capabilities: ["steer", "btw"],
  dir: "/work",
  host: "box",
  last_activity: "2026-10-12T00:00:00Z",
  last_seen: Date.now(),
  machine_id: "box",
  open_asks: 0,
  roles: [],
  session_id: "planner",
  state: "live",
  title: "Planner",
};

/** A message `id` the reader sent the Planner, answered by the session's `reply`. */
function plannerExchange(id: string, reply: string): MessageRead {
  const sent: Message = {
    author: { id: "alice", kind: "user" },
    body: `Question ${id}`,
    broadcast_id: null,
    created_at: "2026-10-12T00:00:00Z",
    deliveries: [],
    ...messageCorrectionFields(),
    id,
    in_reply_to: null,
    issue_key: null,
    reply_block: null,
    target: "session:planner",
  };
  return {
    message: sent,
    replies: [
      {
        ...sent,
        author: { id: "planner", kind: "session" },
        body: `Answer ${reply}`,
        created_at: "2026-10-12T01:00:00Z",
        id: reply,
        in_reply_to: id,
      },
    ],
  };
}

// The column draws an Agent row's thread box for one thread after another, and two threads can be
// one session's. A reply Dispatch refused in the first is that thread's: the next thread's box
// shows none of it - no draft, no refusal, no pending turn, no Retry that would send it as a reply
// there - and what that box sends is its own reply, under its own thread's newest message.
test("the next Agent thread of a session shows nothing of a reply refused in the thread before it", async () => {
  const listAgents = spyOn(api, "listAgents").mockResolvedValue([planner]);
  const listAgentMessages = spyOn(api, "listAgentMessages").mockResolvedValue([
    plannerExchange("message-1", "reply-1"),
    plannerExchange("message-2", "reply-2"),
  ]);
  const createAgentMessage = spyOn(api, "createAgentMessage")
    .mockRejectedValueOnce(
      new ApiError(400, { code: "MESSAGE_INPUT", error: "Dispatch refused the message" })
    )
    .mockResolvedValue({} as never);
  const first = plannerAgentRow();
  const { rerender, view } = renderThread(first);
  try {
    const user = userEvent.setup();
    const pane = await screen.findByTestId("inbox-pane");
    await user.click(await within(pane).findByRole("textbox", { name: "Comment" }));
    await user.paste("Reply meant for the first");
    await user.click(within(pane).getByRole("button", { name: "Send" }));
    await within(pane).findByText("Couldn't send — Dispatch refused the message");

    rerender(
      agentRow("message-2", {
        ...first,
        reply: { ...first.reply, id: "reply-2" },
        thread_id: "message-2",
        unread_reply_ids: ["reply-2"],
      })
    );
    expect(pane.querySelector('[data-inbox-thread="message-2"]')).not.toBeNull();
    const next = within(pane).getByRole<HTMLTextAreaElement>("textbox", { name: "Comment" });
    expect(next.value).toBe("");
    expect(within(pane).queryByRole("alert")).toBeNull();
    expect(within(pane).queryByTestId("agent-send-held")).toBeNull();

    await user.click(next);
    await user.paste("Reply for the second");
    await user.click(within(pane).getByRole("button", { name: "Send" }));
    await waitFor(() => expect(createAgentMessage).toHaveBeenCalledTimes(2));
    expect(
      createAgentMessage.mock.calls.map(([sessionId, input]) => [
        sessionId,
        input.in_reply_to,
        input.body,
      ])
    ).toEqual([
      ["planner", "reply-1", "Reply meant for the first"],
      ["planner", "reply-2", "Reply for the second"],
    ]);
  } finally {
    view.unmount();
    listAgents.mockRestore();
    listAgentMessages.mockRestore();
    createAgentMessage.mockRestore();
  }
});
