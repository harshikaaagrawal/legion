import { afterEach, expect, spyOn, test } from "bun:test";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { cleanup, render, screen, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { type ReactNode, useRef } from "react";
import { MemoryRouter } from "react-router-dom";

import { ApiError, api } from "../../api/client";
import type { Ask, DefineInput, Definition } from "../../api/types";
import type { DefinitionPlace } from "../inbox/ask-rewrite";
import { useDocumentDefine } from "./document-define";

const restores: { mockRestore: () => void }[] = [];

afterEach(() => {
  window.getSelection()?.removeAllRanges();
  for (const mock of restores.splice(0)) mock.mockRestore();
  cleanup();
});

function DocumentHost({
  asks,
  place,
  retryKey,
}: {
  asks: readonly Pick<Ask, "block_id" | "id">[];
  place: DefinitionPlace;
  retryKey: string;
}): ReactNode {
  const root = useRef<HTMLDivElement>(null);
  const { define, popover } = useDocumentDefine(root, place, asks, retryKey);
  return (
    <div>
      <button onClick={define} type="button">
        Define
      </button>
      <div ref={root}>
        <p data-testid="before">Before the block.</p>
        <div data-block-id="b-1" data-proof-block-type="ask">
          <p data-testid="block-1">Which shard moves first?</p>
        </div>
        <p data-testid="after">After the block in the document.</p>
        <div data-block-id="b-2" data-proof-block-type="ask">
          <p data-testid="block-2">Second block question.</p>
        </div>
      </div>
      {popover}
    </div>
  );
}

/** The document `doc-1` drawn live, or at the saved version `version`. */
function renderHost(retryKey: string, version?: number) {
  const client = new QueryClient({
    defaultOptions: { mutations: { retry: false }, queries: { retry: false } },
  });
  return render(
    <MemoryRouter>
      <QueryClientProvider client={client}>
        <DocumentHost
          asks={[
            { block_id: "b-1", id: "ask-1" },
            { block_id: "b-2", id: "ask-2" },
          ]}
          place={version === undefined ? { document: "doc-1" } : { document: "doc-1", version }}
          retryKey={retryKey}
        />
      </QueryClientProvider>
    </MemoryRouter>
  );
}

function selectBetween(startEl: Element, endEl: Element): void {
  const startText = startEl.firstChild;
  const endText = endEl.firstChild;
  if (startText === null || endText === null) throw new Error("missing text node");
  const range = document.createRange();
  range.setStart(startText, 0);
  range.setEnd(endText, endText.textContent?.length ?? 0);
  const selection = window.getSelection();
  selection?.removeAllRanges();
  selection?.addRange(range);
}

function mockDefinition(): { readonly calls: DefineInput[] } {
  const calls: DefineInput[] = [];
  restores.push(
    spyOn(api, "defineWords").mockImplementation(async (input) => {
      calls.push(input);
      const words = input.words ?? [];
      return {
        agent: { state: "none" },
        artifact_id: null,
        ask_id: null,
        calls: null,
        created_at: "2026-10-08T00:00:00Z",
        definitions: [{ links: null, meaning: "Defined.", words: words[0] ?? "" }],
        id: "def-1",
        inputs: null,
        person: "alice",
        version: null,
        words: [...words],
      } satisfies Definition;
    })
  );
  return { calls };
}

test("a selection wholly inside a decision block sends ask_id", async () => {
  const user = userEvent.setup();
  const { calls } = mockDefinition();
  renderHost("Ctrl+Alt+Y");
  const block1 = screen.getByTestId("block-1");
  selectBetween(block1, block1);
  await user.click(screen.getByRole("button", { name: "Define" }));
  expect(await screen.findByText("Defined.")).toBeTruthy();
  expect(calls).toEqual([{ ask_id: "ask-1", words: ["Which shard moves first?"] }]);
});

test("a selection starting in a decision block and running past it into the document sends the document", async () => {
  const user = userEvent.setup();
  const { calls } = mockDefinition();
  renderHost("Ctrl+Alt+Y");
  selectBetween(screen.getByTestId("block-1"), screen.getByTestId("after"));
  await user.click(screen.getByRole("button", { name: "Define" }));
  expect(await screen.findByText("Defined.")).toBeTruthy();
  expect(calls).toEqual([
    {
      document: "doc-1",
      words: ["Which shard moves first?After the block in the document."],
    },
  ]);
});

test("a selection starting in the document and running into a decision block, or spanning two blocks, sends the document", async () => {
  const user = userEvent.setup();
  const { calls } = mockDefinition();
  renderHost("d");

  selectBetween(screen.getByTestId("before"), screen.getByTestId("block-1"));
  await user.click(screen.getByRole("button", { name: "Define" }));
  expect(await screen.findByText("Defined.")).toBeTruthy();

  selectBetween(screen.getByTestId("block-1"), screen.getByTestId("block-2"));
  await user.click(screen.getByRole("button", { name: "Define" }));
  expect(calls).toHaveLength(2);
  expect(calls[0]).toMatchObject({ document: "doc-1" });
  expect(calls[1]).toMatchObject({ document: "doc-1" });
});

// A saved version the page draws names itself, for the document's own words and for a decision
// block's: Dispatch reads the words where the reader reads them, the block's question as that
// version holds it, and not the latest version's.
test("a saved version names its version, for a selection of the document and of a decision block", async () => {
  const user = userEvent.setup();
  const { calls } = mockDefinition();
  renderHost("d", 3);
  const after = screen.getByTestId("after");
  selectBetween(after, after);
  await user.click(screen.getByRole("button", { name: "Define" }));
  expect(await screen.findByText("Defined.")).toBeTruthy();
  const block1 = screen.getByTestId("block-1");
  selectBetween(block1, block1);
  await user.click(screen.getByRole("button", { name: "Define" }));
  expect(calls).toEqual([
    { document: "doc-1", version: 3, words: ["After the block in the document."] },
    { ask_id: "ask-1", version: 3, words: ["Which shard moves first?"] },
  ]);
});

test("useDocumentDefine passes its retryKey to the popover on error", async () => {
  const user = userEvent.setup();
  restores.push(
    spyOn(api, "defineWords").mockRejectedValue(
      new ApiError(422, { code: "DEFINITION_INPUT", error: "Cannot define" })
    )
  );
  renderHost("Ctrl+Alt+Y");
  const after = screen.getByTestId("after");
  selectBetween(after, after);
  await user.click(screen.getByRole("button", { name: "Define" }));
  const dialog = await screen.findByRole("dialog");
  expect(
    await within(dialog).findByText(
      "Dispatch could not define these words. Press Ctrl+Alt+Y to try again."
    )
  ).toBeTruthy();
});
