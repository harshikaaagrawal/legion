import { expect, test } from "bun:test";
import type { EditorView } from "@milkdown/kit/prose/view";
import type { CodeHighlighter, CodeToken } from "../src/code-highlighting";
import { withMarksEditor } from "./marks-editor";

interface Request {
  text: string;
  language: string;
  cancelled: boolean;
  answered: boolean;
  answer: (tokens: readonly CodeToken[] | undefined) => void;
}

function fakeHighlighter(): { highlightCode: CodeHighlighter; requests: Request[] } {
  const requests: Request[] = [];
  const highlightCode: CodeHighlighter = (text, language, draw) => {
    const request: Request = {
      text,
      language,
      cancelled: false,
      answered: false,
      answer(tokens) {
        if (request.cancelled) return;
        request.answered = true;
        draw(tokens);
      },
    };
    requests.push(request);
    return () => {
      request.cancelled = true;
    };
  };
  return { highlightCode, requests };
}

function currentRequest(requests: readonly Request[], text: string): Request {
  const current = requests.filter(
    (request) => !request.cancelled && !request.answered && request.text === text
  );
  if (current.length !== 1)
    throw new Error(`expected one current request for ${text}, received ${current.length}`);
  return current[0];
}

const fence = (text: string) => `\`\`\`js\n${text}\n\`\`\``;
const tokensFor = (text: string): CodeToken[] => [
  { from: 0, to: text.length, style: "--code-light:#123456;--code-dark:#abcdef" },
];
const coloured = (view: EditorView) =>
  Array.from(view.dom.querySelectorAll(".proof-code-token"), (span) => span.textContent);

function codePosition(view: EditorView): number {
  let position = -1;
  view.state.doc.descendants((node, at) => {
    if (node.type.name === "code_block" && position === -1) position = at;
  });
  if (position === -1) throw new Error("the editor has no code block");
  return position;
}

test("a successful editor block draws before a slow block and a failed block can retry", async () => {
  const { highlightCode, requests } = fakeHighlighter();
  let slow: Request | undefined;
  await withMarksEditor(
    `Intro\n\n${fence("failed")}\n\n${fence("good")}\n\n${fence("slow")}`,
    async ({ view }) => {
      expect(coloured(view)).toEqual([]);
      const failed = currentRequest(requests, "failed");
      const good = currentRequest(requests, "good");
      slow = currentRequest(requests, "slow");
      const document = view.state.doc.toJSON();
      const failedNode = view.state.doc.child(1);
      failed.answer(undefined);
      good.answer(tokensFor("good"));
      await Promise.resolve();
      expect(coloured(view)).toEqual(["good"]);
      expect(slow.answered).toBe(false);
      expect(view.state.doc.toJSON()).toEqual(document);

      // An unrelated edit revisits the same immutable failed node, not a replacement node.
      view.dispatch(view.state.tr.insertText("!", 1));
      expect(view.state.doc.child(1)).toBe(failedNode);
      const retry = currentRequest(requests, "failed");
      expect(retry).not.toBe(failed);
      retry.answer(tokensFor("failed"));
      await Promise.resolve();
      expect(coloured(view)).toEqual(["failed", "good"]);
      expect(slow.answered).toBe(false);
    },
    { highlightCode }
  );
  expect(slow?.cancelled).toBe(true);
});

test("edits retain mapped colours, cancel old nodes and clear colours on a language change", async () => {
  const { highlightCode, requests } = fakeHighlighter();
  let lastRequest: Request | undefined;
  await withMarksEditor(
    fence("good"),
    async ({ view }) => {
      currentRequest(requests, "good").answer(tokensFor("good"));
      await Promise.resolve();
      const position = codePosition(view);
      view.dispatch(view.state.tr.insertText("!", position + 2));
      expect(coloured(view)).toEqual(["g!ood"]);
      const firstEdit = currentRequest(requests, "g!ood");
      view.dispatch(view.state.tr.insertText("?", position + 3));
      expect(firstEdit.cancelled).toBe(true);
      expect(coloured(view)).toEqual(["g!?ood"]);
      const secondEdit = currentRequest(requests, "g!?ood");
      view.dispatch(view.state.tr.setNodeAttribute(position, "language", "python"));
      expect(secondEdit.cancelled).toBe(true);
      lastRequest = currentRequest(requests, "g!?ood");
      expect(lastRequest.language).toBe("python");
      expect(coloured(view)).toEqual([]);
      firstEdit.answer(tokensFor("obsolete"));
      await Promise.resolve();
      expect(coloured(view)).toEqual([]);
    },
    { highlightCode }
  );
  expect(lastRequest?.cancelled).toBe(true);
});

test("synchronous host cache hits keep the latest edited code coloured and stored as text", async () => {
  const highlightCode: CodeHighlighter = (text, _language, draw) => {
    draw(tokensFor(text));
    return () => {};
  };
  await withMarksEditor(
    fence("good"),
    async ({ view, ydoc }) => {
      await Promise.resolve();
      expect(coloured(view)).toEqual(["good"]);
      const position = codePosition(view);
      view.dispatch(view.state.tr.insertText("!", position + 2));
      view.dispatch(view.state.tr.insertText("?", position + 3));
      await Promise.resolve();
      expect(coloured(view)).toEqual(["g!?ood"]);
      expect(view.state.doc.textContent).toBe("g!?ood");
      expect(ydoc.getXmlFragment("prosemirror").toString()).toContain("g!?ood");

      view.dispatch(view.state.tr.delete(position + 2, position + 4));
      await Promise.resolve();
      expect(coloured(view)).toEqual(["good"]);
      expect(view.state.doc.textContent).toBe("good");
      expect(ydoc.getXmlFragment("prosemirror").toString()).toContain("good");

      view.dispatch(view.state.tr.insertText("new ", position + 1));
      await Promise.resolve();
      expect(coloured(view)).toEqual(["new good"]);
      expect(view.state.doc.textContent).toBe("new good");
      const stored = ydoc.getXmlFragment("prosemirror").toString();
      expect(stored).toContain("new good");
      expect(stored).not.toContain("proof-code-token");
    },
    { highlightCode }
  );
});

test("without a host highlighter the editor leaves code plain", async () => {
  await withMarksEditor(fence("good"), ({ view }) => {
    expect(coloured(view)).toEqual([]);
    expect(view.dom.querySelector("pre code")?.textContent).toBe("good");
  });
});
