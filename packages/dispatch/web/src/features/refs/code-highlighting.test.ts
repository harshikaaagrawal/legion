import { afterEach, beforeEach, expect, test } from "bun:test";
import type { CodeToken } from "@legion/proof-editor";
import { quietConsoleError } from "../../__tests__/act-warnings";
import {
  drawCodeHighlights,
  requestCodeHighlighting,
  resetCodeHighlighting,
} from "./code-highlighting";
import type { HighlightReply, HighlightRequest } from "./code-highlighting.worker";
import { drawnSources } from "./drawn-sources";

/** A worker whose ready handshake and replies the case delivers explicitly. */
class FakeWorker {
  static created: FakeWorker[] = [];
  sent: HighlightRequest[] = [];
  terminated = false;
  private listeners: Record<string, ((event: unknown) => void)[]> = { message: [], error: [] };

  constructor() {
    FakeWorker.created.push(this);
  }

  addEventListener(type: string, listener: (event: unknown) => void): void {
    this.listeners[type]?.push(listener);
  }

  postMessage(request: HighlightRequest): void {
    this.sent.push(request);
  }

  reply(reply: HighlightReply): void {
    if (this.terminated) return;
    for (const listener of this.listeners.message) listener({ data: reply });
  }

  fail(): void {
    for (const listener of this.listeners.error) listener(new Event("error"));
  }

  terminate(): void {
    this.terminated = true;
  }
}

const pageWorker = globalThis.Worker;
beforeEach(() => {
  FakeWorker.created = [];
  globalThis.Worker = FakeWorker as unknown as typeof Worker;
  resetCodeHighlighting();
});
afterEach(() => {
  resetCodeHighlighting();
  globalThis.Worker = pageWorker;
});

function body(...texts: string[]): HTMLElement {
  const root = document.createElement("div");
  for (const text of texts) {
    const pre = document.createElement("pre");
    pre.dataset.language = "js";
    const code = pre.appendChild(document.createElement("code"));
    code.textContent = text;
    root.append(pre);
  }
  return root;
}

const tokensFor = (text: string): CodeToken[] => [
  { from: 0, to: text.length, style: "--code-light:#123456;--code-dark:#abcdef" },
];
const colours = (root: HTMLElement) =>
  Array.from(root.querySelectorAll(".proof-code-token"), (span) => span.textContent);

function succeed(worker: FakeWorker, index: number): void {
  const request = worker.sent[index];
  if (request === undefined) throw new Error(`the worker received no request ${index}`);
  worker.reply({ id: request.id, tokens: tokensFor(request.text) });
}

test("failed reader blocks can retry while a success draws before a slow block finishes", () => {
  quietConsoleError();
  const root = body("failed", "good", "slow");
  let cancel = drawCodeHighlights(root);
  try {
    const worker = FakeWorker.created[0];
    expect(worker.sent).toEqual([]);
    expect(colours(root)).toEqual([]);
    worker.reply({ ready: true });
    worker.reply({ id: worker.sent[0].id, error: "grammar unavailable" });
    succeed(worker, 1);
    expect(colours(root)).toEqual(["good"]);
    expect(worker.sent.map((request) => request.text)).toEqual(["failed", "good", "slow"]);
    const good = root.children[1];

    cancel();
    cancel = drawCodeHighlights(root);
    // The running slow request is shared again, and the failed source queues for a retry.
    succeed(worker, 2);
    succeed(worker, 3);
    expect(colours(root)).toEqual(["failed", "good", "slow"]);
    expect(root.children[1]).toBe(good);
  } finally {
    cancel();
  }
});

test("abandoned streaming bodies release every queued block and keep only the latest snapshot", async () => {
  const held = body("held");
  const stopHeld = drawCodeHighlights(held);
  const worker = FakeWorker.created[0];
  worker.reply({ ready: true });
  let root = body("old-a", "old-b");
  let cancel = drawCodeHighlights(root);
  try {
    for (let frame = 0; frame < 40; frame++) {
      cancel();
      root = body(`frame-${frame}-a`, `frame-${frame}-b`);
      cancel = drawCodeHighlights(root);
      // The queue drops abandoned pending snapshots at its cancellation microtask.
      await Promise.resolve();
    }
    expect(worker.sent.map((request) => request.text)).toEqual(["held"]);
    expect(worker.terminated).toBe(false);
    succeed(worker, 0);
    expect(worker.sent.map((request) => request.text)).toEqual(["held", "frame-39-a"]);
    succeed(worker, 1);
    succeed(worker, 2);
    expect(worker.sent.map((request) => request.text)).toEqual([
      "held",
      "frame-39-a",
      "frame-39-b",
    ]);
    expect(colours(root)).toEqual(["frame-39-a", "frame-39-b"]);
  } finally {
    cancel();
    stopHeld();
  }
});

test("matching aliases share jobs and successes, preserving authored search marks and text", () => {
  const root = body("const x = 1");
  const source = root.firstElementChild as HTMLElement;
  const code = source.firstElementChild as HTMLElement;
  code.innerHTML = 'const <mark data-search-highlight="">x =</mark> 1';
  const stop = drawCodeHighlights(root);
  let editorTokens: readonly CodeToken[] | undefined;
  const cancelEditor = requestCodeHighlighting("const x = 1", "JavaScript", (tokens) => {
    editorTokens = tokens;
  });
  try {
    const worker = FakeWorker.created[0];
    worker.reply({ ready: true });
    expect(worker.sent).toHaveLength(1);
    succeed(worker, 0);
    expect(editorTokens).toEqual(tokensFor("const x = 1"));
    expect(root.textContent).toBe("const x = 1");
    expect(root.querySelector("mark")?.textContent).toBe("x =");
    expect(root.querySelector("mark .proof-code-token")?.textContent).toBe("x =");
    expect(drawnSources.get(root.firstChild as Node)).toBe(source);
    const cached = body("const x = 1");
    const cancelCached = drawCodeHighlights(cached);
    expect(colours(cached)).toEqual(["const x = 1"]);
    expect(worker.sent).toHaveLength(1);
    expect(FakeWorker.created).toHaveLength(1);
    cancelCached();
  } finally {
    stop();
    cancelEditor();
  }
});

test("a worker crash leaves code readable and a later paint creates a replacement", () => {
  quietConsoleError();
  const root = body("retry");
  const stop = drawCodeHighlights(root);
  const first = FakeWorker.created[0];
  first.reply({ ready: true });
  first.fail();
  expect(root.textContent).toBe("retry");
  expect(colours(root)).toEqual([]);
  expect(first.terminated).toBe(true);
  stop();
  const cancelRetry = drawCodeHighlights(root);
  try {
    const replacement = FakeWorker.created[1];
    expect(replacement).toBeDefined();
    replacement.reply({ ready: true });
    succeed(replacement, 0);
    expect(colours(root)).toEqual(["retry"]);
  } finally {
    cancelRetry();
  }
});

test("unknown languages never create a worker and valid plain output is cached", () => {
  const root = body("plain");
  (root.firstElementChild as HTMLElement).dataset.language = "unknown";
  const cancelUnknown = drawCodeHighlights(root);
  expect(FakeWorker.created).toEqual([]);
  expect(root.textContent).toBe("plain");
  cancelUnknown();

  const cancel = requestCodeHighlighting("plain", "js", () => {});
  const worker = FakeWorker.created[0];
  worker.reply({ ready: true });
  worker.reply({ id: worker.sent[0].id, tokens: [] });
  let answer: readonly CodeToken[] | undefined;
  const cancelCached = requestCodeHighlighting("plain", "js", (tokens) => {
    answer = tokens;
  });
  expect(answer).toEqual([]);
  expect(worker.sent).toHaveLength(1);
  cancel();
  cancelCached();
});
