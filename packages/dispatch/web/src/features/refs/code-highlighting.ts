import type { CodeHighlighter, CodeToken } from "@legion/proof-editor";
import type { HighlightAnswer, HighlightRequest } from "./code-highlighting.worker";
import { type CodeLanguage, codeLanguage } from "./code-languages";
import { drawnSources } from "./drawn-sources";
import { rememberUpTo, type WorkerJob, WorkerQueue } from "./worker-queue";

const CACHE_LIMIT = 32;
const tokensBySource = new Map<string, readonly CodeToken[]>();

interface HighlightJob extends WorkerJob {
  language: CodeLanguage;
  text: string;
}

const highlighting = new WorkerQueue<
  HighlightJob,
  HighlightAnswer,
  readonly CodeToken[] | undefined
>({
  stopAnAbandonedJob: false,
  answerOf(job, reply) {
    if ("error" in reply) {
      console.error("Showing code without syntax colours, highlighting failed", reply.error);
      return undefined;
    }
    rememberUpTo(tokensBySource, CACHE_LIMIT, job.key, reply.tokens);
    return reply.tokens;
  },
  createWorker() {
    return new Worker(new URL("./code-highlighting.worker.ts", import.meta.url), {
      type: "module",
    });
  },
  limitMs: () => undefined,
  noWorkerFrom(error) {
    console.error("Showing code without syntax colours, the highlighter is unavailable", error);
  },
  post(worker, id, job) {
    worker.postMessage({ id, language: job.language, text: job.text } satisfies HighlightRequest);
  },
  withoutAWorker: () => undefined,
  withoutTheWorker: () => undefined,
});

/** Known languages share pending jobs and successful tokens across editor and reader surfaces. */
export const requestCodeHighlighting: CodeHighlighter = (text, info, draw) => {
  const language = codeLanguage(info);
  if (language === undefined) {
    draw(undefined);
    return () => {};
  }
  const key = `${language}\n${text}`;
  const cached = tokensBySource.get(key);
  if (cached !== undefined) {
    draw(cached);
    return () => {};
  }
  // A later pass can retry even when a previous worker could not start or crashed.
  highlighting.recover();
  return highlighting.wait(key, () => ({ key, language, text }), draw);
};

/** Wrap text leaves, not their authored parents: search marks stay around their words. */
function colorCode(code: HTMLElement, tokens: readonly CodeToken[]): void {
  const walker = code.ownerDocument.createTreeWalker(code, NodeFilter.SHOW_TEXT);
  let node = walker.nextNode() as Text | null;
  let offset = 0;
  let tokenIndex = 0;
  while (node !== null) {
    const next = walker.nextNode() as Text | null;
    const text = node.data;
    const end = offset + text.length;
    while (tokenIndex < tokens.length && tokens[tokenIndex].to <= offset) tokenIndex += 1;
    if (tokenIndex < tokens.length && tokens[tokenIndex].from < end) {
      const fragment = code.ownerDocument.createDocumentFragment();
      let at = 0;
      while (tokenIndex < tokens.length) {
        const token = tokens[tokenIndex];
        if (token.from >= end) break;
        const from = Math.max(at, token.from - offset);
        const to = Math.min(text.length, token.to - offset);
        if (from > at) fragment.append(text.slice(at, from));
        const span = code.ownerDocument.createElement("span");
        span.className = "proof-code-token";
        span.style.cssText = token.style;
        span.textContent = text.slice(from, to);
        fragment.append(span);
        at = to;
        if (token.to > end) break;
        tokenIndex += 1;
      }
      if (at < text.length) fragment.append(text.slice(at));
      node.replaceWith(fragment);
    }
    offset = end;
    node = next;
  }
}

/** Never use this on editable DOM. ProseMirror receives the same tokens as decorations. */
export function drawCodeHighlights(root: HTMLElement): () => void {
  const cancels: (() => void)[] = [];
  for (const code of root.querySelectorAll<HTMLElement>(
    "pre[data-language] > code, code[data-language]"
  )) {
    const source = code.parentElement?.tagName === "PRE" ? code.parentElement : code;
    if (drawnSources.has(source)) continue;
    const language = code.dataset.language ?? source.dataset.language ?? "";
    const text = code.textContent ?? "";
    cancels.push(
      requestCodeHighlighting(text, language, (tokens) => {
        if (
          tokens === undefined ||
          tokens.length === 0 ||
          code.textContent !== text ||
          !root.contains(source)
        )
          return;
        const colored = source.cloneNode(true) as HTMLElement;
        // Proof's block serializer draws pre with one code child; previews draw code alone.
        colorCode(source === code ? colored : (colored.firstElementChild as HTMLElement), tokens);
        drawnSources.set(colored, source);
        source.replaceWith(colored);
      })
    );
  }
  return () => {
    for (const cancel of cancels) cancel();
  };
}

/** Clears page-owned work and successes when a test replaces the worker. */
export function resetCodeHighlighting(): void {
  highlighting.clear();
  highlighting.recover();
  tokensBySource.clear();
}
