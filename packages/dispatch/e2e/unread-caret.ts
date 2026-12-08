import { createIssue, createProject, getArtifactText } from "./api";
import { connectedDot, documentEditor } from "./editor";
import { settledValue } from "./settled";
import {
  type Browser,
  type BrowserContext,
  type devices,
  expect,
  type Locator,
  type Page,
} from "./test";
import { asUser } from "./users";

// The rows that use this module act in the window between a caret move the browser has made
// and ProseMirror's reading of it.
//
// The browser moves the caret at once on a key such as End or ArrowLeft, and tells ProseMirror
// of the move later, in a `selectionchange` event (prosemirror-view's
// `DOMObserver.onSelectionChange`). A person who types fast, or a page whose main thread is
// busy, acts inside that window. The rows hold the window open the way a slow `selectionchange`
// does: a listener in the window's capture phase stops each `selectionchange` before it reaches
// the document's listeners, and the end of the hold delivers one. The hold stops nothing else:
// every key handler of the editor runs, the browser's own key action runs, and a DOM change still
// reaches ProseMirror's mutation observer.

/** A ProseMirror transaction, as far as these rows read it. */
interface KeptTransaction {
  getMeta(key: string): unknown;
}

/** The editor's ProseMirror view, as far as these rows read it. */
interface KeptView {
  readonly state: { readonly selection: { readonly head: number } };
  dispatch: (transaction: KeptTransaction) => void;
  posAtDOM(node: Node, offset: number): number;
}

/** A transaction another party's act makes the document editor dispatch
 *  (`recordRemoteDispatches`). */
type RemoteDispatch = "caret redraw" | "remote change";

// What these rows keep on the page's window.
declare global {
  interface Window {
    /** The document editor's `EditorView` (`keepDocumentView`). */
    __unreadCaretView?: KeptView;
    /** The listener that holds `selectionchange` back (`holdSelectionReads`). */
    __unreadCaretHold?: (event: Event) => void;
    /** What the editor dispatched for another party's act (`recordRemoteDispatches`). */
    __unreadCaretDispatches?: RemoteDispatch[];
  }
}

/** Three paragraphs, the document each run opens fresh. */
const THREE_PARAGRAPHS = ["abcdef", "abcdef", "abcdef"];

/** Opens a fresh document holding `THREE_PARAGRAPHS` and answers its issue key and artifact. */
export async function freshDocument(): Promise<{ key: string; artifactId: string }> {
  await createProject({ key: "CORE", name: "Core" });
  const issue = await createIssue({
    project: "CORE",
    spec: `${THREE_PARAGRAPHS.join("\n\n")}\n`,
    title: "A caret moved before the editor read it",
  });
  return { artifactId: issue.primary_artifact_id, key: issue.key };
}

/** A page Playwright makes for a phone or a tablet: the device's descriptor, and the
 *  `navigator.vendor` the device's browser reports, where Chromium's emulation of the descriptor,
 *  which sets the user agent alone, reports another. */
interface DevicePage {
  descriptor: (typeof devices)[string];
  vendor?: string;
}

/** Signs `login` in, in a context of its own, opens the document of `key` and waits until its
 *  editor is connected and draws the three paragraphs. With `device`, the context emulates the
 *  device's descriptor in the engine the project runs, and the page reports the device's vendor
 *  from before its first script runs. */
export async function openAs(
  browser: Browser,
  login: string,
  key: string,
  device?: DevicePage
): Promise<{ context: BrowserContext; page: Page }> {
  let context: BrowserContext;
  if (device === undefined) {
    context = await asUser(browser, login);
  } else {
    // A context takes the descriptor's emulation; the engine is the one the project launched.
    const { defaultBrowserType: _engine, ...emulation } = device.descriptor;
    context = await asUser(browser, login, emulation);
    if (device.vendor !== undefined) {
      await context.addInitScript((reported) => {
        Object.defineProperty(Navigator.prototype, "vendor", { get: () => reported });
      }, device.vendor);
    }
  }
  const page = await context.newPage();
  await page.goto(`/issues/${key}/spec`);
  await expect(connectedDot(page)).toHaveText("connected");
  await expect(paragraph(page, 2)).toBeVisible();
  return { context, page };
}

/** Paragraph `number` of the page's document editor, from 1. */
export function paragraph(page: Page, number: number): Locator {
  return documentEditor(page)
    .locator("p")
    .nth(number - 1);
}

/** The document's stored text, one entry per paragraph (an empty paragraph is an empty entry). */
async function storedParagraphs(artifactId: string): Promise<string[]> {
  const { markdown } = await getArtifactText(artifactId);
  return markdown.replace(/\n$/, "").split("\n\n");
}

/** The text a caret can enter in each paragraph the page's document editor draws: another
 *  reader's caret label is not counted. */
export function shownParagraphs(page: Page): Promise<string[]> {
  return documentEditor(page)
    .locator("p")
    .evaluateAll((elements) =>
      elements.map((element) => {
        let text = "";
        const walker = document.createTreeWalker(element, NodeFilter.SHOW_TEXT);
        for (let node = walker.nextNode(); node !== null; node = walker.nextNode()) {
          if (node.parentElement?.isContentEditable === true) text += node.textContent ?? "";
        }
        return text;
      })
    );
}

/** Waits until the server stores what the page's editor shows, then asserts that the stored text
 *  is `expected`. The editor saves an edit a moment after it makes it; reading the stored text
 *  only once it equals the editor's own leaves no wait that a slower save outlasts. */
export async function expectStored(
  page: Page,
  artifactId: string,
  expected: readonly string[]
): Promise<void> {
  const shown = await settledValue("the editor's paragraphs", () => shownParagraphs(page));
  await expect.poll(() => storedParagraphs(artifactId)).toEqual(shown);
  expect(shown, "the stored text").toEqual(expected);
}

/**
 * Keeps the document editor's ProseMirror `EditorView` on the page's window, for the read of
 * ProseMirror's selection, which the page shows nowhere while it differs from the browser's.
 * The page leaves the view one way open: the `selectionchange` listener that prosemirror-view's
 * `DOMObserver` binds to itself (`DOMObserver.connectSelection`). Chromium's DevTools protocol
 * reads that listener's bound `this`, the observer, whose `view` is the editor's. The rows that
 * read it run in Chromium alone.
 */
export async function keepDocumentView(page: Page): Promise<void> {
  const cdp = await page.context().newCDPSession(page);
  try {
    // A remote object of a named group: `DOMDebugger.getEventListeners` gives each listener's
    // functions only for an object that belongs to one.
    const { result } = await cdp.send("Runtime.evaluate", {
      expression: "document",
      objectGroup: "unread-caret",
    });
    if (result.objectId === undefined) throw new Error("the page answered no document object");
    const { listeners } = await cdp.send("DOMDebugger.getEventListeners", {
      objectId: result.objectId,
    });
    for (const { originalHandler, type } of listeners) {
      if (type !== "selectionchange" || originalHandler?.objectId === undefined) continue;
      const { internalProperties } = await cdp.send("Runtime.getProperties", {
        objectId: originalHandler.objectId,
        ownProperties: true,
      });
      const bound = internalProperties?.find(({ name }) => name === "[[BoundThis]]")?.value;
      if (bound?.objectId === undefined) continue;
      const { result: kept } = await cdp.send("Runtime.callFunctionOn", {
        functionDeclaration: `function () {
          const editor = document.querySelector('[role="textbox"][aria-label="Document editor"]');
          if (editor === null || this.view === undefined || this.view.dom !== editor) return false;
          window.__unreadCaretView = this.view;
          return true;
        }`,
        objectId: bound.objectId,
        returnByValue: true,
      });
      if (kept.value === true) return;
    }
    throw new Error("no selectionchange listener of the page is the document editor's");
  } finally {
    await cdp.detach();
  }
}

/** Starts holding back every `selectionchange` from the document's listeners. */
export function holdSelectionReads(page: Page): Promise<void> {
  return page.evaluate(() => {
    const hold = (event: Event) => event.stopImmediatePropagation();
    window.addEventListener("selectionchange", hold, { capture: true });
    window.__unreadCaretHold = hold;
  });
}

/** Ends the hold and delivers the `selectionchange` it held back, as a slow one arrives. */
export function endSelectionHold(page: Page): Promise<void> {
  return page.evaluate(() => {
    const hold = window.__unreadCaretHold;
    if (hold === undefined) throw new Error("no selectionchange is held");
    window.removeEventListener("selectionchange", hold, { capture: true });
    window.__unreadCaretHold = undefined;
    document.dispatchEvent(new Event("selectionchange"));
  });
}

/**
 * Starts recording, in order, the two kinds of transaction another party's act makes the
 * document editor dispatch: a caret redraw, which carries the meta of y-prosemirror's cursor
 * plugin (its key, `yjs-cursor$`) and which that plugin dispatches for each awareness change
 * (`awarenessListener`), and a remote change, which carries its sync plugin's meta (`y-sync$`)
 * with `isChangeOrigin` (`_typeChanged`). The record wraps the kept view's `dispatch`, the
 * function y-prosemirror calls.
 */
export function recordRemoteDispatches(page: Page): Promise<void> {
  return page.evaluate(() => {
    const view = window.__unreadCaretView;
    if (view === undefined) throw new Error("the document editor's view is not kept");
    const record: RemoteDispatch[] = [];
    window.__unreadCaretDispatches = record;
    const dispatch = view.dispatch;
    view.dispatch = (transaction) => {
      if (transaction.getMeta("yjs-cursor$") !== undefined) record.push("caret redraw");
      const sync = transaction.getMeta("y-sync$");
      if (typeof sync === "object" && sync !== null && "isChangeOrigin" in sync) {
        if (sync.isChangeOrigin === true) record.push("remote change");
      }
      dispatch(transaction);
    };
  });
}

/** What the document editor dispatched, in order, since `recordRemoteDispatches`. */
export function remoteDispatches(page: Page): Promise<RemoteDispatch[]> {
  return page.evaluate(() => {
    const record = window.__unreadCaretDispatches;
    if (record === undefined) throw new Error("no dispatches are recorded");
    return [...record];
  });
}

/** Where the carets stand in an element of the document editor: the browser's and
 *  ProseMirror's (`readCarets`). */
export interface Carets {
  browser: number | null;
  proseMirror: number;
}

/** Where the carets stand in `target`, an element of the document editor, as the number of
 *  characters a caret can enter before each: null for the browser's where its selection is not
 *  a caret in that element, and ProseMirror's read against the element's start, so a selection
 *  outside the element reads as an offset outside 0 to its length. */
export function readCarets(target: Locator): Promise<Carets> {
  return target.evaluate((element) => {
    const view = window.__unreadCaretView;
    if (view === undefined) throw new Error("the document editor's view is not kept");
    const selection = window.getSelection();
    const focus = selection?.focusNode ?? null;
    let browser: number | null = null;
    if (selection?.isCollapsed === true && focus !== null && element.contains(focus)) {
      const point = document.createRange();
      point.setStart(focus, selection.focusOffset);
      browser = 0;
      const walker = document.createTreeWalker(element, NodeFilter.SHOW_TEXT);
      for (let text = walker.nextNode(); text !== null; text = walker.nextNode()) {
        if (text.parentElement?.isContentEditable !== true) continue;
        if (text === focus) {
          browser += selection.focusOffset;
          break;
        }
        if (point.comparePoint(text, text.textContent?.length ?? 0) > 0) break;
        browser += text.textContent?.length ?? 0;
      }
    }
    return { browser, proseMirror: view.state.selection.head - view.posAtDOM(element, 0) };
  });
}

/** Where the caret label named `name` stands in paragraph `number` of `page`, as `readCarets`
 *  counts, or null where the paragraph draws none. */
export function labelAt(page: Page, number: number, name: string): Promise<number | null> {
  return paragraph(page, number).evaluate((element, name) => {
    const label = Array.from(element.querySelectorAll(".proof-collab-cursor__label")).find(
      (candidate) => candidate.textContent === name
    );
    const caret = label?.closest(".ProseMirror-yjs-cursor");
    if (caret == null) return null;
    let count = 0;
    const walker = document.createTreeWalker(element, NodeFilter.SHOW_TEXT);
    for (let text = walker.nextNode(); text !== null; text = walker.nextNode()) {
      if (text.parentElement?.isContentEditable !== true) continue;
      if (caret.compareDocumentPosition(text) & Node.DOCUMENT_POSITION_FOLLOWING) break;
      count += text.textContent?.length ?? 0;
    }
    return count;
  }, name);
}
