import { expect, test } from "bun:test";

import { type ManifestChunk, routeChunkRule } from "../../web/scripts/today-chunks";
import type { RouteEntry } from "../../web/src/route-data";

// Rule (5) of web/scripts/today-chunks.ts, which CI's step "Check Dispatch chunk rules" runs on
// the build: each route of ROUTES loads as its entry says, judged from the HTML entry chunk, the
// one the first load runs. A lazy route's module is in a chunk that the HTML entry chunk reaches
// only through a dynamic import, a chunk of its own or one it shares, so the first load does not
// download its page; an eager route's module is no dynamic entry and is in a chunk that the HTML
// entry chunk imports statically, so its page is there at the first load.
// The rows hand the rule small manifests of the shape `readManifest` parses and, for each key of
// the manifest, the modules of its chunk below the repository's root, as `readChunk` lists them,
// written by hand, so each break is held without a build.

/** A chunk of the parsed manifest: no import, and no entry, unless `fields` gives one. */
function chunk(file: string, fields: Partial<ManifestChunk> = {}): ManifestChunk {
  return {
    dynamicImports: [],
    file,
    imports: [],
    isDynamicEntry: false,
    isEntry: false,
    src: null,
    ...fields,
  };
}

/** The reader of each chunk's modules by its manifest key, from a list given for every key of the
 *  manifest: a key the row gives no list for fails the row. */
function modulesFrom(modules: Readonly<Record<string, readonly string[]>>) {
  return (key: string): readonly string[] => {
    const listed = modules[key];
    if (listed === undefined) {
      throw new Error(`the rule read the modules of ${key}, which the row gives no list for`);
    }
    return listed;
  };
}

/** Holds that the rule broke, and that each break names the route `id`, as a word of its own
 *  rather than inside a module's path, and so names no other route. */
function expectBreaksOf(result: { readonly breaks: readonly string[] }, id: string): void {
  expect(result.breaks.length, `the rule gives no break for the route ${id}`).toBeGreaterThan(0);
  const naming = new RegExp(`(?<![\\w/.-])${id}(?![\\w/.-])`);
  expect(
    result.breaks.filter((line) => !naming.test(line)),
    `the breaks that do not name the route ${id}`
  ).toEqual([]);
}

const ANSWERS: RouteEntry = {
  id: "answers",
  paths: ["/answers"],
  module: "features/answers/AnswersPage.tsx",
  component: "AnswersPage",
  load: "lazy",
};
const INBOX: RouteEntry = {
  id: "inbox",
  paths: ["/", "/credentials/*"],
  module: "inbox-page.tsx",
  component: "InboxPage",
  load: "eager",
};
const ISSUE: RouteEntry = {
  id: "issue",
  paths: ["/issues/:key/*"],
  module: "features/issue-page/IssuePage.tsx",
  component: "IssuePage",
  load: "lazy",
};

const ANSWERS_SRC = "src/features/answers/AnswersPage.tsx";
const INBOX_SRC = "src/inbox-page.tsx";
const ISSUE_SRC = "src/features/issue-page/IssuePage.tsx";
const MAIN_SOURCE = "packages/dispatch/web/src/main.tsx";
const ANSWERS_SOURCE = "packages/dispatch/web/src/features/answers/AnswersPage.tsx";
const INBOX_SOURCE = "packages/dispatch/web/src/inbox-page.tsx";
const ISSUE_SOURCE = "packages/dispatch/web/src/features/issue-page/IssuePage.tsx";

const ANSWERS_LINE =
  "rule (5): route answers lazy src/features/answers/AnswersPage.tsx in assets/AnswersPage-c3.js";

/** The entry chunk, which imports the Answers page dynamically and `imports` statically. */
const entryChunk = (imports: string[] = []) =>
  chunk("assets/index-a1.js", {
    dynamicImports: [ANSWERS_SRC],
    imports,
    isEntry: true,
    src: "index.html",
  });

/** The Answers page's own chunk, a dynamic entry. */
const answersChunk = () =>
  chunk("assets/AnswersPage-c3.js", { isDynamicEntry: true, src: ANSWERS_SRC });

test("C1: a manifest in which every lazy route's module is in a chunk that the entry chunk reaches only through a dynamic import (one of them a shared chunk with no `src` key of its own, as the issue page's is) and every eager route's module is in a chunk of the entry's static closure gives no break and one line for each route, each naming its chunk", () => {
  // The Answers page in a dynamic entry of its own, and the Issue page's code in a shared chunk
  // with no src, as the build makes it when another chunk imports the page's modules too: the
  // entry chunk reaches both through a dynamic import, and holds the Inbox page itself.
  const manifest = new Map([
    [
      "index.html",
      chunk("assets/index-a1.js", {
        dynamicImports: [ANSWERS_SRC, "_IssuePage-f6.js"],
        isEntry: true,
        src: "index.html",
      }),
    ],
    [ANSWERS_SRC, answersChunk()],
    ["_IssuePage-f6.js", chunk("assets/IssuePage-f6.js", { isDynamicEntry: false, src: null })],
  ]);
  const result = routeChunkRule(
    manifest,
    [ANSWERS, INBOX, ISSUE],
    modulesFrom({
      [ANSWERS_SRC]: [ANSWERS_SOURCE],
      "_IssuePage-f6.js": [ISSUE_SOURCE],
      "index.html": [MAIN_SOURCE, INBOX_SOURCE],
    })
  );
  expect(result.breaks).toEqual([]);
  expect([...result.lines].sort()).toEqual([
    ANSWERS_LINE,
    "rule (5): route inbox eager src/inbox-page.tsx in assets/index-a1.js",
    "rule (5): route issue lazy src/features/issue-page/IssuePage.tsx in assets/IssuePage-f6.js",
  ]);
});

test("C2: a lazy route whose module is in a chunk of the entry's static closure breaks, naming the route, and so does a lazy route whose module is in no chunk the entry reaches", () => {
  // The Answers page bundled into the entry chunk, as a static import of it makes it.
  const bundledManifest = new Map([
    ["index.html", chunk("assets/index-a1.js", { isEntry: true, src: "index.html" })],
  ]);
  const bundled = routeChunkRule(
    bundledManifest,
    [ANSWERS, INBOX],
    modulesFrom({ "index.html": [MAIN_SOURCE, ANSWERS_SOURCE, INBOX_SOURCE] })
  );
  expectBreaksOf(bundled, "answers");
  expect(bundled.lines).toEqual([
    "rule (5): route inbox eager src/inbox-page.tsx in assets/index-a1.js",
  ]);

  // The Issue page's own chunk is a dynamic entry of the manifest, but no chunk the entry chunk
  // reaches imports it, so no load of the app downloads the page.
  const unreachedManifest = new Map([
    ["index.html", entryChunk()],
    [ANSWERS_SRC, answersChunk()],
    [ISSUE_SRC, chunk("assets/IssuePage-f6.js", { isDynamicEntry: true, src: ISSUE_SRC })],
  ]);
  const unreached = routeChunkRule(
    unreachedManifest,
    [ANSWERS, INBOX, ISSUE],
    modulesFrom({
      [ANSWERS_SRC]: [ANSWERS_SOURCE],
      [ISSUE_SRC]: [ISSUE_SOURCE],
      "index.html": [MAIN_SOURCE, INBOX_SOURCE],
    })
  );
  expectBreaksOf(unreached, "issue");
  expect(unreached.lines).toEqual([
    ANSWERS_LINE,
    "rule (5): route inbox eager src/inbox-page.tsx in assets/index-a1.js",
  ]);
});

test("C3: an eager route whose module is a dynamic entry breaks, naming the route", () => {
  // The Inbox page's chunk is a dynamic entry that the entry chunk also imports statically, so
  // only the dynamic entry breaks the rule: the module is still in the entry's static chunks.
  const manifest = new Map([
    ["index.html", entryChunk([INBOX_SRC])],
    [ANSWERS_SRC, answersChunk()],
    [INBOX_SRC, chunk("assets/inbox-page-d4.js", { isDynamicEntry: true, src: INBOX_SRC })],
  ]);
  const result = routeChunkRule(
    manifest,
    [ANSWERS, INBOX],
    modulesFrom({
      [ANSWERS_SRC]: [ANSWERS_SOURCE],
      [INBOX_SRC]: [INBOX_SOURCE],
      "index.html": [MAIN_SOURCE],
    })
  );
  expectBreaksOf(result, "inbox");
  expect(result.lines).toEqual([ANSWERS_LINE]);
});

test("C4: an eager route whose module is only in a chunk the entry imports dynamically breaks, naming the route", () => {
  const manifest = new Map([
    ["index.html", entryChunk()],
    [ANSWERS_SRC, answersChunk()],
  ]);
  const result = routeChunkRule(
    manifest,
    [ANSWERS, INBOX],
    modulesFrom({
      [ANSWERS_SRC]: [ANSWERS_SOURCE, INBOX_SOURCE],
      "index.html": [MAIN_SOURCE],
    })
  );
  expectBreaksOf(result, "inbox");
  expect(result.lines).toEqual([ANSWERS_LINE]);
});

test("C5: an eager route whose module is in a chunk two static imports below the entry gives no break", () => {
  const manifest = new Map([
    ["index.html", entryChunk(["_vendor-b2.js"])],
    ["_vendor-b2.js", chunk("assets/vendor-b2.js", { imports: ["_shell-e5.js"] })],
    ["_shell-e5.js", chunk("assets/shell-e5.js")],
    [ANSWERS_SRC, answersChunk()],
  ]);
  const result = routeChunkRule(
    manifest,
    [ANSWERS, INBOX],
    modulesFrom({
      [ANSWERS_SRC]: [ANSWERS_SOURCE],
      "_shell-e5.js": [INBOX_SOURCE],
      "_vendor-b2.js": ["packages/dispatch/web/src/lib/vendor.ts"],
      "index.html": [MAIN_SOURCE],
    })
  );
  expect(result.breaks).toEqual([]);
  expect([...result.lines].sort()).toEqual([
    ANSWERS_LINE,
    "rule (5): route inbox eager src/inbox-page.tsx in assets/shell-e5.js",
  ]);
});

test("C6: an empty route list breaks: a rule that reads no route fails", () => {
  const manifest = new Map([
    ["index.html", entryChunk()],
    [ANSWERS_SRC, answersChunk()],
  ]);
  const result = routeChunkRule(
    manifest,
    [],
    modulesFrom({
      [ANSWERS_SRC]: [ANSWERS_SOURCE],
      "index.html": [MAIN_SOURCE, INBOX_SOURCE],
    })
  );
  expect(result.breaks.length, "the rule gives no break for an empty route list").toBeGreaterThan(
    0
  );
  expect(result.lines).toEqual([]);
});

test("C7: a second entry chunk, such as the RUM SDK's, counts for no route: an eager route whose module only it imports statically breaks, naming the route, and a lazy route's module in its static closure gives no break", () => {
  const rumSrc = "src/lib/dispatch-rum-sdk.ts";
  const manifest = new Map([
    ["index.html", entryChunk()],
    [ANSWERS_SRC, answersChunk()],
    [
      rumSrc,
      chunk("assets/dispatch-rum-sdk-d4.js", {
        imports: ["_shared-f6.js"],
        isEntry: true,
        src: rumSrc,
      }),
    ],
    ["_shared-f6.js", chunk("assets/shared-f6.js")],
  ]);
  const result = routeChunkRule(
    manifest,
    [ANSWERS, INBOX],
    modulesFrom({
      [ANSWERS_SRC]: [ANSWERS_SOURCE],
      [rumSrc]: ["packages/dispatch/web/src/lib/dispatch-rum-sdk.ts"],
      "_shared-f6.js": [INBOX_SOURCE, ANSWERS_SOURCE],
      "index.html": [MAIN_SOURCE],
    })
  );
  expectBreaksOf(result, "inbox");
  expect(result.lines).toEqual([ANSWERS_LINE]);
});
