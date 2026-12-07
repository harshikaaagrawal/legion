import { expect, test } from "bun:test";

import { artifactVersionPath } from "../../api/client";
import { AGENT_WORKSPACE_PATH } from "../../app-route-paths";
import { agentsAddress } from "../agents/agent-search";
import {
  buildAgentLivePath,
  buildIssuePath,
  buildProjectPath,
  issueTabForRoute,
  parseAgentLivePath,
  parseIssuePath,
  parseProjectPath,
  routeFillsViewport,
  routeHasMargin,
  routeIsInbox,
  routeProjectOf,
} from "./page-routes";
import type { DispatchReferenceRoute, PagedReferenceRoute } from "./routes";
import {
  buildDispatchReference,
  buildMachinePath,
  buildReferencePath,
  documentItemPath,
  documentRoute,
  itemRoute,
  nodeRouteFromHref,
  parseAgentArtifactPath,
  parseDispatchReference,
  parseMachinePath,
  parseNodeReference,
  pictureReference,
  referenceHref,
  referenceRouteFromHref,
  shortForm,
} from "./routes";
import { referenceTargetKind } from "./target-id";

function browserPath(path: string): string {
  const url = new URL(path, "https://dispatch.test/");
  return `${url.pathname}${url.search}`;
}

/** `route` as a reference that opens a page of this dashboard, which every reference read back
 *  below is: the builder takes no person (`PagedReferenceRoute`), so the kind is ruled out once
 *  here rather than at each path a test checks. */
function paged(route: DispatchReferenceRoute): PagedReferenceRoute {
  if (route.kind === "person") {
    throw new Error(`${buildDispatchReference(route)} opens no page`);
  }
  return route;
}

test("the live workspace address round-trips both sessions and encodes each id", () => {
  const route = { left: "omp:a+b", right: "claude:b+c" };
  const path = buildAgentLivePath(route);
  expect(path).toBe("/agents/omp%3Aa%2Bb/live?beside=claude%3Ab%2Bc");
  const url = new URL(path, "https://dispatch.test");
  expect(parseAgentLivePath(url.pathname, url.search)).toEqual(route);
  expect(parseAgentLivePath(AGENT_WORKSPACE_PATH)).toEqual({ left: null, right: null });
  expect(routeFillsViewport(AGENT_WORKSPACE_PATH)).toBe(true);
  expect(routeFillsViewport("/agents")).toBe(false);
});

test("the live workspace ignores invalid, repeated, and duplicate beside sessions", () => {
  for (const search of [
    "?beside=",
    "?beside=a%2Fb",
    "?beside=planner",
    "?beside=a&beside=b",
    "?beside=a+b",
  ]) {
    expect(parseAgentLivePath("/agents/planner/live", search)).toEqual({
      left: "planner",
      right: null,
    });
  }
  expect(buildAgentLivePath({ left: "planner", right: "planner" })).toBe("/agents/planner/live");
  expect(parseAgentLivePath("/agents/planner/artifacts/a", "?beside=reviewer")).toBeUndefined();
});

test("an invalid left session stays a live address with no valid pane assignment", () => {
  for (const invalid of ["bad%20id", "bad%2Fid", "bad%00id"]) {
    const path = `/agents/${invalid}/live`;
    expect(routeFillsViewport(path)).toBe(true);
    expect(parseAgentLivePath(path, "?beside=reviewer")).toEqual({
      invalid: expect.any(String),
      left: null,
      right: null,
    });
  }
});

test("artifact references normalize to the plural browser route", () => {
  const route = parseDispatchReference("dispatch://CORE-1/artifact/design@v3");

  expect(route).toEqual({ key: "CORE-1", kind: "artifact", slug: "design", version: 3 });
  if (route?.kind !== "artifact") {
    throw new Error("artifact reference did not parse as an artifact route");
  }
  expect(buildIssuePath(route)).toBe(browserPath("issues/CORE-1/artifacts/design?v=3"));
});

// The target bound holds text alone: a long-named document's reference is no citation in text,
// but the graph returns it as a node's own reference, and the dashboard opens and previews that
// node by it, a block of it too.
test("a long-named document's own reference is its node, though text past the bound cites nothing", () => {
  const slug = "a".repeat(2683);
  const document = `dispatch://CORE-1/artifact/${slug}`;
  expect(parseDispatchReference(document)).toBeUndefined();
  expect(parseNodeReference(document)).toEqual({ key: "CORE-1", kind: "artifact", slug });
  expect(parseNodeReference(`${document}#b-p1`)).toEqual({
    block: { id: "p1" },
    key: "CORE-1",
    kind: "artifact",
    slug,
  });
  // A search hit or a copied-from link the server returned is read the same way, its page too.
  const origins = ["https://dispatch.test"];
  const page = `/issues/CORE-1/artifacts/${slug}`;
  expect(referenceRouteFromHref(page, origins)).toBeUndefined();
  expect(nodeRouteFromHref(page, origins)).toEqual({ key: "CORE-1", kind: "artifact", slug });
  expect(nodeRouteFromHref(`${page}#b-p1`, origins)).toEqual({
    block: { id: "p1" },
    key: "CORE-1",
    kind: "artifact",
    slug,
  });
  expect(nodeRouteFromHref(document, origins)).toEqual({ key: "CORE-1", kind: "artifact", slug });
});

// A block id past the 256 bytes the graph keys a block by, counted in UTF-8 bytes (`é` is two),
// is cited by no text: the reference names nothing and its page is the document. The server's
// own reference to such a block, and its page, still name the block.
test("a block id past the bound is no citation in text, but the server's reference reads it", () => {
  const origins = ["https://dispatch.test"];
  const atBound = "é".repeat(128);
  for (const [id, cited] of [
    [atBound, true],
    [`${atBound}a`, false],
    [`${"a".repeat(3200)}é`, false],
  ] as const) {
    const block = { block: { id }, key: "CORE-1", kind: "spec" as const };
    const reference = buildDispatchReference(block);
    const page = buildReferencePath(block);
    expect(parseDispatchReference(reference)).toEqual(cited ? block : undefined);
    expect(referenceRouteFromHref(page, origins)).toEqual(
      cited ? block : { key: "CORE-1", kind: "spec" }
    );
    expect(parseNodeReference(reference)).toEqual(block);
    expect(parseNodeReference(`${reference}@v2`)).toEqual({ ...block, block: { id, pin: "2" } });
    expect(nodeRouteFromHref(page, origins)).toEqual(block);
  }
});

test("dispatch references reject plural artifact paths", () => {
  expect(parseDispatchReference("dispatch://CORE-1/artifacts/design")).toBeUndefined();
});

test("a route's project is a project path's key or the prefix of an issue path's key", () => {
  expect(routeProjectOf("/projects/CORE/issues")).toBe("CORE");
  expect(routeProjectOf("/projects/OPS2")).toBe("OPS2");
  expect(routeProjectOf("/issues/CORE-12/spec")).toBe("CORE");
  expect(routeProjectOf("/issues/AB9-3")).toBe("AB9");
  expect(routeProjectOf("/agents")).toBeUndefined();
  expect(routeProjectOf("/")).toBeUndefined();
});

test("an item's document path names the document it belongs to, never the issue's spec by default", () => {
  const primary = {
    issue_key: "CORE-1",
    kind: "doc" as const,
    primary: true,
    project: "CORE",
    session_id: null,
    slug: "spec",
  };
  const secondary = { ...primary, primary: false, slug: "expert-message-v4-md" };
  const projectDocument = { ...primary, issue_key: null, primary: false, slug: "handbook-md" };

  expect(documentItemPath(primary, { id: "c1", kind: "comment" })).toBe(
    "/issues/CORE-1/spec?comment=c1"
  );
  expect(documentItemPath(secondary, { id: "c2", kind: "comment" })).toBe(
    "/issues/CORE-1/artifacts/expert-message-v4-md?comment=c2"
  );
  expect(documentItemPath(secondary, { id: "a1", kind: "ask" })).toBe(
    "/issues/CORE-1/artifacts/expert-message-v4-md?ask=a1"
  );
  // A typed ask block is reached by its block fragment, which is how a decision block focuses.
  expect(documentItemPath(secondary, { blockID: "ship-it", id: "a1", kind: "ask" })).toBe(
    "/issues/CORE-1/artifacts/expert-message-v4-md#b-ship-it"
  );
  expect(documentItemPath(projectDocument, { id: "c3", kind: "comment" })).toBe(
    "/projects/CORE/documents/handbook-md?comment=c3"
  );
});

test("every block link writes its id as encodeBlockId does, so `_` is %5F", () => {
  const notes = {
    issue_key: "CORE-1",
    kind: "doc" as const,
    primary: false,
    project: "CORE",
    session_id: null,
    slug: "notes-md",
  };
  expect(documentItemPath(notes, { blockID: "ship_it", id: "a1", kind: "ask" })).toBe(
    "/issues/CORE-1/artifacts/notes-md#b-ship%5Fit"
  );
  const block = { block: { id: "ship_it" }, key: "CORE-1", kind: "spec" as const };
  expect(buildDispatchReference(block)).toBe("dispatch://CORE-1/spec#b-ship%5Fit");
  expect(buildReferencePath(block)).toBe("/issues/CORE-1/spec#b-ship%5Fit");
  // Read back with any percent-encoding, the reference and the page name the same block.
  expect(parseDispatchReference("dispatch://CORE-1/spec#b-ship_it")).toEqual(block);
  expect(
    referenceRouteFromHref("/issues/CORE-1/spec#b-ship%5Fit", ["https://dispatch.test"])
  ).toEqual(block);
});

test("a pinned block reference round-trips with its pin, and opens the version it pins", () => {
  const pinned = parseDispatchReference("dispatch://CORE-1/artifact/notes-md#b-ship%5Fit@v2");
  expect(pinned).toEqual({
    block: { id: "ship_it", pin: "2" },
    key: "CORE-1",
    kind: "artifact",
    slug: "notes-md",
  });
  if (pinned === undefined) throw new Error("the pinned reference did not parse");
  expect(buildDispatchReference(pinned)).toBe("dispatch://CORE-1/artifact/notes-md#b-ship%5Fit@v2");
  expect(referenceTargetKind(pinned)).toBe("block");
  expect(shortForm(pinned)).toBe("CORE-1 notes-md block v2");
  // A version's stored text holds no block ids, so a pinned block opens the version itself.
  expect(buildReferencePath(paged(pinned))).toBe("/issues/CORE-1/artifacts/notes-md?v=2");

  const document = parseDispatchReference("dispatch://CORE/artifact/handbook-md#b-p1@v7");
  if (document === undefined) throw new Error("the pinned project reference did not parse");
  expect(buildDispatchReference(document)).toBe("dispatch://CORE/artifact/handbook-md#b-p1@v7");
  expect(buildReferencePath(paged(document))).toBe(
    "/projects/CORE/documents/handbook-md?version=7"
  );

  // A spec keeps its versions under its own slug: with it, the version; without it, the live spec
  // at the block.
  const spec = parseDispatchReference("dispatch://CORE-1/spec#b-p1@v3");
  if (spec === undefined) throw new Error("the pinned spec reference did not parse");
  expect(buildDispatchReference(spec)).toBe("dispatch://CORE-1/spec#b-p1@v3");
  expect(buildReferencePath(paged(spec), "core-1-md")).toBe(
    "/issues/CORE-1/artifacts/core-1-md?v=3"
  );
  expect(buildReferencePath(paged(spec))).toBe("/issues/CORE-1/spec#b-p1");

  // Unpinned, a block opens the live document at the block.
  const live = parseDispatchReference("dispatch://CORE-1/spec#b-p1");
  if (live === undefined) throw new Error("the block reference did not parse");
  expect(buildReferencePath(paged(live), "core-1-md")).toBe("/issues/CORE-1/spec#b-p1");
  expect(referenceTargetKind(live)).toBe("block");
});

test("a pin past what a number holds exactly is written back digit for digit, as the server reads it", () => {
  // 2^63 - 1, the largest pin the server's Go `int` holds; as a number it would print 2^63.
  const reference = "dispatch://CORE-1/spec#b-p1@v9223372036854775807";
  const pinned = parseDispatchReference(reference);
  if (pinned === undefined) throw new Error("the largest pin did not parse");
  expect(buildDispatchReference(pinned)).toBe(reference);
  expect(shortForm(pinned)).toBe("CORE-1 spec block v9223372036854775807");
  expect(buildReferencePath(paged(pinned), "core-1-md")).toBe(
    "/issues/CORE-1/artifacts/core-1-md?v=9223372036854775807"
  );
  const document = parseDispatchReference(
    "dispatch://CORE/artifact/handbook-md#b-p1@v9223372036854775807"
  );
  if (document === undefined) throw new Error("the largest project pin did not parse");
  expect(buildReferencePath(paged(document))).toBe(
    "/projects/CORE/documents/handbook-md?version=9223372036854775807"
  );
  // One more names nothing, nor does a pin a number would print as `1e+21`.
  expect(
    parseDispatchReference("dispatch://CORE-1/spec#b-p1@v9223372036854775808")
  ).toBeUndefined();
  expect(
    parseDispatchReference("dispatch://CORE-1/spec#b-p1@v1000000000000000000000")
  ).toBeUndefined();
});

test("a block names nothing on a versioned document, an issue or a malformed pin", () => {
  for (const reference of [
    "dispatch://CORE-1/artifact/notes-md@v2#b-p1",
    "dispatch://CORE/artifact/handbook-md@v2/ask/a1#b-p1",
    "dispatch://CORE-1#b-p1",
    "dispatch://CORE-1/spec#b-p1@v",
    "dispatch://CORE-1/spec#b-p1@v0",
    "dispatch://CORE-1/spec#b-p1@v01",
    "dispatch://CORE-1/spec#b-a@b",
    "dispatch://CORE-1/spec#b-",
  ]) {
    expect(parseDispatchReference(reference)).toBeUndefined();
  }
  // A page's raw `@` is no pin, and a version page or an item page is the page whatever its
  // fragment.
  const origins = ["https://dispatch.test"];
  expect(referenceRouteFromHref("/issues/CORE-1/spec#b-p1@v2", origins)).toEqual({
    key: "CORE-1",
    kind: "spec",
  });
  expect(referenceRouteFromHref("/issues/CORE-1/artifacts/notes-md?v=2#b-p1", origins)).toEqual({
    key: "CORE-1",
    kind: "artifact",
    slug: "notes-md",
    version: 2,
  });
  expect(referenceRouteFromHref("/issues/CORE-1/spec?comment=c1#b-p1", origins)).toEqual({
    id: "c1",
    key: "CORE-1",
    kind: "comment",
  });
  expect(referenceRouteFromHref("/issues/CORE-1/spec?ask=a1#b-p1", origins)).toEqual({
    id: "a1",
    key: "CORE-1",
    kind: "ask",
  });
  // An ask's own page names the part its fragment lands on.
  expect(referenceRouteFromHref("/issues/CORE-1/asks/a1#b-p1", origins)).toEqual({
    block: { id: "p1" },
    id: "a1",
    key: "CORE-1",
    kind: "ask",
  });
  // A version of the spec is the spec's artifact at that version, as the server and `dispatch
  // read` read the page, and names no block; a malformed version is the spec, with no block.
  for (const read of [referenceRouteFromHref, nodeRouteFromHref]) {
    expect(read("/issues/CORE-1/spec?v=2#b-p1", origins)).toEqual({
      key: "CORE-1",
      kind: "artifact",
      slug: "spec",
      version: 2,
    });
    expect(read("/issues/CORE-1/spec?v=x#b-p1", origins)).toEqual({ key: "CORE-1", kind: "spec" });
  }
});

// A block of a comment or an issue message is named under its item, by a `dispatch://` reference
// or the issue item's page, and its target id is `<item kind>/<item id>#<block id>`: a comment
// block can be pinned to a revision of its comment, and opens the live comment at the block; a
// message records no revisions, so a pinned message block names nothing. A document page's `#b-`
// names a block of the document, so a `?comment=` page names the comment whatever its fragment,
// and a project document's comment block opens its comment with no fragment.
test("a block of a comment or a message is named under its item, as the server reads it", () => {
  const origins = ["https://dispatch.test"];
  const comment = "11111111-1111-4111-8111-111111111111";
  const message = "33333333-3333-4333-8333-333333333333";
  const commentBlock: DispatchReferenceRoute = {
    block: { id: "b2" },
    id: comment,
    key: "CORE-1",
    kind: "comment",
  };
  const commentReference = `dispatch://CORE-1/comment/${comment}#b-b2`;
  expect(parseDispatchReference(commentReference)).toEqual(commentBlock);
  expect(referenceRouteFromHref(`/issues/CORE-1/comments/${comment}#b-b2`, origins)).toEqual(
    commentBlock
  );
  // A document page's `?comment=` names the comment, never its block, at any version of the
  // document: the dashboard writes a document block's fragment there.
  for (const read of [referenceRouteFromHref, nodeRouteFromHref]) {
    expect(read(`/issues/CORE-1/spec?v=2&comment=${comment}#b-b2`, origins)).toEqual({
      id: comment,
      key: "CORE-1",
      kind: "comment",
    });
  }
  expect(buildDispatchReference(commentBlock)).toBe(commentReference);
  expect(buildReferencePath(commentBlock)).toBe(`/issues/CORE-1/comments/${comment}#b-b2`);
  expect(referenceTargetKind(commentBlock)).toBe("block");
  expect(shortForm(commentBlock)).toBe("CORE-1 comment block");

  const pinned = parseDispatchReference(`${commentReference}@v1`);
  expect(pinned).toEqual({ ...commentBlock, block: { id: "b2", pin: "1" } });
  if (pinned === undefined) throw new Error("the pinned comment block did not parse");
  expect(buildDispatchReference(pinned)).toBe(`${commentReference}@v1`);
  expect(buildReferencePath(paged(pinned))).toBe(`/issues/CORE-1/comments/${comment}#b-b2`);
  expect(shortForm(pinned)).toBe("CORE-1 comment block v1");

  const messageBlock: DispatchReferenceRoute = {
    block: { id: "b2" },
    id: message,
    key: "CORE-1",
    kind: "message",
  };
  const messageReference = `dispatch://CORE-1/message/${message}#b-b2`;
  expect(parseDispatchReference(messageReference)).toEqual(messageBlock);
  expect(referenceRouteFromHref(`/issues/CORE-1/messages/${message}#b-b2`, origins)).toEqual(
    messageBlock
  );
  expect(buildReferencePath(messageBlock)).toBe(`/issues/CORE-1/messages/${message}#b-b2`);
  expect(parseDispatchReference(`${messageReference}@v1`)).toBeUndefined();
  expect(parseNodeReference(`${messageReference}@v1`)).toBeUndefined();

  const projectBlock: DispatchReferenceRoute = {
    block: { id: "b2" },
    item: { id: comment, kind: "comment" },
    kind: "document",
    project: "CORE",
    slug: "handbook-md",
  };
  const projectReference = `dispatch://CORE/artifact/handbook-md/comment/${comment}#b-b2`;
  expect(parseDispatchReference(projectReference)).toEqual(projectBlock);
  expect(parseDispatchReference(`${projectReference}@v3`)).toEqual({
    ...projectBlock,
    block: { id: "b2", pin: "3" },
  });
  const projectComment: DispatchReferenceRoute = {
    item: { id: comment, kind: "comment" },
    kind: "document",
    project: "CORE",
    slug: "handbook-md",
  };
  for (const read of [referenceRouteFromHref, nodeRouteFromHref]) {
    expect(read(`/projects/CORE/documents/handbook-md?comment=${comment}#b-b2`, origins)).toEqual(
      projectComment
    );
    expect(
      read(`/projects/CORE/documents/handbook-md?version=3&comment=${comment}#b-b2`, origins)
    ).toEqual({ ...projectComment, version: 3 });
  }
  // Its link opens the comment on its document's page, with no fragment that would name a block
  // of the document; a pinned one opens the live comment too.
  expect(buildReferencePath(projectBlock)).toBe(
    `/projects/CORE/documents/handbook-md?comment=${comment}`
  );
  const projectPinned = parseDispatchReference(`${projectReference}@v3`);
  if (projectPinned === undefined)
    throw new Error("the pinned project comment block did not parse");
  expect(buildReferencePath(paged(projectPinned))).toBe(
    `/projects/CORE/documents/handbook-md?comment=${comment}`
  );
  expect(shortForm(projectBlock)).toBe("CORE/handbook-md comment block");
  // No block of a versioned document's comment reference, nor of a project document's message.
  expect(
    parseDispatchReference(`dispatch://CORE/artifact/handbook-md@v3/comment/${comment}#b-b2`)
  ).toBeUndefined();
  expect(
    parseDispatchReference(`dispatch://CORE/artifact/handbook-md/message/${message}#b-b2`)
  ).toBeUndefined();

  // A block id past the bound is cited by no text: the comment's page names the comment.
  const long = "a".repeat(257);
  expect(parseDispatchReference(`dispatch://CORE-1/comment/${comment}#b-${long}`)).toBeUndefined();
  expect(referenceRouteFromHref(`/issues/CORE-1/comments/${comment}#b-${long}`, origins)).toEqual({
    id: comment,
    key: "CORE-1",
    kind: "comment",
  });
  expect(nodeRouteFromHref(`/issues/CORE-1/comments/${comment}#b-${long}`, origins)).toEqual({
    ...commentBlock,
    block: { id: long },
  });
  // A page's raw `@` is no pin: the page names the comment.
  expect(referenceRouteFromHref(`/issues/CORE-1/comments/${comment}#b-b2@v1`, origins)).toEqual({
    id: comment,
    key: "CORE-1",
    kind: "comment",
  });
});

// A part of an ask - its question, one of its options or its answer - is named under the ask, by
// a `dispatch://` reference or the ask's own page, and its target id is `ask/<ask id>#<part id>`:
// a part can be pinned to a revision of the ask's parts, and opens the live ask at the part. A
// document page's `?ask=` names the ask whatever its fragment, which is the document's.
test("a part of an ask is named under the ask, as the server reads it", () => {
  const origins = ["https://dispatch.test"];
  const ask = "22222222-2222-4222-8222-222222222222";
  const askBlock: DispatchReferenceRoute = {
    block: { id: "b3" },
    id: ask,
    key: "CORE-1",
    kind: "ask",
  };
  const askReference = `dispatch://CORE-1/ask/${ask}#b-b3`;
  expect(parseDispatchReference(askReference)).toEqual(askBlock);
  expect(referenceRouteFromHref(`/issues/CORE-1/asks/${ask}#b-b3`, origins)).toEqual(askBlock);
  expect(buildDispatchReference(askBlock)).toBe(askReference);
  expect(buildReferencePath(askBlock)).toBe(`/issues/CORE-1/asks/${ask}#b-b3`);
  expect(referenceTargetKind(askBlock)).toBe("block");
  expect(shortForm(askBlock)).toBe("CORE-1 ask block");

  const pinned = parseDispatchReference(`${askReference}@v2`);
  expect(pinned).toEqual({ ...askBlock, block: { id: "b3", pin: "2" } });
  if (pinned === undefined) throw new Error("the pinned ask part did not parse");
  expect(buildDispatchReference(pinned)).toBe(`${askReference}@v2`);
  expect(buildReferencePath(paged(pinned))).toBe(`/issues/CORE-1/asks/${ask}#b-b3`);
  expect(shortForm(pinned)).toBe("CORE-1 ask block v2");

  const projectBlock: DispatchReferenceRoute = {
    block: { id: "b3" },
    item: { id: ask, kind: "ask" },
    kind: "document",
    project: "CORE",
    slug: "handbook-md",
  };
  const projectReference = `dispatch://CORE/artifact/handbook-md/ask/${ask}#b-b3`;
  expect(parseDispatchReference(projectReference)).toEqual(projectBlock);
  expect(parseDispatchReference(`${projectReference}@v2`)).toEqual({
    ...projectBlock,
    block: { id: "b3", pin: "2" },
  });
  expect(shortForm(projectBlock)).toBe("CORE/handbook-md ask block");
  // Its link opens the ask on its document's page, with no fragment that would name a block of
  // the document.
  expect(buildReferencePath(projectBlock)).toBe(`/projects/CORE/documents/handbook-md?ask=${ask}`);
  // A document page's `?ask=` names the ask, never a part of it, at any version of the document.
  for (const read of [referenceRouteFromHref, nodeRouteFromHref]) {
    expect(read(`/issues/CORE-1/spec?v=2&ask=${ask}#b-b3`, origins)).toEqual({
      id: ask,
      key: "CORE-1",
      kind: "ask",
    });
    expect(read(`/projects/CORE/documents/handbook-md?ask=${ask}#b-b3`, origins)).toEqual({
      item: { id: ask, kind: "ask" },
      kind: "document",
      project: "CORE",
      slug: "handbook-md",
    });
  }
  // A page's raw `@` is no pin: the page names the ask.
  expect(referenceRouteFromHref(`/issues/CORE-1/asks/${ask}#b-b3@v2`, origins)).toEqual({
    id: ask,
    key: "CORE-1",
    kind: "ask",
  });
});

test("artifact route parser accepts the plural and singular browser paths", () => {
  expect(parseIssuePath(browserPath("issues/CORE-1/artifacts/design"), "?v=3")).toEqual({
    key: "CORE-1",
    kind: "artifact",
    slug: "design",
    version: 3,
  });
  expect(parseIssuePath(browserPath("issues/CORE-1/artifact/design"), "")).toEqual({
    key: "CORE-1",
    kind: "artifact",
    slug: "design",
  });
});

test("artifacts tab has its own issue route", () => {
  expect(parseIssuePath(browserPath("issues/CORE-1/artifacts"))).toEqual({
    key: "CORE-1",
    kind: "artifacts",
  });
  expect(buildIssuePath({ key: "CORE-1", kind: "artifacts" })).toBe("/issues/CORE-1/artifacts");
});

test("issue routes select Spec and artifact routes select Artifacts unless primary", () => {
  expect(
    issueTabForRoute(
      { key: "CORE-1", kind: "artifact", slug: "diagram" },
      { kind: "image", primary: false }
    )
  ).toBe("artifacts");
  expect(
    issueTabForRoute(
      { key: "CORE-1", kind: "artifact", slug: "spec" },
      { kind: "doc", primary: true }
    )
  ).toBe("spec");
  expect(issueTabForRoute({ key: "CORE-1", kind: "issue" }, undefined)).toBe("spec");
  expect(issueTabForRoute({ id: "ask-1", key: "CORE-1", kind: "ask" }, undefined)).toBe(
    "conversation"
  );
  expect(issueTabForRoute({ key: "CORE-1", kind: "spec" }, undefined)).toBe("spec");
  expect(issueTabForRoute({ key: "CORE-1", kind: "conversation" }, undefined)).toBe("conversation");
  expect(issueTabForRoute({ key: "CORE-1", kind: "children" }, undefined)).toBe("children");
  expect(issueTabForRoute({ key: "CORE-1", kind: "artifacts" }, undefined)).toBe("artifacts");
  expect(issueTabForRoute({ key: "CORE-1", kind: "activity" }, undefined)).toBe("activity");
  expect(issueTabForRoute({ key: "CORE-1", kind: "verification" }, undefined)).toBe("verification");
  expect(issueTabForRoute({ key: "CORE-1", kind: "plan" }, undefined)).toBe("plan");
  expect(issueTabForRoute({ key: "CORE-1", kind: "collaborators" }, undefined)).toBe(
    "collaborators"
  );
  expect(
    issueTabForRoute(
      { key: "CORE-1", kind: "artifact", slug: "diagram", version: 2 },
      { kind: "image", primary: false }
    )
  ).toBe("artifacts");
});

test("reference builders preserve dispatch version syntax while emitting canonical browser paths", () => {
  const route = { key: "CORE-1", kind: "artifact" as const, slug: "design", version: 3 };

  expect(buildDispatchReference(route)).toBe("dispatch://CORE-1/artifact/design@v3");
  expect(buildIssuePath(route)).toBe(browserPath("issues/CORE-1/artifacts/design?v=3"));
});

test("message routes round-trip through the dispatch:// reference and the browser path", () => {
  const route = { id: "message-1", key: "CORE-1", kind: "message" as const };

  expect(parseDispatchReference("dispatch://CORE-1/message/message-1")).toEqual(route);
  expect(buildDispatchReference(route)).toBe("dispatch://CORE-1/message/message-1");
  expect(parseIssuePath("/issues/CORE-1/messages/message-1")).toEqual(route);
  expect(buildIssuePath(route)).toBe(browserPath("issues/CORE-1/messages/message-1"));
});

test("ask routes round-trip through the dispatch:// reference and the browser path", () => {
  const route = { id: "ask-1", key: "CORE-1", kind: "ask" as const };

  expect(parseDispatchReference("dispatch://CORE-1/ask/ask-1")).toEqual(route);
  expect(buildDispatchReference(route)).toBe("dispatch://CORE-1/ask/ask-1");
  expect(parseIssuePath("/issues/CORE-1/asks/ask-1")).toEqual(route);
  expect(buildIssuePath(route)).toBe(browserPath("issues/CORE-1/asks/ask-1"));
  expect(issueTabForRoute(route, undefined)).toBe("conversation");
});

test("a document is referenced as the spec, an issue artifact, or a project document; a version pins the artifact form", () => {
  const spec = {
    issue_key: "CORE-1",
    kind: "doc" as const,
    primary: true,
    project: "CORE",
    session_id: null,
    slug: "spec",
  };
  expect(buildDispatchReference(documentRoute(spec))).toBe("dispatch://CORE-1/spec");
  expect(buildDispatchReference(documentRoute(spec, 3))).toBe("dispatch://CORE-1/artifact/spec@v3");
  expect(buildDispatchReference(documentRoute({ ...spec, primary: false, slug: "notes" }))).toBe(
    "dispatch://CORE-1/artifact/notes"
  );
  const projectDocument = { ...spec, issue_key: null, primary: false, slug: "design notes" };
  expect(buildDispatchReference(documentRoute(projectDocument))).toBe(
    "dispatch://CORE/artifact/design%20notes"
  );
  expect(buildDispatchReference(documentRoute(projectDocument, 2))).toBe(
    "dispatch://CORE/artifact/design%20notes@v2"
  );
});

test("an ask or comment is referenced under its issue, else under the named project document", () => {
  const document = { project: "CORE", slug: "design-notes" };
  expect(itemRoute("ask", { id: "ask-1", issue_key: "CORE-1" }, document)).toEqual({
    id: "ask-1",
    key: "CORE-1",
    kind: "ask",
  });
  expect(itemRoute("comment", { id: "c-1", issue_key: null }, document)).toEqual({
    item: { id: "c-1", kind: "comment" },
    kind: "document",
    project: "CORE",
    slug: "design-notes",
  });
  expect(itemRoute("ask", { id: "ask-1", issue_key: null }, undefined)).toBeUndefined();
});

test("the conversation owns the /conversation browser path", () => {
  expect(parseIssuePath("/issues/CORE-1/conversation")).toEqual({
    key: "CORE-1",
    kind: "conversation",
  });
  expect(buildIssuePath({ key: "CORE-1", kind: "conversation" })).toBe(
    "/issues/CORE-1/conversation"
  );
  expect(parseIssuePath("/issues/CORE-1/log")).toBeUndefined();
});

test("agent references keep the dispatch://KEY/log grammar for the conversation", () => {
  expect(parseDispatchReference("dispatch://CORE-1/log")).toEqual({
    key: "CORE-1",
    kind: "conversation",
  });
  expect(parseDispatchReference("dispatch://CORE-1/conversation")).toEqual({
    key: "CORE-1",
    kind: "conversation",
  });
});

test("the activity tab owns its path, its reference and its short form", () => {
  const route = { key: "CORE-1", kind: "activity" as const };

  expect(parseDispatchReference("dispatch://CORE-1/activity")).toEqual(route);
  expect(shortForm(route)).toBe("CORE-1 activity");
  expect(parseIssuePath("/issues/CORE-1/activity")).toEqual(route);
  expect(buildIssuePath(route)).toBe(browserPath("issues/CORE-1/activity"));
  expect(
    referenceRouteFromHref("https://dispatch.test/issues/CORE-1/activity", [
      "https://dispatch.test",
    ])
  ).toEqual(route);
});

test("the collaborators tab owns its path, its reference and its short form", () => {
  const route = { key: "CORE-1", kind: "collaborators" as const };

  expect(parseDispatchReference("dispatch://CORE-1/collaborators")).toEqual(route);
  expect(shortForm(route)).toBe("CORE-1 collaborators");
  expect(parseIssuePath("/issues/CORE-1/collaborators")).toEqual(route);
  expect(buildIssuePath(route)).toBe(browserPath("issues/CORE-1/collaborators"));
  expect(
    referenceRouteFromHref("https://dispatch.test/issues/CORE-1/collaborators", [
      "https://dispatch.test",
    ])
  ).toEqual(route);
});

test("the steps tab owns its path, its reference and its short form", () => {
  const route = { key: "CORE-1", kind: "steps" as const };

  expect(parseDispatchReference("dispatch://CORE-1/steps")).toEqual(route);
  expect(shortForm(route)).toBe("CORE-1 steps");
  expect(parseIssuePath("/issues/CORE-1/steps")).toEqual(route);
  expect(buildIssuePath(route)).toBe(browserPath("issues/CORE-1/steps"));
  expect(
    referenceRouteFromHref("https://dispatch.test/issues/CORE-1/steps", ["https://dispatch.test"])
  ).toEqual(route);
});

test("the verification tab owns its path, its reference and its short form", () => {
  const route = { key: "CORE-1", kind: "verification" as const };

  expect(parseDispatchReference("dispatch://CORE-1/verification")).toEqual(route);
  expect(shortForm(route)).toBe("CORE-1 verification");
  expect(parseIssuePath("/issues/CORE-1/verification")).toEqual(route);
  expect(buildIssuePath(route)).toBe(browserPath("issues/CORE-1/verification"));
  expect(
    referenceRouteFromHref("https://dispatch.test/issues/CORE-1/verification", [
      "https://dispatch.test",
    ])
  ).toEqual(route);
});

test("the plan tab owns its path, its reference and its short form", () => {
  const route = { key: "CORE-1", kind: "plan" as const };

  expect(parseDispatchReference("dispatch://CORE-1/plan")).toEqual(route);
  expect(shortForm(route)).toBe("CORE-1 plan");
  expect(parseIssuePath("/issues/CORE-1/plan")).toEqual(route);
  expect(buildIssuePath(route)).toBe(browserPath("issues/CORE-1/plan"));
  expect(
    referenceRouteFromHref("https://dispatch.test/issues/CORE-1/plan", ["https://dispatch.test"])
  ).toEqual(route);
});

// The eight forms a tab was once written as - `dispatch://CORE-1/verification` and its seven
// siblings - are no reference the server reads: only `spec`, `artifact/<slug>`, `ask/<id>`,
// `comment/<id>` and `message/<id>` follow an issue key in the grammar both readers read. A tab
// is written as the issue it is a view of, which is what it resolves to anyway.
test.each([
  "verification",
  "plan",
  "steps",
  "activity",
  "children",
  "artifacts",
  "collaborators",
] as const)("the %s tab is written as its issue", (kind) => {
  expect(buildDispatchReference({ key: "CORE-1", kind })).toBe("dispatch://CORE-1");
});

test("the conversation, read as `log` and `conversation` alike, is written as its issue", () => {
  expect(buildDispatchReference({ key: "CORE-1", kind: "conversation" })).toBe("dispatch://CORE-1");
});

// The Decisions tab reads the issue's decision nodes: its page is the tab's own route, and the
// reference `dispatch://CORE-1/decisions` reads as that page, whatever its fragment. As every tab,
// it is written as the issue it is a view of. No reader names a decisions document.
test("the decisions tab owns its path and its reference names the issue's Decisions page", () => {
  const route = { key: "CORE-1", kind: "decisions" as const };

  expect(parseIssuePath("/issues/CORE-1/decisions")).toEqual(route);
  expect(buildIssuePath(route)).toBe(browserPath("issues/CORE-1/decisions"));
  expect(issueTabForRoute(route, undefined)).toBe("decisions");
  expect(buildDispatchReference(route)).toBe("dispatch://CORE-1");
  expect(parseDispatchReference("dispatch://CORE-1/decisions")).toEqual(route);
  expect(buildReferencePath(route)).toBe(browserPath("issues/CORE-1/decisions"));
  expect(shortForm(route)).toBe("CORE-1 decisions");
  for (const read of [referenceRouteFromHref, nodeRouteFromHref]) {
    expect(
      read("https://dispatch.test/issues/CORE-1/decisions", ["https://dispatch.test"])
    ).toEqual(route);
    expect(
      read("https://dispatch.test/issues/CORE-1/decisions#b-x", ["https://dispatch.test"])
    ).toEqual(route);
  }
});

// A handoff's page address: both pages read it, the new page to open its entry in the history
// and today's to open its card on the Conversation tab. Its id is any one decoded segment, as an
// ask's, a comment's and a message's is, so an id that names no handoff of the issue opens the
// issue's page, which says so; a segment that holds no one decoded id gives no route (below). The
// route names it `handoffId`, not `id`, so no reader of an item's route (`ItemRoute`) takes it
// for an ask, a comment or a message.
const HANDOFF_ID = "0195f3a4-7b2c-7d10-9a3e-5c1d2e3f4a5b";

test("a handoff address is read and written back", () => {
  const route = { handoffId: HANDOFF_ID, key: "CORE-1", kind: "handoff" as const };
  const path = `/issues/CORE-1/handoffs/${HANDOFF_ID}`;

  expect(parseIssuePath(path)).toEqual(route);
  expect(buildIssuePath(route)).toBe(browserPath(path));
  expect(parseIssuePath(buildIssuePath(route))).toEqual(route);
  // The id as the server writes it, whichever case the address spells it in.
  expect(parseIssuePath(`/issues/CORE-1/handoffs/${HANDOFF_ID.toUpperCase()}`)).toEqual(route);
  expect(parseIssuePath(`/issues/CORE-1/handoffs/${encodeURIComponent(HANDOFF_ID)}`)).toEqual(
    route
  );
  // Today's page opens it on the Conversation tab, at that handoff's card.
  expect(issueTabForRoute(route, undefined)).toBe("conversation");
  // Its page is the issue's, as every tab's is.
  expect(buildDispatchReference(route)).toBe("dispatch://CORE-1");
  expect(shortForm(route)).toBe("CORE-1 handoff");
});

// The ids that give no route: a segment that does not decode, one that decodes to a control
// character, an empty one, two segments, and the address's word in the singular.
test("a handoff address that holds no one decoded segment reads as no route", () => {
  for (const id of ["%E0%A4%A", "%00", `${HANDOFF_ID}/fields`, ""]) {
    expect(parseIssuePath(`/issues/CORE-1/handoffs/${id}`), id).toBeUndefined();
  }
  expect(parseIssuePath(`/issues/CORE-1/handoff/${HANDOFF_ID}`)).toBeUndefined();
});

// An id that is not in a handoff's form, mistyped or cut short, is still the handoff's address:
// the page opens, and says that the issue holds no such handoff (R3). Each id is lower-cased, as a
// handoff's id is written, so a UUID in upper case names its handoff.
test("a handoff address whose id is not a UUID reads as the handoff route with that id", () => {
  for (const id of [
    "handoff-1",
    "not-a-uuid",
    `${HANDOFF_ID}0`,
    HANDOFF_ID.replaceAll("-", ""),
    `{${HANDOFF_ID}}`,
    HANDOFF_ID.slice(0, 8),
  ]) {
    const route = { handoffId: id, key: "CORE-1", kind: "handoff" as const };
    expect(parseIssuePath(`/issues/CORE-1/handoffs/${id}`), id).toEqual(route);
    expect(parseIssuePath(buildIssuePath(route)), id).toEqual(route);
  }
  expect(parseIssuePath(`/issues/CORE-1/handoffs/${HANDOFF_ID.toUpperCase()}`)).toEqual({
    handoffId: HANDOFF_ID,
    key: "CORE-1",
    kind: "handoff",
  });
});

test("a handoff address names nothing in text", () => {
  // The server's `text` reads no handoff, by its page or by a reference, so neither cites one
  // here: a link to it in a body is a link, and no reference.
  expect(parseDispatchReference(`dispatch://CORE-1/handoff/${HANDOFF_ID}`)).toBeUndefined();
  expect(parseDispatchReference(`dispatch://CORE-1/handoffs/${HANDOFF_ID}`)).toBeUndefined();
  for (const read of [referenceRouteFromHref, nodeRouteFromHref]) {
    for (const fragment of ["", "#b-x"]) {
      expect(
        read(`https://dispatch.test/issues/CORE-1/handoffs/${HANDOFF_ID}${fragment}`, [
          "https://dispatch.test",
        ])
      ).toBeUndefined();
    }
  }
});

test("parses and builds project, documents, and document routes with version and item query", () => {
  expect(parseProjectPath("/projects/CORE")).toEqual({ kind: "project", project: "CORE" });
  // The project page's issue filters in the address (`?label=`, `?q=`, `?needs-you=`, `?unread=`)
  // never change what route a project path is.
  expect(
    parseProjectPath("/projects/CORE", "?label=x&label=y&q=ship&needs-you=1&unread=1")
  ).toEqual({ kind: "project", project: "CORE" });
  // The Issues tab and its filters live at /issues; the Architecture pane at /architecture
  // (its `?component=` state is not part of the route either).
  expect(parseProjectPath("/projects/CORE/issues", "?label=x&status=todo")).toEqual({
    kind: "issues",
    project: "CORE",
  });
  expect(parseProjectPath("/projects/CORE/architecture", "?component=web")).toEqual({
    kind: "architecture",
    project: "CORE",
  });
  expect(buildProjectPath({ kind: "issues", project: "CORE" })).toBe("/projects/CORE/issues");
  expect(buildProjectPath({ kind: "architecture", project: "CORE" })).toBe(
    "/projects/CORE/architecture"
  );
  expect(parseProjectPath("/projects/CORE/architecture/web")).toBeUndefined();
  expect(parseProjectPath("/projects/CORE/documents")).toEqual({
    kind: "documents",
    project: "CORE",
  });
  expect(
    parseProjectPath("/projects/CORE/documents/design-notes", "?version=3&comment=note-1")
  ).toEqual({
    item: { id: "note-1", kind: "comment" },
    kind: "document",
    project: "CORE",
    slug: "design-notes",
    version: 3,
  });
  expect(
    buildProjectPath({
      item: { id: "ask-1", kind: "ask" },
      kind: "document",
      project: "CORE",
      slug: "design-notes",
      version: 2,
    })
  ).toBe("/projects/CORE/documents/design-notes?version=2&ask=ask-1");
});

test("maps dispatch project artifact references onto the document path and back", () => {
  const route = parseDispatchReference("dispatch://CORE/artifact/design-notes@v3/comment/note-1");

  expect(route).toEqual({
    item: { id: "note-1", kind: "comment" },
    kind: "document",
    project: "CORE",
    slug: "design-notes",
    version: 3,
  });
  if (route?.kind !== "document") {
    throw new Error("project artifact reference did not parse as a document route");
  }
  expect(buildProjectPath(route)).toBe(
    "/projects/CORE/documents/design-notes?version=3&comment=note-1"
  );
  expect(buildDispatchReference(route)).toBe(
    "dispatch://CORE/artifact/design-notes@v3/comment/note-1"
  );
});

test("an agent conversation's artifact round-trips through its reference, its page and a dashboard link", () => {
  const pinned = {
    kind: "agent-artifact" as const,
    session: "ses-1",
    slug: "shot-png",
    version: 2,
  };
  expect(parseDispatchReference("dispatch://agent/ses-1/artifact/shot-png@v2")).toEqual(pinned);
  expect(buildDispatchReference(pinned)).toBe("dispatch://agent/ses-1/artifact/shot-png@v2");
  expect(buildReferencePath(pinned)).toBe("/agents/ses-1/artifacts/shot-png?v=2");
  expect(parseAgentArtifactPath("/agents/ses-1/artifacts/shot-png", "?v=2")).toEqual(pinned);
  expect(
    referenceRouteFromHref("https://dispatch.test/agents/ses-1/artifacts/shot-png?v=2", [
      "https://dispatch.test",
    ])
  ).toEqual(pinned);
  expect(referenceTargetKind(pinned)).toBe("document");
  // Until its title resolves, a link to it reads as the session's short id and the slug.
  expect(shortForm({ ...pinned, session: "0123456789abcdef" })).toBe(
    "agent/session:01234567…/shot-png"
  );

  const latest = { kind: "agent-artifact" as const, session: "ses-1", slug: "shot-png" };
  expect(parseDispatchReference("dispatch://agent/ses-1/artifact/shot-png")).toEqual(latest);
  expect(buildDispatchReference(latest)).toBe("dispatch://agent/ses-1/artifact/shot-png");
  expect(buildReferencePath(latest)).toBe("/agents/ses-1/artifacts/shot-png");

  // A reference names the session as written; its page path encodes it, and reading the page
  // decodes it back to the same id.
  const written = parseDispatchReference("dispatch://agent/ses%2F1/artifact/shot-png");
  expect(written).toEqual({ kind: "agent-artifact", session: "ses%2F1", slug: "shot-png" });
  if (written === undefined) throw new Error("the written id did not parse");
  expect(buildReferencePath(paged(written))).toBe("/agents/ses%252F1/artifacts/shot-png");
  expect(parseAgentArtifactPath("/agents/ses%252F1/artifacts/shot-png")).toEqual({
    kind: "agent-artifact",
    session: "ses%2F1",
    slug: "shot-png",
  });
});

test("an agent artifact names a session that holds no slash, query, fragment or space", () => {
  for (const reference of [
    "dispatch://agent/a/b/artifact/shot-png",
    "dispatch://agent/a#b/artifact/shot-png",
    "dispatch://agent/a?b/artifact/shot-png",
    "dispatch://agent/a\u00a0b/artifact/shot-png",
    "dispatch://agent/a\ufeffb/artifact/shot-png",
    "dispatch://agent//artifact/shot-png",
    "dispatch://agent/ses-1/artifact/Shot-png",
    "dispatch://agent/ses-1/artifact/shot-png@v0",
  ]) {
    expect(parseDispatchReference(reference)).toBeUndefined();
  }
  for (const path of ["/agents/a%2Fb/artifacts/shot-png", "/agents/a%20b/artifacts/shot-png"]) {
    expect(parseAgentArtifactPath(path)).toBeUndefined();
  }
  expect(parseAgentArtifactPath("/agents/ses-1/artifacts/shot-png", "?v=0")).toBeUndefined();
});

test("an agent, a role and a person are the three parties a reference names", () => {
  const agent = { kind: "agent-session" as const, session: "ses-1" };
  expect(parseDispatchReference("dispatch://agent/ses-1")).toEqual(agent);
  expect(buildDispatchReference(agent)).toBe("dispatch://agent/ses-1");
  expect(buildReferencePath(agent)).toBe("/agents/ses-1/live");
  expect(referenceTargetKind(agent)).toBe("session");
  expect(shortForm({ ...agent, session: "0123456789abcdef" })).toBe("agent/session:01234567…");

  const role = { kind: "role" as const, role: "reviewer" };
  expect(parseDispatchReference("dispatch://role/reviewer")).toEqual(role);
  expect(buildDispatchReference(role)).toBe("dispatch://role/reviewer");
  expect(buildReferencePath(role)).toBe("/agents?role=reviewer");
  expect(referenceTargetKind(role)).toBe("role");
  expect(shortForm(role)).toBe("role/reviewer");

  // No page shows a person, so there is no href for one: a caller draws the words rather than
  // a link to nowhere, and the path builder takes no person at all.
  const person = { kind: "person" as const, login: "alice@example.com" };
  expect(parseDispatchReference("dispatch://person/alice@example.com")).toEqual(person);
  expect(buildDispatchReference(person)).toBe("dispatch://person/alice@example.com");
  expect(referenceHref(person)).toBeUndefined();
  expect(referenceTargetKind(person)).toBe("person");
  expect(shortForm(person)).toBe("person/alice@example.com");
});

// A role's reference opens the Agents page narrowed to the role through that page's own address
// grammar (`agentsAddress`), and the address is the one this builder wrote by hand before, so a
// reader sees no change. A role token is `[a-z0-9-]+`, which the grammar writes as it is at any
// length: the longest a reference can name (2,048 bytes, the bound of its target) is whole too.
test("a role opens the Agents page at the address the page's own grammar writes", () => {
  const longest = "a-".repeat(1024);
  for (const role of ["reviewer", "legion-infra-controller", "a".repeat(300), longest]) {
    expect(parseDispatchReference(`dispatch://role/${role}`)).toEqual({ kind: "role", role });
    const path = buildReferencePath({ kind: "role", role });
    expect(path).toBe(agentsAddress({ roles: [role] }) ?? "no address");
    expect(path).toBe(`/agents?${new URLSearchParams({ role })}`);
  }
  expect(buildReferencePath({ kind: "role", role: longest })).toBe(`/agents?role=${longest}`);
});

// A party is named as it is stored: a session id as written, a role token in the charset a
// `role:` delivery route takes, and a login as the lowercased email the people table holds.
test("a party written any other way names nobody", () => {
  for (const reference of [
    "dispatch://agent",
    "dispatch://agent/",
    "dispatch://role",
    "dispatch://role/",
    "dispatch://role/Reviewer",
    "dispatch://role/sre_oncall",
    "dispatch://person",
    "dispatch://person/alice",
    "dispatch://person/Alice@example.com",
    "dispatch://person/alice@example",
  ]) {
    expect(parseNodeReference(reference)).toBeUndefined();
  }
});

test("a component of a project's architecture opens the pane that shows it", () => {
  const component = { id: "dispatch-server", kind: "component" as const, project: "CORE" };
  expect(parseDispatchReference("dispatch://CORE/component/dispatch-server")).toEqual(component);
  expect(buildDispatchReference(component)).toBe("dispatch://CORE/component/dispatch-server");
  expect(buildReferencePath(component)).toBe(
    "/projects/CORE/architecture?component=dispatch-server"
  );
  expect(referenceTargetKind(component)).toBe("component");
  expect(shortForm(component)).toBe("CORE/component/dispatch-server");
  for (const reference of [
    "dispatch://CORE/component/",
    "dispatch://CORE/component/-web",
    "dispatch://CORE/component/Dispatch_Server",
  ]) {
    expect(parseNodeReference(reference)).toBeUndefined();
  }
});

test("an artifact of an agent's conversation is referenced under its session", () => {
  const picture = {
    issue_key: null,
    kind: "image" as const,
    primary: false,
    project: "",
    session_id: "ses-1",
    slug: "shot-png",
  };
  expect(buildDispatchReference(documentRoute(picture))).toBe(
    "dispatch://agent/ses-1/artifact/shot-png"
  );
  expect(buildDispatchReference(documentRoute(picture, 3))).toBe(
    "dispatch://agent/ses-1/artifact/shot-png@v3"
  );
});

test("a picture is a Dispatch reference only when its source parses as one, captioned by its alt or the artifact's slug", () => {
  // Another website, a `dispatch://` string the grammar refuses, and a picture with no source at
  // all are no reference: the caller draws them as it draws any picture.
  expect(
    pictureReference({ alt: "shot.png", src: "https://example.test/shot.png" })
  ).toBeUndefined();
  expect(pictureReference({ src: "dispatch://not a reference" })).toBeUndefined();
  expect(pictureReference({})).toBeUndefined();

  // A reference to something other than an artifact names no artifact; one to an artifact without
  // a version names it unpinned. Both keep the source as written.
  expect(pictureReference({ src: "dispatch://CORE-1/ask/a1" })).toEqual({
    caption: "",
    named: undefined,
    route: { id: "a1", key: "CORE-1", kind: "ask" },
    source: "dispatch://CORE-1/ask/a1",
  });
  expect(pictureReference({ src: "dispatch://CORE-1/artifact/notes-md" })).toEqual({
    caption: "notes-md",
    named: { owner: { issue: "CORE-1" }, slug: "notes-md", version: undefined },
    route: { key: "CORE-1", kind: "artifact", slug: "notes-md" },
    source: "dispatch://CORE-1/artifact/notes-md",
  });

  // The caption is the trimmed alt, or the slug when the alt is blank.
  const pinned = {
    named: { owner: { issue: "CORE-1" }, slug: "shot-png", version: 1 },
    route: { key: "CORE-1", kind: "artifact" as const, slug: "shot-png", version: 1 },
    source: "dispatch://CORE-1/artifact/shot-png@v1",
  };
  expect(pictureReference({ alt: "shot.png", src: pinned.source })).toEqual({
    ...pinned,
    caption: "shot.png",
  });
  expect(pictureReference({ alt: "  ", src: pinned.source })).toEqual({
    ...pinned,
    caption: "shot-png",
  });
});

// An author names a picture's source and a link's target explicitly, and drawing or opening the
// node is a read, so a document whose name is past the bound text is held to (2683 characters,
// which a new upload's reference key still holds) is drawn from its version's bytes and linked to
// its page all the same, though the same string as bare text cites nothing.
test("a picture and an explicit link naming a long-named document are that document", () => {
  const slug = "a".repeat(2683);
  const source = `dispatch://CORE-1/artifact/${slug}@v1`;
  const picture = pictureReference({ alt: "shot", src: source });
  expect(picture).toEqual({
    caption: "shot",
    named: { owner: { issue: "CORE-1" }, slug, version: 1 },
    route: { key: "CORE-1", kind: "artifact", slug, version: 1 },
    source,
  });
  const named = picture?.named;
  expect(
    named?.version === undefined
      ? undefined
      : artifactVersionPath(named.owner, named.slug, named.version)
  ).toBe(`/api/v1/issues/CORE-1/artifacts/${slug}/versions/1`);

  const target = `dispatch://CORE-1/artifact/${slug}`;
  expect(parseDispatchReference(target)).toBeUndefined();
  const link = nodeRouteFromHref(target, ["https://dispatch.test"]);
  expect(link).toEqual({ key: "CORE-1", kind: "artifact", slug });
  expect(link === undefined ? undefined : buildReferencePath(paged(link))).toBe(
    `/issues/CORE-1/artifacts/${slug}`
  );
});

test("a dashed key is never a project route and a bare project is never an issue route", () => {
  expect(parseProjectPath("/projects/CORE-1")).toBeUndefined();
  expect(parseIssuePath("/issues/CORE")).toBeUndefined();
  expect(parseDispatchReference("dispatch://CORE")).toBeUndefined();
});

// The shell reserves its right gutter from this, and `features/margin/Margin.tsx` renders from
// it, so the two cannot disagree: an 80 px gutter beside a rail that is not there is exactly
// what two separate answers produced.
test("routeHasMargin is true for issue and project-document routes and false for the rest", () => {
  const withMargin = [
    "/issues/CORE-1",
    "/issues/CORE-1/conversation",
    "/issues/CORE-1/children",
    "/issues/CORE-1/artifacts",
    "/issues/CORE-1/artifacts/notes",
    "/projects/CORE/documents/design-language",
  ];
  const withoutMargin = [
    "/",
    "/agents",
    "/agents/session-1/live",
    "/settings",
    "/projects/CORE",
    "/projects/CORE/issues",
    "/projects/CORE/documents",
    "/projects/CORE/architecture",
    "/nope",
  ];
  for (const pathname of withMargin) {
    expect([pathname, routeHasMargin(pathname)]).toEqual([pathname, true]);
  }
  for (const pathname of withoutMargin) {
    expect([pathname, routeHasMargin(pathname)]).toEqual([pathname, false]);
  }
});

// The shell reads this to give the Inbox's reading pane the whole viewport and to leave the
// peek-at-the-inbox drawer out of a page that is the Inbox (`app.tsx`, `Sidebar.tsx`), so an
// address that renders `InboxPage` and answers false here renders the Inbox without its own
// scroller and offers a peek at the page the person is on.
test("routeIsInbox covers every path that renders the Inbox, and not the machine page", () => {
  for (const pathname of ["/", "/credentials/record-old-broker", "/credentials"]) {
    expect([pathname, routeIsInbox(pathname)]).toEqual([pathname, true]);
  }
  for (const pathname of ["/credentials/machine", "/agents", "/settings", "/issues/CORE-1"]) {
    expect([pathname, routeIsInbox(pathname)]).toEqual([pathname, false]);
  }
});

// A machine name is `ENVOY_MACHINE_ID` or the kernel hostname: it holds dots, may be a whole
// domain name, and a deployment may put anything in it, so its segment is encoded and decoded
// exactly as a session id's is.
test("a machine path percent-encodes its name and reads it back", () => {
  for (const host of [
    "sand-devbox",
    "example-host-devbox.example-tailnet.ts.net",
    "legion infra/daemon",
    "box%2F1",
    "ホスト",
  ]) {
    const path = buildMachinePath(host);

    expect([host, path.startsWith("/machines/")]).toEqual([host, true]);
    expect([host, path.includes("/", "/machines/".length)]).toEqual([host, false]);
    expect(parseMachinePath(path)).toBe(host);
  }
  expect(buildMachinePath("example-host-devbox.example-tailnet.ts.net")).toBe(
    "/machines/example-host-devbox.example-tailnet.ts.net"
  );
  expect(buildMachinePath("legion infra/daemon")).toBe("/machines/legion%20infra%2Fdaemon");
});

test("a path that names no one machine names no machine at all", () => {
  for (const pathname of [
    "/machines",
    "/machines/",
    "/machines/one/two",
    "/machines/%",
    "/machines/%01",
    "/agents",
    "/credentials/machine",
  ]) {
    expect([pathname, parseMachinePath(pathname)]).toEqual([pathname, undefined]);
  }
});
