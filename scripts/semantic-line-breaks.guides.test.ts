// Checks the guides' layout, on demand (bun test scripts/semantic-line-breaks.guides.test.ts) and in CI: ci.yaml's tooling-checks job runs it in the step "Check the guides' semantic line breaks", behind the guide_layout filter, which names the guides below, every Markdown file of scripts/e2e/docs, docs/testing, docs/rollbacks and docs/rollbacks/sections and the checker it spawns.
import { expect, test } from "bun:test";
import { copyFileSync, mkdtempSync, readdirSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fromMarkdown } from "mdast-util-from-markdown";
import { gfmFromMarkdown } from "mdast-util-gfm";
import { gfm } from "micromark-extension-gfm";

const SCRIPT = resolve(import.meta.dir, "semantic-line-breaks.ts");
const REPO_ROOT = resolve(import.meta.dir, "..");
const GUIDES = [
  "AGENTS.md",
  "CONTRIBUTING.md",
  "scripts/e2e/README.md",
  "docs/kubernetes.md",
  "docs/testing.md",
];
const TESTING = "docs/testing";
/** The directory of the E2E documents, one per script, with the helper documents nested under lib/. */
const E2E_DOCS = "scripts/e2e/docs";

/**
 * Every Markdown file of `directory`, read recursively from the directory as it stands, as a path
 * from the repository root, in sorted order.
 */
function markdownFiles(directory: string): string[] {
  return readdirSync(resolve(REPO_ROOT, directory), { withFileTypes: true })
    .flatMap((entry) => {
      const path = `${directory}/${entry.name}`;
      if (entry.isDirectory()) return markdownFiles(path);
      return entry.isFile() && entry.name.endsWith(".md") ? [path] : [];
    })
    .sort();
}

/** Every testing rule lives in its own Markdown file beside the testing index. */
function testingGuideFiles() {
  const files = markdownFiles(TESTING);
  if (files.length === 0) throw new Error(`${TESTING} has no Markdown rules`);
  return files;
}

/** Every script and helper document lives in its own Markdown file under the E2E index. */
function e2eDocFiles() {
  const files = markdownFiles(E2E_DOCS);
  if (files.length === 0) throw new Error(`${E2E_DOCS} has no Markdown documents`);
  return files;
}

function guideFiles() {
  return [...GUIDES, ...testingGuideFiles(), ...e2eDocFiles()];
}

/** The rollback directory holds migration entries and a directory for section-only pages. */
const ROLLBACKS = "docs/rollbacks";

/** Runs the script as a contributor does: `bun scripts/semantic-line-breaks.ts [--write] <files>`. */
function run(args: string[]) {
  const result = Bun.spawnSync(["bun", SCRIPT, ...args], { cwd: REPO_ROOT });
  return {
    exitCode: result.exitCode,
    stdout: result.stdout.toString(),
    stderr: result.stderr.toString(),
  };
}

test("the Envoy guide and the Dispatch server README keep the layout", () => {
  const { exitCode, stdout, stderr } = run([
    "packages/envoy/AGENTS.md",
    "packages/envoy/cmd/dispatch/README.md",
  ]);
  expect(stdout).toBe("");
  expect(stderr).toBe("");
  expect(exitCode).toBe(0);
});

test("the repository guides keep the layout", () => {
  const { exitCode, stdout, stderr } = run(guideFiles());
  expect(stdout).toBe("");
  expect(stderr).toBe("");
  expect(exitCode).toBe(0);
});

test("the rollback files keep the layout", () => {
  // The files are read from the directory, so a new one is checked with no edit here; a directory
  // with no Markdown file, which would check nothing, fails rather than passing empty.
  const files = markdownFiles(ROLLBACKS);
  expect(files).not.toEqual([]);
  const { exitCode, stdout, stderr } = run(files);
  expect(stdout).toBe("");
  expect(stderr).toBe("");
  expect(exitCode).toBe(0);
});

/** The guide whose rollback sections and migration entries are files of their own under ROLLBACKS. */
const KUBERNETES_DOC = "docs/kubernetes.md";

/** A node of the mdast tree fromMarkdown reads, by the fields the checks below read. */
interface MarkdownNode {
  type: string;
  children?: MarkdownNode[];
  depth?: number;
  url?: string;
  position?: {
    start: { line: number; offset?: number };
    end: { line: number; offset?: number };
  };
}

/** The tree of `text` as GitHub reads it: CommonMark with the GFM extensions. */
function markdownTree(text: string): MarkdownNode {
  return fromMarkdown(text, {
    extensions: [gfm()],
    mdastExtensions: [gfmFromMarkdown()],
  }) as MarkdownNode;
}

/** `node` and every node under it, each before its children. */
function nodesOf(node: MarkdownNode): MarkdownNode[] {
  return [node, ...(node.children ?? []).flatMap(nodesOf)];
}

/** The number, from 1, of each line a code block of `tree` holds, its fence lines among them. */
function codeLines(tree: MarkdownNode): Set<number> {
  const lines = new Set<number>();
  for (const { type, position } of nodesOf(tree)) {
    if (type !== "code" || position === undefined) continue;
    for (let line = position.start.line; line <= position.end.line; line++) lines.add(line);
  }
  return lines;
}

interface MarkdownDoc {
  text: string;
  lines: string[];
  tree: MarkdownNode;
}

let kubernetesDoc: MarkdownDoc | undefined;

/**
 * The Kubernetes doc as it stands, read and parsed once for every case below that reads it, since
 * one parse of it takes seconds.
 */
function readKubernetesDoc(): MarkdownDoc {
  if (kubernetesDoc === undefined) {
    const text = readFileSync(resolve(REPO_ROOT, KUBERNETES_DOC), "utf8");
    kubernetesDoc = { text, lines: text.split("\n"), tree: markdownTree(text) };
  }
  return kubernetesDoc;
}

/**
 * The file, from the repository root, and the anchor that `url`, a link of the Kubernetes doc,
 * names: its path read from the doc's directory, and the doc itself for an anchor alone.
 */
function linkTarget(url: string): { file: string; anchor: string } {
  const hash = url.includes("#") ? url.indexOf("#") : url.length;
  const path = url.slice(0, hash);
  return {
    file: path === "" ? KUBERNETES_DOC : join(dirname(KUBERNETES_DOC), path),
    anchor: url.slice(hash + 1),
  };
}

/**
 * The anchor GitHub gives a heading: lower case, each space a hyphen, and every character but a
 * letter, a digit, a hyphen and an underscore dropped.
 */
function anchorOf(heading: string): string {
  return heading
    .toLowerCase()
    .replaceAll(" ", "-")
    .replaceAll(/[^\p{L}\p{N}_-]/gu, "");
}

/** The opening of a rollback section's heading, of depth 4, above the pointer to its page. */
const ROLLBACK_HEADING = /^(?:Rolling back |Rolling out and rolling back )/;
/**
 * The one line under the heading of a section that is a file of its own: its page, in ROLLBACKS
 * or in its sections directory, as the link's text and as the link, and the anchor of the link.
 */
const SECTION_POINTER =
  /^This section is a file of its own: \[`docs\/(rollbacks\/(?:sections\/)?[^`/]+\.md)`\]\(\1#([^)]+)\)\.$/;
/** The ledger's last sentence, which the pointer to the later ways back follows, and that pointer. */
const LEDGER_AFTER = "The test runs no way back but the two blocks.";
const LEDGER_POINTER =
  "A later release whose rollback runs a way back before the two blocks says so in its migration's file in [`docs/rollbacks/`](rollbacks/README.md).";
/** The pointer to the migration files, and the start of the sentence after it. */
const LIST_POINTER =
  "Each migration recorded above the phase entry has its entry in a file of its own in [`docs/rollbacks/`](rollbacks/README.md), named for the migration.";
const LIST_END = "The `20261111225552` is the identifier of ";

/** A heading of a guide, `line` its line from 1, and the pointer to its page under it, if any. */
interface GuideSection {
  heading: string;
  line: number;
  pointer?: { file: string; anchor: string; line: number };
}

/**
 * Each heading of depth 4 at the top level of `doc`, by its text as written, and its section: the
 * lines after it up to the next heading of depth 4 or less at that level. A section whose one line,
 * aside from its blank lines and the `<a id>` lines that end it, is a SECTION_POINTER has that
 * pointer.
 */
function sectionsOf({ text, lines, tree }: MarkdownDoc): GuideSection[] {
  const headings = (tree.children ?? []).filter(
    ({ type, depth = 0 }) => type === "heading" && depth <= 4
  );
  return headings.flatMap(({ depth, children = [], position }, i): GuideSection[] => {
    if (depth !== 4 || position === undefined) return [];
    const heading = text.slice(
      children[0]?.position?.start.offset ?? 0,
      children.at(-1)?.position?.end.offset ?? 0
    );
    // The tree counts lines from 1 and `lines` from 0, so lines[position.end.line] is the line
    // after the heading.
    let end = (headings[i + 1]?.position?.start.line ?? lines.length + 1) - 1;
    while (end > position.end.line && /^\s*$|^<a id="[^"]*"><\/a>$/.test(lines[end - 1] ?? "")) {
      end--;
    }
    const body = lines
      .slice(position.end.line, end)
      .map((line, n) => ({ line: position.end.line + 1 + n, text: line }))
      .filter(({ text }) => text.trim() !== "");
    const only = body.length === 1 ? body[0] : undefined;
    const [, file, anchor] = SECTION_POINTER.exec(only?.text ?? "") ?? [];
    const pointer =
      only === undefined || file === undefined || anchor === undefined
        ? undefined
        : { file, anchor, line: only.line };
    return [{ heading, line: position.start.line, pointer }];
  });
}

test("the Kubernetes doc holds no rollback section's text: the split moves nothing", () => {
  // Refused: a `Rolling back …` or `Rolling out and rolling back …` section of the guide whose text
  // stands under its heading rather than one pointer to its page under docs/rollbacks with the
  // heading's anchor, two such headings of one anchor, a link in the guide to such a heading
  // rather than to its page, and a ledger of later ways back or a list of migrations whose entries
  // stand in the guide rather than behind its pointer.
  const doc = readKubernetesDoc();
  const sections = sectionsOf(doc).filter(({ heading }) => ROLLBACK_HEADING.test(heading));
  const anchors = sections.map(({ heading }) => anchorOf(heading));
  expect(
    anchors.filter((anchor, i) => anchors.indexOf(anchor) !== i),
    "give each rollback section a heading whose anchor no other section's heading has"
  ).toEqual([]);
  expect(
    sections
      .filter(({ heading, pointer }) => pointer?.anchor !== anchorOf(heading))
      .map(({ heading, line }) => `${KUBERNETES_DOC}:${line}: ${heading}`),
    "move each section's text to the page docs/rollbacks/README.md says, and leave its pointer"
  ).toEqual([]);
  const ownLinks = nodesOf(doc.tree)
    .filter(({ type, url = "" }) => {
      if (type !== "link" && type !== "definition") return false;
      const { file, anchor } = linkTarget(url);
      return file === KUBERNETES_DOC && anchors.includes(anchor);
    })
    .map(({ url, position }) => `${KUBERNETES_DOC}:${position?.start.line}: ${url}`);
  expect(ownLinks, "link to the page that holds the section").toEqual([]);
  const code = codeLines(doc.tree);
  const ledger = doc.lines.findIndex((line, i) => line === LEDGER_AFTER && !code.has(i + 1));
  expect(ledger).toBeGreaterThan(-1);
  expect(doc.lines.slice(ledger + 1, ledger + 3)).toEqual([LEDGER_POINTER, ""]);
  const list = doc.lines.findIndex((line, i) => line === LIST_POINTER && !code.has(i + 1));
  expect(list).toBeGreaterThan(-1);
  expect(doc.lines[list + 1]).toStartWith(LIST_END);
  // The first case to read the Kubernetes doc parses it, which can outlast Bun's default deadline.
}, 60_000);

/**
 * Each line of `text`, whose tree is `tree`, outside its code blocks, that opens as a ways-back
 * line of the ledger or as an entry of the list of migrations, both of which have a file of their
 * own under ROLLBACKS.
 */
function migrationEntryLines(text: string, tree: MarkdownNode): string[] {
  const code = codeLines(tree);
  const waysBack =
    /^(A rollback of a store that |`\d{14}_[A-Za-z0-9_]+\.up\.sql`, of |#\d+'s release still adds |On a store that #\d+'s release( or a later one)? migrated)/;
  return text
    .split("\n")
    .filter(
      (line, i) => !code.has(i + 1) && (waysBack.test(line) || /^\d{14}_[A-Za-z0-9_]+/.test(line))
    );
}

test("the Kubernetes doc refuses migration entries outside the rollback files", () => {
  // Refused: a line of the guide that opens as a ways-back line or as an entry of the list of
  // migrations, named in the failure; it belongs in its migration's file under docs/rollbacks.
  const { text, tree } = readKubernetesDoc();
  expect(
    migrationEntryLines(text, tree),
    "write each line in its migration's file under docs/rollbacks/"
  ).toEqual([]);
  const waysBack = "A rollback of a store that #9999's release migrated runs its way back first.";
  const entry = "20990101000009_ninth is named here in passing.";
  const planted = text
    .replace(/^A later release whose rollback runs a way back .*$/m, `$&\n\n${waysBack}`)
    .replace(/^The `20261111225552` is the identifier of .*$/m, `$&\n${entry}`);
  expect(migrationEntryLines(planted, markdownTree(planted))).toEqual([waysBack, entry]);
  // Each parse of the Kubernetes doc can outlast Bun's default deadline.
}, 60_000);

/**
 * The sections that moved out of the guide and keep their heading in it, so a link to the heading's
 * anchor still lands there; under each, a pointer names the page that holds the section.
 */
const HISTORICAL_HEADINGS = [
  "Rolling back the upgrade",
  "Rolling back below the release that guards an issue pod's memory",
  "Rolling back below the release that guards the controller's pod's memory",
  "Rolling back below the release that ends an issue pod's grown agent",
  "Rolling back below the release that sets each session's GitHub REST budget",
  "Rolling back this release",
  "Rolling back the release whose check report names its check",
  "Rolling back the release whose look report gives its look id",
  "Rolling back the release whose cap counts issues",
  "Rolling back the release that keeps a slot to the merge",
  "Rolling back the release that keeps the commit a reviewer last read",
  "Rolling back the release that tells the merger of a merge-queue removal",
  "Rolling back the release that asks the merger to merge the base forward",
  "Rolling back the release that removes the project merge holds",
  "Rolling back the release whose controller acts on agents and whose daemon tells a held role of a merge hold",
  "Rolling back the release that reads a claim again after the store refuses its write",
  "Rolling back the release that merges a conflicting head forward in its phase",
  "Rolling back the release that gives up on intake messages",
  "Rolling back the release that tells the controller of a start that waits for its pod",
  "Rolling back the release that reads the slots",
  "Rolling back the release that continues the roles of a pod the cluster ended",
  "Rolling back the release that writes an acceptance before it records it",
  "Rolling back the release that publishes each issue's role sessions to Dispatch",
  "Rolling back the release that takes the role of a result from its session",
  "Rolling out and rolling back the release that publishes the daemon's state events",
  "Rolling back the release that releases a left session's claim",
  "Rolling back the broker release that holds a pod's grants to the daemon that enrolled it",
  "Rolling back the release that records each step",
  "Rolling back the release that rates each plan",
  "Rolling back the release that binds an admission slot to a review approval",
  "Rolling back the release that runs a task's steps in any order",
  "Rolling back the release that counts each step's models",
  "Rolling back the release that holds every worker while a merge forward is owed",
  "Rolling back the release that names the checks a merge forward waits on",
  "Rolling back the release whose owner's plan picks the steps",
  "Rolling back the release that gives each owner the deployment's plan guidance",
  "Rolling back the release that records each task's needs",
  "Rolling back the release whose experiment sets how each issue is done",
  "Rolling back the release that names the variant on each step record",
  "Rolling back the release that lets the owning architect's status stand",
  "Rolling back the release that tells a holder of an approved new version",
  "Rolling back the release whose update round ends at its bound",
  "Rolling back the release that names what nothing starts",
  "Rolling back the release that names undelivered hook prompts on the issue",
  "Rolling back the release that frees the slot past review",
  "Rolling back the release that fences each value of the copy of Dispatch's issues",
  "Rolling back the release that runs a closed issue's retro after its close",
  "Rolling back the release that holds a parent's start while a child of it is open",
  "Rolling back the release whose design gate follows Dispatch's approval verdict",
  "Rolling back below the release that trims an issue pod's volume",
  "Rolling back idle release",
  "Rolling back the release that keeps no saved workspace",
  "Rolling back the project pause",
  "Rolling back below the release whose owner does a step",
  "Rolling back the release that tells an architect its base merged",
  "Rolling back the release that wakes a role on a followed topic",
  "Rolling back the release that adds the request kind, the merge read kind and the never-merged column",
  "Rolling back the release that closes an issue when its checks pass",
  "Rolling back the release whose deployment defines roles",
  "Rolling out and rolling back the release whose status writes name their reading",
  "Rolling back the release that reads every head of a held pod",
];

test("historical guide anchors retain their checked-in procedure destinations", () => {
  // Refused: a historical heading the guide lost, or one it gained, one whose pointer does not
  // stand after one blank line under it, and a pointer under one whose page holds no such heading
  // or whose anchor is not the heading's.
  const pointers = sectionsOf(readKubernetesDoc()).flatMap(({ heading, line, pointer }) =>
    pointer?.line === line + 2 ? [{ heading, ...pointer }] : []
  );
  expect(pointers.map(({ heading }) => heading).sort()).toEqual([...HISTORICAL_HEADINGS].sort());
  for (const { heading, file, anchor } of pointers) {
    expect(
      readFileSync(resolve(REPO_ROOT, "docs", file), "utf8").split("\n"),
      `docs/${file} holds the section the guide's "${heading}" points to`
    ).toContain(`# ${heading}`);
    expect(anchor).toBe(anchorOf(heading));
  }
  // The first case to read the Kubernetes doc parses it, which can outlast Bun's default deadline.
}, 60_000);

test("the repository guides hold no raw HTML block, which the checker skips", () => {
  // A line that starts with a block-level tag such as `<dir>` or `<p>` opens an HTML block even in
  // the middle of a paragraph, as GitHub reads it: every line up to the next blank line is then raw
  // HTML, which R1 never reads and GitHub does not render as the paragraph's text.
  const found: string[] = [];
  for (const file of guideFiles()) {
    const tree = markdownTree(readFileSync(resolve(REPO_ROOT, file), "utf8"));
    const visit = (node: MarkdownNode, containsBlocks: boolean) => {
      if (node.type === "html" && containsBlocks) {
        found.push(`${file}:${node.position?.start.line}`);
      }
      const blocks = ["root", "listItem", "blockquote", "footnoteDefinition"].includes(node.type);
      for (const child of node.children ?? []) visit(child, blocks);
    };
    visit(tree, false);
  }
  expect(found).toEqual([]);
  // Parsing the guides can outlast Bun's default deadline, which is for a parse that hangs, not a measure of its speed.
}, 60_000);

test("--write changes none of the repository guides, which the checker accepts", () => {
  // A guide the checker accepts is one `--write` leaves as it is. Each runs on a copy, so a failure
  // leaves the repository as it was.
  const files = [
    "packages/envoy/AGENTS.md",
    "packages/envoy/cmd/dispatch/README.md",
    ...guideFiles(),
  ];
  const directory = mkdtempSync(join(tmpdir(), "semantic-line-breaks-guides-"));
  try {
    const copies = files.map((file, n) => {
      const copy = join(directory, `${n}.md`);
      copyFileSync(resolve(REPO_ROOT, file), copy);
      return { file, copy };
    });
    const { exitCode, stdout, stderr } = run(["--write", ...copies.map(({ copy }) => copy)]);
    expect(stdout).toBe("");
    expect(stderr).toBe("");
    expect(exitCode).toBe(0);
    const changed = copies.filter(
      ({ file, copy }) =>
        readFileSync(copy, "utf8") !== readFileSync(resolve(REPO_ROOT, file), "utf8")
    );
    expect(changed.map(({ file }) => file)).toEqual([]);
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}, 60_000);
