import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { type ChildProcessWithoutNullStreams, spawn, spawnSync } from "node:child_process";
import { once } from "node:events";
import {
  closeSync,
  cpSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readdirSync,
  readFileSync,
  rmSync,
  statSync,
  writeFileSync,
  writeSync,
} from "node:fs";
import { homedir, tmpdir } from "node:os";
import { dirname, join, relative } from "node:path";
import {
  BUILD_RUNNING,
  CHANGED_FILE,
  CHANGED_FILES,
  CHANGED_STATUS,
  EMPTY_INDEX,
  EXCLUDED_REPOS,
  FROZEN_INDEX,
  findForbiddenMatches,
  INCOMPLETE_INDEX,
  LEGION_CODEGRAPH_RULE,
  MAINTENANCE_ONLY,
  NO_INDEX,
  OVERSIZED_WAL,
} from "./codegraph-text-forbidden.ts";

const plugin = process.env.CODEGRAPH_PLUGIN;
if (!plugin)
  throw new Error("Set CODEGRAPH_PLUGIN to the installed @bopstack/pi-codegraph directory.");
const pluginSrc = join(plugin, "src");
const cliRoot = process.env.CODEGRAPH_CLI_ROOT || "/opt/codegraph";
const cliBin = join(cliRoot, "bin");
const cli = join(cliBin, "codegraph");
const node = join(cliRoot, "node");
const dist = join(cliRoot, "lib", "dist");
// The caller selects which installed plugin tree this standalone test imports.
const { default: register } = await import(join(pluginSrc, "index.ts"));
const { route_action: route } = await import(join(pluginSrc, "router.ts"));
const { format_output: format } = await import(join(pluginSrc, "output.ts"));
const { render_result: render } = await import(join(pluginSrc, "render.ts"));
const { UNSUPPORTED } = await import(join(pluginSrc, "unsupported.ts"));

type Params = Record<string, unknown>;
type Result = { content: { text: string }[]; details: Record<string, unknown> };
type Prompt = string | string[];
type PromptHook = (event: { systemPrompt: Prompt }) => { systemPrompt: Prompt } | undefined;
const marker = "Use `codegraph`";
const maintenance = ["init", "index", "sync", "unlock"];
const actions = [
  "help",
  "search",
  "explore",
  "node",
  "callers",
  "callees",
  "files",
  "status",
  "impact",
  "affected",
  ...maintenance,
];
const textOf = (result: Result) => result.content.map(({ text }) => text).join("\n");

function clean(text: string, where: string) {
  const matches = findForbiddenMatches(text);
  expect(
    matches,
    `${where} contains forbidden advice: ${matches.map((m) => `F${m.id} on line ${m.lineNumber}: ${m.match}`).join("; ")}`
  ).toEqual([]);
}

function includes(text: string, fact: string, where: string) {
  expect(text, `${where} is missing ${JSON.stringify(fact)}`).toContain(fact);
}

function registration() {
  type Tool = { promptGuidelines: string[] };
  const captured: { tool?: Tool; hook?: PromptHook } = {};
  register({
    registerTool(value: Tool) {
      captured.tool = value;
    },
    on(event: string, handler: PromptHook) {
      if (event === "before_agent_start") captured.hook = handler;
    },
  });
  const { tool, hook } = captured;
  if (!tool || !hook) throw new Error("Plugin did not register its CodeGraph tool and prompt hook");
  return { tool, hook };
}

function* strings(
  value: unknown,
  path: string,
  seen = new Set<object>()
): Generator<[string, string]> {
  if (typeof value === "string") yield [path, value];
  else if (value && typeof value === "object" && !seen.has(value)) {
    seen.add(value);
    for (const key of Reflect.ownKeys(value)) {
      const property = Object.getOwnPropertyDescriptor(value, key);
      if (property && "value" in property)
        yield* strings(property.value, `${path}.${String(key)}`, seen);
    }
  }
}

describe("A — registered tool and prompt", () => {
  test("A1 — all registered strings pass F and guidelines contain the rule", () => {
    const { tool } = registration();
    clean(
      [...strings(tool, "tool")].map(([path, value]) => `${path}\n${value}`).join("\n"),
      "registration"
    );
    expect(tool.promptGuidelines).toContain(LEGION_CODEGRAPH_RULE);
  });
  test("A2 — string prompt appends the rule once", () => {
    const { hook } = registration();
    const result = hook({ systemPrompt: "original" });
    expect(typeof result?.systemPrompt).toBe("string");
    const text = String(result?.systemPrompt);
    clean(text, "string prompt");
    expect(text.startsWith("original\n\n")).toBe(true);
    expect(text.split(LEGION_CODEGRAPH_RULE)).toHaveLength(2);
    expect(hook({ systemPrompt: text })).toBeUndefined();
  });
  test("A3 — array prompt appends one rule block separated by a blank line", () => {
    const { hook } = registration();
    const result = hook({ systemPrompt: ["original", "second"] });
    expect(result?.systemPrompt).toEqual(["original", "second", expect.any(String)]);
    const block = result?.systemPrompt[2] ?? "";
    clean(block, "array prompt block");
    expect(block).toMatch(/^\n\n/);
    expect(block.split(LEGION_CODEGRAPH_RULE)).toHaveLength(2);
  });
  test("A4 — existing marker in string or array suppresses insertion", () => {
    const { hook } = registration();
    expect(hook({ systemPrompt: `original\n\n${marker}` })).toBeUndefined();
    expect(hook({ systemPrompt: ["original", marker, "last"] })).toBeUndefined();
  });
  test("A5 — installed source contains the rule verbatim", () => {
    includes(
      readFileSync(join(pluginSrc, "legion.ts"), "utf8"),
      LEGION_CODEGRAPH_RULE,
      "installed legion.ts"
    );
  });
});

test("B — help documents all 14 actions without maintenance examples", async () => {
  const help = textOf(await route({ action: "help" }));
  clean(help, "help");
  includes(help, LEGION_CODEGRAPH_RULE, "help");
  for (const action of actions) {
    const rows = help.split("\n").filter((line) => line.startsWith(`| \`${action}\` |`));
    expect(rows, `help table rows for ${action}`).toHaveLength(1);
    if (maintenance.includes(action))
      includes(rows.join(""), "the launcher's warm-up only", `${action} help row`);
  }
});

let scratch: string;
let stubDir: string;
let argvLog: string;

beforeAll(() => {
  scratch = mkdtempSync(join(process.env.TMPDIR || tmpdir(), "cg-text."));
  stubDir = join(scratch, "stub");
  mkdirSync(stubDir);
  argvLog = join(stubDir, "argv");
  writeFileSync(
    join(stubDir, "codegraph"),
    `#!/bin/sh
printf '%s\\n' "$@" >> "$CG_TEST_ARGV"
printf '%s' "$CG_TEST_STDOUT"
printf '%s' "$CG_TEST_STDERR" >&2
exit "\${CG_TEST_EXIT:-0}"
`,
    { mode: 0o755 }
  );
});

afterAll(() => {
  if (scratch) rmSync(scratch, { recursive: true, force: true });
});

async function withEnv<T>(
  env: Record<string, string | undefined>,
  work: () => Promise<T>
): Promise<T> {
  const prior = Object.entries(env).map(([key, value]) => {
    const previous = process.env[key];
    if (value === undefined) delete process.env[key];
    else process.env[key] = value;
    return [key, previous] as const;
  });
  try {
    return await work();
  } finally {
    for (const [key, value] of prior) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }
}

async function stub(
  params: Params,
  {
    stdout = "",
    stderr = "",
    exit = 0,
    signal,
  }: {
    stdout?: string;
    stderr?: string;
    exit?: number;
    signal?: AbortSignal;
  } = {}
): Promise<{ result: Result; argv: string[] }> {
  rmSync(argvLog, { force: true });
  const result = await withEnv(
    {
      PATH: stubDir,
      TMPDIR: scratch,
      CG_TEST_ARGV: argvLog,
      CG_TEST_STDOUT: stdout,
      CG_TEST_STDERR: stderr,
      CG_TEST_EXIT: String(exit),
    },
    () => route(params, signal)
  );
  return {
    result,
    argv: existsSync(argvLog) ? readFileSync(argvLog, "utf8").trimEnd().split("\n") : [],
  };
}

describe("C — guards refuse without invoking the CLI", () => {
  for (const action of ["init", "index"]) {
    for (const [label, project_path] of [
      ["missing", undefined],
      ["root", "/"],
      ["home", homedir()],
    ] as const) {
      test(`${action} --force with ${label} path`, async () => {
        const { result, argv } = await stub({ action, force: true, project_path });
        expect(argv).toEqual([]);
        const text = textOf(result);
        clean(text, `${action} force guard`);
        expect(text).toMatch(/--force (is not supported|requires)/);
      });
    }
    test(`${action} missing project_path without force`, async () => {
      const { result, argv } = await stub({ action });
      expect(argv).toEqual([]);
      const text = textOf(result);
      clean(text, `${action} missing-parameter guard`);
      includes(text, 'missing the required "project_path" parameter', action);
      expect(text).not.toContain("Example:");
    });
  }
  const guards: [string, Params, string][] = [
    ["search no query", { action: "search" }, 'missing the required "query" parameter'],
    ["node no file or symbol", { action: "node" }, 'requires at least one of "file" or "symbol"'],
    ["unknown action", { action: "not-an-action" }, 'Unknown codegraph action: "not-an-action"'],
    ["missing action", {}, 'Unknown codegraph action: "(missing action)"'],
    ...Object.keys(UNSUPPORTED).map((action): [string, Params, string] => [
      action,
      { action },
      "not supported through this tool",
    ]),
  ];
  for (const [label, params, refusal] of guards)
    test(label, async () => {
      const { result, argv } = await stub(params);
      expect(argv).toEqual([]);
      const text = textOf(result);
      clean(text, label);
      includes(text, refusal, label);
    });
});

describe("D — CLI argv remains unchanged", () => {
  const cases: [string, Params, string[]][] = [
    [
      "search",
      { query: "auth session", limit: 8, kind: "function", project_path: "/p" },
      ["query", "auth session", "--limit", "8", "--kind", "function", "--path", "/p"],
    ],
    [
      "explore",
      { query: "auth session", max_files: 5, project_path: "/p" },
      ["explore", "auth session", "--max-files", "5", "--path", "/p"],
    ],
    [
      "node",
      { file: "src/a.ts", offset: 3, limit: 8, symbols_only: true, project_path: "/p" },
      [
        "node",
        "--file",
        "src/a.ts",
        "--offset",
        "3",
        "--limit",
        "8",
        "--symbols-only",
        "--path",
        "/p",
      ],
    ],
    [
      "callers",
      { symbol: "target", limit: 2, project_path: "/p" },
      ["callers", "target", "--limit", "2", "--path", "/p"],
    ],
    [
      "callees",
      { symbol: "target", limit: 2, project_path: "/p" },
      ["callees", "target", "--limit", "2", "--path", "/p"],
    ],
    [
      "files",
      {
        filter: "src/",
        format: "flat",
        max_depth: 2,
        pattern: "*.ts",
        no_metadata: true,
        project_path: "/p",
      },
      [
        "files",
        "--filter",
        "src/",
        "--format",
        "flat",
        "--max-depth",
        "2",
        "--pattern",
        "*.ts",
        "--no-metadata",
        "--path",
        "/p",
      ],
    ],
    ["status", { project_path: "/p" }, ["status", "/p"]],
    [
      "impact",
      { symbol: "target", depth: 3, project_path: "/p" },
      ["impact", "target", "--depth", "3", "--path", "/p"],
    ],
    [
      "affected",
      {
        files: ["src/a.ts", "src/b.ts"],
        depth: 2,
        filter: "*.test.ts",
        project_path: "/p",
        quiet: true,
      },
      [
        "affected",
        "src/a.ts",
        "src/b.ts",
        "--depth",
        "2",
        "--filter",
        "*.test.ts",
        "--path",
        "/p",
        "--quiet",
      ],
    ],
    ["init", { project_path: "/p", verbose: true }, ["init", "/p", "-v"]],
    ["index", { project_path: "/p", force: true }, ["index", "/p", "-f"]],
    ["sync", { project_path: "/p", quiet: true }, ["sync", "/p", "-q"]],
    ["unlock", {}, ["unlock"]],
  ];
  for (const [action, params, args] of cases)
    test(action, async () => {
      const { result, argv } = await stub({ action, ...params }, { stdout: "stub ran" });
      expect(argv).toEqual(args);
      expect(textOf(result)).toBe("stub ran");
    });
});

function formatted({
  stdout = "",
  stderr = "",
  exit = 0,
  action = "status",
}: {
  stdout?: string;
  stderr?: string;
  exit?: number;
  action?: string;
}) {
  return textOf(
    format({ stdout_head: stdout, stderr, exit_code: exit, temp_file_path: "" }, { action })
  );
}

const rebuildNotice =
  'An index rebuild ("codegraph index") is running in another process — this answer comes from the part of the index it has rebuilt so far.';
const rebuiltPart = "This answer comes from the part of the index it has rebuilt so far.";
const fileRecord = "  CodeGraph not initialized in /example.ts";
const fileParams = { action: "files", format: "flat", no_metadata: true };
const theme = { fg: (_style: string, text: string) => text };

function truncationPath(result: Result, kind: string) {
  expect(result.details.truncated).toBe(true);
  expect(result.details.truncatedBy).toBe(kind);
  const path = String(result.details.output_path);
  expect(dirname(path)).toBe(scratch);
  expect(textOf(result)).toEndWith(
    `\n\n[output truncated — full output saved to: ${path}]\n[size: ${(Number(result.details.totalBytes) / 1024).toFixed(1)}KB, lines: ${result.details.totalLines}]\n`
  );
  return path;
}

describe("F — streams and saved output", () => {
  for (const row of [
    {
      label: "stdout only",
      stdout: "normal output",
      stderr: "",
      exit: 0,
      expected: "normal output",
    },
    {
      label: "stderr only on failure",
      stdout: "",
      stderr: "plain error",
      exit: 1,
      expected: "plain error",
    },
    {
      label: "both on failure",
      stdout: "normal output",
      stderr: "✗ CodeGraph not initialized in /proj",
      exit: 1,
      expected: `normal output\n\n[stderr]\n✗ CodeGraph not initialized in /proj. ${NO_INDEX}`,
    },
    {
      label: "other stderr omitted on success",
      stdout: "normal output",
      stderr: "debug detail",
      exit: 0,
      expected: "normal output",
    },
  ])
    test(row.label, async () => {
      const { result } = await stub(fileParams, row);
      expect(textOf(result)).toBe(row.expected);
      expect(formatted({ ...row, action: "files" })).toBe(row.expected);
    });
  for (const glyph of ["⚠", "[!]"])
    test(`success puts filtered ${glyph} stderr before stdout`, async () => {
      const { result } = await stub(fileParams, {
        stdout: "normal output",
        stderr: `${glyph} ${rebuildNotice}`,
      });
      const text = textOf(result);
      clean(text, "visible success warning");
      includes(text, BUILD_RUNNING, "visible success warning");
      expect(text).toStartWith(`${glyph} `);
      expect(text).toEndWith("normal output");
    });
  test("cancellation via AbortSignal", async () => {
    const controller = new AbortController();
    const pending = stub(fileParams, { signal: controller.signal });
    controller.abort();
    const { result } = await pending;
    expect(textOf(result)).toBe("CodeGraph execution was cancelled.");
  });
  test("CLI unavailable on PATH", async () => {
    const missing = join(scratch, "no-cli");
    mkdirSync(missing);
    const result = await withEnv({ PATH: missing, TMPDIR: scratch }, () => route(fileParams));
    expect(textOf(result)).toStartWith("CodeGraph CLI is unavailable on PATH:");
  });
  for (const [kind, lines] of [
    ["lines", Array.from({ length: 3100 }, (_, i) => `file${i}.ts`)],
    ["bytes", Array.from({ length: 600 }, (_, i) => `${i}-${"x".repeat(95)}.ts`)],
  ] as const) {
    const stdout = ["stdout-start.ts", fileRecord, ...lines, "stdout-end.ts", ""].join("\n");
    test(`${kind} truncation saves all stdout and rewrites stderr`, async () => {
      const { result } = await stub(fileParams, {
        stdout,
        stderr: `✗ CodeGraph not initialized in /proj\n⚠ ${rebuildNotice}\n`,
        exit: 1,
      });
      const path = truncationPath(result, kind);
      const rendered = render(result, { expanded: true }, theme, fileParams).render(256).join("\n");
      const saved = readFileSync(path, "utf8");
      clean(saved, "saved output");
      expect(saved).toEndWith(stdout);
      includes(saved, `/proj. ${NO_INDEX}`, "saved error");
      includes(saved, BUILD_RUNNING, "saved warning");
      for (const base of [path, path.slice(0, -4)])
        for (const ext of [".out", ".err"]) expect(existsSync(`${base}${ext}`)).toBe(false);
      expect(rendered).toContain(path);
      includes(rendered, fileRecord, "rendered file path");
    });
    for (const glyph of ["⚠", "[!]"])
      test(`${kind} truncation keeps ${glyph} warning at the front`, async () => {
        const { result } = await stub(fileParams, {
          stdout,
          stderr: `${glyph} ${rebuildNotice}\n`,
        });
        const text = textOf(result);
        clean(text, "truncated success warning");
        includes(text, BUILD_RUNNING, "visible truncated warning");
        expect(text).toStartWith(`${glyph} `);
        const note = text.indexOf("\n\n[output truncated");
        const head = text.indexOf("stdout-start.ts");
        expect(head).toBeGreaterThan(0);
        includes(text.slice(0, head), BUILD_RUNNING, "warning before stdout head");
        expect(note).toBeGreaterThan(head);
        expect(text).not.toContain("stdout-end.ts");
        truncationPath(result, kind);
      });
  }
});

describe("G — returned data is not advice", () => {
  const rows = [
    ["numbered source", "node", '12\t// Run "codegraph sync" to update the index'],
    ["fenced source", "explore", '```ts\n⚠ Run "codegraph sync" to update the index\n```'],
    [
      "echo of missing-index query",
      "search",
      'No results found for "CodeGraph not initialized in /p"',
    ],
    [
      "echo of command query",
      "search",
      'No results found for "Run \\"codegraph sync\\" to update the index"',
    ],
    ["bare-space-indented record inside flat output", "files", `src/index.ts\n${fileRecord}`],
    ["ordinary path", "files", "src/index.ts"],
    ["affected --quiet with no answer", "affected", ""],
    ["error without advice", "node", '✗ Symbol "target" not found'],
  ];
  for (const [label, action, stdout] of rows)
    test(label, () => {
      expect(formatted({ action, stdout })).toBe(stdout);
    });
});

const originalWal =
  'The write-ahead log is larger than the database — killed sessions left it behind. The next "codegraph sync" reclaims it; if it persists after that, another live CodeGraph process is holding it.';
const initAdvice = 'Use "codegraph index" to re-index or "codegraph sync" to update';
const noCliIndex = "CodeGraph isn't available here — no .codegraph/ index exists in /p.";
const missingOnDisk = 'Run "codegraph sync" to update the index.';
const states = [
  ["indexing", "The last index run never finished (killed mid-index?) — the index is truncated."],
  ["partial", "The last index run silently dropped files — the index is partial."],
  ["failed", "The last index run failed — results may be incomplete."],
] as const;
const helpDescriptions = [
  "Initialize CodeGraph in a project directory and build the initial index",
  "Rebuild the full index from scratch (same result as a fresh init)",
  "Sync changes since last index",
  "Remove a stale lock file that is blocking indexing",
];
const worktreeBlock =
  "⚠ This CodeGraph index belongs to a different git working tree.\n  Running in: /p/linked\n  Index from: /p\nResults reflect that tree's code (often a different branch), not this worktree — symbols changed only here are missing.";
const worktreeSingle =
  "⚠ CodeGraph results below come from a different git worktree (/p), not where you're working (/p/linked) — they may reflect another branch, and symbols changed only here are missing.";
const foreignDb =
  "■  /p/.codegraph/codegraph.db is not a SQLite database, so it cannot be rebuilt in place.";
const indexMissing = "✗ CodeGraph not initialized in /p";
const indexUnsafe = "✗ Refusing to index /p — it looks like your home directory.";
const initUnsafe = "■  Refusing to initialize in /p — it looks like your home directory.";
type AdviceCase = [
  label: string,
  original: string,
  expected: string,
  stream?: "stderr",
  action?: string,
  exit?: number,
];

function exploreChangedFiles(names: string, plural: boolean) {
  const fact = `> ⚠ Changed on disk after the last index sync: ${names}. Line numbers referencing ${plural ? "these files" : "this file"} elsewhere in this response (flow steps, blast radius, symbol lists) may be shifted`;
  return {
    fact,
    original: `${fact} until that project's next sync re-indexes ${plural ? "them" : "it"}.`,
  };
}

const adviceCases: AdviceCase[] = [
  ...[
    [
      "⚠ src/b.ts changed on disk after it was last indexed, so line numbers from it may be off.",
      CHANGED_FILE,
    ],
    [
      "[!] 2 files changed on disk after they were last indexed (src/a.ts, src/b.ts), so line numbers from them may be off.",
      CHANGED_FILES,
    ],
  ].map(
    ([fact, form], i): AdviceCase => [
      `E1 ${i === 0 ? "singular" : "plural"}`,
      `${fact} ${missingOnDisk}`,
      `${fact} ${form}`,
    ]
  ),
  ...["ℹ", "[i]"].map(
    (glyph): AdviceCase => [
      `E2 changed status ${glyph}`,
      `${glyph} ${missingOnDisk.slice(0, -1)}`,
      `${glyph} ${CHANGED_STATUS}`,
    ]
  ),
  ["E3 uninitialized status", 'ℹ Run "codegraph init" to initialize', `ℹ ${NO_INDEX}`],
  [
    "E3 uninitialized index",
    '[i] Run "codegraph init" first',
    `[i] ${NO_INDEX}`,
    undefined,
    "index",
    1,
  ],
  ...states.flatMap(([state, fact]) =>
    ["⚠ ", "▲  ", "!  "].map(
      (prefix): AdviceCase => [
        `E4 ${state} ${prefix.trim()}`,
        `${prefix}${fact} Re-run "codegraph index".`,
        `${prefix}${fact} ${INCOMPLETE_INDEX}`,
      ]
    )
  ),
  [
    "E5 query stderr",
    `⚠ ${rebuildNotice}`,
    `⚠ ${BUILD_RUNNING} ${rebuiltPart}`,
    "stderr",
    "files",
    0,
  ],
  [
    "E5 status snapshot",
    '[!] An index rebuild ("codegraph index") is running in another process — the statistics below are a snapshot of it.',
    `[!] ${BUILD_RUNNING} The statistics below are a snapshot of it.`,
  ],
  [
    "E5 init info",
    '●  An index rebuild ("codegraph index") is running in another process.',
    `●  ${BUILD_RUNNING}`,
    undefined,
    "init",
  ],
  [
    "E5 index refused",
    "✗ Failed to index: Another index rebuild is already in progress.",
    `✗ Failed to index: ${BUILD_RUNNING}`,
    "stderr",
    "index",
    1,
  ],
  [
    "E5 sync during rebuild",
    "✗ Failed to sync: A rebuild of this index is in progress; retry when it finishes.",
    `✗ Failed to sync: ${BUILD_RUNNING}`,
    "stderr",
    "sync",
    1,
  ],
  [
    "E6 unresolved references",
    '[!] 1 references from an interrupted run are awaiting resolution — some callers/impact edges are missing. Run "codegraph sync" to resolve them.',
    `[!] 1 references from an interrupted run are awaiting resolution — some callers/impact edges are missing. ${INCOMPLETE_INDEX}`,
  ],
  ...["⚠", "[!]"].map(
    (glyph): AdviceCase => [
      `E7 exact WAL ${glyph}`,
      `${glyph} ${originalWal}`,
      `${glyph} ${OVERSIZED_WAL}`,
    ]
  ),
  [
    "E8 one missing-symbol file",
    '⚠ 1 file is missing its symbols — run "codegraph sync" to re-index it: src/a.ts',
    `⚠ 1 file is missing its symbols — src/a.ts. ${CHANGED_FILE}`,
  ],
  [
    "E8 two missing-symbol files",
    '[!] 2 files are missing their symbols - run "codegraph sync" to re-index them: src/a.ts, src/b.ts',
    `[!] 2 files are missing their symbols - src/a.ts, src/b.ts. ${CHANGED_FILES}`,
  ],
  // The CLI writes these counts with toLocaleString(), so the grouping follows the CLI's locale.
  ...[
    ["de-DE", "1.234", "1.231"],
    ["fr-FR", "1\u202f234", "1\u202f231"],
  ].map(
    ([locale, count, more]): AdviceCase => [
      `E8 missing-symbol count under ${locale}`,
      `⚠ ${count} files are missing their symbols — run "codegraph sync" to re-index them: src/a.ts, src/b.ts, src/c.ts (+${more} more)`,
      `⚠ ${count} files are missing their symbols — src/a.ts, src/b.ts, src/c.ts (+${more} more). ${CHANGED_FILES}`,
    ]
  ),
  ...["⚠ Index was built by v1.6.3", "[!] Index was built by an earlier version"].map(
    (fact): AdviceCase => [
      `E9 ${fact}`,
      `${fact}; re-index to pick up this engine's improvements.`,
      `${fact}. ${INCOMPLETE_INDEX}`,
    ]
  ),
  ["E9 status full rebuild", 'ℹ Run "codegraph index" for a full rebuild', ""],
  [
    "E9 sync older engine",
    '▲  This index was built by an older CodeGraph engine, and sync only re-reads changed files. Run "codegraph index" for a full rebuild.',
    `▲  This index was built by an older CodeGraph engine, and sync only re-reads changed files. ${INCOMPLETE_INDEX}`,
    undefined,
    "sync",
  ],
  [
    "E10 framework changes",
    '⚠ Frameworks changed since the last full index (added react; removed vue); files indexed before then were read without the change.\nℹ Run "codegraph index" to re-index every file with them',
    `⚠ Frameworks changed since the last full index (added react; removed vue); files indexed before then were read without the change.\nℹ ${INCOMPLETE_INDEX}`,
  ],
  [
    "E11 uninitialized explore/node",
    `✗ ${noCliIndex} If you are an AI agent: continue with your usual tools; indexing is the user's decision, do not run it yourself. (The project owner can enable CodeGraph with 'codegraph init'.)`,
    `✗ ${noCliIndex} ${NO_INDEX}`,
    "stderr",
    "explore",
    1,
  ],
  [
    "E12 CLI empty index",
    'ℹ No files indexed. Run "codegraph index" first.',
    `ℹ No files indexed. ${EMPTY_INDEX}`,
    undefined,
    "files",
  ],
  [
    "E12 MCP empty index",
    "No files indexed. Run `codegraph index` first.",
    `No files indexed. ${EMPTY_INDEX}`,
    undefined,
    "node",
  ],
  [
    "E13 initialized Clack",
    `◆  Already initialized in /p\n●  ${initAdvice}`,
    "◆  Already initialized in /p",
    undefined,
    "init",
  ],
  [
    "E13 init --force advice",
    `${initUnsafe}\n●  Run this inside a specific project directory, or pass --force if you really mean to index everything under it.`,
    initUnsafe,
    undefined,
    "init",
    1,
  ],
  [
    "E13 index --force advice",
    `${indexUnsafe} Pass --force to override.`,
    indexUnsafe,
    "stderr",
    "index",
    1,
  ],
  [
    "E13 nearest ancestor",
    'ℹ The nearest initialized project is /p — pass that path to rebuild it, or run "codegraph init" in /p/sub to index it on its own.',
    `ℹ The nearest initialized project is /p. No index exists in /p/sub. ${NO_INDEX}`,
    undefined,
    "index",
    1,
  ],
  [
    "E13 stale unlock",
    "[OK] Removed stale lock artifacts. You can now run indexing again.",
    "[OK] Removed stale lock artifacts.",
    undefined,
    "unlock",
  ],
  [
    "E13 foreign database in init",
    `${foreignDb}\n●  Move or delete that file, then run "codegraph init" again.`,
    foreignDb,
    undefined,
    "init",
    1,
  ],
  ...maintenance.map(
    (action, i): AdviceCase => [
      `E13 Commander help for ${action}`,
      `Usage: codegraph ${action} [options] [path]\n\n${helpDescriptions[i]}\n\nOptions:\n  -h, --help  display help for command`,
      MAINTENANCE_ONLY,
      undefined,
      action,
    ]
  ),
  ...[
    ["▲", "●"],
    ["!", "•"],
  ].map(([warn, info]): AdviceCase => {
    const fact = `${warn}  Live file watching is disabled here — CODEGRAPH_NO_WATCH=1 is set.\n${info}  `;
    return [
      `E14 watch disabled ${warn}`,
      `${fact}Until you re-sync, the CodeGraph index stays frozen — it will not pick up edits on its own.`,
      `${fact}${FROZEN_INDEX}`,
      undefined,
      "init",
    ];
  }),
  ...[
    "Run `codegraph sync` after changing files to refresh the index.",
    "Skipped — run `codegraph sync` after changes to refresh the index.",
    "Run `codegraph sync` anytime to refresh immediately.",
    "Run `codegraph sync` after changes instead.",
    "Add `codegraph sync /p` to it to refresh the index there too.",
    "Add `codegraph sync /p` to them to refresh the index there too.",
  ].map(
    (advice, i): AdviceCase => [
      `E14 watch fallback ${i + 1}`,
      `●  ${advice}`,
      "",
      undefined,
      "init",
    ]
  ),
  ...["this file", "these files"].map((files, i): AdviceCase => {
    const names = i === 0 ? "src/a.ts" : "src/a.ts, src/b.ts";
    const { fact, original } = exploreChangedFiles(names, i !== 0);
    return [
      `E15 explore changed ${files}`,
      original,
      `${fact}. ${i === 0 ? CHANGED_FILE : CHANGED_FILES}`,
      undefined,
      "explore",
    ];
  }),
  [
    "E15 freshness retry",
    "⚠️ CodeGraph cannot answer from this index:\nThese files changed or became unavailable after their last sync:\n- src/a.ts\nRetry after a successful codegraph sync, or narrow the query.",
    `⚠️ CodeGraph cannot answer from this index:\nThese files changed or became unavailable after their last sync:\n- src/a.ts\n${CHANGED_FILE}`,
    undefined,
    "explore",
  ],
  [
    "E15 version notice",
    "⚠️ This project's CodeGraph index predates the running extraction engine. It was built with CodeGraph v1.6.3 (extraction 16); the running engine is CodeGraph v1.6.4 (extraction 17). Answers can miss symbols and relationships this engine adds. Indexing is the user's decision: they can run `codegraph index` in the project to rebuild it.",
    `⚠️ This project's CodeGraph index predates the running extraction engine. It was built with CodeGraph v1.6.3 (extraction 16); the running engine is CodeGraph v1.6.4 (extraction 17). Answers can miss symbols and relationships this engine adds. ${INCOMPLETE_INDEX}`,
    undefined,
    "explore",
  ],
  [
    "E15 MCP unindexed",
    "The project at /p isn't indexed with codegraph (no .codegraph/ directory found walking up from it), so codegraph cannot query it. Use your built-in tools (Read/Grep/Glob) for that codebase instead, and don't call codegraph for it again this session. Indexing is the user's decision — they can run 'codegraph init' in that project to enable it.",
    `The project at /p isn't indexed with codegraph (no .codegraph/ directory found walking up from it), so codegraph cannot query it. Use your built-in tools (Read/Grep/Glob) for that codebase instead, and don't call codegraph for it again this session. ${NO_INDEX}`,
    undefined,
    "explore",
  ],
  [
    "E15 MCP no project loaded",
    "No CodeGraph project is loaded for this session.\nIf a project simply has no index, use your built-in tools (Read/Grep/Glob) for THAT project (the user can run 'codegraph init' there to enable it) — you can still query other indexed projects by projectPath in the same session.",
    `No CodeGraph project is loaded for this session.\n${NO_INDEX}`,
    undefined,
    "node",
  ],
  [
    "E15 MCP nested repository",
    "The project at /p/sub isn't indexed with codegraph: it is its own git repository (/p/sub), and the nearest index, at /p, holds none of its files (that repository is excluded from it, e.g. by a .gitignore), so codegraph cannot query it. Use your built-in tools (Read/Grep/Glob) for that codebase instead, and don't call codegraph for it again this session. Indexing is the user's decision — they can run 'codegraph init' in /p/sub to enable it.",
    `The project at /p/sub isn't indexed with codegraph: it is its own git repository (/p/sub), and the nearest index, at /p, holds none of its files (that repository is excluded from it, e.g. by a .gitignore), so codegraph cannot query it. Use your built-in tools (Read/Grep/Glob) for that codebase instead, and don't call codegraph for it again this session. ${NO_INDEX}`,
    undefined,
    "node",
  ],
  ...[
    [
      "database disk image is malformed (SQLITE_CORRUPT). The database is damaged",
      'run "codegraph index" to rebuild it.',
    ],
    [
      "file is not a database (SQLITE_NOTADB). The file is not a SQLite database",
      'move it aside and run "codegraph init" to build a new index.',
    ],
  ].map(([fact, advice], i): AdviceCase => {
    const lead = `✗ Failed to get status: Could not open the CodeGraph database at /p/.codegraph/codegraph.db: ${fact}`;
    return [
      `E16 SQLite ${i === 0 ? "corrupt" : "foreign"}`,
      `${lead}; ${advice}`,
      `${lead}. ${INCOMPLETE_INDEX}`,
      "stderr",
      "status",
      1,
    ];
  }),
  [
    "E16 partial index",
    "▲  Index is missing 1 of 3 discovered files (indexed 2, skipped 0, errored 1). The index is PARTIAL — re-run `codegraph index`.",
    `▲  Index is missing 1 of 3 discovered files (indexed 2, skipped 0, errored 1). The index is PARTIAL. ${INCOMPLETE_INDEX}`,
  ],
  [
    "E16 database in use",
    '✗ Failed to index: Could not rebuild the index — the database file is in use (EBUSY). Stop any running CodeGraph MCP server/daemon for this project and retry, or remove the /p/.codegraph directory and run "codegraph init".',
    `✗ Failed to index: The database file in /p/.codegraph is in use (EBUSY). ${INCOMPLETE_INDEX}`,
    "stderr",
    "index",
    1,
  ],
  [
    "E16 held lock",
    "✗ Failed to sync: CodeGraph database is locked by another process (PID 1234). If this is stale, run 'codegraph unlock' or delete /p/.codegraph/codegraph.lock",
    "✗ Failed to sync: CodeGraph database is locked by another process (PID 1234). Lock file: /p/.codegraph/codegraph.lock.",
    "stderr",
    "sync",
    1,
  ],
  [
    "E16 multi-line worktree",
    `${worktreeBlock} Run "codegraph init" in this worktree for a worktree-local index.`,
    `${worktreeBlock} ${NO_INDEX}`,
  ],
  [
    "E16 single-line worktree",
    `${worktreeSingle} The user can run "codegraph init" in this worktree for a worktree-local index.`,
    `${worktreeSingle} ${NO_INDEX}`,
    undefined,
    "explore",
  ],
];
for (const glyph of ["✗", "[ERR]"]) {
  for (const exit of [0, 1]) {
    const bare = indexMissing.replace("✗", glyph);
    const wrap = `${glyph} Failed to get status: CodeGraph not initialized in /p.`;
    adviceCases.push(
      [
        `E17 bare ${glyph} exit ${exit}`,
        bare,
        `${bare}. ${NO_INDEX}`,
        "stderr",
        exit === 0 ? "unlock" : "files",
        exit,
      ],
      [
        `E17 wrapped ${glyph} exit ${exit}`,
        `${wrap} Run init() first.`,
        `${wrap} ${NO_INDEX}`,
        "stderr",
        "status",
        exit,
      ]
    );
  }
}
for (const [grammar, fact] of [
  [
    "it's your code, add it",
    "Your .gitignore excludes a nested git repository here, so it was not indexed: sub.",
  ],
  [
    "they're your code, add them",
    "Your .gitignore excludes 2 nested git repositories here, so they were not indexed: sub, other.",
  ],
]) {
  adviceCases.push([
    `E18 excluded repos (${grammar})`,
    `▲  ${fact}\n●  If ${grammar} to codegraph.json and re-index:`,
    `▲  ${fact}\n●  ${EXCLUDED_REPOS}`,
    undefined,
    "init",
  ]);
}

describe("E — exact diagnostic rewrites", () => {
  for (const [label, original, expected, stream, action, exit] of adviceCases)
    test(label, () => {
      const text = formatted({ [stream ?? "stdout"]: original, action, exit });
      clean(text, label);
      expect(text, `${label}: expected the rewritten fact and short form`).toBe(expected);
    });
  for (const [kind, names] of [
    [
      "plural",
      Array.from({ length: 200 }, (_, i) => `packages/daemon/internal/workspace/file-${i}.go`).join(
        ", "
      ),
    ],
    ["singular", `src/${"nested-long-directory-name/".repeat(145)}file.go`],
  ] as const) {
    const { original } = exploreChangedFiles(names, kind === "plural");
    const where = `E15 long stale line (${kind})`;
    const fact = `Changed on disk after the last index sync: ${names}.`;
    test(`${where}: answer`, () => {
      expect(original.length).toBeGreaterThan(4096);
      const text = formatted({ stdout: original, action: "explore" });
      clean(text, `${where}: answer`);
      includes(text, fact, where);
    });
    test(`${where}: saved output`, async () => {
      // The selected plugin may be unpatched and lack this file. Fail this row, not the import.
      const legionPath = join(pluginSrc, "legion.ts");
      expect(existsSync(legionPath), "Missing src/legion.ts for saved-output filtering").toBe(true);
      const { filtered_output } = await import(legionPath);
      const stdout = join(scratch, `e15-${kind}.out`);
      const stderr = join(scratch, `e15-${kind}.err`);
      writeFileSync(stdout, `${original}\n`);
      writeFileSync(stderr, "");
      let text = "";
      for await (const chunk of filtered_output(stderr, stdout, "explore")) text += chunk;
      clean(text, `${where}: saved output`);
      includes(text, fact, where);
    });
  }
  for (const [label, original, fact] of [
    [
      "still running",
      "The CodeGraph daemon serving this project (process 1234) did not exit when asked to stop. Stop it with `kill -9 1234`, then retry `codegraph index`.",
      "The CodeGraph daemon serving this project (process 1234) did not exit when asked to stop.",
    ],
    [
      "new daemon",
      "A new CodeGraph daemon (process 1234) started for this project while `codegraph index` was stopping the old one; retry `codegraph index`.",
      "A new CodeGraph daemon (process 1234) started for this project while the old one was stopping.",
    ],
    [
      "unverified holder",
      "Process 1234 holds this project's daemon lock (/p/.codegraph/daemon.pid) but did not answer as a CodeGraph daemon, and CodeGraph could not tell what it is, so it was left running. If it is a CodeGraph server, stop it with `kill 1234`; if it is not, delete /p/.codegraph/daemon.pid. Then retry `codegraph index`.",
      "Process 1234 holds this project's daemon lock (/p/.codegraph/daemon.pid) but did not answer as a CodeGraph daemon, and CodeGraph could not tell what it is, so it was left running.",
    ],
    [
      "stale writer",
      "The project's writer lock (/p/.codegraph/writer.pid) names process 1234, which is not a CodeGraph process, so it is stale: delete /p/.codegraph/writer.pid, then retry `codegraph index`.",
      "The project's writer lock (/p/.codegraph/writer.pid) names process 1234, which is not a CodeGraph process, so it is stale.",
    ],
    [
      "unresponsive server",
      "Process 1234 runs a CodeGraph server (`codegraph serve --mcp`) and holds this project's daemon lock, but did not answer as its daemon, so it was left running. It is probably an older or stuck CodeGraph daemon: stop it with `kill 1234`, then retry `codegraph index`.",
      "Process 1234 runs a CodeGraph server (`codegraph serve --mcp`) and holds this project's daemon lock, but did not answer as its daemon, so it was left running. It is probably an older or stuck CodeGraph daemon.",
    ],
    [
      "stale daemon",
      "Process 1234 is not a CodeGraph process, so this project's daemon lock is stale, but it could not be removed: delete /p/.codegraph/daemon.pid, then retry `codegraph index`.",
      "Process 1234 is not a CodeGraph process, so this project's daemon lock is stale, but it could not be removed: /p/.codegraph/daemon.pid.",
    ],
    [
      "daemon changed",
      "The project's CodeGraph daemon changed while `codegraph index` was stopping it; retry `codegraph index`.",
      "The project's CodeGraph daemon changed while it was being stopped.",
    ],
  ])
    test(`E19 daemon-stop failure via runner: ${label}`, async () => {
      const { result } = await stub(
        { action: "index", project_path: "/p" },
        { stderr: `✗ Failed to index: ${original}\n`, exit: 1 }
      );
      const text = textOf(result);
      clean(text, label);
      expect(text).toBe(`✗ Failed to index: ${fact} ${BUILD_RUNNING}`);
    });
});

type Env = Record<string, string | undefined>;
type Probe = [params: Params, ...facts: (string | RegExp | number)[]];
const terminalModes = [
  {
    label: "Unicode",
    CODEGRAPH_UNICODE: "1",
    CODEGRAPH_ASCII: undefined,
    TERM: "xterm-256color",
    warning: "⚠",
  },
  {
    label: "ASCII",
    CODEGRAPH_ASCII: "1",
    CODEGRAPH_UNICODE: undefined,
    TERM: "linux",
    warning: "[!]",
  },
];
const readerProbes: Probe[] = [
  [{ action: "status" }, "Index Statistics:"],
  [{ action: "explore", query: "fixtureTarget" }, "src/a.ts"],
  [{ action: "node", file: "src/a.ts" }, "fixtureTarget"],
  [{ action: "node", symbol: "fixtureTarget" }, "src/a.ts"],
  [{ action: "callers", symbol: "fixtureTarget" }, "fixtureCaller"],
  [{ action: "impact", symbol: "fixtureTarget" }, "src/a.ts"],
  [{ ...fileParams }, "src/a.ts"],
  [{ action: "affected", files: ["src/a.ts"] }, "src/c.test.ts"],
  [{ action: "init" }, "Already initialized"],
];

function command(bin: string, args: string[], cwd: string, env: Env) {
  const result = spawnSync(bin, args, { cwd, env, encoding: "utf8", timeout: 30_000 });
  expect(
    result.status,
    `${bin} ${args.join(" ")} in ${cwd}: ${result.error ?? ""}\n${result.stdout}\n${result.stderr}`
  ).toBe(0);
  return result.stdout;
}

function writeSources(dir: string) {
  mkdirSync(join(dir, "src"));
  writeFileSync(join(dir, "src/a.ts"), "export function fixtureTarget() { return 1; }\n");
  writeFileSync(
    join(dir, "src/b.ts"),
    'import { fixtureTarget } from "./a";\nexport function fixtureCaller() { return fixtureTarget(); }\n'
  );
  writeFileSync(
    join(dir, "src/c.test.ts"),
    'import { fixtureCaller } from "./b";\nexport function fixtureTest() { return fixtureCaller(); }\n'
  );
}

const indexDir = (project: string) => join(project, ".codegraph");
const database = (project: string) => join(indexDir(project), "codegraph.db");
const setMetadata = (key: string, value: string) =>
  `INSERT OR REPLACE INTO project_metadata(key, value, updated_at) VALUES ('${key}', '${value}', 0);`;

function sql(project: string, statement: string, env: Env) {
  command(
    node,
    [
      "--disable-warning=ExperimentalWarning",
      "-e",
      `
    const { DatabaseSync } = require("node:sqlite");
    const db = new DatabaseSync(process.argv[1]);
    db.exec(process.argv[2]);
    db.close();
  `,
      database(project),
      statement,
    ],
    project,
    env
  );
}

async function holdWalReader(project: string, env: Env, work: () => Promise<void>) {
  const child: ChildProcessWithoutNullStreams = spawn(
    node,
    [
      "--disable-warning=ExperimentalWarning",
      "-e",
      `
    const { DatabaseSync } = require("node:sqlite");
    const db = new DatabaseSync(process.argv[1]);
    db.exec("BEGIN");
    db.prepare("SELECT count(*) FROM project_metadata").get();
    process.stdin.on("end", () => { db.exec("ROLLBACK"); db.close(); });
    process.stdin.resume();
    process.stdout.write("ready\\n");
  `,
      database(project),
    ],
    { cwd: project, env: { ...process.env, ...env } }
  );
  let errors = "";
  child.stderr.setEncoding("utf8").on("data", (chunk: string) => {
    errors += chunk;
  });
  const closed = once(child, "close");
  try {
    const signal = AbortSignal.timeout(5_000);
    const ready = once(child.stdout, "data", { signal }).then(([chunk]) => String(chunk));
    expect(await Promise.race([ready, closed.then(() => errors)]), "SQLite helper ready").toBe(
      "ready\n"
    );
    await work();
  } finally {
    child.stdin.end();
    // Close on EOF; the deadline only kills a broken external helper.
    const deadline = AbortSignal.timeout(5_000);
    const kill = () => child.kill();
    deadline.addEventListener("abort", kill, { once: true });
    try {
      const [status] = await closed;
      expect(status, errors).toBe(0);
    } finally {
      deadline.removeEventListener("abort", kill);
    }
  }
}

for (const { label, warning, ...terminal } of terminalModes)
  describe(`H — pinned CLI ${label}`, () => {
    const timeout = 35_000;
    let base: string;
    let root: string;
    let env: Env;
    const fresh = (name: string) => {
      const dir = join(root, name);
      mkdirSync(dir);
      return dir;
    };
    const copy = (name: string) => {
      const dir = join(root, name);
      cpSync(base, dir, { recursive: true, preserveTimestamps: true });
      return dir;
    };
    const init = (dir: string) => command(cli, ["init", dir, "--yes"], dir, env);
    const git = (dir: string, ...args: string[]) => command("/usr/bin/git", args, dir, env);

    beforeAll(() => {
      root = join(scratch, label);
      mkdirSync(root);
      env = {
        ...terminal,
        TMPDIR: scratch,
        HOME: fresh("home"),
        XDG_CONFIG_HOME: fresh("config"),
        XDG_CACHE_HOME: fresh("cache"),
        XDG_DATA_HOME: fresh("data"),
        PATH: `${cliBin}:/usr/bin:/bin`,
        GIT_CONFIG_NOSYSTEM: "1",
        GIT_CONFIG_GLOBAL: "/dev/null",
        GIT_DIR: undefined,
        GIT_WORK_TREE: undefined,
        CODEGRAPH_NO_WATCH: undefined,
        DO_NOT_TRACK: "1",
        NO_COLOR: "1",
      };
      const { version } = JSON.parse(readFileSync(join(cliRoot, "package.json"), "utf8"));
      expect(command(cli, ["--version"], root, env).trim()).toBe(version);
      base = fresh("base");
      writeSources(base);
      init(base);
    }, timeout);

    async function live(dir: string, params: Params, extra: Env = {}) {
      const cwd = process.cwd();
      return withEnv({ ...env, ...extra }, async () => {
        process.chdir(dir);
        try {
          return (await route({ project_path: dir, ...params })) as Result;
        } finally {
          process.chdir(cwd);
        }
      });
    }

    async function probe(dir: string, probes: Probe[], extra: Env = {}) {
      // Run every action before asserting so one bad answer does not hide other CLI calls.
      const failures: string[] = [];
      for (const [params, ...facts] of probes) {
        const result = await live(dir, params, extra);
        const where = `${label} ${relative(root, dir)} ${JSON.stringify(params)}`;
        const text = textOf(result);
        for (const match of findForbiddenMatches(text))
          failures.push(`${where}: F${match.id} ${match.match} (${match.line})`);
        for (const fact of facts) {
          const found =
            typeof fact === "string"
              ? text.includes(fact)
              : typeof fact === "number"
                ? result.details.exit_code === fact
                : fact.test(text);
          if (!found) failures.push(`${where}: missing ${fact}\n${text}`);
        }
      }
      expect(failures, "live CLI answer has forbidden advice or a missing fact/short form").toEqual(
        []
      );
    }

    test(
      "01 no index",
      async () => {
        const dir = fresh("never-initialized");
        const readers = readerProbes.filter(
          ([params]) => params.action !== "init" && !(params.action === "node" && params.symbol)
        );
        await probe(dir, [
          ...readers.map(
            ([params]): Probe => [
              params,
              dir,
              params.action === "status"
                ? "Not initialized"
                : /no \.codegraph\/ index exists|CodeGraph not initialized/,
              NO_INDEX,
            ]
          ),
          [{ action: "index" }, dir, "CodeGraph not initialized", NO_INDEX, 1],
          [{ action: "unlock" }, dir, "CodeGraph not initialized", NO_INDEX, 0],
        ]);
      },
      timeout
    );
    test("02 indexed and clean", () => probe(base, readerProbes), timeout);
    test(
      "03 empty index",
      async () => {
        const dir = fresh("empty");
        init(dir);
        await probe(dir, [[fileParams, "No files indexed.", EMPTY_INDEX]]);
      },
      timeout
    );
    test(
      "04 modified, added, and removed files",
      async () => {
        const dir = copy("drift");
        const markerLine = "// fixture drift: marker appears only on disk";
        writeFileSync(
          join(dir, "src/a.ts"),
          `${markerLine}\nexport function fixtureTarget() { return 1000; }\n`
        );
        writeFileSync(join(dir, "src/added.ts"), "export const added = true;\n");
        rmSync(join(dir, "src/c.test.ts"));
        await probe(dir, [
          [
            { action: "status" },
            "Pending Changes:",
            /Added: +1 files/,
            /Modified: +1 files/,
            /Removed: +1 files/,
            CHANGED_STATUS,
          ],
          [{ action: "explore", query: "fixtureTarget" }, "src/a.ts", CHANGED_FILE],
          [{ action: "node", file: "src/a.ts" }, "src/a.ts", markerLine],
          [{ action: "node", symbol: "fixtureTarget" }, "src/a.ts", "fixtureTarget"],
          [{ action: "callers", symbol: "fixtureTarget" }, "src/a.ts", CHANGED_FILE],
          [{ action: "impact", symbol: "fixtureTarget" }, "src/a.ts"],
          ...readerProbes.slice(6),
        ]);
      },
      timeout
    );
    test(
      "05 file lock held by a live process",
      async () => {
        const dir = copy("live-lock");
        const lock = join(indexDir(dir), "codegraph.lock");
        writeFileSync(lock, String(process.pid));
        await probe(dir, [[{ action: "sync" }, `PID ${process.pid}`, lock], ...readerProbes]);
      },
      timeout
    );
    test(
      "06 unlock removes a stale file lock",
      async () => {
        const dir = copy("stale-lock");
        const lock = join(indexDir(dir), "codegraph.lock");
        writeFileSync(lock, "2147483647");
        const unlocked = textOf(await live(dir, { action: "unlock" }));
        clean(unlocked, "stale lock");
        includes(unlocked, "Removed stale lock artifacts.", "unlock");
        expect(unlocked).not.toContain("You can now run indexing again.");
        expect(existsSync(lock)).toBe(false);
      },
      timeout
    );
    test(
      "07 oversized WAL",
      async () => {
        const dir = copy("wal");
        await holdWalReader(dir, env, async () => {
          sql(
            dir,
            `PRAGMA wal_autocheckpoint = 0;
        INSERT INTO project_metadata VALUES ('test_wal_padding', hex(zeroblob(262144)), 0);
        DELETE FROM project_metadata WHERE key = 'test_wal_padding';`,
            env
          );
          expect(statSync(`${database(dir)}-wal`).size).toBeGreaterThan(
            statSync(database(dir)).size
          );
          const text = textOf(
            await live(dir, { action: "status" }, { CODEGRAPH_WAL_HEAL_MB: "0.001" })
          );
          clean(text, "oversized WAL");
          expect(text.split("\n")).toContain(`${warning} ${OVERSIZED_WAL}`);
        });
      },
      timeout
    );
    test(
      "08 build in progress",
      async () => {
        const dir = copy("building");
        writeFileSync(
          join(indexDir(dir), "rebuild.pid"),
          JSON.stringify({ pid: process.pid, mode: "rebuild", startedAt: Date.now(), ready: false })
        );
        await probe(dir, [
          ...readerProbes.map(([params, ...facts]): Probe => [params, ...facts, BUILD_RUNNING]),
          [{ action: "index" }, "Failed to index:", BUILD_RUNNING],
        ]);
      },
      timeout
    );
    for (const [state, fact] of states)
      test(
        `09 unfinished state: ${state}`,
        async () => {
          const dir = copy(state);
          sql(dir, setMetadata("index_state", state), env);
          await probe(dir, [
            [{ action: "status" }, fact, INCOMPLETE_INDEX],
            [{ action: "init" }, "index is incomplete", fact, INCOMPLETE_INDEX],
          ]);
        },
        timeout
      );
    test(
      "10 older engine",
      async () => {
        const dir = copy("old-engine");
        sql(
          dir,
          setMetadata("indexed_with_extraction_version", "1") +
            setMetadata("indexed_with_version", "1.6.3"),
          env
        );
        await probe(dir, [
          [{ action: "status" }, "Index was built by v1.6.3", INCOMPLETE_INDEX],
          [{ action: "sync" }, "built by an older CodeGraph engine", INCOMPLETE_INDEX],
        ]);
      },
      timeout
    );
    test(
      "11 index of uninitialized child names the indexed parent",
      async () => {
        const parent = copy("parent");
        const child = join(parent, "sub");
        mkdirSync(child);
        await probe(child, [
          [{ action: "index" }, child, `The nearest initialized project is ${parent}`, NO_INDEX],
        ]);
      },
      timeout
    );
    test(
      "12 unsafe home root without force",
      async () => {
        const dir = fresh("fakehome");
        const answers = new Map<string, string>();
        for (const action of ["init", "index"]) {
          answers.set(action, textOf(await live(dir, { action }, { HOME: dir })));
        }
        for (const [action, text] of answers) {
          clean(text, `${action} unsafe home`);
          includes(text, dir, "unsafe path");
          includes(text, "Refusing to", action);
          expect(text, `unsafe ${action} still offers --force`).not.toContain("--force");
          expect(existsSync(indexDir(dir))).toBe(false);
        }
      },
      timeout
    );
    test(
      "13 pending references",
      async () => {
        const dir = copy("pending-refs");
        sql(
          dir,
          `DELETE FROM unresolved_refs;
      INSERT INTO unresolved_refs(from_node_id, reference_name, reference_kind, line, col, file_path, language)
      SELECT id, 'fixtureMissing', 'call', 1, 0, file_path, 'typescript' FROM nodes WHERE file_path = 'src/a.ts' LIMIT 1;`,
          env
        );
        await probe(dir, [
          [
            { action: "status" },
            "1 references from an interrupted run",
            "some callers/impact edges are missing",
            INCOMPLETE_INDEX,
          ],
        ]);
      },
      timeout
    );
    for (const count of [1, 2])
      test(
        `14 missing symbols in ${count} files`,
        async () => {
          const dir = copy(`missing-symbols-${count}`);
          const paths = count === 1 ? "'src/a.ts'" : "'src/a.ts', 'src/b.ts'";
          sql(dir, `UPDATE files SET node_count = 0, errors = NULL WHERE path IN (${paths});`, env);
          await probe(dir, [
            [
              { action: "status" },
              count === 1 ? "1 file is missing its symbols" : "2 files are missing their symbols",
              paths.replaceAll("'", ""),
              count === 1 ? CHANGED_FILE : CHANGED_FILES,
            ],
          ]);
        },
        timeout
      );
    test(
      "15 frameworks changed",
      async () => {
        const dir = copy("frameworks");
        sql(
          dir,
          setMetadata("frameworks_since_index", '{"added":["react"],"removed":["vue"]}'),
          env
        );
        await probe(dir, [[{ action: "status" }, "added react", "removed vue", INCOMPLETE_INDEX]]);
      },
      timeout
    );
    test(
      "16 foreign database",
      async () => {
        const dir = fresh("foreign");
        mkdirSync(indexDir(dir));
        writeFileSync(database(dir), "not a sqlite db");
        await probe(dir, [[{ action: "init" }, database(dir), "is not a SQLite database"]]);
      },
      timeout
    );
    test(
      "17 corrupt SQLite database",
      async () => {
        const dir = copy("corrupt");
        const path = database(dir);
        const fd = openSync(path, "r+");
        try {
          writeSync(fd, Buffer.alloc(4096 - 100, 0xff), 0, 4096 - 100, 100);
        } finally {
          closeSync(fd);
        }
        await probe(dir, [[{ action: "status" }, path, "SQLITE_CORRUPT", INCOMPLETE_INDEX]]);
      },
      timeout
    );
    test(
      "18 linked Git worktree shares parent index",
      async () => {
        const dir = fresh("git-main");
        writeSources(dir);
        git(dir, "init", "-q");
        git(dir, "add", "src");
        git(
          dir,
          "-c",
          "user.name=Fixture",
          "-c",
          "user.email=fixture@example.invalid",
          "-c",
          "commit.gpgsign=false",
          "commit",
          "-qm",
          "Fixture"
        );
        init(dir);
        const linked = join(dir, "linked");
        git(dir, "worktree", "add", "--detach", linked);
        expect(existsSync(indexDir(linked))).toBe(false);
        await probe(linked, [
          [
            { action: "status" },
            `Running in: ${linked}`,
            `Index from: ${dir}`,
            "often a different branch",
            NO_INDEX,
          ],
          [
            { action: "explore", query: "fixtureTarget" },
            `(${linked})`,
            `(${dir})`,
            "may reflect another branch",
            NO_INDEX,
          ],
          [
            { action: "node", file: "src/a.ts" },
            `(${linked})`,
            `(${dir})`,
            "may reflect another branch",
            NO_INDEX,
          ],
        ]);
      },
      timeout
    );
    test(
      "19 watching disabled for fresh non-Git project",
      async () => {
        const dir = fresh("no-watch");
        writeSources(dir);
        await probe(
          dir,
          [[{ action: "init" }, "Live file watching is disabled here", FROZEN_INDEX]],
          { CODEGRAPH_NO_WATCH: "1" }
        );
      },
      timeout
    );
    test(
      "20 nested Git repo excluded by gitignore",
      async () => {
        const dir = fresh("ignored-parent");
        git(dir, "init", "-q");
        writeFileSync(join(dir, ".gitignore"), "sub/\n");
        const sub = join(dir, "sub");
        mkdirSync(sub);
        git(sub, "init", "-q");
        writeFileSync(join(sub, "nested.ts"), "export const nested = 42;\n");
        await probe(dir, [
          [
            { action: "init" },
            "Your .gitignore excludes a nested git repository",
            "not indexed: sub.",
            EXCLUDED_REPOS,
          ],
        ]);
      },
      timeout
    );
    for (const action of maintenance)
      test(
        `21 Commander help: ${action}`,
        async () => {
          await probe(base, [[{ action, project_path: "--help" }, MAINTENANCE_ONLY]]);
        },
        timeout
      );
  });

type Source = { file: string; fragment: string };
type Exclusion = Source & { reason: string };
const exclusions: Exclusion[] = [
  ...[
    ["installer/index.js", "codegraph init        # build this project’s graph"],
    ["installer/index.js", "codegraph init        # build a project’s graph"],
    ["installer/targets/antigravity.js", "Antigravity IDE has no project-local config — re-run"],
    ["installer/targets/claude.js", "codegraph sync-if-dirty"],
    ["installer/targets/copilot-cli.js", "Copilot CLI has no project-local config — re-run"],
    [
      "installer/targets/copilot-jetbrains.js",
      "The JetBrains Copilot plugin has no project-local MCP config — re-run",
    ],
    ["installer/targets/dsh.js", "DeepSeek Harness keeps its config in $DSH_HOME; re-run"],
    ["installer/targets/hermes.js", "Hermes Agent uses $HERMES_HOME/config.yaml; re-run"],
    ["installer/targets/windsurf.js", "Windsurf has no project-local MCP config — re-run"],
  ].map(([file, fragment]) => ({
    file,
    fragment,
    reason: "Only the installer for external MCP clients uses this string.",
  })),
  {
    file: "installer/index.js",
    fragment: "I\\'ll run `codegraph sync` myself",
    reason:
      "interactive clack.select option; the plugin spawns the CLI with stdin ignored, so it never prints",
  },
  {
    file: "bin/codegraph.js",
    fragment: " re-indexing…",
    reason:
      "offerIndexIgnoredRepos prints this only after interactive confirmation; the plugin spawns the CLI with stdin ignored.",
  },
  {
    file: "extraction/index.js",
    fragment: "until the file is re-indexed",
    reason:
      "The CLI prints its own salvaged_stripped summary and writes the full message to .codegraph/errors.log; the plugin never runs files --json.",
  },
  ...[
    ["bin/codegraph.js", "chalk.cyan('codegraph init')"],
    ["bin/codegraph.js", "when something re-indexes it"],
    ["bin/codegraph.js", "than by position, so a saved trail survives re-indexing"],
    ["ui-server/api/flow.js", "Re-index, or start a new trail."],
    ["ui-server/api/session.js", 'Run "codegraph init" in that project, or start the viewer'],
    ["ui-server/api/session.js", 'If the index is damaged, rebuild it with "codegraph init".'],
    [
      "ui-server/api/steps.js",
      "It may have moved in a re-index; open it from search or the Screens view.",
    ],
    [
      "viewer/assets/index-BSGpxBr9.js",
      "The reaction that called `getAbortSignal()` was re-run or destroyed",
    ],
  ].map(([file, fragment]) => ({
    file,
    fragment,
    reason: "Only the browser viewer, its API, or the CLI viewer entrypoint uses this string.",
  })),
  {
    file: "ui-server/api/node.js",
    fragment: "whenever the file is re-indexed",
    reason: "Only the viewer's /api/node route emits this; no plugin action serves it.",
  },
  {
    file: "bin/codegraph.js",
    fragment: "After wiring agents, also run `codegraph init`",
    reason: "Commander help for install, not a supported action.",
  },
  {
    file: "bin/codegraph.js",
    fragment: "Update CodeGraph to the latest release",
    reason: "Commander help for upgrade, not a supported action.",
  },
  {
    file: "index.js",
    fragment: "[phase-timing] parse-index-rebuild",
    reason: "An opt-in timing label, not advice; it reports elapsed milliseconds.",
  },
  {
    file: "project-config.js",
    fragment: "is not valid JSON — fix it by hand, then re-run.",
    reason: "Only the interactive ignored-repository write uses this path; the plugin pipes stdin.",
  },
  {
    file: "mcp/writer-lock.js",
    fragment: "CodeGraph index rebuild is in progress; retry when it finishes.",
    reason:
      "Only the MCP engine and daemon throw this error; the CLI emits its own rebuild warning.",
  },
  {
    file: "db/wsl-shared-index.js",
    fragment: 'Run "codegraph init" in WSL to build that index.',
    reason: "The Windows/WSL cross-system database message cannot occur in a Linux issue pod.",
  },
  {
    file: "upgrade/index.js",
    fragment: "c.cyan('codegraph index')",
    reason: "The CLI upgrade command is not exposed by the plugin.",
  },
  {
    file: "upgrade/update-check.js",
    fragment: "Update with \\`codegraph upgrade\\`.",
    reason: "MCP server update notification; the plugin does not run an MCP server.",
  },
  {
    file: "mcp/server-instructions.js",
    fragment: "the listed files are pending re-index",
    reason: "System instructions for an MCP server, not CLI output.",
  },
  {
    file: "mcp/server-instructions.js",
    fragment: "mention they can run \\`codegraph init\\`",
    reason: "System instructions for an MCP server, not CLI output.",
  },
  {
    file: "mcp/server-instructions.js",
    fragment: "if it comes up they can run \\`codegraph init\\`",
    reason: "System instructions for an MCP server, not CLI output.",
  },
  {
    file: "mcp/tools.js",
    fragment: "**Re-index recommended:**",
    reason: "MCP status only; the CLI implements status separately.",
  },
  {
    file: "mcp/tools.js",
    fragment: "any file change triggers it, or run \\`codegraph sync\\`",
    reason: "MCP status only; the CLI implements status separately.",
  },
  ...[
    "# >>> codegraph sync hook >>>",
    "# <<< codegraph sync hook <<<",
    `codegraph sync \${shellQuote(root)}`,
  ].map((fragment) => ({
    file: "sync/git-hooks.js",
    fragment,
    reason: "Generated shell hook content, not a report the CLI prints.",
  })),
  ...[
    "OS watch/file limit exhausted; auto-sync disabled.",
    "once it is back to refresh the graph",
    "restart, or run `codegraph sync`",
    "once the other writer finishes",
    "auto-sync disabled. Run `codegraph sync` (or install git sync hooks) to",
    "refresh the graph after changes. Last error",
  ].map((fragment) => ({
    file: "sync/watcher.js",
    fragment,
    reason: "Watcher degradation emitted in MCP, not by the tool's one-shot CLI actions.",
  })),
];

// Lex the installed JavaScript without adding a parser dependency to the image.
// Mask comments and regexp literals, and follow interpolation bodies recursively
// so a quoted string therein is checked independently from its template text.
function* literals(source: string): Generator<{ start: number; text: string }> {
  const word = /(?:[$\w]+|=>|\?\.|\+\+|--)/y;
  const regex = /\/(?:\\.|\[(?:\\.|[^\]\\\r\n])*\]|[^/\\[\r\n])+\/[a-z]*/y;
  let at = 0;
  function* string(quote: string): Generator<{ start: number; text: string }> {
    const start = ++at;
    let cursor = start;
    let text = "";
    while (at < source.length) {
      const ch = source[at];
      if (ch === "\\") at += 2;
      else if (ch === quote) {
        yield { start, text: text + source.slice(cursor, at++) };
        return;
      } else if (quote === "`" && ch === "$" && source[at + 1] === "{") {
        text += source.slice(cursor, at);
        const startOfExpression = at;
        at += 2;
        yield* code(true);
        text += source.slice(startOfExpression, at).replace(/[^\n]/g, " ");
        cursor = at;
      } else at++;
    }
  }
  function* code(interpolation = false): Generator<{ start: number; text: string }> {
    let braces = 0;
    let regexAllowed = true;
    while (at < source.length) {
      const ch = source[at] ?? "";
      const next = source[at + 1];
      if (/\s/.test(ch)) at++;
      else if ((ch === "/" && next === "/") || (at === 0 && source.startsWith("#!"))) {
        const nl = source.indexOf("\n", at);
        at = nl === -1 ? source.length : nl + 1;
      } else if (ch === "/" && next === "*") {
        const end = source.indexOf("*/", at + 2);
        at = end === -1 ? source.length : end + 2;
      } else if (ch === "'" || ch === '"' || ch === "`") {
        yield* string(ch);
        regexAllowed = false;
      } else if (ch === "/" && regexAllowed) {
        regex.lastIndex = at;
        at = regex.test(source) ? regex.lastIndex : at + 1;
        regexAllowed = false;
      } else {
        if (ch === "}" && braces === 0 && interpolation) {
          at++;
          return;
        }
        if (ch === "{") braces++;
        if (ch === "}") braces--;
        word.lastIndex = at;
        const token = word.exec(source)?.[0] ?? ch;
        at += token.length;
        regexAllowed =
          /^(?:[({[=,:;!~+*?%&|^<>-]|=>|return|throw|case|yield|await|typeof|void|delete|in|of|instanceof)$/.test(
            token
          );
      }
    }
  }
  yield* code();
}

function* distJs(dir: string): Generator<string> {
  for (const entry of readdirSync(dir, { withFileTypes: true }).sort((a, b) =>
    a.name.localeCompare(b.name)
  )) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) yield* distJs(path);
    else if (entry.isFile() && entry.name.endsWith(".js")) yield path;
  }
}

test("I — every bundle advice literal is claimed by ADVICE_ENTRIES or explicitly excluded", async () => {
  const legionPath = join(pluginSrc, "legion.ts");
  const entries: unknown = existsSync(legionPath)
    ? (await import(legionPath)).ADVICE_ENTRIES
    : undefined;
  const claims: Source[] = [];
  const files = new Map<string, string>();
  const failures: string[] = [];
  if (!Array.isArray(entries) || entries.length === 0) {
    failures.push("src/legion.ts: missing exported ADVICE_ENTRIES advice table");
  } else {
    for (const [index, entry] of entries.entries()) {
      const sources = Array.isArray(entry?.source) ? entry.source : [entry?.source];
      if (sources.length === 0) failures.push(`ADVICE_ENTRIES[${index}]: empty source array`);
      for (const source of sources) {
        if (typeof source?.file === "string" && typeof source?.fragment === "string")
          claims.push(source);
        else failures.push(`ADVICE_ENTRIES[${index}]: expected source with a file and a fragment`);
      }
    }
  }
  for (const filename of distJs(dist)) {
    const file = relative(dist, filename);
    const source = readFileSync(filename, "utf8");
    files.set(file, source);
    const lines = source.split("\n");
    const coverage = [...claims, ...exclusions].filter((claim) => claim.file === file);
    const unclaimed = new Map<number, Set<string>>();
    for (const { start, text } of literals(source)) {
      for (const { lineNumber, match } of findForbiddenMatches(text)) {
        const number = source.slice(0, start).split("\n").length + lineNumber - 1;
        if (coverage.some(({ fragment }) => lines[number - 1]?.includes(fragment))) continue;
        const matches = unclaimed.get(number) ?? new Set<string>();
        matches.add(match);
        unclaimed.set(number, matches);
      }
    }
    for (const [number, matches] of [...unclaimed.entries()].sort(([a], [b]) => a - b)) {
      for (const match of matches) failures.push(`${file}:${number}: ${match}`);
    }
  }
  for (const { file, fragment } of [...claims, ...exclusions]) {
    if (!fragment || !files.get(file)?.includes(fragment))
      failures.push(`${file}: missing bundle fragment ${JSON.stringify(fragment)}`);
  }
  expect(failures, `Missing or unclaimed advice:\n${failures.join("\n")}`).toEqual([]);
});

describe("J — forbidden patterns", () => {
  for (const text of [
    LEGION_CODEGRAPH_RULE,
    CHANGED_FILE,
    CHANGED_FILES,
    CHANGED_STATUS,
    NO_INDEX,
    EMPTY_INDEX,
    BUILD_RUNNING,
    INCOMPLETE_INDEX,
    EXCLUDED_REPOS,
    FROZEN_INDEX,
    OVERSIZED_WAL,
    MAINTENANCE_ONLY,
    "Index was built by v1.6.3.",
    "Index Statistics:",
    "Pending Changes:",
    "An index build is running in another process",
    "src/b.ts changed on disk after it was last indexed",
    "this CodeGraph index",
  ])
    test(`accepts ${text.slice(0, 65)}`, () => clean(text, "valid text"));
  const forbidden: [string, number[]][] = [
    ["Build the index.", [5]],
    ["Update the index.", [5]],
    ["Refresh the graph.", [5]],
    ['Run "codegraph sync" to update the index', [1]],
    ['Re-run "codegraph index".', [1, 3]],
    [
      "Until you re-sync, the CodeGraph index stays frozen — it will not pick up edits on its own.",
      [3],
    ],
    ["CodeGraph not initialized in /p. Run init() first.", [3]],
    ['codegraph({ action: "sync" })', [2]],
    ['Use `codegraph` with `action: "index"` when a full index is needed', [2]],
    ["and maintain the CodeGraph index", [4]],
    ["Force re-index when status reports old engine", [3]],
    ["Repair the index?", [4, 5]],
    ["run 'codegraph unlock'", [1]],
  ];
  for (const [text, ids] of forbidden)
    test(`rejects ${text}`, () => {
      expect([...new Set(findForbiddenMatches(text).map(({ id }) => id))]).toEqual(ids);
    });
  // Advice that F must reject, whichever pattern takes it: the first line is the pinned CLI
  // 1.6.4's own advice after `unlock` (bin/codegraph.js), the second an inflected re-index advice
  // line that a later CLI can add. Row I claims only the bundle lines F matches, so a line F
  // passes reaches a session unfiltered.
  for (const text of ["You can now run indexing again.", "Consider re-indexing the project."])
    test(`rejects advice ${text}`, () => {
      expect(findForbiddenMatches(text), `F passes ${JSON.stringify(text)}`).not.toEqual([]);
    });
});
