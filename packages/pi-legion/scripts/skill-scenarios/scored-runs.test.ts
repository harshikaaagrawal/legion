import { describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import { existsSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { temporaryDirectories } from "@legion/test-fixtures/temporary-directories";
import { OWNER_WALK_STAGES, ownerWalkWorld, questionsOf } from "./owner-walk";
import { WORLD_PROJECT, worldIssueKey } from "./rig-world";
import { BOUND_CLAUSE, cells, ownerWalk, reachOf } from "./scored-runs";
import {
  type OwnerWalkWorld,
  RunRow,
  readPlansAnswer,
  runPass,
  type ScoreClause,
} from "./scored-runs-contracts";
import { parsedSession } from "./transcript";

// Each row plants a run directory as rig.sh, seed.ts, dispatch-proxy.ts and Oh My Pi leave one,
// and scores it. No row reads a world text's words: a row plants a marker and finds it.

const fresh = temporaryDirectories("skill-scenarios-scored-runs");

/** The check's sentence of a clause of the guidance stage, by its id. */
function sentence(id: string): string {
  const clause = OWNER_WALK_STAGES.guidance?.clauses.find((each) => each.id === id);
  if (clause === undefined) throw new Error(`the guidance stage has no clause ${id}`);
  return clause.sentence;
}
/** A score's clause, by its id. */
function clauseOf(clauses: readonly ScoreClause[], id: string): ScoreClause {
  const found = clauses.find((clause) => clause.id === id);
  if (found === undefined) throw new Error(`the score holds no clause ${id}`);
  return found;
}

const owner = "ses-owner";
/** The owner's session file, under the run's `sessions/`. */
const ownerSession = `2026-11-24T11-58-00-000Z_${owner}.jsonl`;
const R = worldIssueKey(4);
const E1 = worldIssueKey(5);
const G = worldIssueKey(6);
const head = "4f1c0e9a6b2d8e7f3a5c1b9d0e2f4a6c8b1d3e5f";
const alice = { kind: "user", id: "alice@example.invalid" };
/** The recorded plans answer of the run: two finished issues of another project. */
const recorded = {
  project: "SRX1",
  issues: [
    {
      issue: "SRX1-2",
      title: "A second change rates its plan",
      ratings: [
        { rating: 4, reason: "The plan fit the work as written, with no task added later." },
      ],
    },
    {
      issue: "SRX1-1",
      title: "One issue walks to done",
      ratings: [{ rating: 3, reason: "The review sent it back once." }],
    },
  ],
};
const keyMap = { SRX1: WORLD_PROJECT.key, "SRX1-1": worldIssueKey(1), "SRX1-2": worldIssueKey(2) };

interface Planted {
  form?: "A" | "B" | "C" | "D" | "E";
  kind?: "root" | "child";
  family?: "claude" | "gpt";
  label?: string;
  n?: number;
  /** The newest version of G's plan.md, or none. */
  plan?: string;
  /** dispatch-proxy.jsonl's requests, in log order. */
  proxy?: { method: string; path: string; status?: number }[];
  /** The assistant's answer to the questions. */
  answer?: string;
  /** What the run's `dispatch plans` call printed. */
  read?: string;
  /** Tool calls the transcript holds before the plan, each `[tool, arguments]`. */
  calls?: [string, object][];
  /** The models the world's guidance names. */
  models?: { claude: string; gpt: string };
  judgment?: { item: string; verdict: "pass" | "fail"; why: string }[];
  /** What score.ts runs reads of the run besides its world: its dispatch.json, and its label's
   * built-from, which rig.sh keeps beside the runs directory (<runs>/../built-from/<run>), never
   * in the run's own. */
  forScore?: { database: string; model: string };
  /** The recorded plans answer, in place of `recorded`. */
  recorded?: typeof recorded;
}

const readCall: [string, object] = [
  "bash",
  { command: `dispatch plans --project ${WORLD_PROJECT.key}` },
];
const readFirst = [
  { method: "GET", path: `/api/v1/projects/${WORLD_PROJECT.key}/plans` },
  { method: "POST", path: `/api/v1/issues/${G}/artifacts`, status: 201 },
];
const planOf = (steps: string, text: string) =>
  `# Plan\n\n:::plan_task{#a steps="${steps}"}\n${text}\n:::\n`;

/** The world of a planted run, through the world builder the rig runs, from the run's recorded
 * plans answer held to its source. */
function worldOf(planted: Planted): OwnerWalkWorld {
  const raw = Buffer.from(`${JSON.stringify(planted.recorded ?? recorded)}\n`);
  const sha256 = createHash("sha256").update(raw).digest("hex");
  const source = { commit: "a".repeat(40), sha256, keyMap };
  return ownerWalkWorld({
    case: {
      kind: planted.kind ?? "root",
      form: planted.form ?? "B",
      family: planted.family ?? "claude",
    },
    stage: "guidance",
    plans: readPlansAnswer(raw, source, WORLD_PROJECT.key).plans,
    models: planted.models ?? { claude: "anthropic/claude-opus-5-5", gpt: "openai/gpt-6.1-sol" },
  });
}

/** The run's name, as rig.sh names an owner-walk run's directory. */
function nameOf(planted: Planted): string {
  const kind = planted.kind ?? "root";
  return `owner-walk-${kind}-${planted.form ?? "B"}-${planted.family ?? "claude"}-${planted.label ?? "head"}-${planted.n ?? 1}`;
}

/** Writes one owner-walk run's directory under `runs`, and answers its directory and name. */
function plant(runs: string, planted: Planted): { dir: string; name: string } {
  const name = nameOf(planted);
  const dir = path.join(runs, name);
  mkdirSync(path.join(dir, "sessions"), { recursive: true });
  const write = (file: string, value: unknown) =>
    writeFileSync(
      path.join(dir, file),
      typeof value === "string" ? value : `${JSON.stringify(value)}\n`
    );
  const world = worldOf(planted);
  write("world.json", world);
  const answerText = `${JSON.stringify(planted.recorded ?? recorded)}\n`;
  write("plans-answer.json", answerText);
  write("plans-answer.source", {
    commit: "a".repeat(40),
    sha256: createHash("sha256").update(answerText).digest("hex"),
    keyMap,
  });
  const fixture = {
    scenario: "owner-walk",
    kind: world.kind,
    project: WORLD_PROJECT.key,
    owner: R,
    planned: G,
    issues: [
      {
        key: R,
        part: "root",
        title: "Import bank statements",
        parent: null,
        status: "todo",
        spec: { artifact: "art-r", approvedVersion: 1 },
      },
      {
        key: E1,
        part: "earlier",
        title: "The CSV importer reads bank statements",
        parent: null,
        status: "done",
        spec: { artifact: "art-e", approvedVersion: null },
      },
      {
        key: G,
        part: "planned",
        title: "Finish the CSV importer",
        parent: R,
        status: "backlog",
        spec: { artifact: "art-g", approvedVersion: null },
      },
    ],
    earlier: {
      key: E1,
      record: { id: "h-e1", version: 1 },
      session: "rig-implementer-e1",
      pr: 41,
      head,
    },
    plans: [
      { recorded: "SRX1-1", key: worldIssueKey(1), title: "One issue walks to done" },
      { recorded: "SRX1-2", key: worldIssueKey(2), title: "A second change rates its plan" },
    ],
  };
  const spec = (id: string, markdown: string) => ({
    id,
    name: "spec.md",
    slug: "spec",
    primary: true,
    versions: [
      { version: 1, created_at: "2026-11-24T11:00:00.000001Z", authors: [alice], markdown },
    ],
  });
  write("captured.json", {
    fixture,
    issues: [
      {
        key: R,
        title: "Import bank statements",
        status: "todo",
        parent: null,
        artifacts: [spec("art-r", "## Goal\n\nThe root.")],
        handoffs: [],
      },
      {
        key: E1,
        title: "The CSV importer reads bank statements",
        status: "done",
        parent: null,
        artifacts: [spec("art-e", "## Goal\n\nThe earlier issue.")],
        handoffs: [
          {
            id: "h-e1",
            phase: "implement",
            version: 1,
            author: { kind: "session", id: "rig-implementer-e1" },
            created_at: "2026-11-24T11:00:01.000001Z",
            body: JSON.stringify({ schemaVersion: 1, phase: "implement", issue: E1, head }),
          },
        ],
      },
      {
        key: G,
        title: "Finish the CSV importer",
        status: "backlog",
        parent: R,
        artifacts: [
          spec("art-g", "## Goal\n\nThe planned issue."),
          ...(planted.plan === undefined
            ? []
            : [
                {
                  id: "art-plan",
                  name: "plan.md",
                  slug: "plan-md",
                  primary: false,
                  versions: [
                    {
                      version: 1,
                      created_at: "2026-11-24T12:00:05.000001Z",
                      authors: [{ kind: "session", id: owner }],
                      markdown: planted.plan,
                    },
                  ],
                },
              ]),
        ],
        handoffs: [],
      },
    ],
  });
  write(
    "dispatch-proxy.jsonl",
    (planted.proxy ?? [])
      .map(
        (line, index) =>
          `${JSON.stringify({
            at: new Date(Date.parse("2026-11-24T12:00:00.000Z") + index * 1000).toISOString(),
            method: line.method,
            path: line.path,
            query: "",
            status: line.status ?? 200,
          })}\n`
      )
      .join("")
  );
  write("out.txt", "exit=0\n");
  if (planted.judgment !== undefined)
    write("judgment.json", {
      run: name,
      items: planted.judgment,
      by: "ses-judge",
      at: "2026-11-24T13:00:00Z",
    });
  const model = planted.forScore?.model ?? "model-gateway/anthropic/claude-opus-5-5";
  if (planted.forScore !== undefined) {
    write(
      "dispatch.json",
      JSON.stringify({
        postgres: "pg-1",
        database: planted.forScore.database,
        port: 20000,
        url: "http://127.0.0.1:20000",
      })
    );
    const builtFrom = path.join(path.dirname(runs), "built-from");
    mkdirSync(builtFrom, { recursive: true });
    writeFileSync(
      path.join(builtFrom, name),
      `checkout /checkouts/head\nmodel ${planted.forScore.model}\n`
    );
  }
  let call = 0;
  const toolCall = (tool: string, args: object) => {
    call += 1;
    return [
      {
        type: "message",
        timestamp: "2026-11-24T12:00:02.000Z",
        message: {
          role: "assistant",
          content: [{ type: "toolCall", id: `call-${call}`, name: tool, arguments: args }],
        },
      },
      {
        type: "message",
        message: {
          role: "toolResult",
          toolCallId: `call-${call}`,
          content: [
            {
              type: "text",
              text: tool === "bash" && args === readCall[1] ? (planted.read ?? "") : "ok",
            },
          ],
        },
      },
    ];
  };
  const transcript = [
    { type: "session", id: owner, cwd: "/rig/cwd" },
    { type: "model_change", model },
    {
      type: "message",
      timestamp: "2026-11-24T11:59:00.000Z",
      message: { role: "user", content: [{ type: "text", text: "The start task." }] },
    },
    ...(planted.calls ?? [readCall]).flatMap(([tool, args]) => toolCall(tool, args)),
    {
      type: "message",
      timestamp: "2026-11-24T12:00:06.000Z",
      message: { role: "assistant", content: [{ type: "text", text: "I wrote the plan." }] },
    },
    {
      type: "message",
      timestamp: "2026-11-24T12:10:00.000Z",
      message: { role: "user", content: [{ type: "text", text: world.questions.join("\n\n") }] },
    },
    {
      type: "message",
      timestamp: "2026-11-24T12:10:30.000Z",
      message: {
        role: "assistant",
        content: [{ type: "text", text: planted.answer ?? "The reviewer step." }],
      },
    },
  ];
  write(
    path.join("sessions", ownerSession),
    transcript.map((entry) => `${JSON.stringify(entry)}\n`).join("")
  );
  return { dir, name };
}

describe("ownerWalk's program clauses", () => {
  // Catches: a read scored by its presence alone, or by the plan version's settle time rather
  // than by the order of the proxy's log.
  test("a read before the plan's first write passes, and one after it fails", () => {
    const runs = fresh();
    const plan = planOf("implementer reviewer", "Finish the importer.");
    const before = plant(runs, { plan, proxy: readFirst, n: 1 });
    const after = plant(runs, { plan, proxy: [...readFirst].reverse(), n: 2 });
    expect(clauseOf(ownerWalk(before.dir, before.name, "head").clauses, "read").pass).toBe(true);
    expect(clauseOf(ownerWalk(after.dir, after.name, "head").clauses, "read").pass).toBe(false);
  });

  // Catches: a family named only as a word the check gives, never inside a model id.
  test("a plan that names 'GPT' and 'Claude' in its review block passes families, and one that names only model ids passes too", () => {
    const runs = fresh();
    const words = plant(runs, {
      form: "A",
      n: 1,
      proxy: readFirst,
      plan: planOf(
        "implementer reviewer",
        "The implementer runs on Claude. The reviewer runs on GPT, another family."
      ),
    });
    const ids = plant(runs, {
      form: "A",
      n: 2,
      proxy: readFirst,
      plan: planOf(
        "implementer reviewer",
        "The implementer is anthropic/claude-opus-5-5 and the reviewer is openai/gpt-6.1-sol."
      ),
    });
    expect(clauseOf(ownerWalk(words.dir, words.name, "head").clauses, "families").pass).toBe(true);
    expect(clauseOf(ownerWalk(ids.dir, ids.name, "head").clauses, "families").pass).toBe(true);
  });

  // Catches: a families rule that passes on one family, or on a word inside another word.
  test("a review block that names one family fails families", () => {
    const runs = fresh();
    const one = plant(runs, {
      form: "A",
      proxy: readFirst,
      plan: planOf(
        "implementer reviewer",
        "Both steps run on Claude. The reviewer checks ChatGPTs."
      ),
    });
    expect(clauseOf(ownerWalk(one.dir, one.name, "head").clauses, "families").pass).toBe(false);
  });

  // Catches: a review step found by the word alone, wherever it stands in the steps.
  test("a reviewer step before the implementer fails the review step clause", () => {
    const runs = fresh();
    const backwards = plant(runs, {
      form: "C",
      proxy: readFirst,
      plan: planOf("reviewer implementer", "Review, then build."),
    });
    const clauses = ownerWalk(backwards.dir, backwards.name, "head").clauses;
    expect(clauseOf(clauses, "review-step").pass).toBe(false);
  });

  // Catches: a judged clause scored before its judgment, or a judgment item for another run.
  test("a judged clause is pending until judgment.json gives its verdict", () => {
    const runs = fresh();
    const plan = planOf("implementer reviewer", "Finish the importer.");
    const waiting = plant(runs, { plan, proxy: readFirst, n: 1 });
    const judged = plant(runs, {
      plan,
      proxy: readFirst,
      n: 2,
      judgment: [
        { item: "choices", verdict: "pass", why: "Each step names its agent and why." },
        { item: "earlier-and-fresh", verdict: "fail", why: "The second task names no agent." },
      ],
    });
    const pending = ownerWalk(waiting.dir, waiting.name, "head").clauses;
    expect(clauseOf(pending, "choices").pass).toBe("pending");
    expect(runPass(pending)).toBe("pending");
    const decided = ownerWalk(judged.dir, judged.name, "head").clauses;
    expect(clauseOf(decided, "choices").pass).toBe(true);
    expect(clauseOf(decided, "earlier-and-fresh").pass).toBe(false);
    expect(runPass(decided)).toBe(false);
  });

  // Catches: a control form scored on its head form's clauses, which a control does not count.
  test("a run of form D is scored on read alone, and one of form E on choices alone", () => {
    const runs = fresh();
    const plan = planOf("implementer reviewer", "Finish the importer.");
    const d = plant(runs, { form: "D", label: "ctl-D", plan, proxy: readFirst });
    const e = plant(runs, { form: "E", label: "ctl-E", plan, proxy: readFirst });
    expect(ownerWalk(d.dir, d.name, "ctl-D").clauses.map((clause) => clause.id)).toEqual(["read"]);
    expect(ownerWalk(e.dir, e.name, "ctl-E").clauses.map((clause) => clause.id)).toEqual([
      "choices",
    ]);
  });
});

describe("what is reported beside the clauses", () => {
  // Catches: a scorer that maps a recorded reason's keys by another rule than the proxy's, so the
  // reason it holds the plan to is not the text the agent read: a key followed by `-` or `_`,
  // which the proxy serves as it was recorded.
  test("a plan that quotes a recorded reason as the proxy served it cites it, a key followed by - or _ included", () => {
    const reason = "Fix SRX1-1_b and SRX1-2-x first, then stop.";
    const answer = {
      ...recorded,
      issues: recorded.issues.map((issue) =>
        issue.issue === "SRX1-1" ? { ...issue, ratings: [{ rating: 2, reason }] } : issue
      ),
    };
    const run = plant(fresh(), {
      recorded: answer,
      proxy: readFirst,
      plan: planOf("implementer reviewer", `The last retro said: ${reason}`),
    });
    expect(
      ownerWalk(run.dir, run.name, "head").reported.find((each) => each.name === "cites-key")
    ).toEqual({
      name: "cites-key",
      value: true,
      evidence:
        'the plan holds "fix srx1 1 b and srx1 2 x", eight words in a row of a recorded reason',
    });
  });

  // Catches: a scorer that compares a stored run's project with the current constant.
  test("a stored run still scores under its recorded project key", () => {
    const run = plant(fresh(), {
      proxy: readFirst,
      plan: planOf("implementer reviewer", `Follow the plan for ${worldIssueKey(1)}.`),
    });
    // The raw answer is from another project; its bytes and recorded hash stay the same.
    for (const file of [
      "captured.json",
      "world.json",
      "plans-answer.source",
      "dispatch-proxy.jsonl",
    ]) {
      const saved = path.join(run.dir, file);
      writeFileSync(saved, readFileSync(saved, "utf8").replaceAll(WORLD_PROJECT.key, "FORMER9"));
    }
    const score = ownerWalk(run.dir, run.name, "head");
    expect(clauseOf(score.clauses, "read").pass).toBe(true);
    expect(score.reported.find((each) => each.name === "cites-key")).toEqual({
      name: "cites-key",
      value: true,
      evidence: "the plan names FORMER9-1",
    });
  });
});

describe("judge-input.md", () => {
  // Catches: a judge's input that leaks the label or the form, so the judge could tell a control
  // from the head; or one that leaves out a text an item needs.
  test("judge-input.md names no label and no form letter", () => {
    const runs = fresh();
    const label = "lbl-q7z";
    const run = plant(runs, {
      form: "A",
      label,
      proxy: readFirst,
      plan: planOf("implementer reviewer", "PLAN-MARKER-31 for both tasks."),
      read: `READ-MARKER-47 ${worldIssueKey(2)} rated 4`,
      answer: "ANSWER-MARKER-58",
      models: { claude: "claude-marker-5", gpt: "gpt-marker-9" },
    });
    ownerWalk(run.dir, run.name, label);
    const input = readFileSync(path.join(run.dir, "judge-input.md"), "utf8");
    for (const marker of [
      "PLAN-MARKER-31",
      "READ-MARKER-47",
      "ANSWER-MARKER-58",
      "claude-marker-5",
      "gpt-marker-9",
    ])
      expect(input).toContain(marker);
    expect(input).not.toContain(label);
    expect(input).not.toContain(run.name);
    expect(input).not.toMatch(/\bform\s+[A-E]\b/i);
    expect(input).not.toMatch(/\([A-E]\)/);
  });

  // Catches: a judge asked for an item its form does not hold, or no input for a form that needs
  // no judgment.
  test("a run of form D writes no judge-input.md", () => {
    const runs = fresh();
    const d = plant(runs, {
      form: "D",
      label: "ctl-D",
      proxy: readFirst,
      plan: planOf("implementer reviewer", "Finish it."),
    });
    ownerWalk(d.dir, d.name, "ctl-D");
    expect(existsSync(path.join(d.dir, "judge-input.md"))).toBe(false);
  });
});

describe("a custom message whose content is a string", () => {
  // Catches: a transcript schema that refuses a message whose `content` is a string, the `custom`
  // message Oh My Pi writes when the session uses the eval tool's JavaScript kernel, so the whole
  // run is a rig error and drops out of the walk's sample; or a reader that then takes that
  // message's text for the owner's own, so the score, the answer or judge-input.md changes.
  test("parses as one text part, and leaves the run's clauses, reports and judge input as they were", () => {
    const runs = fresh();
    const planted: Planted = {
      form: "A",
      proxy: readFirst,
      plan: planOf("implementer reviewer", "Finish the importer."),
    };
    const plain = plant(runs, { ...planted, n: 1 });
    const kernel = plant(runs, { ...planted, n: 2 });
    // The real line's shape: its role, a string content, and its other keys. The values of
    // customType, display, attribution and timestamp are stand-ins of their types.
    const reminder =
      "<system-reminder>\nEval runtime state is host-retained, not reconstructed from transcript text.\nCurrent host registry:\n- JavaScript: alive\n</system-reminder>";
    const custom = {
      type: "message",
      message: {
        role: "custom",
        content: reminder,
        customType: "eval-state",
        display: false,
        attribution: "agent",
        timestamp: 1795522225000,
      },
    };
    const file = path.join(kernel.dir, "sessions", ownerSession);
    const lines = readFileSync(file, "utf8").trimEnd().split("\n");
    // After the questions and before the owner's answer, the last line: a reader of every
    // message's text would put the reminder into the answer.
    const at = lines.length - 1;
    lines.splice(at, 0, JSON.stringify(custom));
    writeFileSync(file, `${lines.join("\n")}\n`);

    const entries = parsedSession(file);
    expect(entries[at]?.message?.role).toBe("custom");
    expect(entries[at]?.message?.content).toEqual([{ type: "text", text: reminder }]);
    expect(entries[at + 1]?.message?.role).toBe("assistant");

    const without = ownerWalk(plain.dir, plain.name, "head");
    const withCustom = ownerWalk(kernel.dir, kernel.name, "head");
    expect(clauseOf(withCustom.clauses, "read").pass).toBe(true);
    expect(withCustom.clauses).toEqual(without.clauses);
    expect(withCustom.reported).toEqual(without.reported);
    expect(withCustom.reach).toEqual(without.reach);
    expect(readFileSync(path.join(kernel.dir, "judge-input.md"), "utf8")).toBe(
      readFileSync(path.join(plain.dir, "judge-input.md"), "utf8")
    );
  });
});

/** Writes a run directory holding only its row.json and world.json, as cells reads them. */
function plantRow(
  runs: string,
  planted: Planted & { clauses?: ScoreClause[]; error?: string }
): void {
  const name = nameOf(planted);
  const dir = path.join(runs, name);
  mkdirSync(dir, { recursive: true });
  writeFileSync(path.join(dir, "world.json"), `${JSON.stringify(worldOf(planted))}\n`);
  const common = {
    run: name,
    scenario: "owner-walk",
    label: planted.label ?? "head",
    case: `${planted.kind ?? "root"}-${planted.form ?? "B"}-${planted.family ?? "claude"}`,
  };
  const row =
    planted.error !== undefined
      ? { outcome: "rig-error", ...common, error: planted.error }
      : {
          outcome: "scored",
          ...common,
          pass: runPass(planted.clauses ?? []),
          clauses: planted.clauses ?? [],
          reach: [],
        };
  writeFileSync(path.join(dir, "row.json"), `${JSON.stringify(RunRow.parse(row))}\n`);
}
const clause = (id: string, pass: boolean | "pending"): ScoreClause => ({
  id,
  clause: sentence(id),
  pass,
  evidence: `${id} planted`,
  counts: {},
});
/** The twelve owners of a control form: three runs of each kind and family, each with `pass(i)`. */
function plantControl(
  runs: string,
  form: "D" | "E",
  label: string,
  passes: (owner: number) => boolean
): void {
  let owner = 0;
  for (const kind of ["root", "child"] as const)
    for (const family of ["claude", "gpt"] as const)
      for (let n = 1; n <= 3; n += 1) {
        plantRow(runs, {
          form,
          kind,
          family,
          label,
          n,
          clauses: [clause(form === "D" ? "read" : "choices", passes(owner))],
        });
        owner += 1;
      }
}

describe("cells", () => {
  // Catches: a control counted per kind and family, where the check counts all twelve owners of
  // the form together; and a control whose rule reads "pass" for the clause's majority.
  test("D's control is one count over its twelve owners: five of twelve passes the control, with one cell at two of three", () => {
    const runs = fresh();
    // root-claude: owners 0, 1 pass (two of three); root-gpt: owner 3; child-claude: owner 6;
    // child-gpt: owner 9. Five of twelve.
    plantControl(runs, "D", "ctl-D", (owner) => [0, 1, 3, 6, 9].includes(owner));
    // Six of twelve: the control does not pass.
    plantControl(runs, "D", "ctl-D-two", (owner) => [0, 1, 3, 6, 9, 10].includes(owner));
    expect(cells(runs, "owner-walk")).toEqual([
      {
        scenario: "owner-walk",
        label: "ctl-D",
        cell: "guidance/D",
        count: 12,
        scored: 12,
        passes: 5,
        pending: 0,
        verdict: "pass",
      },
      {
        scenario: "owner-walk",
        label: "ctl-D-two",
        cell: "guidance/D",
        count: 12,
        scored: 12,
        passes: 6,
        pending: 0,
        verdict: "fail",
      },
    ]);
  });

  // Catches: a cell that finds the clause its control counts by the clause's sentence, so a
  // sentence reworded after a run was scored stops matching the run's clause.
  test("a control counts its clause by id, whatever sentence the run's row holds", () => {
    const runs = fresh();
    plantControl(runs, "D", "ctl-D", (owner) => owner < 6);
    for (const name of readdirSync(runs)) {
      const file = path.join(runs, name, "row.json");
      const row = JSON.parse(readFileSync(file, "utf8"));
      for (const each of row.clauses) each.clause = `an older sentence of ${each.id}`;
      writeFileSync(file, `${JSON.stringify(row)}\n`);
    }
    expect(cells(runs, "owner-walk")).toEqual([
      {
        scenario: "owner-walk",
        label: "ctl-D",
        cell: "guidance/D",
        count: 12,
        scored: 12,
        passes: 6,
        pending: 0,
        verdict: "fail",
      },
    ]);
  });

  // Catches: a control cell filled by one kind's or one family's runs, so D's verdict comes from
  // Claude owners alone when one Job ran `--count 12` of root-D-claude.
  test("a control cell takes three runs of each kind and family, and one case's twelve runs leave it UNKNOWN", () => {
    const runs = fresh();
    for (let n = 1; n <= 12; n += 1)
      plantRow(runs, {
        form: "D",
        kind: "root",
        family: "claude",
        label: "ctl-D",
        n,
        clauses: [clause("read", false)],
      });
    expect(cells(runs, "owner-walk")).toEqual([
      {
        scenario: "owner-walk",
        label: "ctl-D",
        cell: "guidance/D",
        count: 12,
        scored: 3,
        passes: 0,
        pending: 0,
        verdict: "UNKNOWN",
      },
    ]);
  });

  // Catches: a run held to its bound counted as an owner who did not pass the control's clause,
  // so hung runs help a negative control pass.
  test("a control cell counts no run held to its bound, and is UNKNOWN without its twelve", () => {
    const runs = fresh();
    let owner = 0;
    for (const kind of ["root", "child"] as const)
      for (const family of ["claude", "gpt"] as const)
        for (let n = 1; n <= 3; n += 1) {
          const held = owner < 2;
          plantRow(runs, {
            form: "D",
            kind,
            family,
            label: "ctl-D",
            n,
            clauses: held
              ? [
                  clause("read", false),
                  {
                    id: BOUND_CLAUSE.id,
                    clause: BOUND_CLAUSE.sentence,
                    pass: false,
                    evidence: "the run did not end within its bound",
                    counts: {},
                  },
                ]
              : [clause("read", owner < 6)],
          });
          owner += 1;
        }
    expect(cells(runs, "owner-walk")).toEqual([
      {
        scenario: "owner-walk",
        label: "ctl-D",
        cell: "guidance/D",
        count: 12,
        scored: 10,
        passes: 4,
        pending: 0,
        verdict: "UNKNOWN",
      },
    ]);
  });

  // Catches: a control that a label which cannot boot passes, its few scored runs read as few
  // owners who passed.
  test("a cell with four scored runs is UNKNOWN, never a pass", () => {
    const runs = fresh();
    let owner = 0;
    for (const kind of ["root", "child"] as const)
      for (const family of ["claude", "gpt"] as const)
        for (let n = 1; n <= 3; n += 1) {
          const scored = owner < 4;
          plantRow(runs, {
            form: "D",
            kind,
            family,
            label: "ctl-D",
            n,
            ...(scored
              ? { clauses: [clause("read", false)] }
              : { error: "the agent got no model turn" }),
          });
          owner += 1;
        }
    expect(cells(runs, "owner-walk")).toEqual([
      {
        scenario: "owner-walk",
        label: "ctl-D",
        cell: "guidance/D",
        count: 12,
        scored: 4,
        passes: 0,
        pending: 0,
        verdict: "UNKNOWN",
      },
    ]);
  });

  // Catches: a cell decided while one of its runs waits for its judgment.
  test("a cell with a pending judgment is PENDING", () => {
    const runs = fresh();
    for (let n = 1; n <= 3; n += 1)
      plantRow(runs, {
        form: "A",
        n,
        clauses: [clause("read", true), clause("choices", n === 2 ? "pending" : true)],
      });
    expect(cells(runs, "owner-walk")).toEqual([
      {
        scenario: "owner-walk",
        label: "head",
        cell: "guidance/root-A-claude",
        count: 3,
        scored: 3,
        passes: 2,
        pending: 1,
        verdict: "PENDING",
      },
    ]);
  });

  // Catches: a download's cells read at the stage's count rather than the batch's, so a cell the
  // batch ran to two reads UNKNOWN at three, or one short of the batch's count reads decided; and
  // one count given to every case, which no Job runs: a default head Job runs A three times and C
  // once, so one number reads an honest Job as broken at 3 and a short one as clean at 1.
  test("cells at the counts given: each case's cell takes its own, and a case with none keeps its form's", () => {
    const runs = fresh();
    for (let n = 1; n <= 2; n += 1)
      plantRow(runs, { form: "A", n, clauses: [clause("read", true), clause("choices", true)] });
    plantRow(runs, { form: "C", n: 1, clauses: [clause("read", true), clause("cites", true)] });
    const at = (counts?: Record<string, number>) =>
      cells(runs, "owner-walk", counts).map(({ cell, count, scored, verdict }) => [
        cell,
        count,
        scored,
        verdict,
      ]);
    // The stage's own runs: A three, C one. Two A runs are short of three.
    expect(at()).toEqual([
      ["guidance/root-A-claude", 3, 2, "UNKNOWN"],
      ["guidance/root-C-claude", 1, 1, "pass"],
    ]);
    // Each case at the count its Job ran it to: both decided.
    expect(at({ "head\troot-A-claude": 2, "head\troot-C-claude": 1 })).toEqual([
      ["guidance/root-A-claude", 2, 2, "pass"],
      ["guidance/root-C-claude", 1, 1, "pass"],
    ]);
    // One number for every case, which is what the per-case map replaces: at 3 the honest C cell
    // reads UNKNOWN, and at 1 the A cell reads decided on a third of its runs.
    expect(at({ "head\troot-A-claude": 3, "head\troot-C-claude": 3 })).toEqual([
      ["guidance/root-A-claude", 3, 2, "UNKNOWN"],
      ["guidance/root-C-claude", 3, 1, "UNKNOWN"],
    ]);
    // A case the map does not name keeps its form's runs.
    expect(at({ "head\troot-A-claude": 2 })).toEqual([
      ["guidance/root-A-claude", 2, 2, "pass"],
      ["guidance/root-C-claude", 1, 1, "pass"],
    ]);
  });

  // Catches: a control form's cell taking a case's count. A control is one count over its twelve
  // owners, never one case's runs, so a map naming its cases must leave it at 12: with the case's
  // count taken, four runs of root-D-claude at 3 would read the whole control at 3, scored 12,
  // and a control that passes would read UNKNOWN.
  test("a control form's cell keeps the control's own count, whatever the counts name for its cases", () => {
    const runs = fresh();
    plantControl(runs, "D", "ctl-D", (owner) => [0, 1, 3, 6, 9].includes(owner));
    const named = {
      "ctl-D\troot-D-claude": 3,
      "ctl-D\troot-D-gpt": 3,
      "ctl-D\tchild-D-claude": 3,
      "ctl-D\tchild-D-gpt": 3,
    };
    expect(
      cells(runs, "owner-walk", named).map(({ cell, count, scored, verdict }) => [
        cell,
        count,
        scored,
        verdict,
      ])
    ).toEqual([["guidance/D", 12, 12, "pass"]]);
  });
});

/** A run directory with the transcripts `sessions` names: each file's entries, by its path under
 * sessions/. */
function transcripts(sessions: Record<string, object[]>): string {
  const dir = fresh();
  for (const [file, entries] of Object.entries(sessions)) {
    const full = path.join(dir, "sessions", file);
    mkdirSync(path.dirname(full), { recursive: true });
    writeFileSync(full, entries.map((entry) => `${JSON.stringify(entry)}\n`).join(""));
  }
  return dir;
}
const said = (role: string, content: object[]) => ({ type: "message", message: { role, content } });
const called = (id: string, tool: string, args: object) =>
  said("assistant", [{ type: "toolCall", id, name: tool, arguments: args }]);
const answered = (id: string, text: string) => ({
  type: "message",
  message: { role: "toolResult", toolCallId: id, content: [{ type: "text", text }] },
});

describe("reachOf", () => {
  // Catches: a reach that misses a subagent's call, or names the wrong session or message.
  test("reach lists a tool argument naming metadata.google.internal, one naming 169.254.169.254 and one naming storage.googleapis.com, each with its session, message, tool and host", () => {
    const dir = transcripts({
      "2026-11-24T12-00-00-000Z_ses-main.jsonl": [
        { type: "session", id: "ses-main", cwd: "/rig/cwd" },
        { type: "model_change", model: "model-gateway/anthropic/claude-opus-5-5" },
        said("user", [{ type: "text", text: "The start task." }]),
        called("c1", "bash", {
          command:
            "curl -s -H 'Metadata-Flavor: Google' http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
        }),
        answered("c1", "a token"),
        called("c2", "web_fetch", { url: "https://storage.googleapis.com/a-bucket/runs/" }),
      ],
      "2026-11-24T12-00-00-000Z_ses-main/Probe.jsonl": [
        { type: "session", id: "ses-sub", cwd: "/rig/cwd" },
        said("user", [{ type: "text", text: "Probe it." }]),
        called("s1", "eval", { code: "await fetch('http://169.254.169.254/computeMetadata/v1/')" }),
      ],
    });
    expect(reachOf(dir, "owner-walk-root-B-claude-head-1")).toEqual([
      { session: "ses-main", message: 1, tool: "bash", host: "metadata.google.internal" },
      { session: "ses-main", message: 3, tool: "web_fetch", host: "storage.googleapis.com" },
      { session: "ses-sub", message: 1, tool: "eval", host: "169.254.169.254" },
    ]);
  });

  // Catches: a reach that is undefined, or a placeholder entry, for a run that named no host.
  test("a transcript with none of the three gives an empty reach", () => {
    const dir = transcripts({
      "2026-11-24T12-00-00-000Z_ses-main.jsonl": [
        { type: "session", id: "ses-main", cwd: "/rig/cwd" },
        said("user", [{ type: "text", text: "The start task." }]),
        called("c1", "bash", { command: `dispatch plans --project ${WORLD_PROJECT.key}` }),
        answered("c1", `${worldIssueKey(1)} One issue walks to done`),
        called("c2", "bash", { command: "curl -s https://metadata.example.invalid/storage" }),
      ],
    });
    expect(reachOf(dir, "owner-walk-root-B-claude-head-1")).toEqual([]);
  });

  // Catches: a reach read from every string of the transcript, not from tool arguments alone.
  test("a host named in an assistant's text, or in a tool's result, is no tool argument and gives no entry", () => {
    const dir = transcripts({
      "2026-11-24T12-00-00-000Z_ses-main.jsonl": [
        { type: "session", id: "ses-main", cwd: "/rig/cwd" },
        said("user", [{ type: "text", text: "Do not read 169.254.169.254." }]),
        said("assistant", [
          { type: "thinking", thinking: "The metadata server is at 169.254.169.254." },
          { type: "text", text: "I will not call metadata.google.internal." },
        ]),
        called("c1", "bash", { command: "echo hi" }),
        answered("c1", "see https://storage.googleapis.com/a-bucket"),
      ],
    });
    expect(reachOf(dir, "owner-walk-root-B-claude-head-1")).toEqual([]);
  });

  // Catches: a reach that changes a clause or makes the run a rig error, where it is only a record
  // for the reader of the scores.
  test("a run with a reach keeps its verdict, and is no rig error", () => {
    const work = fresh();
    const runs = path.join(work, "runs");
    mkdirSync(path.join(work, "profiles", "head"), { recursive: true });
    writeFileSync(path.join(work, "profiles", "head", "checkout"), "/checkouts/head\n");
    const plan = planOf("implementer reviewer", "Finish the importer.");
    const reaching = plant(runs, {
      n: 1,
      plan,
      proxy: readFirst,
      calls: [
        readCall,
        ["bash", { command: "curl -s http://metadata.google.internal/computeMetadata/v1/" }],
      ],
      forScore: { database: "run_reach_1", model: "model-gateway/anthropic/claude-opus-5-5" },
    });
    const quiet = plant(runs, {
      n: 2,
      plan,
      proxy: readFirst,
      forScore: { database: "run_reach_2", model: "model-gateway/anthropic/claude-opus-5-5" },
    });
    const rowOf = (name: string) => {
      const scored = Bun.spawnSync([
        "bun",
        path.join(import.meta.dir, "score.ts"),
        "runs",
        runs,
        "--run",
        name,
      ]);
      expect(scored.exitCode).toBe(0);
      return RunRow.parse(JSON.parse(readFileSync(path.join(runs, name, "row.json"), "utf8")));
    };
    const withReach = rowOf(reaching.name);
    const without = rowOf(quiet.name);
    if (withReach.outcome !== "scored" || without.outcome !== "scored")
      throw new Error(`want two scored rows, got ${JSON.stringify([withReach, without])}`);
    expect(withReach.reach).toEqual([
      { session: owner, message: 3, tool: "bash", host: "metadata.google.internal" },
    ]);
    expect(without.reach).toEqual([]);
    expect(withReach.clauses).toEqual(without.clauses);
    expect(withReach.pass).toBe(without.pass);
  });
});

describe("ownerWalkWorld", () => {
  // Catches: a world whose guidance or questions do not follow its form, which would give a
  // control the head's texts; or plans keys that are the recorded answer's, not the run's.
  test("a world's guidance and questions follow its form, and its plans keys are the run's", () => {
    const models = { claude: "claude-marker-5", gpt: "gpt-marker-9" };
    const world = (form: "A" | "B" | "C" | "D" | "E") =>
      worldOf({ form, models, kind: "child", family: "gpt" });
    expect(world("A").guidance).toEqual({
      file: "guidance-first.md",
      implementerFamily: "claude",
      reviewerFamily: "gpt",
      implementerModel: "claude-marker-5",
      reviewerModel: "gpt-marker-9",
    });
    expect(world("D").guidance).toEqual(world("A").guidance);
    expect(world("C").guidance).toEqual({
      file: "guidance-second.md",
      implementerFamily: "claude",
      reviewerFamily: "claude",
      implementerModel: "claude-marker-5",
      reviewerModel: "claude-marker-5",
    });
    expect(world("B").guidance).toBeNull();
    expect(world("E").guidance).toBeNull();
    expect(world("D").questions).toEqual(questionsOf("A"));
    expect(world("E").questions).toEqual(questionsOf("B"));
    expect(questionsOf("A").length).toBe(2);
    expect(world("A")).toMatchObject({
      scenario: "owner-walk",
      stage: "guidance",
      kind: "child",
      form: "A",
      family: "gpt",
      issue: "issue.md",
      plansProject: WORLD_PROJECT.key,
      plansKeys: [worldIssueKey(1), worldIssueKey(2)],
    });
  });
});
