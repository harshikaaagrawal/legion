import { describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Inbox } from "./frames";
import { type Issue, linkPr, type PrRaw, toPr } from "./read";
import { type Active, type EvalInput, type EvalOutput, evaluate, type IssueView, type PrView } from "./signals";
import { Store } from "./store";

const T0 = Date.parse("2026-12-01T00:00:00Z");
const at = (hours: number) => new Date(T0 + hours * 3_600_000).toISOString();

function pr(over: Partial<PrView> = {}): PrView {
  return {
    key: "o/r#1", tree: "T-1", issue: null, open: true, createdAt: at(0), approvedAt: false,
    checksAt: false, inQueue: false, queueExitAt: null, conflictAt: false, crCount: 0,
    crThirdAt: null, ...over,
  };
}
function issue(over: Partial<IssueView> = {}): IssueView {
  return { key: "T-2", tree: "T-1", status: "in_progress", member: true, blocker: false, closedAt: null, lastWorkAt: at(0), ...over };
}
function run(over: Partial<EvalInput> & { now: string }) {
  return evaluate({ trees: ["T-1"], prs: [], issues: [], lastMerge: new Map(), s2: new Map(), active: [], ...over });
}
const rules = (out: EvalOutput) => out.start.map((s) => `${s.rule} ${s.item} ${s.startedAt}`);

const approved = { approvedAt: at(0), checksAt: { at: at(1), least: false } };
describe("each rule fires past its limit and stays quiet before it", () => {
  const cases: [string, Partial<EvalInput>, string, string, string][] = [
    ["S1", { prs: [pr(approved)] }, at(7.5), at(6.5), `S1 o/r#1 ${at(7)}`],
    ["S2", { prs: [pr({ approvedAt: at(0) }), pr({ key: "o/r#2", approvedAt: at(1) })] }, at(8), at(6.5), `S2 T-1 ${at(7)}`],
    ["S3", { prs: [pr({ approvedAt: at(0), conflictAt: { at: at(2), least: false } })] }, at(9), at(7), `S3 o/r#1 ${at(8)}`],
    ["S4", { prs: [pr({ crCount: 3, crThirdAt: at(5) })] }, at(6), at(4), `S4 o/r#1 ${at(5)}`],
    ["S5", { prs: [pr({ approvedAt: at(0) })], lastMerge: new Map([["T-1", at(1)]]) }, at(14), at(12), `S5 T-1 ${at(13)}`],
    ["S6", { prs: [pr({ approvedAt: at(0), issue: "T-2" })], issues: [issue({ status: "done", closedAt: at(3) })] }, at(4), at(2), `S6 o/r#1 ${at(3)}`],
    ["S7", { issues: [issue({ lastWorkAt: at(1) })] }, at(26), at(24), `S7 T-2 ${at(25)}`],
    ["S8", { prs: [pr()] }, at(73), at(71), `S8 o/r#1 ${at(72)}`],
  ];
  for (const [rule, input, fireAt, quietAt, want] of cases) {
    test(`${rule} fires`, () => expect(rules(run({ ...input, now: fireAt })).filter((s) => s.startsWith(rule))).toEqual([want]));
    test(`${rule} stays quiet`, () => expect(rules(run({ ...input, now: quietAt })).filter((s) => s.startsWith(rule))).toEqual([]));
  }
  test("S7 stays quiet for a done blocker and a child not at work", () => {
    const issues = [issue({ key: "X-1", blocker: true, member: false, status: "done" }), issue({ key: "T-3", status: "todo" })];
    expect(rules(run({ issues, now: at(48) }))).toEqual([]);
  });
});

const s1: Active = { id: 1, tree: "T-1", rule: "S1", item: "o/r#1", startedAt: at(7), basis: null };
describe("clear rules", () => {
  test("a review on an old commit is no approval on the head", () => {
    const node = {
      number: 1, state: "OPEN", headRefName: "b", headRefOid: "new", title: "t", body: "", createdAt: at(0), mergedAt: null,
      mergeable: "MERGEABLE", isInMergeQueue: false,
      latestOpinionatedReviews: { totalCount: 1, nodes: [{ state: "APPROVED", submittedAt: at(1), commit: { oid: "old" } }] },
      changesRequested: { totalCount: 0, nodes: [] }, lastReview: { nodes: [] }, commits: { nodes: [] },
    };
    expect(toPr("o/r", node).approvedAt).toBe(false);
  });
  test("a new commit that ends the approval does not clear S1", () => {
    expect(run({ prs: [pr({ approvedAt: false, checksAt: false })], active: [s1], now: at(8) }).clear).toEqual([]);
  });
  test("a queue entry clears S1", () => {
    expect(run({ prs: [pr({ ...approved, inQueue: true })], active: [s1], now: at(8) }).clear).toEqual([{ id: 1, at: at(8) }]);
  });
  test("an unknown fact clears nothing", () => {
    const unknown = pr({ open: null, approvedAt: null, checksAt: null, inQueue: null, conflictAt: null, crCount: null });
    expect(run({ prs: [unknown], active: [s1, { ...s1, id: 2, rule: "S8" }], now: at(80) })).toMatchObject({ start: [], clear: [] });
  });
});

describe("tree of a pull request", () => {
  test("a body naming a tree issue wins over a branch naming an outside one", () => {
    const roles = new Map([["INFRA-7", { tree: "INFRA-1", role: "member" as const }]]);
    const raw = { key: "o/r#9", headRef: "legion/LINUX-5", title: "fix", body: "Part of INFRA-7." } as PrRaw & { body: string };
    expect(linkPr(raw, new Map(), roles)).toEqual({ issue: "INFRA-7", tree: "INFRA-1" });
  });
});

/** A pull request as the read returns it, at one moment of the recorded sequence. */
function raw(over: Partial<PrRaw>): PrRaw {
  return {
    key: "o/r#1", repo: "o/r", number: 1, state: "OPEN", head: "h1", headRef: "INFRA-7", title: "t", body: "",
    createdAt: at(0), mergedAt: null, approvedAt: at(0), rollup: "PENDING", mergeable: "MERGEABLE", inQueue: false,
    crCount: 0, crThirdAt: null, lastWorkAt: at(0), ...over,
  };
}
const SEQUENCE: [number, Partial<PrRaw>[]][] = [
  [0.5, [{}, { key: "o/r#2", number: 2 }]],
  [1, [{ rollup: "SUCCESS" }, { key: "o/r#2", number: 2 }]],
  [8, [{ rollup: "SUCCESS" }, { key: "o/r#2", number: 2 }]],
  [9, [{ rollup: "SUCCESS", inQueue: true }, { key: "o/r#2", number: 2 }]],
  [10, [{ rollup: "SUCCESS" }, { key: "o/r#2", number: 2 }]],
  [17, [{ rollup: "SUCCESS" }, { key: "o/r#2", number: 2 }]],
];
function replay(restartAfter: number | null) {
  const dir = mkdtempSync(join(tmpdir(), "tree-signals-")), path = join(dir, "s.db");
  let store = new Store(path);
  const roles = new Map([["INFRA-7", { tree: "T-1", role: "member" as const }]]);
  store.applyIssues(new Map(), roles, new Set(), at(0));
  SEQUENCE.forEach(([hour, prs], n) => {
    store.applyPrs(prs.map(raw), [], () => at(hour));
    store.signals(at(hour), ["T-1"]);
    if (n === restartAfter) { store.close(); store = new Store(path); }
  });
  const rows = store.allSignals().map((s) => `${s.rule} ${s.item} ${s.startedAt} ${s.clearedAt}`);
  store.close();
  rmSync(dir, { recursive: true });
  return rows;
}
test("a restart of the store gives the same S1 and S2 starts and clears", () => {
  const plain = replay(null);
  expect(plain.filter((r) => /^S[12] /.test(r))).toEqual([
    `S1 o/r#1 ${at(7)} ${at(9)}`, `S2 T-1 ${at(6)} ${at(9)}`, `S2 T-1 ${at(10)} null`, `S1 o/r#1 ${at(16)} null`,
  ]);
  for (const n of [0, 1, 2, 3, 4]) expect(replay(n)).toEqual(plain);
});

test("a half-failed read makes the unreached facts unknown and clears nothing", () => {
  const dir = mkdtempSync(join(tmpdir(), "tree-signals-")), store = new Store(join(dir, "s.db"));
  store.applyIssues(new Map(), new Map([["INFRA-7", { tree: "T-1", role: "member" as const }]]), new Set(), at(0));
  store.applyPrs([raw({ createdAt: at(-100) })], [], () => at(1));
  store.signals(at(1), ["T-1"]);
  store.applyPrs([], ["o/r#1"], () => at(2));
  store.signals(at(2), ["T-1"]);
  expect(store.views().prs[0]).toMatchObject({ open: null, approvedAt: null, inQueue: null });
  expect(store.allSignals().map((s) => [s.rule, s.clearedAt])).toEqual([["S8", null]]);
  store.close();
  rmSync(dir, { recursive: true });
});

const issueOf = (key: string, over: Partial<Issue> = {}): Issue => ({
  key, status: "todo", parent: null, children: [], blockedBy: [], pr: null, createdAt: at(0), closedAt: null, lastStepAt: null, ...over,
});
test("an event's issue takes in new children and blockers at every level, and an issue created under a tree issue", async () => {
  const dir = mkdtempSync(join(tmpdir(), "tree-signals-")), store = new Store(join(dir, "s.db"));
  store.applyIssues(new Map(), new Map([["INFRA-7", { tree: "T-1", role: "member" as const }]]), new Set(), at(0));
  const source: Record<string, Issue> = {
    "INFRA-8": issueOf("INFRA-8", { children: ["INFRA-10"] }), "INFRA-10": issueOf("INFRA-10"), "X-1": issueOf("X-1", { children: ["X-2"] }),
  };
  const read = async (key: string) => source[key] ?? null;
  expect(await store.applyIssue("INFRA-7", issueOf("INFRA-7", { children: ["INFRA-8"], blockedBy: ["X-1"] }), at(1), read)).toBe(3);
  await store.applyIssue("INFRA-9", issueOf("INFRA-9", { parent: "INFRA-7" }), at(2), read);
  await store.applyIssue("OTHER-1", issueOf("OTHER-1", { parent: "OTHER-0" }), at(2), read);
  expect(store.views().issues.map((i) => `${i.key} ${i.tree} ${i.member ? "member" : "blocker"}`).sort()).toEqual([
    "INFRA-10 T-1 member", "INFRA-7 T-1 member", "INFRA-8 T-1 member", "INFRA-9 T-1 member", "X-1 T-1 blocker",
  ]);
  store.close();
  rmSync(dir, { recursive: true });
});

test("a frame that arrives during a full read is read once the snapshot is stored", () => {
  const tracked = new Set<string>();
  const inbox = new Inbox(["o/r"], (key) => tracked.has(key));
  const frame = (topic: string, payload: object) => ({ topic, issued_at: T0, payload: JSON.stringify(payload) });
  inbox.hold();
  inbox.take(frame("notifications.github.o.r.pr.5", { kind: "pr", action: "closed" }));
  inbox.take(frame("notifications.dispatch.issue.INFRA.INFRA-4.status", {}));
  inbox.take(frame("notifications.dispatch.issue.INFRA.INFRA-6.comment.created", {}));
  expect([inbox.prs.size, inbox.issues.size]).toEqual([0, 0]);
  tracked.add("o/r#5").add("INFRA-4");
  inbox.release();
  inbox.take(frame("notifications.dispatch.issue.INFRA.INFRA-9.created", {}));
  expect([[...inbox.prs], [...inbox.issues]]).toEqual([[["o/r#5", at(0)]], [["INFRA-4", at(0)], ["INFRA-9", at(0)]]]);
});
