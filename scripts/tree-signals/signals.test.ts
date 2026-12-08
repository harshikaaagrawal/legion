import { describe, expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { compare } from "./check";
import { fitting, handleFrame, Inbox, room } from "./frames";
import { type Issue, kept, linkPr, type PrRaw, type Role, readIssues, type Snapshot, toPr } from "./read";
import { type Active, type EvalInput, type EvalOutput, evaluate, type IssueView, type PrView } from "./signals";
import { Store } from "./store";

const member = (tree: string) => ({ tree, role: "member" as const });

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

test("a body naming a tree issue wins over a branch naming an outside one", () => {
  const roles = new Map([["INFRA-7", { tree: "INFRA-1", role: "member" as const }]]);
  const raw = { key: "o/r#9", headRef: "legion/LINUX-5", title: "fix", body: "Part of INFRA-7." } as PrRaw & { body: string };
  expect(linkPr(raw, new Map(), roles)).toEqual({ issue: "INFRA-7", tree: "INFRA-1" });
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
    store.applyPrs(prs.map(raw), [], at(hour));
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
  const { store, done } = scratch();
  store.applyPrs([raw({ createdAt: at(-100) })], [], at(1));
  store.signals(at(1), ["T-1"]);
  store.applyPrs([], ["o/r#1"], at(2));
  store.signals(at(2), ["T-1"]);
  expect(store.views().prs[0]).toMatchObject({ open: null, approvedAt: null, inQueue: null });
  expect(store.allSignals().map((s) => [s.rule, s.clearedAt])).toEqual([["S8", null]]);
  done();
});

const issueOf = (key: string, over: Partial<Issue> = {}): Issue => ({
  key, status: "todo", parent: null, children: [], blockedBy: [], pr: null, createdAt: at(0), closedAt: null, lastStepAt: null, ...over,
});
test("an event's issue takes in new children and blockers at every level, their PRs, and an issue created under a tree issue", async () => {
  const { store, done } = scratch();
  const source: Record<string, Issue> = {
    "INFRA-8": issueOf("INFRA-8", { children: ["INFRA-10"], pr: "o/r#9" }), "INFRA-10": issueOf("INFRA-10"), "X-1": issueOf("X-1", { children: ["X-2"] }),
  };
  const read = async (key: string) => source[key] ?? null;
  const joined = await store.applyIssue("INFRA-7", issueOf("INFRA-7", { children: ["INFRA-8"], blockedBy: ["X-1"] }), at(1), read);
  expect(joined).toEqual({ joined: ["INFRA-8", "INFRA-10", "X-1"], prs: ["o/r#9"] });
  await store.applyIssue("INFRA-9", issueOf("INFRA-9", { parent: "INFRA-7" }), at(2), read);
  await store.applyIssue("OTHER-1", issueOf("OTHER-1", { parent: "OTHER-0" }), at(2), read);
  expect(store.views().issues.map((i) => `${i.key} ${i.tree} ${i.member ? "member" : "blocker"}`).sort()).toEqual([
    "INFRA-10 T-1 member", "INFRA-7 T-1 member", "INFRA-8 T-1 member", "INFRA-9 T-1 member", "X-1 T-1 blocker",
  ]);
  done();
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
  const again = new Inbox(["o/r"], () => true);
  again.restore(JSON.parse(JSON.stringify(inbox.snapshot())));
  expect(again.snapshot().length).toBe(3); // pending reads survive a restart of the listener
});

/** A store holding member INFRA-7 of tree T-1, and its cleanup. */
function scratch(issue: Partial<Issue> = {}) {
  const dir = mkdtempSync(join(tmpdir(), "tree-signals-"));
  const store = new Store(join(dir, "s.db"));
  store.applyIssues(new Map([["INFRA-7", issueOf("INFRA-7", issue)]]), new Map([["INFRA-7", { tree: "T-1", role: "member" as const }]]), new Set(), at(0));
  const done = () => {
    store.close();
    rmSync(dir, { recursive: true });
  };
  return { store, done };
}
const active = (store: Store) => store.allSignals().filter((s) => s.clearedAt === null).map((s) => `${s.rule} ${s.item}`);

test("a queue visit an event saw before the next read still clears S1 and S2", () => {
  const { store, done } = scratch();
  const both = [raw({ rollup: "SUCCESS" }), raw({ key: "o/r#2", number: 2, rollup: "SUCCESS" })];
  store.applyPrs(both, [], at(0.5));
  store.signals(at(8), ["T-1"]);
  expect(active(store)).toEqual(["S1 o/r#1", "S1 o/r#2", "S2 T-1"]);
  store.event(at(9), "o/r#1", "frame:pr.enqueued");
  store.event(at(9.5), "o/r#1", "frame:pr.dequeued");
  store.applyPrs(both, [], at(10));
  store.signals(at(10), ["T-1"]);
  expect(active(store)).toEqual(["S1 o/r#2"]);
  done();
});

test("a failed walk makes the issues behind it unknown, and a PR linked through a failed issue keeps its tree", () => {
  const { store, done } = scratch();
  const both = new Map([["INFRA-7", issueOf("INFRA-7", { pr: "o/r#1" })], ["INFRA-8", issueOf("INFRA-8", { status: "in_progress" })]]);
  store.applyIssues(both, new Map([["INFRA-7", member("T-1")], ["INFRA-8", member("T-1")]]), new Set(), at(0));
  store.applyPrs([raw({ headRef: "branch", createdAt: at(-100) })], [], at(1));
  store.signals(at(1), ["T-1"]);
  store.applyIssues(new Map(), new Map([["INFRA-7", { tree: "T-1", role: "member" as const }]]), new Set(["INFRA-7"]), at(2));
  expect(store.views().issues.map((i) => `${i.key} ${i.tree} ${i.status}`)).toEqual(["INFRA-7 T-1 null", "INFRA-8 T-1 null"]);
  store.applyPrs([raw({ headRef: "branch", createdAt: at(-100) })], [], at(3));
  store.signals(at(3), ["T-1"]);
  expect(active(store)).toEqual(["S8 o/r#1"]);
  done();
});

test("a PR whose read failed stays in the by-number reconcile set", () => {
  const { store, done } = scratch();
  store.applyPrs([raw({})], [], at(1));
  store.applyPrs([], ["o/r#1"], at(2));
  expect(store.reconcilePrs()).toEqual(["o/r#1"]);
  done();
});

test("a child also named in blocked_by is a member and a blocker, so S7 fires when it idles", async () => {
  const source: Record<string, Issue> = { "INFRA-1": issueOf("INFRA-1", { children: ["INFRA-2"], blockedBy: ["INFRA-2"] }), "INFRA-2": issueOf("INFRA-2") };
  const { issues, roles, failed } = await readIssues(["INFRA-1"], async (key) => source[key] as Issue);
  const { store, done } = scratch();
  store.applyIssues(issues, roles, failed, at(0));
  store.signals(at(50), ["INFRA-1"]);
  expect(active(store)).toEqual(["S7 INFRA-2"]);
  done();
});

test("an issue keeps its PR's work after the PR closes", () => {
  const { store, done } = scratch({ status: "in_progress" });
  store.applyPrs([raw({ lastWorkAt: at(49) })], [], at(49));
  store.applyPrs([raw({ lastWorkAt: at(49), state: "MERGED", mergedAt: at(52) })], [], at(52));
  expect(store.views().issues[0]?.lastWorkAt).toBe(at(49));
  done();
});

test("checks first seen passing at a read start S1 six hours after that read", () => {
  const { store, done } = scratch();
  store.applyPrs([raw({})], [], at(0));
  store.applyPrs([raw({ rollup: "SUCCESS", seenAt: at(7) })], [], at(1));
  store.signals(at(8), ["T-1"]);
  expect([store.views().prs[0]?.checksAt, active(store)]).toEqual([{ at: at(7), least: false }, []]);
  done();
});

const freshOf = (over: Partial<Snapshot>): Snapshot => ({
  at: at(0), issues: new Map(), roles: new Map(), failed: new Set(), prs: [], unknownPrs: [], failedRepos: [], merges: [], points: 0, pages: 0, ...over,
});
test("the check names an issue stored in the wrong tree", () => {
  const { store, done } = scratch({ status: "done" });
  store.applyIssues(new Map([["INFRA-7", issueOf("INFRA-7", { status: "done" })], ["INFRA-8", issueOf("INFRA-8")]]), new Map([["INFRA-7", member("T-1")], ["INFRA-8", member("T-9")]]), new Set(), at(0));
  const issues = new Map([["INFRA-7", issueOf("INFRA-7", { status: "done" })], ["INFRA-8", issueOf("INFRA-8")]]);
  const roles = new Map([["INFRA-7", { tree: "T-1", role: "member" as const }], ["INFRA-8", { tree: "T-1", role: "member" as const }]]);
  const out = compare(freshOf({ issues, roles }), store, at(1), [], ["T-1"]);
  expect([out.status, out.lines.filter((l) => l.includes("INFRA-8"))]).toEqual(["FAIL", ["MISMATCH INFRA-8: tree is T-9 member in the store, T-1 member at the source"]]);
  done();
});
test("a check that compared nothing is UNKNOWN, never PASS", () => {
  const { store, done } = scratch({ status: "done" });
  const out = compare(freshOf({ issues: new Map([["INFRA-7", issueOf("INFRA-7", { status: "done" })]]), roles: new Map([["INFRA-7", { tree: "T-1", role: "member" as const }]]) }), store, at(1), [], ["T-1"]);
  expect(out.status).toBe("UNKNOWN");
  // The limit's population: only the three facts a source decides, not the S7 and S5 histories.
  const one = freshOf({ issues: new Map([["INFRA-7", issueOf("INFRA-7", { status: "done" })]]), roles: new Map([["INFRA-7", member("T-1")]]) });
  expect(compare(one, store, at(1), ["INFRA-7"], ["INFRA-7"]).compared).toBe(3);
  done();
});

test("a fact the store has not read yet is a lag inside its allowance and a mismatch past it", () => {
  for (const [minutes, status] of [[65, "PASS"], [75, "FAIL"]] as const) {
    const { store, done } = scratch();
    store.applyPrs([raw({ seenAt: at(0) })], [], at(0));
    const seen = at(80 / 60);
    const fresh = freshOf({
      at: seen, issues: new Map([["INFRA-7", issueOf("INFRA-7", { seenAt: seen })]]), roles: new Map([["INFRA-7", member("T-1")]]),
      prs: [{ ...raw({ rollup: "SUCCESS", lastWorkAt: at((80 - minutes) / 60), suitesAt: at((80 - minutes) / 60), seenAt: seen }), tree: "T-1", issue: "INFRA-7" }],
    });
    const out = compare(fresh, store, seen, ["o/r#1"], ["T-1"]);
    expect([minutes, out.mismatches > 0, out.lags]).toEqual([minutes, status === "FAIL", status === "PASS" ? 1 : 0]);
    done();
  }
});

test("a query whose cost was estimated low cannot take the hour past 300 points", () => {
  const { store, done } = scratch();
  const budget = store.budget(300);
  budget.spend(budget.reserve(3, "page") ?? 0, 4, "page");
  store.db.run("INSERT INTO spend (at, points) VALUES (?, ?)", [Date.now(), 293]);
  expect([budget.reserve(3, "page"), store.spent()]).toEqual([null, 297]);
  done();
});

test("an issue that comes to name a tracked PR, or moves its pull request away from one, has that PR read again", async () => {
  const { store, done } = scratch();
  store.applyIssues(new Map([["INFRA-7", issueOf("INFRA-7")], ["INFRA-8", issueOf("INFRA-8")]]), new Map([["INFRA-7", member("T-1")], ["INFRA-8", member("T-1")]]), new Set(), at(0));
  store.applyPrs([raw({ headRef: "INFRA-8" })], [], at(1));
  const out = await store.applyIssue("INFRA-7", issueOf("INFRA-7", { pr: "o/r#1" }), at(2), async () => null);
  store.applyPrs([raw({ headRef: "INFRA-8" })], [], at(3));
  expect([out.prs, store.item("o/r#1")?.link]).toEqual([["o/r#1"], "INFRA-7"]);
  const moved = await store.applyIssue("INFRA-7", issueOf("INFRA-7", { pr: "o/r#2" }), at(4), async () => null);
  store.applyPrs([raw({ headRef: "INFRA-8", seenAt: at(5) })].filter((p) => moved.prs.includes(p.key)), [], at(5)); // one event pass
  expect([moved.prs, store.item("o/r#1")?.link]).toEqual([["o/r#2", "o/r#1"], "INFRA-8"]);
  done();
});

test("an issue that drops a blocker takes the blocker's role back", async () => {
  const { store, done } = scratch();
  const both = { tree: "T-1", role: "both" as const };
  const issues = new Map([["INFRA-7", issueOf("INFRA-7", { children: ["INFRA-8"], blockedBy: ["INFRA-8", "X-1"] })], ["INFRA-8", issueOf("INFRA-8")], ["X-1", issueOf("X-1")]]);
  store.applyIssues(issues, new Map<string, Role>([["INFRA-7", member("T-1")], ["INFRA-8", both], ["X-1", { tree: "T-1", role: "blocker" }]]), new Set(), at(0));
  await store.applyIssue("INFRA-7", issueOf("INFRA-7", { children: ["INFRA-8"] }), at(1), async () => null);
  expect([store.item("INFRA-8")?.role, store.item("X-1")?.tree]).toEqual(["member", null]);
  done();
});

test("a push to the default branch re-reads an approved clean PR, and a conflict it shows is dated at the push", () => {
  const inbox = new Inbox(["o/r"], () => true, { "o/r": "main" });
  inbox.take({ topic: "notifications.github.o.r.push.branch.main", issued_at: T0 + 3_600_000, payload: "{}" });
  inbox.take({ topic: "notifications.github.o.r.push.branch.feature", issued_at: T0, payload: "{}" });
  expect([...inbox.pushes]).toEqual([["o/r", at(1)]]);
  const { store, done } = scratch();
  store.applyPrs([raw({ mergeable: "MERGEABLE" })], [], at(0.5));
  expect(store.basePrs("o/r")).toEqual(["o/r#1"]);
  store.applyPrs([{ ...raw({ mergeable: "CONFLICTING", seenAt: at(1.2) }), basePushAt: at(1) }], [], at(1.2));
  expect(store.views().prs[0]?.conflictAt).toEqual({ at: at(1), least: false });
  done();
});

test("an event pass keeps the next full read's cost back only when it is due, and reads the oldest PRs that fit", () => {
  expect([room(200, 300, 110, 30_000), room(200, 300, 110, 600_000)]).toEqual([-10, 100]);
  const pending = Array.from({ length: 900 }, (_, n): [string, string] => [`o/r#${n}`, new Date(T0 + n).toISOString()]);
  const chosen = fitting([...pending].reverse(), 300, 9);
  expect([chosen.length, chosen[0], fitting(pending, 0, 9).length]).toEqual([825, "o/r#0", 0]);
});

test("an older read cannot overwrite a newer one, nor a read started before a close event reopen the PR", () => {
  const { store, done } = scratch();
  store.applyPrs([raw({ crCount: 3, crThirdAt: at(1), seenAt: at(1) })], [], at(1));
  store.applyPrs([raw({ seenAt: at(0.5), crCount: 0 })], [], at(0.5));
  store.signals(at(2), ["T-1"]);
  store.event(at(3), "o/r#1", "frame:pr.closed");
  store.applyPrs([raw({ crCount: 3, crThirdAt: at(1), seenAt: at(2.5) })], [], at(2.5));
  store.signals(at(4), ["T-1"]);
  expect([store.views().prs[0]?.open, store.allSignals().map((s) => `${s.rule} ${s.clearedAt}`)]).toEqual([false, [`S4 ${at(3)}`]]);
  done();
});

/** One sampled PR and its issue checked against a fresh read 80 minutes after the store's read;
 *  answers the facts the check calls mismatched. */
function mismatched(stored: Partial<PrRaw>, fresh: Partial<PrRaw>, freshIssue: Partial<Issue> = {}, plant = (_: Store) => {}) {
  const { store, done } = scratch({ createdAt: at(-10) });
  store.applyPrs([raw({ seenAt: at(0), ...stored })], [], at(0));
  plant(store);
  const seen = at(80 / 60);
  const issues = new Map([["INFRA-7", issueOf("INFRA-7", { createdAt: at(-10), seenAt: seen, ...freshIssue })]]);
  const prs = [{ ...raw({ seenAt: seen, ...fresh }), tree: "T-1", issue: "INFRA-7" }];
  const out = compare(freshOf({ at: seen, issues, roles: new Map([["INFRA-7", member("T-1")]]), prs }), store, seen, ["o/r#1"], ["T-1"]);
  done();
  return out.lines.filter((l) => l.startsWith("MISMATCH")).map((l) => l.replace(/^MISMATCH [^:]+: /, "").split(" is ")[0]);
}
test("a lag needs the fact's own change time: an unrelated review or issue edit excuses nothing", () => {
  expect(mismatched({ rollup: "PENDING", lastWorkAt: at(-2) }, { rollup: "SUCCESS", lastWorkAt: at(1.2), suitesAt: at(-5) })).toEqual(["check rollup"]);
  expect(mismatched({}, {}, { status: "in_progress", updatedAt: at(1.2) })).toEqual(["status"]);
  expect([mismatched({ approvedAt: false }, { approvedAt: false, mergeable: "CONFLICTING" }), mismatched({}, { mergeable: "CONFLICTING" })]).toEqual([[], ["conflict"]]);
});
test("store newer needs every contributing read to be newer, and a lag needs a change already made", () => {
  const issueReadLate = (s: Store) => s.db.run("UPDATE items SET read_at = ? WHERE key = 'INFRA-7'", [at(2)]);
  expect(mismatched({ lastWorkAt: at(-2) }, { lastWorkAt: at(-1) }, {}, issueReadLate)).toEqual(["last work"]);
  const earlyS8 = (s: Store) => s.db.run("INSERT INTO signals (tree, rule, item, numbers, started_at, least) VALUES ('T-1', 'S8', 'o/r#1', '', ?, 0)", [at(2)]);
  expect(mismatched({ createdAt: at(-70) }, { createdAt: at(-70) }, {}, earlyS8)).toEqual(["S8 active"]);
});

test("a frame whose pending state cannot be written is not acknowledged; an unreadable one is", () => {
  let acknowledged = 0;
  const frame = { data: "{}", done: () => void acknowledged++ };
  const fail = () => {
    throw new Error("disk full");
  };
  expect(() => handleFrame(frame, JSON.parse, fail, () => {})).toThrow("disk full");
  handleFrame({ ...frame, data: "not json" }, JSON.parse, () => {}, () => {});
  expect(acknowledged).toBe(1);
});

test("a full read keeps every tracked PR it read, linked or not, so the store updates or unlinks it", () => {
  const prs = [{ ...raw({}), tree: null }, { ...raw({ key: "o/r#2" }), tree: null }, { ...raw({ key: "o/r#3" }), tree: "T-1" }];
  expect(kept(prs, new Set(["o/r#1"])).map((p) => p.key)).toEqual(["o/r#1", "o/r#3"]);
});

test("an event that makes a blocker a child makes it both and takes in its children", async () => {
  const { store, done } = scratch();
  store.applyIssues(new Map([["INFRA-7", issueOf("INFRA-7", { blockedBy: ["X-1"] })], ["X-1", issueOf("X-1")]]), new Map<string, Role>([["INFRA-7", member("T-1")], ["X-1", { tree: "T-1", role: "blocker" }]]), new Set(), at(0));
  const read = async (key: string) => (key === "X-1" ? issueOf("X-1", { children: ["X-2"] }) : issueOf(key));
  await store.applyIssue("INFRA-7", issueOf("INFRA-7", { children: ["X-1"], blockedBy: ["X-1"] }), at(1), read);
  expect([store.item("X-1")?.role, store.item("X-2")?.role]).toEqual(["both", "member"]);
  done();
});

test("a PR's tree and link come from the store's issues when it is stored, never from the read", () => {
  const { store, done } = scratch({ pr: "o/r#1" });
  store.applyPrs([{ ...raw({ headRef: "x" }), tree: "T-2", issue: "INFRA-9" }], [], at(1));
  expect([store.item("o/r#1")?.tree, store.item("o/r#1")?.link]).toEqual(["T-1", "INFRA-7"]);
  done();
});

test("an older failed observation leaves a newer read as it is; a failed read now is dated now", async () => {
  const { store, done } = scratch();
  store.applyIssues(new Map([["INFRA-7", issueOf("INFRA-7", { status: "done", seenAt: at(2) })]]), new Map([["INFRA-7", member("T-1")]]), new Set(), at(2));
  store.applyIssues(new Map(), new Map([["INFRA-7", member("T-1")]]), new Set(["INFRA-7"]), at(0));
  expect([store.views().issues[0]?.status, store.item("INFRA-7")?.read_at]).toEqual(["done", at(2)]);
  // A frame queued two minutes ago, an issue read one minute ago: the failed read is the newest.
  store.db.run("UPDATE items SET read_at = ? WHERE key = 'INFRA-7'", [new Date(Date.now() - 60_000).toISOString()]);
  await store.observe("INFRA-7", async () => null);
  expect(store.item("INFRA-7")?.facts).toBeNull();
  done();
});

test("a conflict takes a push's time only after a clean read older than the push", () => {
  const { store, done } = scratch();
  store.applyPrs([raw({ seenAt: at(1) })], [], at(1));
  store.applyPrs([{ ...raw({ mergeable: "CONFLICTING", seenAt: at(2.5) }), basePushAt: at(0) }], [], at(2.5));
  expect(store.views().prs[0]?.conflictAt).toEqual({ at: at(2.5), least: false });
  done();
});

test("a close clears a PR's signals once, and a reopen that still qualifies keeps its new signal", () => {
  const { store, done } = scratch();
  store.applyPrs([raw({ crCount: 3, crThirdAt: at(1) })], [], at(1));
  store.signals(at(2), ["T-1"]);
  store.event(at(3), "o/r#1", "frame:pr.closed");
  store.event(at(3.1), "o/r#1", "frame:pr.reopened");
  for (const h of [4, 5, 6, 7, 8]) store.signals(at(h), ["T-1"]);
  expect(store.allSignals().filter((s) => s.rule === "S4").map((s) => s.clearedAt)).toEqual([at(3), null]);
  done();
});

test("a failed listing, or more than a fifth of comparisons unknown, makes the check UNKNOWN, not FAIL", () => {
  const { store, done } = scratch({ status: "done" });
  const only = { issues: new Map([["INFRA-7", issueOf("INFRA-7", { status: "done" })]]), roles: new Map([["INFRA-7", member("T-1")]]) };
  expect(compare(freshOf({ failedRepos: ["o/r"], ...only }), store, at(1), ["INFRA-7"], ["T-1"])).toMatchObject({ status: "UNKNOWN", mismatches: 0 });
  store.applyPrs([raw({ seenAt: at(2), approvedAt: false, inQueue: true, rollup: "FAILURE" })], [], at(2));
  const prs = [{ ...raw({ seenAt: at(1), approvedAt: false }), tree: "T-1", issue: "INFRA-7" }];
  expect(compare(freshOf({ at: at(1), ...only, prs }), store, at(1), ["o/r#1"], ["T-1"]).status).toBe("UNKNOWN");
  done();
});
