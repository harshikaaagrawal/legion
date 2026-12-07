/**
 * The daily check: a fresh enumeration of the trees, made by the read without the store, compared
 * with the store: membership both ways, then a random sample of items' facts and signal states.
 * `--db <copy>` checks a copy and writes no log line; `--plant <item>` adds an item to the sample;
 * `--reuse-fresh` takes the last fresh enumeration (fresh.json) instead of reading again.
 * Exits 1 on any mismatch, naming it.
 */
import { appendFileSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { parseArgs } from "node:util";
import { config, type Issue, lastWork, type PrRaw, readAll, type Snapshot, settings } from "./read";
import { DB_PATH, STATE_DIR, Store } from "./store";

const flags = { db: { type: "string" }, plant: { type: "string", multiple: true }, "reuse-fresh": { type: "boolean" }, daily: { type: "boolean" } } as const;
const { values } = parseArgs({ args: Bun.argv.slice(2), options: flags });
const store = new Store(values.db ?? DB_PATH);
const now = new Date().toISOString();
const freshFile = join(STATE_DIR, "fresh.json");
let fresh: Snapshot;
if (values["reuse-fresh"]) {
  const revive = (_k: string, v: { map?: []; set?: [] } | null) => (v?.map && !Array.isArray(v) ? new Map(v.map) : v?.set && !Array.isArray(v) ? new Set(v.set) : v);
  fresh = JSON.parse(readFileSync(freshFile, "utf8"), revive);
} else {
  const budget = (values.db ? new Store(DB_PATH) : store).budget(config.pointsPerHour);
  fresh = await readAll(config, { dispatch: (await settings()).dispatch, budget, tracked: [], mergedSince: `${new Date(Date.now() - 14 * 86_400_000).toISOString().slice(0, 19)}Z` });
  writeFileSync(freshFile, JSON.stringify(fresh, (k, v) => (k === "body" ? undefined : v instanceof Map ? { map: [...v] } : v instanceof Set ? { set: [...v] } : v)));
}

const lines: string[] = [];
const summary: string[] = [];
let mismatches = 0;
let compared = 0;
const unknown = new Map<string, number>();
const bad = (item: string, what: string) => {
  mismatches++;
  lines.push(`MISMATCH ${item}: ${what}`);
};
const unknowable = (why: string) => unknown.set(why, (unknown.get(why) ?? 0) + 1);
const same = (item: string, fact: string, stored: unknown, source: unknown) => {
  compared++;
  if (JSON.stringify(stored) !== JSON.stringify(source)) bad(item, `${fact} is ${JSON.stringify(stored)} in the store, ${JSON.stringify(source)} at the source`);
};

// Membership.
const incomplete = fresh.failed.size > 0 || fresh.failedRepos.length > 0 || fresh.unknownPrs.length > 0 || fresh.merges === null;
if (incomplete) bad("fresh read", `incomplete: ${fresh.failed.size} issues, repos [${fresh.failedRepos.join(" ")}], merged list ${fresh.merges === null ? "failed" : "read"}`);
const freshOpen = new Map(fresh.prs.filter((p) => p.state === "OPEN").map((p) => [p.key, p]));
const storedIssues = new Set(store.rows("issue").map((r) => r.key));
const storedOpen = new Set<string>();
for (const r of store.rows("pr")) {
  if (r.facts === null) unknowable("pull request facts unknown in the store");
  else if (JSON.parse(r.facts).state === "OPEN") storedOpen.add(r.key);
}
for (const key of fresh.roles.keys()) if (!storedIssues.has(key)) bad(key, `issue of ${fresh.roles.get(key)?.tree} is not in the store`);
for (const key of storedIssues) if (!fresh.roles.has(key)) bad(key, "the store holds an issue the fresh read lacks");
for (const key of freshOpen.keys()) if (!storedOpen.has(key)) bad(key, "open pull request is not open in the store");
for (const key of storedOpen) if (!freshOpen.has(key)) bad(key, "the store holds an open pull request the fresh read lacks");
summary.push(`membership: fresh ${fresh.roles.size} issues and ${freshOpen.size} open pull requests; store ${storedIssues.size} and ${storedOpen.size}`);

// The sample.
const active = new Map<string, Set<string>>();
for (const tree of config.roots) for (const s of store.activeSignals(tree)) active.set(s.item, (active.get(s.item) ?? new Set()).add(s.rule));
const s8 = new Map(config.roots.flatMap((t) => store.activeSignals(t)).filter((s) => s.rule === "S8").map((s) => [s.item, s.startedAt]));
const pick = <T>(all: T[], n: number) => all.map((x) => [Math.random(), x] as const).sort((a, b) => a[0] - b[0]).slice(0, n).map(([, x]) => x);
const items = [...fresh.roles.keys(), ...freshOpen.keys()];
const openIssues = [...fresh.issues.values()].filter((i) => i.status !== "done");
const groups: [string, string[], number][] = [
  ["items with an active signal", items.filter((k) => active.has(k)), 20],
  ["open pull requests with none", [...freshOpen.keys()].filter((k) => !active.has(k)), 20],
  ["open issues with no S7", openIssues.map((i) => i.key).filter((k) => !active.get(k)?.has("S7")), 10],
];
const sample = new Set(values.plant ?? []);
for (const [name, all, n] of groups) {
  const got = pick(all, n);
  for (const k of got) sample.add(k);
  summary.push(all.length === 0 ? `UNKNOWN sample of ${name}: none exist` : `sample of ${name}: ${got.length} of ${all.length}`);
}

const HOUR = 3_600_000;
const plus = (at: string, h: number) => new Date(Date.parse(at) + h * HOUR).toISOString();
// A rule met at the source must show as active once the listener has had time to see it.
const settled = new Date(Date.now() - 10 * 60_000).toISOString();
const mustBeActive = (item: string, rule: string, since: string | null) => {
  compared++;
  if (since !== null && since <= settled && !active.get(item)?.has(rule)) bad(item, `${rule} is met at the source since ${since} but not active in the store`);
  else if (since === null || since > settled) unknowable(`${rule}: history not in the source`);
};
const storedPr = (key: string): PrRaw | null => JSON.parse(store.item(key)?.facts ?? "null");
const storedIssue = (key: string): Issue | null => JSON.parse(store.item(key)?.facts ?? "null");
const views = new Map(store.views().issues.map((v) => [v.key, v]));
const lastMerge = new Map<string, string>();
for (const m of fresh.merges ?? []) if (m.mergedAt > (lastMerge.get(m.tree) ?? "")) lastMerge.set(m.tree, m.mergedAt);

for (const key of sample) {
  const pr = freshOpen.get(key);
  if (pr !== undefined) {
    const s = storedPr(key);
    if (s === null) {
      unknowable("sampled facts unknown in the store");
      continue;
    }
    same(key, "approval on the head", s.approvedAt, pr.approvedAt);
    same(key, "in the merge queue", s.inQueue, pr.inQueue);
    same(key, "check rollup", s.rollup, pr.rollup);
    if (s.mergeable !== "UNKNOWN" && pr.mergeable !== "UNKNOWN") same(key, "conflict", s.mergeable, pr.mergeable);
    const due = plus(pr.createdAt, 72);
    same(key, "S8 active", active.get(key)?.has("S8") ?? false, due <= now);
    if (s8.has(key)) same(key, "S8 start", s8.get(key), due);
    mustBeActive(key, "S4", pr.crCount >= 3 ? pr.crThirdAt : null);
    const issue = pr.issue ? fresh.issues.get(pr.issue) : undefined;
    mustBeActive(key, "S6", typeof pr.approvedAt === "string" && issue?.status === "done" ? [pr.approvedAt, issue.closedAt ?? ""].sort()[1] ?? null : null);
    for (const rule of ["S1", "S3"]) unknowable(`${rule}: history not in the source`);
    continue;
  }
  const issue = fresh.issues.get(key);
  const role = fresh.roles.get(key);
  if (issue === undefined || role === undefined) continue;
  const s = storedIssue(key);
  if (s === null) {
    unknowable("sampled facts unknown in the store");
    continue;
  }
  same(key, "status", s.status, issue.status);
  same(key, "blockers", [...s.blockedBy].sort(), [...issue.blockedBy].sort());
  const work = lastWork(issue, fresh.prs.filter((p) => p.issue === key && p.state === "OPEN").map((p) => p.lastWorkAt ?? ""));
  same(key, "last work", views.get(key)?.lastWorkAt, work);
  const watched = (role.role === "blocker" && issue.status !== "done") || (role.role === "member" && ["in_progress", "testing", "needs_review"].includes(issue.status));
  mustBeActive(key, "S7", watched && work !== null ? plus(work, 24) : null);
  if (config.roots.includes(key)) {
    const approvals = fresh.prs.filter((p) => p.tree === key && p.state === "OPEN" && typeof p.approvedAt === "string").map((p) => p.approvedAt as string).sort();
    const merged = lastMerge.get(key);
    mustBeActive(key, "S5", approvals[0] ? [approvals[0], merged ? plus(merged, 12) : ""].sort()[1] ?? null : null);
    unknowable("S2: history not in the source");
  }
}

const unknownText = [...unknown].map(([why, n]) => `${n} ${why}`).join("; ");
const result = `${now} ${values.daily ? "daily " : ""}${mismatches === 0 ? "PASS" : "FAIL"}: ${mismatches} mismatches, ${compared} comparisons; ${summary.join("; ")}; unknown: ${unknownText || "none"}`;
console.log([...summary, ...lines, `UNKNOWN (not a pass): ${unknownText || "none"}`, result].join("\n"));
if (values.db === undefined) {
  appendFileSync(join(STATE_DIR, "checks.log"), `${result}\n`);
  // The timer runs it with --daily for 7 days: the seventh daily line stops the timer.
  const daily = readFileSync(join(STATE_DIR, "checks.log"), "utf8").split("\n").filter((l) => l.includes(" daily "));
  if (daily.length >= 7) Bun.spawnSync(["systemctl", "--user", "stop", "tree-signals-check.timer"]);
}
store.close();
process.exit(mismatches === 0 ? 0 : 1);
