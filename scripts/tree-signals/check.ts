/** The daily check: a fresh read of the trees, without the store, compared with the store. Exits 1
 *  on a mismatch, naming it, and 2 when it cannot tell (README.md). */
import { appendFileSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { parseArgs } from "node:util";
import { config, type Issue, lastWork, type PrRaw, readAll, type Snapshot, settings } from "./read";
import { plus } from "./signals";
import { DB_PATH, STATE_DIR, Store } from "./store";

const AT_WORK = ["in_progress", "testing", "needs_review"];
/** Minutes the store may trail the source: event passes run every 90 s; work waits for the hourly read. */
const SHORT = 10;
const LONG = 70;
const later = (a: string | null, b: string | null) => (a === null ? b : b === null || Date.parse(a) > Date.parse(b) ? a : b);

/** Compares a fresh read with the store at `now`, with `plant` added to the sample. */
export function compare(fresh: Snapshot, store: Store, now: string, plant: string[], roots: string[]) {
  const lines: string[] = [];
  const summary: string[] = [];
  let mismatches = 0;
  let compared = 0;
  let sampled = 0;
  let lags = 0;
  const unknown = new Map<string, number>();
  const bad = (item: string, what: string) => {
    mismatches++;
    lines.push(`MISMATCH ${item}: ${what}`);
  };
  const unknowable = (why: string) => unknown.set(why, (unknown.get(why) ?? 0) + 1);
  const ms = (t: string | null | undefined) => (t ? Date.parse(t) : Number.NEGATIVE_INFINITY);
  /** No mismatch: the store read it after the fresh read (store newer), or the source dates the
   *  change after the store's read and at most `allow` minutes before the fresh read (lag). */
  const differ = (item: string, what: string, storeRead: string | null | undefined, freshSeen: string, changedAt: string | null | undefined, allow: number) => {
    if (ms(storeRead) > ms(freshSeen)) return unknowable("store newer");
    const age = (ms(freshSeen) - ms(changedAt)) / 60_000;
    if (ms(changedAt) > ms(storeRead) && age >= 0 && age <= allow) {
      lags++;
      lines.push(`LAG ${item}: ${what}, changed ${Math.round(age)} min before the fresh read`);
    } else bad(item, what);
  };
  const same = (item: string, fact: string, stored: unknown, source: unknown, when?: { read: string | null | undefined; seen: string; changed: string | null | undefined; allow: number }) => {
    compared++;
    if (JSON.stringify(stored) === JSON.stringify(source)) return;
    const what = `${fact} is ${JSON.stringify(stored)} in the store, ${JSON.stringify(source)} at the source`;
    if (when === undefined) bad(item, what);
    else differ(item, what, when.read, when.seen, when.changed, when.allow);
  };

  // Membership with tree, role and link. An unread source makes the check UNKNOWN, never a mismatch.
  const incomplete = fresh.failed.size > 0 || fresh.failedRepos.length > 0 || fresh.unknownPrs.length > 0 || fresh.merges === null;
  if (incomplete) summary.push(`UNKNOWN fresh read incomplete: ${fresh.failed.size} issues, repos [${fresh.failedRepos.join(" ")}], merged list ${fresh.merges === null ? "failed" : "read"}`);
  const freshOpen = new Map(fresh.prs.filter((p) => p.state === "OPEN").map((p) => [p.key, p]));
  const storedIssues = new Map(store.rows("issue").map((r) => [r.key, r]));
  const storedPrs = new Map(store.rows("pr").map((r) => [r.key, r]));
  const storedOpen = new Map<string, { tree: string | null; link: string | null; read_at?: string | null }>();
  for (const r of storedPrs.values()) {
    if (r.facts === null) unknowable("pull request facts unknown in the store");
    else if (JSON.parse(r.facts).state === "OPEN") storedOpen.set(r.key, r);
  }
  for (const [key, role] of fresh.roles) {
    const r = storedIssues.get(key);
    const i = fresh.issues.get(key);
    if (r === undefined) differ(key, `issue of ${role.tree} is not in the store`, undefined, i?.seenAt ?? fresh.at, i?.createdAt, SHORT);
    else if (r.tree !== role.tree || r.role !== role.role) bad(key, `tree is ${r.tree} ${r.role} in the store, ${role.tree} ${role.role} at the source`);
  }
  for (const [key, r] of storedIssues) if (!fresh.roles.has(key)) fresh.failed.size > 0 ? unknowable("issue walk failed") : differ(key, "the store holds an issue the fresh read lacks", r.read_at, fresh.at, null, SHORT);
  for (const [key, p] of freshOpen) {
    const r = storedOpen.get(key);
    if (r === undefined) differ(key, "open pull request is not open in the store", storedPrs.get(key)?.read_at, p.seenAt ?? fresh.at, p.createdAt, SHORT);
    else if (r.tree !== p.tree || r.link !== p.issue) bad(key, `tree is ${r.tree} by ${r.link} in the store, ${p.tree} by ${p.issue} at the source`);
  }
  for (const [key, r] of storedOpen) {
    const merged = fresh.merges?.find((m) => m.key === key)?.mergedAt;
    if (fresh.failedRepos.some((repo) => key.startsWith(`${repo}#`))) unknowable("repository listing failed");
    else if (!freshOpen.has(key)) differ(key, "the store holds an open pull request the fresh read lacks", r.read_at, fresh.at, merged, SHORT);
  }
  summary.push(`membership: fresh ${fresh.roles.size} issues and ${freshOpen.size} open pull requests; store ${storedIssues.size} and ${storedOpen.size}`);

  // The sample.
  const active = new Map<string, Set<string>>();
  for (const tree of roots) for (const s of store.activeSignals(tree)) active.set(s.item, (active.get(s.item) ?? new Set()).add(s.rule));
  const s8 = new Map(roots.flatMap((t) => store.activeSignals(t)).filter((s) => s.rule === "S8").map((s) => [s.item, s.startedAt]));
  const pick = <T>(all: T[], n: number) => all.map((x) => [Math.random(), x] as const).sort((a, b) => a[0] - b[0]).slice(0, n).map(([, x]) => x);
  const items = [...fresh.roles.keys(), ...freshOpen.keys()];
  const openIssues = [...fresh.issues.values()].filter((i) => i.status !== "done");
  const groups: [string, string[], number][] = [
    ["items with an active signal", items.filter((k) => active.has(k)), 20],
    ["open pull requests with none", [...freshOpen.keys()].filter((k) => !active.has(k)), 20],
    ["open issues with no S7", openIssues.map((i) => i.key).filter((k) => !active.get(k)?.has("S7")), 10],
  ];
  const sample = new Set(plant);
  for (const [name, all, n] of groups) {
    const got = pick(all, n);
    for (const k of got) sample.add(k);
    if (all.length === 0) unknowable(`sample of ${name}: none exist`);
    summary.push(all.length === 0 ? `UNKNOWN sample of ${name}: none exist` : `sample of ${name}: ${got.length} of ${all.length}`);
  }

  // A rule met at the source must show as active once the listener has had time to see it; one the
  // source cannot decide is a history, out of both the compared count and the unknown limit.
  const settled = new Date(Date.parse(now) - 10 * 60_000).toISOString();
  const mustBeActive = (item: string, rule: string, since: string | null) => {
    if (since === null || since > settled) return unknowable(`${rule}: history not in the source`);
    compared++;
    if (!active.get(item)?.has(rule)) bad(item, `${rule} is met at the source since ${since} but not active in the store`);
  };
  const views = new Map(store.views().issues.map((v) => [v.key, v]));
  const lastMerge = new Map<string, string>();
  for (const m of fresh.merges ?? []) if (m.mergedAt > (lastMerge.get(m.tree) ?? "")) lastMerge.set(m.tree, m.mergedAt);

  for (const key of sample) {
    const pr = freshOpen.get(key);
    if (pr !== undefined) {
      const s: PrRaw | null = JSON.parse(store.item(key)?.facts ?? "null");
      if (s === null) {
        unknowable("sampled facts unknown in the store");
        continue;
      }
      sampled++;
      const read = store.item(key)?.read_at;
      const seen = pr.seenAt ?? fresh.at;
      same(key, "approval on the head", s.approvedAt, pr.approvedAt, { read, seen, changed: typeof pr.approvedAt === "string" ? pr.approvedAt : pr.headAt, allow: SHORT });
      same(key, "in the merge queue", s.inQueue, pr.inQueue, { read, seen, changed: pr.inQueue ? pr.enqueuedAt : null, allow: SHORT });
      // A rollup difference has no source date: unknown while a check suite at the head changed
      // after the store's read, else a mismatch; never a lag.
      const rollupNew = ms(read) > ms(seen) || ms(pr.suitesAt) > ms(read);
      if (s.rollup !== pr.rollup && rollupNew) { compared++; unknowable("check rollup: not yet observed"); } else same(key, "check rollup", s.rollup, pr.rollup);
      compared += typeof pr.approvedAt === "string" ? 0 : 1;
      if (typeof pr.approvedAt !== "string") unknowable("conflict: no approval on the head, so a base move is not read"); else if (s.mergeable !== "UNKNOWN" && pr.mergeable !== "UNKNOWN") same(key, "conflict", s.mergeable, pr.mergeable);
      const due = plus(pr.createdAt, 72);
      same(key, "S8 active", active.get(key)?.has("S8") ?? false, due <= now, { read, seen, changed: due, allow: SHORT });
      if (s8.has(key)) same(key, "S8 start", s8.get(key), due);
      mustBeActive(key, "S4", pr.crCount >= 3 ? pr.crThirdAt : null);
      const issue = pr.issue ? fresh.issues.get(pr.issue) : undefined;
      mustBeActive(key, "S6", typeof pr.approvedAt === "string" && issue?.status === "done" ? later(pr.approvedAt, issue.closedAt) : null);
      for (const rule of ["S1", "S3"]) unknowable(`${rule}: history not in the source`);
      continue;
    }
    const issue = fresh.issues.get(key);
    const role = fresh.roles.get(key);
    if (issue === undefined || role === undefined) continue;
    const s: Issue | null = JSON.parse(store.item(key)?.facts ?? "null");
    if (s === null) {
      unknowable("sampled facts unknown in the store");
      continue;
    }
    sampled++;
    const read = store.item(key)?.read_at;
    const seen = issue.seenAt ?? fresh.at;
    // A status's own change time is known only for done; blockers have none, so they never lag.
    same(key, "status", s.status, issue.status, { read, seen, changed: issue.status === "done" ? issue.closedAt : null, allow: SHORT });
    same(key, "blockers", [...s.blockedBy].sort(), [...issue.blockedBy].sort());
    // The store keeps closed PRs' work, which the fresh read cannot see: its last work may be later.
    const work = lastWork(issue, fresh.prs.filter((p) => p.issue === key && p.state === "OPEN").map((p) => p.lastWorkAt ?? ""));
    const stored = views.get(key)?.lastWorkAt ?? null;
    compared++;
    if (work === null || stored === null) unknowable("last work unknown");
    // Last work is as fresh as the oldest read behind it: the issue's and each of its PRs'.
    const behind = [read, ...[...storedPrs.values()].filter((r) => r.link === key).map((r) => r.read_at)].sort((a, b) => ms(a) - ms(b))[0];
    const workSeen = [seen, ...fresh.prs.filter((p) => p.issue === key).map((p) => p.seenAt ?? seen)].sort((a, b) => ms(b) - ms(a))[0] ?? seen;
    if (work !== null && stored !== null && Date.parse(stored) < Date.parse(work)) differ(key, `last work is ${stored} in the store, ${work} at the source`, behind, workSeen, work, LONG);
    const watched = (role.role !== "member" && issue.status !== "done") || (role.role !== "blocker" && AT_WORK.includes(issue.status));
    const since = later(work, stored);
    mustBeActive(key, "S7", watched && since !== null ? plus(since, 24) : null);
    if (roots.includes(key)) {
      const approvals = fresh.prs.filter((p) => p.tree === key && p.state === "OPEN" && typeof p.approvedAt === "string").map((p) => p.approvedAt as string).sort();
      const merged = lastMerge.get(key);
      mustBeActive(key, "S5", approvals[0] ? later(approvals[0], merged ? plus(merged, 12) : null) : null);
      unknowable("S2: history not in the source");
    }
  }
  // Unknown comparisons, not counting the signal histories no source gives, may be at most a fifth.
  const unknownFacts = [...unknown].filter(([why]) => !why.endsWith("history not in the source")).reduce((n, [, k]) => n + k, 0);
  const status = mismatches > 0 ? "FAIL" : incomplete || sampled === 0 || unknownFacts > compared / 5 ? "UNKNOWN" : "PASS";
  const unknownText = [...unknown].map(([why, n]) => `${n} ${why}`).join("; ") || "none";
  return { status, lines, summary, mismatches, lags, compared, sampled, unknownText, unknownFacts };
}

if (import.meta.main) {
  const flags = { db: { type: "string" }, plant: { type: "string", multiple: true }, "reuse-fresh": { type: "boolean" }, daily: { type: "boolean" } } as const;
  const { values } = parseArgs({ args: Bun.argv.slice(2), options: flags });
  const store = new Store(values.db ?? DB_PATH);
  const now = new Date().toISOString();
  const freshFile = join(STATE_DIR, "fresh.json");
  let fresh: Snapshot;
  let spent = 0; // The check's own allowance, apart from the listener's: past it a read fails, a mismatch.
  if (values["reuse-fresh"]) {
    const revive = (_k: string, v: { map?: []; set?: [] } | null) => (v?.map && !Array.isArray(v) ? new Map(v.map) : v?.set && !Array.isArray(v) ? new Set(v.set) : v);
    fresh = JSON.parse(readFileSync(freshFile, "utf8"), revive);
  } else {
    const most = new Map<string, number>();
    const take = async (points: number, kind: string) => {
      const need = Math.max(points, most.get(kind) ?? 0);
      if (spent + need > config.checkPoints) throw new Error(`the check's ${config.checkPoints} points are spent`);
      spent += need;
      return need;
    };
    const spend = (ticket: number, points: number, kind: string) => { spent += points - ticket; most.set(kind, Math.max(points, most.get(kind) ?? 0)); };
    fresh = await readAll(config, { dispatch: (await settings()).dispatch, budget: { take, spend }, tracked: [], mergedSince: `${new Date(Date.now() - 14 * 86_400_000).toISOString().slice(0, 19)}Z` });
    writeFileSync(freshFile, JSON.stringify(fresh, (k, v) => (k === "body" ? undefined : v instanceof Map ? { map: [...v] } : v instanceof Set ? { set: [...v] } : v)));
  }
  const out = compare(fresh, store, now, values.plant ?? [], config.roots);
  const result = `${now} ${values.daily ? "daily " : ""}${out.status}: ${out.mismatches} mismatches, ${out.lags} lags, ${out.compared} comparisons over ${out.sampled} sampled items, ${spent} points; ${out.summary.join("; ")}; unknown: ${out.unknownText}`;
  console.log([...out.summary, ...out.lines, `UNKNOWN (not a pass): ${out.unknownText}`, result].join("\n"));
  if (values.db === undefined) {
    appendFileSync(join(STATE_DIR, "checks.log"), `${result}\n`);
    // The timer runs it with --daily for 7 days: the seventh daily line stops the timer.
    const daily = readFileSync(join(STATE_DIR, "checks.log"), "utf8").split("\n").filter((l) => l.includes(" daily "));
    if (daily.length >= 7) Bun.spawnSync(["systemctl", "--user", "stop", "tree-signals-check.timer"]);
  }
  store.close();
  process.exit(out.status === "PASS" ? 0 : out.status === "FAIL" ? 1 : 2);
}
