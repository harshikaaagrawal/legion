/**
 * The listener's store: current facts per pull request and issue, the times the source does not
 * give (checks passing, conflict start, queue exit) kept beside them, each transition with its
 * time, the signals, S2's members, the Envoy resume state and a log of each read.
 */
import { Database } from "bun:sqlite";
import { mkdirSync } from "node:fs";
import { homedir } from "node:os";
import { dirname, join } from "node:path";
import { type Budget, type Issue, lastWork, linkPr, type Merge, type PrRaw, type Role } from "./read";
import { type Active, type EvalOutput, evaluate, type IssueView, type PrView, type Rule } from "./signals";

export const STATE_DIR = join(homedir(), ".local/state/tree-signals");
export const DB_PATH = join(STATE_DIR, "tree-signals.db");

/** What the store remembers of a pull request that the source does not date. */
interface Mem {
  checksHead?: string;
  checksAt?: string;
  checksLeast?: boolean;
  conflictAt?: string;
  conflictLeast?: boolean;
  queueExitAt?: string;
}
interface Row {
  key: string;
  kind: "pr" | "issue";
  tree: string | null;
  role: Role["role"] | null;
  link: string | null;
  facts: string | null;
  mem: string;
}
export interface SignalRow extends Active {
  numbers: string;
  least: number;
  clearedAt: string | null;
}

const SCHEMA = `PRAGMA journal_mode = WAL; PRAGMA busy_timeout = 10000;
CREATE TABLE IF NOT EXISTS items (key TEXT PRIMARY KEY, kind TEXT NOT NULL, tree TEXT, role TEXT, link TEXT, facts TEXT, mem TEXT NOT NULL DEFAULT '{}', read_at TEXT);
CREATE TABLE IF NOT EXISTS transitions (at TEXT NOT NULL, item TEXT NOT NULL, kind TEXT NOT NULL, detail TEXT);
CREATE TABLE IF NOT EXISTS signals (id INTEGER PRIMARY KEY, tree TEXT NOT NULL, rule TEXT NOT NULL, item TEXT NOT NULL, numbers TEXT NOT NULL, started_at TEXT NOT NULL, least INTEGER NOT NULL, basis TEXT, cleared_at TEXT);
CREATE TABLE IF NOT EXISTS s2 (tree TEXT NOT NULL, item TEXT NOT NULL, joined_at TEXT NOT NULL, PRIMARY KEY (tree, item));
CREATE TABLE IF NOT EXISTS reads (at TEXT NOT NULL, kind TEXT NOT NULL, points INTEGER NOT NULL, unknowns INTEGER NOT NULL, note TEXT);
CREATE TABLE IF NOT EXISTS spend (id INTEGER PRIMARY KEY, at INTEGER NOT NULL, points INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT NOT NULL);`;

const SIGNAL_COLUMNS = "id, tree, rule, item, numbers, started_at startedAt, least, basis, cleared_at clearedAt";

export class Store {
  readonly db: Database;
  constructor(path = DB_PATH) {
    mkdirSync(dirname(path), { recursive: true });
    this.db = new Database(path, { create: true });
    this.db.exec(SCHEMA);
  }
  close() {
    this.db.close();
  }
  kv(k: string): string | null {
    return this.db.query<{ v: string }, [string]>("SELECT v FROM kv WHERE k = ?").get(k)?.v ?? null;
  }
  setKv(k: string, v: string) {
    this.db.run("INSERT INTO kv (k, v) VALUES (?, ?) ON CONFLICT (k) DO UPDATE SET v = excluded.v", [k, v]);
  }
  transition(at: string, item: string, kind: string, detail = "") {
    this.db.run("INSERT INTO transitions (at, item, kind, detail) VALUES (?, ?, ?, ?)", [at, item, kind, detail]);
  }
  item(key: string) {
    return this.db.query<Row, [string]>("SELECT * FROM items WHERE key = ?").get(key);
  }
  rows(kind: "pr" | "issue") {
    return this.db.query<Row, [string]>("SELECT * FROM items WHERE kind = ? AND tree IS NOT NULL").all(kind);
  }
  private put(row: Row, at: string) {
    this.db.run(
      `INSERT INTO items (key, kind, tree, role, link, facts, mem, read_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (key) DO UPDATE SET
       tree = excluded.tree, role = excluded.role, link = excluded.link, facts = excluded.facts, mem = excluded.mem, read_at = excluded.read_at`,
      [row.key, row.kind, row.tree, row.role, row.link, row.facts, row.mem, at]
    );
  }

  private putIssue(key: string, role: Role, issue: Issue | null, at: string) {
    const prev = this.item(key);
    const was = prev?.facts ? (JSON.parse(prev.facts) as Issue).status : null;
    if (issue !== null && was !== issue.status) this.transition(at, key, "status", issue.status);
    this.put({ key, kind: "issue", tree: role.tree, role: role.role, link: null, facts: issue && JSON.stringify(issue), mem: "{}" }, at);
  }
  /** A full walk: every issue it reached; with no failed read, issues it no longer reaches leave the trees. */
  applyIssues(issues: Map<string, Issue>, roles: Map<string, Role>, failed: Set<string>, at: string) {
    this.db.transaction(() => {
      for (const [key, role] of roles) this.putIssue(key, role, issues.get(key) ?? null, at);
      if (failed.size === 0) for (const row of this.rows("issue")) if (!roles.has(row.key)) this.db.run("UPDATE items SET tree = NULL WHERE key = ?", [row.key]);
    })();
  }
  /** One issue an event named, null when its read failed. It keeps its place; one the store lacks
   *  joins as `role`, or as a member when its parent is a tree issue. Each child or blocker of a
   *  tree issue that the store lacks is read with `read` and joins too, at every level. Answers
   *  how many joined below it. */
  async applyIssue(key: string, issue: Issue | null, at: string, read: (key: string) => Promise<Issue | null>, role?: Role): Promise<number> {
    const prev = this.item(key);
    const parent = issue?.parent ? this.item(issue.parent) : null;
    const asChild = parent?.tree && parent.role === "member" ? { tree: parent.tree, role: "member" as const } : undefined;
    const place = prev?.tree && prev.role ? { tree: prev.tree, role: prev.role } : (role ?? asChild);
    if (place === undefined) return 0;
    this.putIssue(key, place, issue, at);
    if (issue === null || place.role !== "member") return 0;
    let joined = 0;
    for (const [k, r] of [...issue.children.map((k) => [k, "member"] as const), ...issue.blockedBy.map((k) => [k, "blocker"] as const)]) {
      if (!this.item(k)?.tree) joined += 1 + (await this.applyIssue(k, await read(k), at, read, { tree: place.tree, role: r }));
    }
    return joined;
  }

  /** Links a pull request to its tree with the issues the store holds. */
  linker() {
    const roles = new Map<string, Role>();
    const byPr = new Map<string, string>();
    for (const row of this.rows("issue")) {
      if (row.tree === null || row.role === null) continue;
      roles.set(row.key, { tree: row.tree, role: row.role });
      const pr = row.facts ? (JSON.parse(row.facts) as Issue).pr : null;
      if (pr !== null && (!byPr.has(pr) || row.role === "member")) byPr.set(pr, row.key);
    }
    return (pr: PrRaw) => linkPr(pr, byPr, roles);
  }

  /** Pull requests read at `at(key)`, linked already or linked here; `unknown` lost their facts. */
  applyPrs(prs: PrRaw[], unknown: string[], at: (key: string) => string) {
    const link = this.linker();
    this.db.transaction(() => {
      for (const pr of prs) {
        const where = pr.tree === undefined ? link(pr) : pr.tree === null ? null : { tree: pr.tree, issue: pr.issue ?? null };
        const prev = this.item(pr.key);
        if (where === null && prev === null) continue;
        const t = at(pr.key);
        const was: PrRaw | null = prev?.facts ? JSON.parse(prev.facts) : null;
        const mem: Mem = prev ? JSON.parse(prev.mem) : {};
        const first = prev === null;
        if (pr.rollup === "SUCCESS" && mem.checksHead !== pr.head) {
          Object.assign(mem, { checksHead: pr.head, checksAt: t, checksLeast: first });
          this.transition(t, pr.key, "checks_pass", pr.head);
        } else if (pr.rollup !== "SUCCESS") mem.checksHead = undefined;
        if (pr.mergeable === "CONFLICTING" && mem.conflictAt === undefined) {
          Object.assign(mem, { conflictAt: t, conflictLeast: first });
          this.transition(t, pr.key, "conflict_start");
        } else if (pr.mergeable === "MERGEABLE" && mem.conflictAt !== undefined) {
          mem.conflictAt = undefined;
          this.transition(t, pr.key, "conflict_end");
        }
        if (was && was.inQueue !== pr.inQueue) {
          if (pr.inQueue) this.transition(pr.enqueuedAt ?? t, pr.key, "queue_enter");
          else if (pr.state === "OPEN") {
            mem.queueExitAt = t;
            this.transition(t, pr.key, "queue_exit");
          }
        }
        if (typeof pr.approvedAt === "string" && was?.approvedAt !== pr.approvedAt) this.transition(pr.approvedAt, pr.key, "approval", pr.head);
        if (was && was.state !== pr.state) this.transition(pr.mergedAt ?? t, pr.key, pr.state.toLowerCase());
        const tree = where?.tree ?? null;
        if (pr.state === "MERGED" && pr.mergedAt !== null && tree !== null && pr.mergedAt > (this.kv(`merge:${tree}`) ?? "")) {
          this.setKv(`merge:${tree}`, pr.mergedAt);
        }
        const { body: _body, issue: _issue, tree: _tree, ...facts } = pr;
        this.put({ key: pr.key, kind: "pr", tree, role: null, link: where?.issue ?? null, facts: JSON.stringify(facts), mem: JSON.stringify(mem) }, t);
      }
      for (const key of unknown) this.db.run("UPDATE items SET facts = NULL, read_at = ? WHERE key = ?", [at(key), key]);
    })();
  }

  /** The merged lists of a full read; null when one failed, which makes every last merge unknown. */
  applyMerges(merges: Merge[] | null, trees: string[], at: string) {
    if (merges === null) return this.setKv("merges_ok", "0");
    for (const m of merges) if (m.mergedAt > (this.kv(`merge:${m.tree}`) ?? "")) this.setKv(`merge:${m.tree}`, m.mergedAt);
    for (const tree of trees) if (this.kv(`merge:${tree}`) === null) this.setKv(`merge:${tree}`, "");
    this.setKv("merges_ok", "1");
    this.setKv("merges_read_at", at);
  }

  views(): { prs: PrView[]; issues: IssueView[] } {
    const prRows = this.rows("pr");
    const prs = prRows.map((row): PrView => {
      const f: PrRaw | null = row.facts ? JSON.parse(row.facts) : null;
      const m: Mem = JSON.parse(row.mem);
      return {
        key: row.key, tree: row.tree ?? "", issue: row.link, open: f && f.state === "OPEN", createdAt: f?.createdAt ?? "",
        approvedAt: f ? f.approvedAt : null,
        checksAt: !f ? null : f.rollup === "SUCCESS" && m.checksHead === f.head && m.checksAt ? { at: m.checksAt, least: m.checksLeast === true } : false,
        inQueue: f ? f.inQueue : null, queueExitAt: m.queueExitAt ?? null,
        conflictAt: !f || f.mergeable === "UNKNOWN" ? null : f.mergeable === "CONFLICTING" && m.conflictAt ? { at: m.conflictAt, least: m.conflictLeast === true } : false,
        crCount: f ? f.crCount : null, crThirdAt: f?.crThirdAt ?? null,
      };
    });
    const work = new Map<string, (string | null)[]>();
    for (const row of prRows) {
      const f: PrRaw | null = row.facts ? JSON.parse(row.facts) : null;
      if (row.link !== null && (f === null || f.state === "OPEN")) work.set(row.link, [...(work.get(row.link) ?? []), f ? (f.lastWorkAt ?? "") : null]);
    }
    const issues = this.rows("issue").map((row): IssueView => {
      const f: Issue | null = row.facts ? JSON.parse(row.facts) : null;
      const lastWorkAt = f && lastWork(f, work.get(row.key) ?? []);
      return { key: row.key, tree: row.tree ?? "", status: f?.status ?? null, member: row.role === "member", blocker: row.role === "blocker", closedAt: f?.closedAt ?? null, lastWorkAt };
    });
    return { prs, issues };
  }

  /** Runs the eight rules over the stored facts and stores what started and cleared. */
  signals(now: string, trees: string[]): EvalOutput {
    const active = this.db.query<Active, []>(`SELECT ${SIGNAL_COLUMNS} FROM signals WHERE cleared_at IS NULL`).all();
    const s2 = new Map<string, Map<string, string>>();
    for (const r of this.db.query<{ tree: string; item: string; joined_at: string }, []>("SELECT * FROM s2").all()) {
      s2.set(r.tree, (s2.get(r.tree) ?? new Map()).set(r.item, r.joined_at));
    }
    const lastMerge = new Map<string, string | null>();
    if (this.kv("merges_ok") === "1") for (const tree of trees) lastMerge.set(tree, this.kv(`merge:${tree}`) || null);
    const out = evaluate({ now, trees, ...this.views(), lastMerge, s2, active });
    this.db.transaction(() => {
      for (const s of out.start) {
        this.db.run("INSERT INTO signals (tree, rule, item, numbers, started_at, least, basis) VALUES (?, ?, ?, ?, ?, ?, ?)", [s.tree, s.rule, s.item, s.numbers, s.startedAt, s.least ? 1 : 0, s.basis]);
      }
      for (const c of out.clear) this.db.run("UPDATE signals SET cleared_at = ? WHERE id = ?", [c.at, c.id]);
      this.db.run("DELETE FROM s2");
      for (const [tree, members] of out.s2) for (const [item, joined] of members) this.db.run("INSERT INTO s2 VALUES (?, ?, ?)", [tree, item, joined]);
    })();
    return out;
  }
  allSignals() {
    return this.db.query<SignalRow, []>(`SELECT ${SIGNAL_COLUMNS} FROM signals ORDER BY id`).all();
  }
  activeSignals(tree: string) {
    return this.db.query<SignalRow & { rule: Rule }, [string]>(`SELECT ${SIGNAL_COLUMNS} FROM signals WHERE cleared_at IS NULL AND tree = ? ORDER BY started_at DESC`).all(tree);
  }

  unknowns() {
    return this.db.query<{ n: number }, []>("SELECT count(*) n FROM items WHERE tree IS NOT NULL AND facts IS NULL").get()?.n ?? 0;
  }
  logRead(at: string, kind: "all" | "one", points: number, note: string) {
    const unknowns = this.unknowns();
    this.db.run("INSERT INTO reads (at, kind, points, unknowns, note) VALUES (?, ?, ?, ?, ?)", [at, kind, points, unknowns, note]);
    return unknowns;
  }
  lastRead(kind: "all" | "one" = "all") {
    return this.db.query<{ at: string; points: number; unknowns: number; note: string }, [string]>("SELECT * FROM reads WHERE kind = ? ORDER BY at DESC LIMIT 1").get(kind);
  }

  /** GraphQL points taken by every process in the last hour. */
  spent() {
    return this.db.query<{ n: number }, [number]>("SELECT coalesce(sum(points), 0) n FROM spend WHERE at > ?").get(Date.now() - 3_600_000)?.n ?? 0;
  }

  /** The hourly allowance shared by every process that reads GitHub for the trees: a read takes
   *  its estimate before it is sent and is charged its measured cost after. */
  budget(pointsPerHour: number): Budget {
    const hour = 3_600_000;
    return {
      take: async (points) => {
        for (;;) {
          const since = Date.now() - hour;
          const used = this.db.query<{ n: number; first: number }, [number]>("SELECT coalesce(sum(points), 0) n, min(at) first FROM spend WHERE at > ?").get(since);
          if ((used?.n ?? 0) + points <= pointsPerHour) {
            return Number(this.db.run("INSERT INTO spend (at, points) VALUES (?, ?)", [Date.now(), points]).lastInsertRowid);
          }
          console.error(`budget: ${used?.n} of ${pointsPerHour} points spent in the last hour; waiting`);
          await Bun.sleep(Math.max(1_000, (used?.first ?? Date.now()) + hour - Date.now() + 1_000));
        }
      },
      spend: (ticket, points) => {
        this.db.run("UPDATE spend SET points = ? WHERE id = ?", [points, ticket]);
      },
    };
  }
}
