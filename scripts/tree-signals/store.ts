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
  queueEnteredAt?: string;
  queueExitAt?: string;
  closedAt?: string;
}
/** The later of two times, in any ISO form. */
const latest = (a: string | undefined, b: string) => (a !== undefined && Date.parse(a) >= Date.parse(b) ? a : b);
interface Row {
  key: string;
  kind: "pr" | "issue";
  tree: string | null;
  role: Role["role"] | null;
  link: string | null;
  facts: string | null;
  mem: string;
  /** When the item's facts were last read. */
  read_at?: string | null;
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
    // The newest read wins: an event read that ran during a full read is not overwritten by it.
    if (issue?.seenAt && prev?.read_at && Date.parse(prev.read_at) > Date.parse(issue.seenAt)) return;
    const was = prev?.facts ? (JSON.parse(prev.facts) as Issue).status : null;
    if (issue !== null && was !== issue.status) this.transition(at, key, "status", issue.status);
    this.put({ key, kind: "issue", tree: role.tree, role: role.role, link: null, facts: issue && JSON.stringify(issue), mem: "{}" }, issue?.seenAt ?? at);
  }
  /** A full walk: every issue it reached. Issues it did not reach leave the trees when no read
   *  failed, and otherwise lose their facts: they may sit behind the issue whose read failed. */
  applyIssues(issues: Map<string, Issue>, roles: Map<string, Role>, failed: Set<string>, at: string) {
    this.db.transaction(() => {
      for (const [key, role] of roles) this.putIssue(key, role, issues.get(key) ?? null, at);
      // Issues read since the walk began are the events', which the walk may not have reached.
      const unreached = failed.size === 0 ? "UPDATE items SET tree = NULL WHERE key = ?" : "UPDATE items SET facts = NULL WHERE key = ?";
      for (const row of this.rows("issue")) if (!roles.has(row.key) && Date.parse(row.read_at ?? at) <= Date.parse(at)) this.db.run(unreached, [row.key]);
    })();
  }
  /** One issue an event named, null when its read failed. It keeps its place; one the store lacks
   *  joins as `role`, or as a member when its parent is a tree issue. Each child or blocker of a
   *  tree issue that the store lacks is read with `read` and joins too, at every level. Answers
   *  the issues that joined and the pull requests they name that the store does not track. */
  async applyIssue(key: string, issue: Issue | null, at: string, read: (key: string) => Promise<Issue | null>, role?: Role) {
    const out = { joined: [] as string[], prs: [] as string[] };
    const prev = this.item(key);
    const parent = issue?.parent ? this.item(issue.parent) : null;
    const asChild = parent?.tree && parent.role !== "blocker" ? { tree: parent.tree, role: "member" as const } : undefined;
    // A blocker whose parent is a tree issue is a child as well: both.
    const known = prev?.tree && prev.role ? { tree: prev.tree, role: prev.role === "blocker" && asChild ? ("both" as const) : prev.role } : undefined;
    const place = known ?? role ?? asChild;
    if (place === undefined) return out;
    this.putIssue(key, place, issue, at);
    // A pull request this issue names and the store does not link to it is read again, so its
    // tree and link follow the `pull_request` field.
    const named = issue?.pr ? this.item(issue.pr) : null;
    if (issue?.pr && (!named?.tree || (named.link !== key && place.role !== "blocker"))) out.prs.push(issue.pr);
    if (issue === null || place.role === "blocker") return out;
    // A blocker this issue no longer names, and no other tree issue names, is a blocker no more:
    // `both` becomes a member, and a blocker alone leaves the tree. Unknown facts keep it as it is.
    const was: string[] = prev?.facts ? (JSON.parse(prev.facts) as Issue).blockedBy : [];
    const sure = !this.db.query("SELECT 1 FROM items WHERE kind = 'issue' AND tree IS NOT NULL AND facts IS NULL").get();
    const namedBy = this.db.query("SELECT 1 FROM items, json_each(json_extract(items.facts, '$.blockedBy')) j WHERE items.kind = 'issue' AND items.tree IS NOT NULL AND items.role != 'blocker' AND j.value = ?");
    for (const k of was) {
      if (!sure || issue.blockedBy.includes(k) || namedBy.get(k)) continue;
      this.db.run("UPDATE items SET role = 'member' WHERE key = ? AND role = 'both'", [k]);
      this.db.run("UPDATE items SET tree = NULL WHERE key = ? AND role = 'blocker'", [k]);
    }
    for (const [k, r] of [...issue.children.map((k) => [k, "member"] as const), ...issue.blockedBy.map((k) => [k, "blocker"] as const)]) {
      const there = this.item(k);
      if (r === "blocker" && there?.tree && there.role === "member") this.db.run("UPDATE items SET role = 'both' WHERE key = ?", [k]);
      // A blocker that becomes a child is both, and its children join with it.
      const promoted = r === "member" && there?.tree && there.role === "blocker";
      if (promoted) this.db.run("UPDATE items SET role = 'both' WHERE key = ?", [k]);
      if (there?.tree && !promoted) continue;
      if (!promoted) out.joined.push(k);
      const below = await this.applyIssue(k, await read(k), at, read, { tree: place.tree, role: r });
      out.joined.push(...below.joined);
      out.prs.push(...below.prs);
    }
    return out;
  }

  /** Links a pull request to its tree with the issues the store holds; `certain` is false while
   *  an issue's facts, and so its `pull_request` field, are unknown. */
  linker() {
    const roles = new Map<string, Role>();
    const byPr = new Map<string, string>();
    let certain = true;
    for (const row of this.rows("issue")) {
      if (row.tree === null || row.role === null) continue;
      roles.set(row.key, { tree: row.tree, role: row.role });
      if (row.facts === null) certain = false;
      const pr = row.facts ? (JSON.parse(row.facts) as Issue).pr : null;
      if (pr !== null && (!byPr.has(pr) || row.role !== "blocker")) byPr.set(pr, row.key);
    }
    return { link: (pr: PrRaw) => linkPr(pr, byPr, roles), certain };
  }

  /** Pull requests read at their `seenAt` (else `now`), linked already or linked here; `unknown`
   *  lost their facts. A tracked one leaves its tree only on a read that is `certain` of it. */
  applyPrs(prs: PrRaw[], unknown: string[], now: string, uncertain = false) {
    const { link, certain } = this.linker();
    this.db.transaction(() => {
      for (const pr of prs) {
        const prev = this.item(pr.key);
        if (prev?.read_at && Date.parse(prev.read_at) > Date.parse(pr.seenAt ?? now)) continue;
        let where = pr.tree === undefined ? link(pr) : pr.tree === null ? null : { tree: pr.tree, issue: pr.issue ?? null };
        if (where === null && prev?.tree && (uncertain || !certain)) where = { tree: prev.tree, issue: prev.link };
        if (where === null && prev === null) continue;
        const t = pr.seenAt ?? now;
        const was: PrRaw | null = prev?.facts ? JSON.parse(prev.facts) : null;
        const mem: Mem = prev ? JSON.parse(prev.mem) : {};
        const first = prev === null;
        if (pr.rollup === "SUCCESS" && mem.checksHead !== pr.head) {
          Object.assign(mem, { checksHead: pr.head, checksAt: t, checksLeast: first });
          this.transition(t, pr.key, "checks_pass", pr.head);
        } else if (pr.rollup !== "SUCCESS") mem.checksHead = undefined;
        if (pr.mergeable === "CONFLICTING" && mem.conflictAt === undefined) {
          Object.assign(mem, { conflictAt: pr.basePushAt ?? t, conflictLeast: first && pr.basePushAt === undefined });
          this.transition(t, pr.key, "conflict_start");
        } else if (pr.mergeable === "MERGEABLE" && mem.conflictAt !== undefined) {
          mem.conflictAt = undefined;
          this.transition(t, pr.key, "conflict_end");
        }
        if (pr.inQueue && !was?.inQueue) {
          mem.queueEnteredAt = latest(mem.queueEnteredAt, pr.enqueuedAt ?? t);
          this.transition(pr.enqueuedAt ?? t, pr.key, "queue_enter");
        } else if (was?.inQueue && !pr.inQueue && pr.state === "OPEN") {
          mem.queueExitAt = latest(mem.queueExitAt, t);
          this.transition(t, pr.key, "queue_exit");
        }
        if (typeof pr.approvedAt === "string" && was?.approvedAt !== pr.approvedAt) this.transition(pr.approvedAt, pr.key, "approval", pr.head);
        if (was && was.state !== pr.state) this.transition(pr.mergedAt ?? t, pr.key, pr.state.toLowerCase());
        const tree = where?.tree ?? null;
        if (pr.state === "MERGED" && pr.mergedAt !== null && tree !== null && pr.mergedAt > (this.kv(`merge:${tree}`) ?? "")) {
          this.setKv(`merge:${tree}`, pr.mergedAt);
        }
        const { body: _body, issue: _issue, tree: _tree, seenAt: _seen, basePushAt: _push, ...facts } = pr;
        this.put({ key: pr.key, kind: "pr", tree, role: null, link: where?.issue ?? null, facts: JSON.stringify(facts), mem: JSON.stringify(mem) }, t);
      }
      for (const key of unknown) this.db.run("UPDATE items SET facts = NULL, read_at = ? WHERE key = ? AND (read_at IS NULL OR read_at <= ?)", [now, key, now]);
    })();
  }

  /** Records the transition a frame names at the frame's time; a queue entry or exit is also kept
   *  for the rules, so a queue visit that ends before the next read still clears S1 and S2. */
  event(at: string, item: string, kind: string, detail = "") {
    this.transition(at, item, kind, detail);
    const row = this.item(item);
    const fields: Record<string, "queueEnteredAt" | "queueExitAt" | "closedAt"> = { "frame:pr.enqueued": "queueEnteredAt", "frame:merge_group.checks_requested": "queueEnteredAt", "frame:pr.dequeued": "queueExitAt", "frame:pr.closed": "closedAt" };
    const field = fields[kind];
    if (row === null || field === undefined) return;
    const mem: Mem = JSON.parse(row.mem);
    mem[field] = latest(mem[field], at);
    this.db.run("UPDATE items SET mem = ? WHERE key = ?", [JSON.stringify(mem), item]);
  }

  /** The pull requests the full read reads by number when its open list lacks them: those open, and
   *  those whose facts are unknown, until a read settles their state. */
  reconcilePrs() {
    return this.rows("pr").filter((r) => r.facts === null || JSON.parse(r.facts).state === "OPEN").map((r) => r.key);
  }
  /** A repository's open tree pull requests with an approval on their head: what a push to its
   *  default branch can make conflict, so they are read for `mergeable`. */
  basePrs(repo: string) {
    return this.rows("pr").filter((r) => r.key.startsWith(`${repo}#`) && r.facts && JSON.parse(r.facts).state === "OPEN" && typeof JSON.parse(r.facts).approvedAt === "string").map((r) => r.key);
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
        inQueue: f ? f.inQueue : null, queueExitAt: m.queueExitAt ?? null, queueEnteredAt: m.queueEnteredAt ?? null, closedAt: m.closedAt ?? null,
        conflictAt: !f || f.mergeable === "UNKNOWN" ? null : f.mergeable === "CONFLICTING" && m.conflictAt ? { at: m.conflictAt, least: m.conflictLeast === true } : false,
        crCount: f ? f.crCount : null, crThirdAt: f?.crThirdAt ?? null,
      };
    });
    const work = new Map<string, (string | null)[]>();
    for (const row of prRows) {
      const f: PrRaw | null = row.facts ? JSON.parse(row.facts) : null;
      // A closed pull request's work still counts: a close does not undo a commit or a review.
      if (row.link !== null) work.set(row.link, [...(work.get(row.link) ?? []), f ? (f.lastWorkAt ?? "") : null]);
    }
    const issues = this.rows("issue").map((row): IssueView => {
      const f: Issue | null = row.facts ? JSON.parse(row.facts) : null;
      const lastWorkAt = f && lastWork(f, work.get(row.key) ?? []);
      return { key: row.key, tree: row.tree ?? "", status: f?.status ?? null, member: row.role !== "blocker", blocker: row.role !== "member", closedAt: f?.closedAt ?? null, lastWorkAt };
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

  /** The listener's hourly allowance: a read reserves its estimate, or the most its kind of query
   *  has cost, whichever is more, before it is sent, and is charged its measured cost after. So an
   *  estimate that was once low cannot take the hour past the allowance again. */
  budget(pointsPerHour: number): Budget & { reserve(points: number, kind: string): number | null } {
    const hour = 3_600_000;
    const reserve = (points: number, kind: string) => {
      const need = Math.max(points, Number(this.kv(`cost:${kind}`) ?? 0));
      if (this.spent() + need > pointsPerHour) return null;
      return Number(this.db.run("INSERT INTO spend (at, points) VALUES (?, ?)", [Date.now(), need]).lastInsertRowid);
    };
    return {
      reserve,
      take: async (points, kind) => {
        for (let ticket = reserve(points, kind); ; ticket = reserve(points, kind)) {
          if (ticket !== null) return ticket;
          const first = this.db.query<{ first: number }, [number]>("SELECT min(at) first FROM spend WHERE at > ?").get(Date.now() - hour)?.first;
          console.error(`budget: ${this.spent()} of ${pointsPerHour} points spent in the last hour; waiting`);
          await Bun.sleep(Math.max(1_000, (first ?? Date.now()) + hour - Date.now() + 1_000));
        }
      },
      spend: (ticket, points, kind) => {
        this.db.run("UPDATE spend SET points = ? WHERE id = ?", [points, ticket]);
        if (points > Number(this.kv(`cost:${kind}`) ?? 0)) this.setKv(`cost:${kind}`, String(points));
      },
    };
  }
}
