/**
 * The eight signals of dispatch://INFRA-602/artifact/plan-md, as one pure pass over the facts the
 * store holds. A fact that is `null` is unknown: no rule fires on it and no signal clears on it.
 * A signal clears only when its item moves (the plan's clear table), never because its rule
 * stopped matching, so a new commit that ends an approval clears nothing.
 */

export type Rule = "S1" | "S2" | "S3" | "S4" | "S5" | "S6" | "S7" | "S8";

/** Each rule's name and its row of the advice ledger (the design's ledger column). */
export const RULES: Record<Rule, { name: string; advice: string }> = {
  S1: { name: "approved-not-queued", advice: "a pull request with no one driving its merge" },
  S2: { name: "approved-pile-up", advice: "several approved pull requests queued one by one" },
  S3: { name: "conflict", advice: "a pull request with no one driving its merge" },
  S4: { name: "review-loop", advice: "three or more return-for-changes rounds" },
  S5: { name: "no-merge", advice: "the same blocker reported repeatedly" },
  S6: { name: "done-with-open-work", advice: "a pull request with no one driving its merge" },
  S7: { name: "idle-blocker", advice: "a claimed blocker that is not real or that nobody works on" },
  S8: { name: "old-pr", advice: "too much work in progress" },
};

/** Statuses in which a tree issue is at work, for S7. */
const AT_WORK = ["in_progress", "testing", "needs_review"];

/** A time, and whether it is only the listener's first sight of it ("since at least"). */
export interface At {
  at: string;
  least: boolean;
}

export interface PrView {
  key: string;
  tree: string;
  issue: string | null;
  open: boolean | null;
  createdAt: string;
  /** The earliest approval on the head, false for none, null when unknown. */
  approvedAt: string | false | null;
  /** When the checks of the head first passed, false while they have not. */
  checksAt: At | false | null;
  inQueue: boolean | null;
  queueExitAt: string | null;
  /** The last queue entry an event or a read saw, which may have ended before the next read. */
  queueEnteredAt?: string | null;
  /** The last close an event saw, which a reopen before the next read may have undone. */
  closedAt?: string | null;
  /** When the conflict with the base began, false with none. */
  conflictAt: At | false | null;
  crCount: number | null;
  crThirdAt: string | null;
}

export interface IssueView {
  key: string;
  tree: string;
  status: string | null;
  member: boolean;
  /** Named in a tree issue's `blocked_by`. */
  blocker: boolean;
  closedAt: string | null;
  lastWorkAt: string | null;
}

export interface Active {
  id: number;
  tree: string;
  rule: Rule;
  item: string;
  startedAt: string;
  /** What a later move is measured against: S5's last merge, S7's last work. */
  basis: string | null;
}

export interface Start {
  tree: string;
  rule: Rule;
  item: string;
  numbers: string;
  startedAt: string;
  least: boolean;
  basis: string | null;
}

export interface EvalInput {
  now: string;
  trees: string[];
  prs: PrView[];
  issues: IssueView[];
  /** Each tree's last merge: a time, null for none in the read window, absent when unknown. */
  lastMerge: Map<string, string | null>;
  /** S2's members per tree, each with the time it joined. */
  s2: Map<string, Map<string, string>>;
  active: Active[];
}

export interface EvalOutput {
  start: Start[];
  clear: { id: number; at: string }[];
  s2: Map<string, Map<string, string>>;
}

const HOUR = 3_600_000;
export const plus = (at: string, hours: number) => new Date(Date.parse(at) + hours * HOUR).toISOString();
const hours = (from: string, to: string) => Math.floor((Date.parse(to) - Date.parse(from)) / HOUR);
/** The latest of several times, as one ISO form (GitHub writes seconds, Dispatch microseconds); a
 *  since-at-least time makes the result one too. */
function latest(...times: (At | string | null)[]): At {
  let best: At = { at: "", least: false };
  for (const t of times) {
    const a = typeof t === "string" ? { at: t, least: false } : t;
    const ms = a === null ? Number.NaN : Date.parse(a.at);
    if (a !== null && !Number.isNaN(ms) && (best.at === "" || ms > Date.parse(best.at))) best = { at: new Date(ms).toISOString(), least: a.least };
  }
  return best;
}

export function evaluate(input: EvalInput): EvalOutput {
  const { now } = input;
  const start: Start[] = [];
  const clear: { id: number; at: string }[] = [];
  const active = new Map(input.active.map((a) => [`${a.rule} ${a.item}`, a]));
  const want = (rule: Rule, tree: string, item: string, at: At, numbers: string, basis: string | null = null) => {
    if (at.at === "" || Date.parse(at.at) > Date.parse(now) || active.has(`${rule} ${item}`)) return;
    start.push({ tree, rule, item, numbers, startedAt: at.at, least: at.least, basis });
  };
  const end = (rule: Rule, item: string, moved: (a: Active) => boolean) => {
    const a = active.get(`${rule} ${item}`);
    if (a !== undefined && moved(a)) clear.push({ id: a.id, at: now });
  };
  const issues = new Map(input.issues.map((i) => [i.key, i]));
  const s2 = new Map([...input.s2].map(([tree, members]) => [tree, new Map(members)]));
  const approvedByTree = new Map<string, string[]>();

  for (const p of input.prs) {
    // Closed now, or closed since `t` though reopened before the next read: the item moved.
    const after = (x: string | null | undefined, t: string | undefined) => !!x && t !== undefined && Date.parse(x) > Date.parse(t);
    const gone = (t?: string) => p.open === false || after(p.closedAt, t);
    const approved = typeof p.approvedAt === "string" ? p.approvedAt : null;
    if (p.open) want("S8", p.tree, p.key, latest(plus(p.createdAt, 72)), `open ${hours(p.createdAt, now)}h, limit 72h`);
    end("S8", p.key, (a) => gone(a.startedAt));
    if (p.open && p.crCount !== null && p.crCount >= 3) {
      want("S4", p.tree, p.key, latest(p.crThirdAt), `${p.crCount} change requests, limit 3`);
    }
    end("S4", p.key, (a) => gone(a.startedAt));
    if (p.open && approved !== null && p.checksAt && p.inQueue === false) {
      const since = latest(approved, p.checksAt, p.queueExitAt);
      want("S1", p.tree, p.key, { ...since, at: plus(since.at, 6) }, `approved, checks passed, not queued for ${hours(since.at, now)}h, limit 6h`);
    }
    const queuedSince = (t: string | undefined) => p.inQueue === true || after(p.queueEnteredAt, t);
    end("S1", p.key, (a) => gone(a.startedAt) || queuedSince(a.startedAt));
    if (p.open && approved !== null && p.conflictAt) {
      const since = latest(approved, p.conflictAt);
      want("S3", p.tree, p.key, { ...since, at: plus(since.at, 6) }, `approved and conflicting for ${hours(since.at, now)}h, limit 6h`);
    }
    end("S3", p.key, (a) => gone(a.startedAt) || (p.conflictAt === false && approved !== null));
    const issue = p.issue === null ? undefined : issues.get(p.issue);
    if (p.open && approved !== null && issue?.status === "done") {
      want("S6", p.tree, p.key, latest(approved, issue.closedAt), `${issue.key} is done, its pull request approved and open`);
    }
    end("S6", p.key, (a) => gone(a.startedAt));
    if (p.open && approved !== null) approvedByTree.set(p.tree, [...(approvedByTree.get(p.tree) ?? []), approved]);

    const members = s2.get(p.tree) ?? new Map<string, string>();
    s2.set(p.tree, members);
    if (members.has(p.key)) {
      if (gone(members.get(p.key)) || queuedSince(members.get(p.key))) members.delete(p.key);
    } else if (p.open && approved !== null && p.inQueue === false && plus(approved, 6) <= now) {
      members.set(p.key, latest(plus(approved, 6), p.queueExitAt).at);
    }
  }

  const prKeys = new Set(input.prs.map((p) => p.key));
  for (const tree of input.trees) {
    const members = s2.get(tree) ?? new Map<string, string>();
    for (const key of members.keys()) if (!prKeys.has(key)) members.delete(key);
    const joins = [...members.values()].sort();
    if (joins.length >= 2) {
      want("S2", tree, tree, latest(joins[1] ?? null), `${joins.length} approved pull requests out of the queue for 6h+: ${[...members.keys()].join(" ")}`);
    }
    end("S2", tree, () => joins.length < 2);
    const merged = input.lastMerge.get(tree);
    const approvals = (approvedByTree.get(tree) ?? []).sort();
    if (merged !== undefined && approvals.length > 0) {
      const since = latest(approvals[0] ?? null, merged === null ? null : plus(merged, 12));
      want("S5", tree, tree, since, `${approvals.length} approved open pull requests, last merge ${merged ?? "none in 14 days"}`, merged ?? "");
    }
    end("S5", tree, (a) => typeof merged === "string" && merged > (a.basis ?? ""));
  }

  for (const i of input.issues) {
    const status = i.status;
    const watched = status !== null && ((i.blocker && status !== "done") || (i.member && AT_WORK.includes(status)));
    if (watched && i.lastWorkAt !== null) {
      want("S7", i.tree, i.key, latest(plus(i.lastWorkAt, 24)), `${status}, no work for ${hours(i.lastWorkAt, now)}h, limit 24h`, i.lastWorkAt);
    }
    end("S7", i.key, (a) => status === "done" || (i.lastWorkAt !== null && i.lastWorkAt > (a.basis ?? "")));
  }

  // An item that left every tree has moved: its signals clear.
  const known = new Set([...prKeys, ...issues.keys(), ...input.trees]);
  for (const a of input.active) if (!known.has(a.item)) clear.push({ id: a.id, at: now });
  return { start, clear, s2 };
}
