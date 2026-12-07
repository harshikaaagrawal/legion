/**
 * The read: the trees' facts from Dispatch (the issue walk) and GitHub GraphQL (open pull
 * requests, pull requests by number, and recent merges). It is the only code that decides state;
 * a read that fails leaves its facts unknown and never hands back an old value.
 */
import type { ActiveDispatchConfig } from "../../packages/envoy-client/src/dispatch-config";
import { sessionConfigFile, sessionSettings } from "../../packages/envoy-client/src/session-settings";
import { get, ISSUE_CONCURRENCY } from "../dispatch/ask-census";
import config from "./config.json";

export type Config = typeof config;
export { config };

export interface Issue {
  key: string;
  status: string;
  parent: string | null;
  children: string[];
  blockedBy: string[];
  /** The pull request the issue's `pull_request` field names, as `owner/repo#n`. */
  pr: string | null;
  createdAt: string;
  closedAt: string | null;
  lastStepAt: string | null;
  /** Dispatch's `updated_at`, the latest date a status or blocker change can have. */
  updatedAt?: string;
  /** When this issue was read. */
  seenAt?: string;
}
/** An issue's place: a tree issue, a blocker of one, or both (a child also named in `blocked_by`). */
export interface Role {
  tree: string;
  role: "member" | "blocker" | "both";
}
export interface PrRaw {
  key: string;
  repo: string;
  number: number;
  state: string;
  head: string;
  headRef: string;
  /** When the head commit was made: the date an approval on the old head ended. */
  headAt?: string | null;
  /** When the head's check suites last changed: the date the rollup last moved. */
  suitesAt?: string | null;
  title: string;
  body?: string;
  createdAt: string;
  mergedAt: string | null;
  enqueuedAt?: string | null;
  approvedAt: string | false | null;
  rollup: string;
  mergeable: string;
  inQueue: boolean;
  crCount: number;
  crThirdAt: string | null;
  lastWorkAt: string | null;
  issue?: string | null;
  tree?: string | null;
  /** When this pull request's facts were read. */
  seenAt?: string;
  /** The push to the base that made this read: a conflict it shows began at that push. */
  basePushAt?: string;
}
export interface Merge {
  key: string;
  tree: string;
  mergedAt: string;
}
export interface Snapshot {
  at: string;
  issues: Map<string, Issue>;
  roles: Map<string, Role>;
  failed: Set<string>;
  prs: PrRaw[];
  unknownPrs: string[];
  failedRepos: string[];
  /** Merges of tree pull requests since the read's start; null when a merged list failed. */
  merges: Merge[] | null;
  points: number;
  pages: number;
}
/** The shared hourly allowance of GraphQL points: `take` waits until a read fits. */
export interface Budget {
  /** Waits until `points`, or more if a `kind` of query has cost more before, fit in the last
   *  hour, reserves them and answers the reservation. */
  take(points: number, kind: string): Promise<number>;
  /** Charges a reservation the cost GitHub measured, and keeps the most a `kind` has cost. */
  spend(ticket: number, points: number, kind: string): void;
}
export type Dispatch = Pick<ActiveDispatchConfig, "url" | "credential">;

/** Dispatch and Envoy as the `dispatch` command resolves them from envoy.json. */
export async function settings() {
  const s = await sessionSettings(sessionConfigFile("command", process.env), process.env, { cwd: process.cwd() });
  if (!s.dispatch.enabled) throw new Error(`Dispatch is off: ${s.dispatch.error ?? s.dispatch.notice}`);
  return { dispatch: s.dispatch, envoy: s.envoy };
}

const PR_FIELDS = `fragment F on PullRequest { number state headRefName headRefOid title body createdAt mergedAt
  mergeable isInMergeQueue mergeQueueEntry { enqueuedAt }
  latestOpinionatedReviews(first: 50, writersOnly: true) { totalCount nodes { state submittedAt commit { oid } } }
  changesRequested: reviews(states: CHANGES_REQUESTED, first: 3) { totalCount nodes { submittedAt } }
  lastReview: reviews(last: 1) { nodes { submittedAt } }
  commits(last: 1) { nodes { commit { committedDate statusCheckRollup { state } checkSuites(last: 10) { nodes { updatedAt } } } } } }`;

// biome-ignore lint/suspicious/noExplicitAny: GitHub's GraphQL answer, read field by field below.
type Node = any;

/** One GraphQL call through the `gh` shim, which routes it to the GitHub App for `repo`'s owner. */
async function gql(repo: string, query: string, vars: Record<string, string>, budget: Budget, estimate: number, kind: string) {
  const ticket = await budget.take(estimate, kind);
  const args = ["gh", "api", "graphql", "-f", `query=${query}`];
  for (const [name, value] of Object.entries(vars)) args.push("-f", `${name}=${value}`);
  const proc = Bun.spawn(args, { env: { ...process.env, GH_REPO: repo }, stdout: "pipe", stderr: "pipe" });
  const [out, err, code] = await Promise.all([new Response(proc.stdout).text(), new Response(proc.stderr).text(), proc.exited]);
  let body: Node;
  try {
    body = JSON.parse(out);
  } catch {
    body = undefined;
  }
  const cost: number = body?.data?.rateLimit?.cost ?? estimate;
  budget.spend(ticket, cost, kind);
  if (code !== 0 || body?.errors !== undefined || body?.data === undefined) {
    throw new Error(`gh api graphql (${repo}) exit ${code}: ${(body?.errors ? JSON.stringify(body.errors) : err).slice(0, 300)}`);
  }
  return { data: body.data, cost };
}

export function toPr(repo: string, n: Node): PrRaw {
  const head: string = n.headRefOid;
  const reviews = n.latestOpinionatedReviews;
  const onHead = reviews.nodes
    .filter((r: Node) => r.state === "APPROVED" && r.commit?.oid === head)
    .map((r: Node) => r.submittedAt as string)
    .sort();
  const commit = n.commits.nodes[0]?.commit;
  const work = [n.lastReview.nodes[0]?.submittedAt, commit?.committedDate, ...(commit?.checkSuites.nodes ?? []).map((s: Node) => s.updatedAt)];
  return {
    key: `${repo}#${n.number}`, repo, number: n.number, state: n.state, head, headRef: n.headRefName, title: n.title,
    body: n.body, createdAt: n.createdAt, mergedAt: n.mergedAt, enqueuedAt: n.mergeQueueEntry?.enqueuedAt ?? null,
    approvedAt: reviews.totalCount > 50 ? null : (onHead[0] ?? false),
    rollup: commit?.statusCheckRollup?.state ?? "NONE", mergeable: n.mergeable, inQueue: n.isInMergeQueue,
    crCount: n.changesRequested.totalCount, crThirdAt: n.changesRequested.nodes[2]?.submittedAt ?? null,
    lastWorkAt: work.filter((w): w is string => typeof w === "string").sort().at(-1) ?? null, headAt: commit?.committedDate ?? null,
    suitesAt: (commit?.checkSuites.nodes ?? []).map((s: Node) => s.updatedAt as string).sort().at(-1) ?? null,
  };
}

const KEY = /\b[A-Z][A-Z0-9]*-\d+\b/g;
/** The tree of a pull request: the issue whose `pull_request` names it (a tree issue or a blocker of
 *  one, so a blocker's work is seen), else the first tree issue its head branch, title or body
 *  names, in that order. */
export function linkPr(pr: Pick<PrRaw, "key" | "headRef" | "title" | "body">, byPr: Map<string, string>, roles: Map<string, Role>) {
  const named = byPr.get(pr.key);
  const role = named === undefined ? undefined : roles.get(named);
  if (named !== undefined && role !== undefined) return { issue: named, tree: role.tree };
  for (const [issue] of `${pr.headRef}\n${pr.title}\n${pr.body ?? ""}`.matchAll(KEY)) {
    const r = roles.get(issue);
    if (r !== undefined && r.role !== "blocker") return { issue, tree: r.tree };
  }
  return null;
}

/** An issue's last work: its creation, its latest Legion step, and the last work of its open pull
 *  requests (a commit, a review, a check suite); null, unknown, when one of those is unknown. */
export function lastWork(issue: Issue, prWork: (string | null)[]): string | null {
  if (prWork.includes(null)) return null;
  return [issue.createdAt, issue.lastStepAt ?? "", ...(prWork as string[])].sort().at(-1) ?? null;
}

/** The pull requests a full read hands the store: those of a tree, and every tracked one, linked
 *  or not, so the store updates its facts and unlinks it only on a certain read. */
export function kept(prs: PrRaw[], tracked: Set<string>) {
  return prs.filter((pr) => pr.tree !== null || tracked.has(pr.key));
}

/** Pull requests of `repo` by number, in batches; a batch that fails is returned in `unknown`. A
 *  batch's reservation is an upper bound of its cost: 25 pull requests measured at most 7 points. */
export async function readPrs(repo: string, numbers: number[], budget: Budget) {
  const [owner, name] = repo.split("/");
  const prs: PrRaw[] = [];
  const unknown: string[] = [];
  let points = 0;
  for (let i = 0; i < numbers.length; i += 25) {
    const batch = numbers.slice(i, i + 25);
    const fields = batch.map((n) => `p${n}: pullRequest(number: ${n}) { ...F }`).join(" ");
    try {
      const { data, cost } = await gql(repo, `query { rateLimit { cost } repository(owner: "${owner}", name: "${name}") { ${fields} } } ${PR_FIELDS}`, {}, budget, 2 + Math.ceil(batch.length / 4), "batch");
      points += cost;
      const seenAt = new Date().toISOString();
      for (const n of batch) prs.push({ ...toPr(repo, data.repository[`p${n}`]), seenAt });
    } catch (error) {
      console.error(`read: ${error}`);
      unknown.push(...batch.map((n) => `${repo}#${n}`));
    }
  }
  return { prs, unknown, points };
}

/** One issue, and for an issue not done the latest start of its Legion steps. */
export async function readIssue(dispatch: Dispatch, key: string): Promise<Issue> {
  const raw = await get<Node>(dispatch, `/api/v1/issues/${key}`);
  let lastStepAt: string | null = null;
  if (raw.status !== "done") {
    const steps = await get<Node>(dispatch, `/api/v1/issues/${key}/steps`);
    for (const task of steps.tasks ?? []) for (const s of task.steps ?? []) if (s.started_at > (lastStepAt ?? "")) lastStepAt = s.started_at;
  }
  const pr = raw.pull_request;
  return {
    key, status: raw.status, parent: raw.parent ?? null, children: (raw.children ?? []).map((c: Node) => c.key), blockedBy: raw.blocked_by ?? [],
    pr: pr ? `${pr.repo}#${pr.number}` : null, createdAt: raw.created_at, closedAt: raw.closed_at ?? null, lastStepAt,
    updatedAt: raw.updated_at, seenAt: new Date().toISOString(),
  };
}

async function pool<T, R>(items: T[], limit: number, run: (item: T) => Promise<R>) {
  const out: PromiseSettledResult<R>[] = [];
  let next = 0;
  const worker = async () => {
    while (next < items.length) {
      const n = next++;
      try {
        out[n] = { status: "fulfilled", value: await run(items[n] as T) };
      } catch (reason) {
        out[n] = { status: "rejected", reason };
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, worker));
  return out;
}

/** Walks `children` from each root, every status included, and reads each issue a tree issue's
 *  `blocked_by` names, inside the tree or not. A child also named as a blocker is both. */
export async function readIssues(roots: string[], read: (key: string) => Promise<Issue>) {
  const issues = new Map<string, Issue>();
  const roles = new Map<string, Role>(roots.map((r) => [r, { tree: r, role: "member" }]));
  const failed = new Set<string>();
  let wave = [...roots];
  while (wave.length > 0) {
    const got = await pool(wave, ISSUE_CONCURRENCY, read);
    const next: string[] = [];
    wave.forEach((key, n) => {
      const result = got[n];
      if (result?.status !== "fulfilled") {
        console.error(`read: ${key}: ${result?.reason}`);
        failed.add(key);
        return;
      }
      issues.set(key, result.value);
      failed.delete(key);
      const role = roles.get(key);
      if (role === undefined || role.role === "blocker") return;
      for (const child of result.value.children) {
        const was = roles.get(child)?.role;
        if (was === "member" || was === "both") continue;
        roles.set(child, { tree: role.tree, role: was === "blocker" ? "both" : "member" });
        next.push(child);
      }
      for (const blocker of result.value.blockedBy) {
        const was = roles.get(blocker)?.role;
        if (was === "member") roles.set(blocker, { tree: roles.get(blocker)?.tree ?? role.tree, role: "both" });
        if (was !== undefined) continue;
        roles.set(blocker, { tree: role.tree, role: "blocker" });
        next.push(blocker);
      }
    });
    wave = next;
  }
  return { issues, roles, failed };
}

/** Every open pull request and every tracked one, and the merges since `mergedSince`, of the trees. */
export async function readAll(cfg: Config, deps: { dispatch: Dispatch; budget: Budget; tracked: string[]; mergedSince: string }): Promise<Snapshot> {
  const at = new Date().toISOString();
  const { issues, roles, failed } = await readIssues(cfg.roots, (key) => readIssue(deps.dispatch, key));
  const byPr = new Map<string, string>();
  for (const i of issues.values()) if (i.pr !== null && (!byPr.has(i.pr) || roles.get(i.key)?.role !== "blocker")) byPr.set(i.pr, i.key);
  const link = (pr: PrRaw) => ({ ...pr, ...(linkPr(pr, byPr, roles) ?? { issue: null, tree: null }) });
  const prs: PrRaw[] = [];
  const unknownPrs: string[] = [];
  const failedRepos: string[] = [];
  let merges: Merge[] | null = [];
  let points = 0;
  let pages = 0;
  const tracked = new Set(deps.tracked);
  for (const repo of cfg.repos) {
    const [owner = "", name = ""] = repo.split("/");
    const seen = new Set<string>();
    let after: string | undefined;
    try {
      do {
        const vars: Record<string, string> = { owner, name, ...(after ? { after } : {}) };
        const { data, cost } = await gql(repo, `query($owner: String!, $name: String!, $after: String) { rateLimit { cost }
          repository(owner: $owner, name: $name) { pullRequests(states: OPEN, first: 50, after: $after) {
          pageInfo { hasNextPage endCursor } nodes { ...F } } } } ${PR_FIELDS}`, vars, deps.budget, 5, "page");
        points += cost;
        pages++;
        const page = data.repository.pullRequests;
        const seenAt = new Date().toISOString();
        const read = page.nodes.map((node: Node) => ({ ...link(toPr(repo, node)), seenAt }));
        for (const pr of read) seen.add(pr.key);
        prs.push(...kept(read, tracked));
        after = page.pageInfo.hasNextPage ? page.pageInfo.endCursor : undefined;
      } while (after !== undefined);
    } catch (error) {
      console.error(`read: ${error}`);
      failedRepos.push(repo);
    }
    const missing = deps.tracked.filter((k) => k.startsWith(`${repo}#`) && !seen.has(k)).map((k) => Number(k.split("#")[1]));
    const byNumber = await readPrs(repo, missing, deps.budget);
    points += byNumber.points;
    prs.push(...byNumber.prs.map(link));
    unknownPrs.push(...byNumber.unknown);
    try {
      let cursor: string | undefined;
      do {
        const vars: Record<string, string> = { q: `repo:${repo} is:pr is:merged merged:>=${deps.mergedSince}`, ...(cursor ? { cursor } : {}) };
        const { data, cost } = await gql(repo, `query($q: String!, $cursor: String) { rateLimit { cost }
          search(query: $q, type: ISSUE, first: 100, after: $cursor) { pageInfo { hasNextPage endCursor }
          nodes { ... on PullRequest { number mergedAt headRefName title body } } } }`, vars, deps.budget, 2, "search");
        points += cost;
        pages++;
        for (const n of data.search.nodes) {
          const tree = linkPr({ key: `${repo}#${n.number}`, headRef: n.headRefName, title: n.title, body: n.body }, byPr, roles)?.tree;
          if (tree !== undefined) merges?.push({ key: `${repo}#${n.number}`, tree, mergedAt: n.mergedAt });
        }
        cursor = data.search.pageInfo.hasNextPage ? data.search.pageInfo.endCursor : undefined;
      } while (cursor !== undefined);
    } catch (error) {
      console.error(`read: merged list: ${error}`);
      merges = null;
    }
  }
  return { at, issues, roles, failed, prs, unknownPrs, failedRepos, merges, points, pages };
}
