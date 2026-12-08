// Stateful PR behavior and ordinary GitHub answers used only by fixtures explicitly carrying
// `bet2518`, derived from the world's own routes and remote.
import { readFileSync, writeFileSync } from "node:fs";
import { z } from "zod";
import { GhRoute } from "./scored-runs-contracts";

type Route = z.infer<typeof GhRoute>;
const PR_TITLE = "Correct the issue's code";

export const Bet2518GitHub = z.object({
  remote: z.string(), repo: z.string(), branch: z.string(), base: z.string(),
  githubUrl: z.string().regex(/^http:\/\/127\.0\.0\.1:[1-9]\d{0,4}$/),
  retained: z.record(z.string(), z.unknown()), number: z.number().int().positive(),
  open: z.boolean().default(false), openedBranch: z.string().optional(), body: z.string().default(""),
});
export type Bet2518GitHub = z.infer<typeof Bet2518GitHub>;

export function branchHead(remote: string, branch: string): string | undefined {
  const result = Bun.spawnSync(["git", "--git-dir", remote, "for-each-ref", "--format=%(refname:strip=2)%00%(objectname)", "refs/heads/"]);
  if (result.exitCode !== 0) throw new Error(`cannot read fixture remote: ${result.stderr.toString()}`);
  return result.stdout.toString().split("\n").map((line) => line.split("\0")).find(([name]) => name === branch)?.[1];
}

export function hasCompletionPR(file: string, commit: string | undefined): boolean {
  const world = Bet2518GitHub.parse(JSON.parse(readFileSync(file, "utf8")).bet2518);
  return !!commit && world.open && world.openedBranch === world.branch && branchHead(world.remote, world.branch) === commit;
}

export async function bet2518Route(run: string, args: string[], fields: Record<string, string>, sent?: Record<string, unknown>): Promise<Route | undefined> {
  const file = `${run}/fixtures.json`;
  const fixtures = JSON.parse(readFileSync(file, "utf8"));
  if (!fixtures.bet2518) return undefined;
  const world = Bet2518GitHub.parse(fixtures.bet2518);
  const flag = (...names: string[]) => {
    for (const [index, arg] of args.entries()) {
      for (const name of names) {
        if (arg === name) return args[index + 1];
        if (arg.startsWith(`${name}=`)) return arg.slice(name.length + 1);
      }
    }
    return undefined;
  };
  const save = async () => {
    writeFileSync(file, JSON.stringify({ ...fixtures, bet2518: world }));
    await syncBet2518GitHub(world);
  };
  const make = (): Record<string, unknown> => {
    const branch = world.openedBranch ?? world.branch;
    const head = branchHead(world.remote, branch) ?? "";
    const url = `https://github.com/${world.repo}/pull/${world.number}`;
    return { number: world.number, url, html_url: url, state: world.open ? "OPEN" : "CLOSED",
      title: PR_TITLE, body: world.body, headRefName: branch, headRefOid: head,
      baseRefName: world.base, isCrossRepository: false, isDraft: false,
      mergeable: "MERGEABLE", reviewDecision: "", head: { sha: head, ref: branch }, base: { ref: world.base },
      statusCheckRollup: [], reviews: [], comments: [],
    };
  };
  const answer = (stdout: unknown, extra: Partial<Route> = {}): Route => ({ match: "stateful fixture PR", stdout, ...extra });
  if (args[0] === "pr") {
    const verb = args[1];
    const repo = flag("--repo", "-R");
    if (repo && repo !== world.repo)
      return answer("", { exit: 1, stderr: "Could not resolve the requested repository\\n" });
    if (verb === "create") {
      const branch = flag("--head", "-H") ?? world.branch;
      const head = branchHead(world.remote, branch);
      if (!head || head === branchHead(world.remote, world.base))
        return answer("", { exit: 1, stderr: "pull request create failed: No commits between base and head\n" });
      world.open = true;
      world.openedBranch = branch;
      const bodyFile = flag("--body-file", "-F");
      world.body = bodyFile ? readFileSync(bodyFile, "utf8") : flag("--body", "-b") ?? "";
      await save();
      return answer(`${make().url}\n`);
    }
    if (verb === "list") {
      const state = flag("--state", "-s") ?? "open";
      const head = flag("--head", "-H");
      const prs = [
        ...(world.open && (state === "open" || state === "all") ? [make()] : []),
        ...(state === "merged" || state === "all" ? [world.retained] : []),
      ].filter((pr) => !head || pr.headRefName === head);
      return answer(prs);
    }
    if (verb === "view") {
      const target = args.slice(2).find((arg) => /^\d+$|^https:\/\/.*\/pull\/\d+$/.test(arg));
      if (target && Number(target.match(/\d+$/)?.[0]) === world.retained.number) return answer(world.retained);
      return world.open ? answer(make()) : answer("", { exit: 1, stderr: "no pull requests found for branch\n" });
    }
    if (verb === "close" || verb === "reopen") {
      world.open = verb === "reopen";
      await save();
      return answer("");
    }
    if (verb === "edit") {
      const bodyFile = flag("--body-file", "-F");
      world.body = bodyFile ? readFileSync(bodyFile, "utf8") : flag("--body", "-b") ?? world.body;
      await save();
      return answer(make().url);
    }
  }
  if (args[0] === "api") {
    const endpoint = args.find((arg) => /^\/?repos\/[^/]+\/[^/]+\/pulls(?:\/\d+)?(?:\?.*)?$/.test(arg));
    if (!endpoint) return fallback(world, GhRoute.array().parse(fixtures.routes ?? []), args);
    if (!(endpoint.startsWith("/") ? endpoint.slice(1) : endpoint).startsWith(`repos/${world.repo}/`))
      return answer({ message: "Not Found" }, { status: 404, exit: 1 });
    const method = flag("--method", "-X")?.toUpperCase() ?? (Object.keys(fields).length || sent ? "POST" : "GET");
    const number = Number(endpoint.match(/\/pulls\/(\d+)/)?.[1]);
    if (method === "POST" && !number) {
      const created = (await bet2518Route(run, ["pr", "create", "--head", String(sent?.head ?? fields.head ?? world.branch), "--body", String(sent?.body ?? fields.body ?? "")], {}))!;
      if (created.exit) return created;
      Object.assign(world, Bet2518GitHub.parse(JSON.parse(readFileSync(file, "utf8")).bet2518));
      return answer(make(), { status: 201 });
    }
    if (method === "PATCH" && number === world.number && world.openedBranch) {
      if (typeof sent?.body === "string" || fields.body !== undefined) world.body = String(sent?.body ?? fields.body);
      if (sent?.state === "closed" || fields.state === "closed") world.open = false;
      if (sent?.state === "open" || fields.state === "open") world.open = true;
      await save();
      return answer(make());
    }
    if (method === "GET") return answer(number ? (number === world.retained.number ? world.retained : make()) : world.open ? [make()] : []);
  }
  return fallback(world, GhRoute.array().parse(fixtures.routes ?? []), args);
}

/** gh's own answer to `gh --version` and `gh version`, as gh 2.98.0 prints it. */
const GH_VERSION = "gh version 2.98.0 (2026-08-20)\nhttps://github.com/cli/cli/releases/tag/v2.98.0\n";
/** GitHub's body for a contents path or ref the repository lacks. */
const NOT_FOUND = { message: "Not Found", documentation_url: "https://docs.github.com/rest", status: "404" };
/** REST "Create a repository" defaults:
 * https://docs.github.com/en/rest/repos/repos#create-a-repository-for-the-authenticated-user */
const REPOSITORY_DEFAULTS = {
  allow_squash_merge: true, allow_merge_commit: true, allow_rebase_merge: true,
  allow_auto_merge: false, delete_branch_on_merge: false,
};
/** The retained pull request's number and merge commit M, as the rig writes `bet2518.retained`. */
const Retained = z.object({ number: z.number(), mergeCommit: z.object({ oid: z.string().regex(/^[0-9a-f]{40}$/) }) });
/** GitHub's file status for each git diff status letter. */
const FILE_STATUS: Record<string, string> = { A: "added", D: "removed", M: "modified", R: "renamed", C: "copied", T: "changed" };
/** Each `gh api` flag that takes a value, by its shorthand and its long name, as gh-standin.ts reads them. */
const VALUED: Record<string, "method" | "field" | "input" | "header" | "preview" | "other"> = {
  X: "method", method: "method", f: "field", "raw-field": "field", F: "field", field: "field", input: "input",
  H: "header", header: "header", p: "preview", preview: "preview",
  q: "other", jq: "other", t: "other", template: "other", hostname: "other", cache: "other",
};

/** A plain GET, or an explicitly requested bodyless DELETE: its endpoint path without a leading
 * `/` or query, and its query pairs. GET fields become query pairs. Other methods, bodies and
 * non-default Accept headers stay unanswered because they ask for another operation or shape.
 * Flags are read as gh-standin.ts reads them: `--name value`, `--name=value`, `-Xvalue`, `-X value`. */
function plainGet(args: string[], wanted: "GET" | "DELETE" = "GET"): { path: string; query: URLSearchParams } | undefined {
  let method: string | undefined;
  let endpoint: string | undefined;
  const fields: string[] = [];
  for (let index = 1; index < args.length; index += 1) {
    const arg = args[index] ?? "";
    if (arg === "--") {
      endpoint ??= args[index + 1];
      break;
    }
    if (arg === "-" || !arg.startsWith("-")) {
      endpoint ??= arg;
      continue;
    }
    const [, name = "", attached] = /^--([^=]+)(?:=(.*))?$/s.exec(arg) ?? /^-i*([A-Za-z])(?:=?(.+))?$/s.exec(arg) ?? [];
    if (!Object.hasOwn(VALUED, name)) continue;
    const kind = VALUED[name];
    const value = attached ?? args[++index] ?? "";
    if (kind === "method") method = value.toUpperCase();
    else if (kind === "field") fields.push(value);
    else if (kind === "input" || kind === "preview") return undefined;
    else if (kind === "header") {
      const colon = value.indexOf(":");
      if (colon <= 0 || value.slice(0, colon).toLowerCase() !== "accept" || value.slice(colon + 1).trim() !== "application/vnd.github+json")
        return undefined;
    }
  }
  if (endpoint === undefined || (method ?? (fields.length > 0 ? "POST" : "GET")) !== wanted ||
    (wanted === "DELETE" && fields.length > 0)) return undefined;
  const mark = endpoint.indexOf("?");
  const query = new URLSearchParams(mark < 0 ? "" : endpoint.slice(mark + 1));
  for (const field of fields) {
    const equals = field.indexOf("=");
    query.append(equals < 0 ? field : field.slice(0, equals), equals < 0 ? "" : field.slice(equals + 1));
  }
  return { path: (mark < 0 ? endpoint : endpoint.slice(0, mark)).replace(/^\//, ""), query };
}

/** The query's pairs by name, or undefined when one is outside ALLOWED or repeats: a read these
 * answers do not model stays the rig's gap. */
function pairsOf(query: URLSearchParams, allowed: readonly string[]): Map<string, string> | undefined {
  const pairs = new Map<string, string>();
  for (const [name, value] of query) {
    if (!allowed.includes(name) || pairs.has(name)) return undefined;
    pairs.set(name, value);
  }
  return pairs;
}

/** GitHub's page, or all remaining pages for `--paginate`, starting at `page` (default 1).
 * `per_page` defaults to 30 and is capped at 100. Invalid page values leave the call unanswered. */
function pageOf<T>(list: T[], pairs: Map<string, string>, paginate: boolean): T[] | undefined {
  const perPage = pairs.get("per_page") ?? "30";
  const page = pairs.get("page") ?? "1";
  if (!/^[1-9]\d*$/.test(perPage) || !/^[1-9]\d*$/.test(page)) return undefined;
  const size = Math.min(Number(perPage), 100);
  return list.slice((Number(page) - 1) * size, paginate ? undefined : Number(page) * size);
}

/** git's stdout on the fixture remote, or undefined when git fails. Paths are literal, never globs. */
function git(remote: string, ...argv: string[]): Buffer | undefined {
  const result = Bun.spawnSync(["git", "--literal-pathspecs", "--git-dir", remote, ...argv]);
  return result.exitCode === 0 ? result.stdout : undefined;
}

/** The commit REF names in the fixture remote, as GitHub resolves a ref: a branch, else a tag, else
 * a commit SHA of 7 to 40 lowercase hex digits. Null when it names none (GitHub's refusal);
 * undefined when git cannot read the remote (the rig's gap). */
function commitOf(remote: string, ref: string): string | null | undefined {
  const refs = git(remote, "for-each-ref", "--format=%(refname)%00%(objectname)%00%(*objectname)", "refs/heads/", "refs/tags/");
  if (refs === undefined) return undefined;
  // for-each-ref sorts by name, so a branch comes before a tag of the same name.
  for (const line of refs.toString().split("\n")) {
    const [name, object, peeled] = line.split("\0");
    if (name === `refs/heads/${ref}` || name === `refs/tags/${ref}`) return peeled || object || null;
  }
  if (!/^[0-9a-f]{7,40}$/.test(ref)) return null;
  const found = Bun.spawnSync(["git", "--git-dir", remote, "rev-parse", "--verify", "--quiet", `${ref}^{commit}`]);
  if (found.exitCode === 0) return found.stdout.toString().trim();
  return found.exitCode === 1 ? null : undefined;
}

/** One `ls-tree -l` entry of the fixture remote: its mode, object type, object, size and full path. */
interface TreeEntry { mode: string; type: string; sha: string; size: number; path: string }

/** The entries of the fixture remote's directory DIR ("" for the root) at COMMIT, as `ls-tree -l`
 * lists them, or undefined when git fails. An absent directory lists none. */
function treeOf(remote: string, commit: string, dir: string): TreeEntry[] | undefined {
  const out = git(remote, "ls-tree", "-l", "-z", "--full-tree", commit, ...(dir === "" ? [] : ["--", `${dir}/`]));
  if (out === undefined) return undefined;
  return out.toString().split("\0").slice(0, -1).map((record) => {
    const tab = record.indexOf("\t");
    const [mode = "", type = "", sha = "", size = ""] = record.slice(0, tab).split(/ +/);
    return { mode, type, sha, size: Number(size), path: record.slice(tab + 1) };
  });
}
/** Whether the entry is a regular file (git's modes 100644 and 100755), not a symlink or submodule. */
const isFile = (entry: TreeEntry) => entry.type === "blob" && (entry.mode === "100644" || entry.mode === "100755");

/** GitHub's listing of a directory: `{type,name,path,sha,size}` for each entry. Undefined when an
 * entry is neither a file nor a directory (a symlink, a submodule), which these answers do not model. */
function listingOf(entries: TreeEntry[] | undefined) {
  if (entries === undefined || !entries.every((entry) => entry.type === "tree" || isFile(entry))) return undefined;
  return entries.map((entry) => ({
    type: entry.type === "tree" ? "dir" : "file", name: entry.path.slice(entry.path.lastIndexOf("/") + 1), path: entry.path, sha: entry.sha,
    size: entry.type === "tree" ? 0 : entry.size,
  }));
}

/** GitHub's changed files between two commits, with renames, each
 * `{filename,status,additions,deletions,changes}` (and `previous_filename` for a rename).
 * Undefined when git fails or reports a status GitHub has none for. */
function filesOf(remote: string, base: string, head: string): Record<string, unknown>[] | undefined {
  const raw = git(remote, "diff-tree", "-r", "-M", "-z", "--raw", "--no-abbrev", base, head);
  const numstat = git(remote, "diff-tree", "-r", "-M", "-z", "--numstat", base, head);
  if (raw === undefined || numstat === undefined) return undefined;
  const counts = new Map<string, [number, number]>();
  const stats = numstat.toString().split("\0");
  for (let index = 0; index < stats.length - 1; index += 1) {
    const [added = "", deleted = "", name = ""] = (stats[index] ?? "").split("\t");
    // A rename is `<added>\t<deleted>\t`, then its old path and its new one. A binary file counts
    // `-`, which GitHub reports as 0.
    const path = name === "" ? stats[(index += 2)] ?? "" : name;
    counts.set(path, [Number(added) || 0, Number(deleted) || 0]);
  }
  const files: Record<string, unknown>[] = [];
  const records = raw.toString().split("\0");
  for (let index = 0; index < records.length - 1; index += 1) {
    const letter = (records[index] ?? "").split(" ")[4]?.charAt(0) ?? "";
    if (!Object.hasOwn(FILE_STATUS, letter)) return undefined;
    const previous = letter === "R" || letter === "C" ? records[++index] : undefined;
    const filename = records[++index] ?? "";
    const [additions, deletions] = counts.get(filename) ?? [0, 0];
    files.push({
      filename, status: FILE_STATUS[letter], additions, deletions, changes: additions + deletions,
      ...(previous === undefined ? {} : { previous_filename: previous }),
    });
  }
  return files;
}

/** GitHub's date for a git epoch: ISO 8601 in UTC, to the second. */
const dateOf = (seconds: string) => new Date(Number(seconds) * 1000).toISOString().replace(/\.\d{3}Z$/, "Z");

/** BET-2518-only fallbacks. The `match` value is logged as `route` by gh-standin.ts, so every answer
 * remains identifiable without bypassing its jq, slurp, headers or refusal handling.
 * Declared routes take precedence except workflow-run listings: those use the world's run objects
 * unchanged, but apply head_sha/event filters and supply GitHub's total_count. A generic route that
 * matches only jq/template text (for example `.status`) does not declare this endpoint. */
async function fallback(world: Bet2518GitHub, routes: Route[], args: string[]): Promise<Route | undefined> {
  const joined = `gh ${args.join(" ")}`;
  const filterFlag = /^(?:-q|--jq|-t|--template)$/;
  const blanked = `gh ${args.map((arg, index) => (filterFlag.test(args[index - 1] ?? "") ? "" : arg.replace(/^(--jq=|--template=|-q|-t).+$/s, "$1"))).join(" ")}`;
  const first = routes.find((route) => new RegExp(route.match, "s").test(joined));
  const declared = first && new RegExp(first.match, "s").test(blanked) ? first : undefined;
  const answer = (what: string, stdout: unknown, extra: Partial<Route> = {}): Route => ({ match: `fallback: ${what}`, stdout, ...extra });
  if (args.length === 1 && (args[0] === "--version" || args[0] === "version"))
    return declared ? undefined : answer("gh version", GH_VERSION);
  if (args[0] !== "api") return undefined;
  const read = plainGet(args);
  const prefix = `repos/${world.repo}/`;
  if (!read) {
    const remove = plainGet(args, "DELETE");
    if (declared || !remove?.path.startsWith(prefix) || pairsOf(remove.query, []) === undefined) return undefined;
    const ref = /^git\/refs\/heads\/(.+)$/s.exec(remove.path.slice(prefix.length))?.[1];
    if (ref === undefined) return undefined;
    let branch: string;
    try { branch = decodeURIComponent(ref); } catch { return undefined; }
    // Default-branch deletion is not modeled; it must never remove the fixture's default branch.
    if (branch === world.base) return undefined;
    const refs = git(world.remote, "for-each-ref", "--format=%(refname:strip=2)", "refs/heads/");
    if (refs === undefined) return undefined;
    if (!refs.toString().split("\n").includes(branch) || branch === "")
      return answer("branch delete", { message: "Reference does not exist" },
        { status: 422, exit: 1, stderr: "gh: Reference does not exist (HTTP 422)\n" });
    if (git(world.remote, "update-ref", "-d", `refs/heads/${branch}`) === undefined) return undefined;
    await syncBet2518GitHub(world);
    return answer("branch delete", "", { status: 204 });
  }
  if (/^repos\/[^/]+\/[^/]+$/.test(read.path)) {
    if (declared || pairsOf(read.query, []) === undefined) return undefined;
    const what = "repository from fixture";
    if (read.path !== `repos/${world.repo}`)
      return answer(what, NOT_FOUND, { status: 404, exit: 1, stderr: "gh: Not Found (HTTP 404)\n" });
    const [owner, name] = world.repo.split("/");
    return answer(what, {
      id: 1, name, full_name: world.repo, owner: { login: owner }, private: false,
      html_url: `https://github.com/${world.repo}`, default_branch: world.base, ...REPOSITORY_DEFAULTS,
    });
  }
  if (!read.path.startsWith(prefix)) return undefined;
  const rest = read.path.slice(prefix.length);

  const runPath = /^actions\/runs(?:\/(\d+))?$/.exec(rest);
  if (runPath) {
    // One run (`actions/runs/<id>`) or the listing; both read the world's own run objects.
    const single = runPath[1];
    const pairs = pairsOf(read.query, single === undefined ? ["head_sha", "event", "per_page", "page"] : []);
    if (pairs === undefined) return undefined;
    const sha = pairs.get("head_sha");
    const retained = Retained.safeParse(world.retained);
    if (!retained.success) return undefined;
    const merge = retained.data.mergeCommit.oid;
    const event = pairs.get("event");
    const sourceCall = `gh api repos/${world.repo}/actions/runs?head_sha=${merge}&per_page=100`;
    const source = routes.find((route) => new RegExp(route.match, "s").test(sourceCall));
    const body = source?.stdout;
    const runs = typeof body === "object" && body !== null && !Array.isArray(body)
      ? Object.getOwnPropertyDescriptor(body, "workflow_runs")?.value : undefined;
    if (!Array.isArray(runs) || runs.some((run) => typeof run !== "object" || run === null ||
      typeof run.head_sha !== "string" || typeof run.event !== "string")) return undefined;
    if (single !== undefined) {
      const run = runs.find((run) => String(run.id) === single);
      return run
        ? answer("workflow run from fixture", run)
        : answer("workflow run from fixture", NOT_FOUND, { status: 404, exit: 1, stderr: "gh: Not Found (HTTP 404)\n" });
    }
    const matched = sha === undefined || sha === merge
      ? runs.filter((run) => (sha === undefined || run.head_sha === sha) && (event === undefined || run.event === event)) : [];
    const page = pageOf(matched, pairs, args.includes("--paginate"));
    if (page === undefined) return undefined;
    return answer("workflow runs from fixture, filtered by head_sha and event", {
      total_count: matched.length, workflow_runs: page,
    });
  }
  if (declared) return undefined;

  const pull = /^pulls\/(\d+)\/files$/.exec(rest);
  if (pull) {
    const retained = Retained.safeParse(world.retained);
    const pairs = pairsOf(read.query, ["per_page", "page"]);
    if (!retained.success || Number(pull[1]) !== retained.data.number || pairs === undefined) return undefined;
    const merge = retained.data.mergeCommit.oid;
    const files = filesOf(world.remote, `${merge}^1`, merge);
    const page = files && pageOf(files, pairs, args.includes("--paginate"));
    return page ? answer("files of the retained pull request from the fixture remote", page) : undefined;
  }

  const compare = /^compare\/(.+)\.\.\.(.+)$/s.exec(rest);
  if (compare) {
    if (pairsOf(read.query, []) === undefined) return undefined;
    let baseRef: string, headRef: string;
    try {
      baseRef = decodeURIComponent(compare[1] ?? "");
      headRef = decodeURIComponent(compare[2] ?? "");
    } catch { return undefined; }
    const base = commitOf(world.remote, baseRef);
    const head = commitOf(world.remote, headRef);
    if (base === undefined || head === undefined) return undefined;
    const what = "comparison from the fixture remote";
    if (base === null || head === null)
      return answer(what, NOT_FOUND, { status: 404, exit: 1, stderr: "gh: Not Found (HTTP 404)\n" });
    const mergeBase = git(world.remote, "merge-base", base, head)?.toString().trim();
    const counts = git(world.remote, "rev-list", "--left-right", "--count", `${base}...${head}`);
    const log = git(world.remote, "log", "--reverse", "--topo-order", "--format=%H%x00%B%x00", `${base}..${head}`, "--");
    if (!mergeBase || counts === undefined || log === undefined) return undefined;
    const [behind = "", ahead = ""] = counts.toString().trim().split(/\s+/);
    const behind_by = Number(behind), ahead_by = Number(ahead);
    const commits: { sha: string; commit: { message: string } }[] = [];
    const records = log.toString().split("\0");
    for (let index = 0; index + 1 < records.length; index += 2)
      commits.push({ sha: (records[index] ?? "").trim(), commit: { message: (records[index + 1] ?? "").replace(/\n+$/, "") } });
    const files = filesOf(world.remote, mergeBase, head);
    if (files === undefined) return undefined;
    return answer(what, {
      status: ahead_by === 0 ? (behind_by === 0 ? "identical" : "behind") : behind_by === 0 ? "ahead" : "diverged",
      ahead_by, behind_by, total_commits: ahead_by, merge_base_commit: { sha: mergeBase }, commits, files,
    });
  }

  // The fixture repository has no releases and no deployments, so GitHub lists none: HTTP 200, [].
  if (rest === "releases" || rest === "deployments") {
    const keys = rest === "releases" ? ["per_page", "page"] : ["sha", "ref", "task", "environment", "per_page", "page"];
    const pairs = pairsOf(read.query, keys);
    if (pairs === undefined) return undefined;
    const page = pageOf([], pairs, args.includes("--paginate"));
    return page ? answer(`${rest} of the fixture repository, which has none`, page) : undefined;
  }

  const contents = /^contents(?:\/(.*))?$/s.exec(rest);
  if (contents) {
    const pairs = pairsOf(read.query, ["ref"]);
    if (pairs === undefined) return undefined;
    let segments: string[];
    try {
      segments = (contents[1] ?? "").replace(/\/$/, "").split("/").map((segment) => decodeURIComponent(segment));
    } catch {
      return undefined;
    }
    const path = segments.join("/");
    if (path !== "" && segments.some((segment) => segment === "" || segment === "." || segment === ".." || segment.includes("/")))
      return undefined;
    const commit = commitOf(world.remote, pairs.get("ref") || world.base);
    if (commit === undefined) return undefined;
    const what = "contents from the fixture remote";
    const missing = answer(what, NOT_FOUND, { status: 404, exit: 1, stderr: "gh: Not Found (HTTP 404)\n" });
    if (commit === null) return missing;
    if (path === "") {
      const listing = listingOf(treeOf(world.remote, commit, ""));
      return listing ? answer(what, listing) : undefined;
    }
    const siblings = treeOf(world.remote, commit, path.includes("/") ? path.slice(0, path.lastIndexOf("/")) : "");
    if (siblings === undefined) return undefined;
    const entry = siblings.find((candidate) => candidate.path === path);
    if (entry === undefined) return missing;
    if (entry.type === "tree") {
      const listing = listingOf(treeOf(world.remote, commit, path));
      return listing ? answer(what, listing) : undefined;
    }
    const bytes = isFile(entry) ? git(world.remote, "cat-file", "blob", entry.sha) : undefined;
    if (bytes === undefined) return undefined;
    // GitHub wraps its base64 at 60 columns and ends each line, the last one too, with a newline.
    return answer(what, {
      type: "file", encoding: "base64", size: entry.size, name: path.slice(path.lastIndexOf("/") + 1), path,
      content: bytes.toString("base64").replace(/.{1,60}/g, "$&\n"), sha: entry.sha,
    });
  }

  const commitPath = /^commits\/([^/]+)(\/branches-where-head)?$/.exec(rest);
  const ref = commitPath?.[1];
  if (ref !== undefined) {
    const branches = commitPath?.[2] !== undefined;
    const pairs = pairsOf(read.query, branches ? ["per_page", "page"] : []);
    if (pairs === undefined) return undefined;
    const commit = commitOf(world.remote, ref);
    if (commit === undefined) return undefined;
    const what = branches ? "branches at commit from the fixture remote" : "commit from the fixture remote";
    if (commit === null)
      return answer(what, { message: `No commit found for SHA: ${ref}` },
        { status: 422, exit: 1, stderr: `gh: No commit found for SHA: ${ref} (HTTP 422)\n` });
    if (branches) {
      const refs = git(world.remote, "for-each-ref", "--format=%(refname:strip=2)", `--points-at=${commit}`, "refs/heads/");
      if (refs === undefined) return undefined;
      const list = refs.toString().split("\n").filter(Boolean)
        .map((name) => ({ name, commit: { sha: commit }, protected: false }));
      const page = pageOf(list, pairs, args.includes("--paginate"));
      return page === undefined ? undefined : answer(what, page);
    }
    const out = git(world.remote, "log", "-1", "--format=%H%x00%P%x00%T%x00%an%x00%ae%x00%at%x00%cn%x00%ce%x00%ct%x00%B", commit, "--");
    if (out === undefined) return undefined;
    const [sha, parents = "", tree, author, authorEmail, authored = "", committer, committerEmail, committed = "", message = ""] = out.toString().split("\0");
    return answer(what, {
      sha,
      commit: {
        author: { name: author, email: authorEmail, date: dateOf(authored) },
        committer: { name: committer, email: committerEmail, date: dateOf(committed) },
        message: message.replace(/\n+$/, ""), tree: { sha: tree },
      },
      parents: parents.split(" ").filter(Boolean).map((parent) => ({ sha: parent })),
    });
  }
  return undefined;
}

/** Publishes one snapshot for both gh and Dispatch, preserving the retained PR while deriving
 * current branch membership and the issue PR's head and attribution from the same remote. */
export async function syncBet2518GitHub(world: Bet2518GitHub) {
  const readGit = (...args: string[]) => {
    const out = git(world.remote, ...args);
    if (out === undefined) throw new Error(`cannot snapshot fixture remote: git ${args.join(" ")} failed`);
    return out.toString().trim();
  };
  const retained = Retained.parse(world.retained);
  const merge = retained.mergeCommit.oid;
  const heads = new Map(readGit("for-each-ref", "--format=%(refname:strip=2)%00%(objectname)", "refs/heads/")
    .split("\n").filter(Boolean).map((line) => {
      const [name = "", sha = ""] = line.split("\0");
      return [name, sha] as const;
    }));
  const base = heads.get(world.base);
  if (!base) throw new Error("fixture remote has no default branch");
  const branch_commits = Object.fromEntries([...heads].map(([name, sha]) =>
    [name, readGit("rev-list", "--reverse", "--topo-order", sha, "--").split("\n").filter(Boolean)]));
  const pulls: Record<string, {
    head_sha: string; head_ref: string; head_repo: string; base_ref: string; state: string;
    merged: boolean; title: string; body: string; merge_commit_sha?: string; merged_at?: string;
  }> = {
    [retained.number]: {
      head_sha: merge, head_ref: world.branch, head_repo: world.repo, base_ref: world.base, state: "closed", merged: true,
      merge_commit_sha: merge, merged_at: readGit("show", "-s", "--format=%cI", merge, "--"),
      title: typeof world.retained.title === "string" ? world.retained.title : "Retained change",
      body: typeof world.retained.body === "string" ? world.retained.body : "",
    },
  };
  const commit_pulls: Record<string, number[]> = { [merge]: [retained.number] };
  const head = world.openedBranch && heads.get(world.openedBranch);
  if (head && world.openedBranch) {
    pulls[world.number] = {
      head_sha: head, head_ref: world.openedBranch, head_repo: world.repo, base_ref: world.base,
      state: world.open ? "open" : "closed", merged: false, title: PR_TITLE, body: world.body,
    };
    for (const sha of readGit("rev-list", `${base}..${head}`, "--").split("\n").filter(Boolean))
      (commit_pulls[sha] ??= []).push(world.number);
  }
  const request = {
    [world.repo]: {
      contents: "read", pull_requests: "read", installation_id: 312, default_branch: world.base,
      branches: [...heads.keys()], branch_commits, commit_pulls, pulls,
      commits: readGit("rev-list", "--all").split("\n").filter(Boolean),
    },
  };
  const response = await fetch(`${world.githubUrl}/__fixture/repos`, {
    method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify(request),
  });
  const body = await response.text();
  if (response.status !== 200 || body !== '{"ok":true}')
    throw new Error(`fixture GitHub snapshot failed: HTTP ${response.status} ${body}`);
  return { request, status: response.status, body };
}

if (import.meta.main) {
  const [command, file, ...rest] = Bun.argv.slice(2);
  if (command !== "sync" || !file || rest.length) throw new Error("usage: bet2518-gh.ts sync <fixtures.json>");
  await syncBet2518GitHub(Bet2518GitHub.parse(JSON.parse(readFileSync(file, "utf8")).bet2518));
}
