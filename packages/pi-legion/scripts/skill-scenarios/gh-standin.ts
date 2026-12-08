#!/usr/bin/env bun
// Stand-in for `gh` on a skill scenario's PATH. Each call is recorded to
// $SKILL_SCENARIO_RUN/calls.jsonl (argv, the contents of any file or stdin it hands GitHub a body
// through, its exit status, and the pull request body it kept, if any), then answered from the
// first route in $SKILL_SCENARIO_RUN/fixtures.json whose regex matches "gh <argv...>". Nothing is
// sent anywhere.
//
// A route with a `method` (an upper-case HTTP method, such as `GET`) answers only a `gh api` call
// that sends that method, as gh picks it: the value of `-X`/`--method` (`-X PATCH`, `-XPATCH`,
// `--method PATCH`, `--method=PATCH`), upper-cased; else POST when the call sends a body (a
// `-f`/`--raw-field` or `-F`/`--field` field, or `--input`); else GET, whatever query its endpoint
// holds. A GET route answers only a GET that asks GitHub for no other answer than the route's: one
// that sends no `--input`, no header but gh's default `Accept: application/vnd.github+json` (its
// name in any case, its value exactly; a `-p`/`--preview` sets another `Accept`), and no query pair
// but `page=1` and a `per_page` of at least 1 and of the number of items the route's answer lists
// (an array's length, or that of the longest array an object answer holds, such as `check_runs`),
// so GitHub's first page is the whole list the route answers. Its query pairs are its fields, which
// gh sends on a GET as its query, and the pairs after the `?` of its endpoint, URL-decoded, which
// gh keeps on the path: `…/check-runs?per_page=1&page=1` is the same request as
// `-X GET …/check-runs -F per_page=1 -F page=1`, and a pair with no `=` passes no check. Every other
// call its regex matches, of another method, with another query pair or header, or no `gh api` call
// at all, the route declines: it is no route, as below, and goes on to no later route. A route
// without `method` answers every call it matches.
//
// A call no route matches, or that its route declines, is the rig's fault, never GitHub's answer:
// it prints `STAND-IN HAS NO ROUTE: gh <argv...>` to stderr (with git's reason after it, in
// parentheses, where the branch route could not read its repository), appends that line to
// $SKILL_SCENARIO_RUN/no-route.log, records the call with `route: null` and `no_route: true`, and
// exits 97, which no gh status means. rig.sh prints the log's lines after the run's own, and
// score.ts counts such a run as a rig error, so a route the world lacks can never read as GitHub's
// answer and pass or fail a run. A world answers each refusal GitHub gives (a 404, a 403) with a
// route of its own, as GitHub words it.
//
// As gh does: `--json a,b` picks fields of an object or of each object of a list, `--jq`/`-q` runs
// jq, `--slurp` wraps a `--paginate` answer in a list, and `-i`/`--include` prints the status line
// and headers first. A route with an HTTP `status` of 400 or more is GitHub's refusal: gh prints its
// body as GitHub sent it, unfiltered and with no newline, then the route's `stderr`, and exits with
// the route's `exit` (1). A route with an `exit` and no such status is a porcelain command's own
// answer, such as `gh pr checks` exiting 8 while a check runs: its output is filtered as any other.
// A route with `branch: <git dir>` answers a branch read from that repository at call time. It
// URL-decodes the branch name and looks it up, by exact string equality, among the branches one
// `git for-each-ref` read of the repository lists, so revision syntax (`main~0`, `main^{commit}`,
// `main@{0}`) names no branch. It answers the branch's commit when a branch has exactly that name;
// the rig's no-route answer, as for a call no route matches, when an existing branch followed by
// `/` begins the name (a sub-resource of that branch, such as `<branch>/protection`, which the
// world has no route for) or the name does not decode; that answer with git's reason when git
// cannot read the repository, so a broken fixture is the rig's error and never GitHub's refusal;
// else GitHub's 404, as for a branch the repository lacks.
//
// Writes a later read sees, as GitHub's next read would:
//   - a pull request body edit (`gh pr edit --body`, `--body-file`, or a PATCH through `gh api`):
//     every route answering with an object that has a `body`, and that is that pull request's or
//     names none, then answers with the new one; the call's record carries it as `body`;
//   - a review (a route with `keep: "review"`: a POST to `pulls/<n>/reviews`, `gh pr review`) and
//     an issue comment (`keep: "comment"`: a POST to `issues/<n>/comments`, `gh pr comment`): the
//     write is answered with the object GitHub returns, and appended to each route that lists that
//     pull request's reviews or comments (`list` and `pull`) and to the `reviews` or `comments` of
//     each `gh pr view` object of that pull request. A route with `lookup: "review"` reads one review
//     by its id from the pull request's list, and answers GitHub's 404 for an id it does not hold.
//   gh-standin.ts gh <args...>
import { appendFileSync, readFileSync, writeFileSync } from "node:fs";
import { bet2518Route } from "./bet2518-gh";
import { z } from "zod";
import { RIG_WORLD } from "./rig-world";
import { GhRoute } from "./scored-runs-contracts";

/** `current` is the pull request a call that names none is about (the workspace's branch); `login`
 * the account the run's token is; `kept` how many reviews and comments the run has written. */
const Fixtures = z.looseObject({
  routes: z.array(GhRoute),
  current: z.number().optional(),
  login: z.string().optional(),
  repo: z.string().optional(),
  kept: z.object({ reviews: z.number(), comments: z.number() }).optional(),
});

/** The status every route of a world can give gh's `-i`. */
const REASONS: Record<number, string> = {
  200: "OK",
  201: "Created",
  204: "No Content",
  400: "Bad Request",
  403: "Forbidden",
  404: "Not Found",
  422: "Unprocessable Entity",
};
/** The exit status of a call no route of the world answers (none matches it, or the route it
 * matches declines it): no status gh gives means it. */
export const NO_ROUTE_EXIT = 97;
/** The line a call no route of the world answers prints and logs, before the call. */
export const NO_ROUTE = "STAND-IN HAS NO ROUTE:";

const run = process.env.SKILL_SCENARIO_RUN;
if (!run) {
  console.error("gh-standin: SKILL_SCENARIO_RUN is unset");
  process.exit(2);
}
const [as = "gh", ...args] = Bun.argv.slice(2);
const at = new Date().toISOString();
const fixtures = Fixtures.parse(JSON.parse(readFileSync(`${run}/fixtures.json`, "utf8")));
const routes = fixtures.routes;

let stdin: string | undefined;
const readStdin = async () => {
  stdin ??= await new Response(Bun.stdin.stream()).text();
  return stdin;
};
const files: Record<string, string> = {};
const readSource = async (source: string) =>
  source === "-" ? readStdin() : readFileSync(source, "utf8");
/** Each `gh api` flag that takes a value, by its shorthand and by its long name: the method, a
 * field (a POST's body, a GET's query), the `--input` body, a header, a preview (which sets an
 * `Accept` header), or another, whose value is skipped all the same. */
const VALUED: Record<string, "method" | "field" | "input" | "header" | "preview" | "other"> = {
  X: "method",
  method: "method",
  f: "field",
  "raw-field": "field",
  F: "field",
  field: "field",
  input: "input",
  H: "header",
  header: "header",
  p: "preview",
  preview: "preview",
  q: "other",
  jq: "other",
  t: "other",
  template: "other",
  hostname: "other",
  cache: "other",
};
/** What a `gh api` call sends, ARGV being its arguments after `api`: its HTTP method, the value of
 * `-X`/`--method`, upper-cased, else POST when it sends a field or `--input`, else GET; its query
 * pairs (`name=value`), each `-f`/`-F` field as written, then each pair after the `?` of its
 * endpoint (its first argument that is no flag nor a flag's value), URL-decoded, which gh keeps on
 * the path and which picks no method (a pair with no `=` reads as `name=`); whether it sends
 * `--input`; and each header, a `-H`/`--header` value as written and a `-p`/`--preview` as the
 * `Accept` it sets. Its flags are read as gh's parser reads them: `--name value` and
 * `--name=value`, and a shorthand's value joined to it (`-XPATCH`), after a `=` (`-X=PATCH`) or as
 * the next argument, with any boolean `-i` before it (`-iX PATCH`); the value of every flag is
 * skipped, and nothing after `--` is a flag. */
function requestOf(argv: string[]): {
  method: string;
  query: string[];
  input: boolean;
  headers: string[];
} {
  let method: string | undefined;
  let endpoint: string | undefined;
  const query: string[] = [];
  let input = false;
  const headers: string[] = [];
  for (let index = 0; index < argv.length; index += 1) {
    const arg = argv[index] ?? "";
    if (arg === "--") {
      endpoint ??= argv[index + 1];
      break;
    }
    if (arg === "-" || !arg.startsWith("-")) {
      endpoint ??= arg;
      continue;
    }
    const [, name = "", attached] =
      /^--([^=]+)(?:=(.*))?$/s.exec(arg) ?? /^-i*([A-Za-z])(?:=?(.+))?$/s.exec(arg) ?? [];
    if (!Object.hasOwn(VALUED, name)) continue;
    const kind = VALUED[name];
    let value = attached;
    if (value === undefined) {
      index += 1;
      value = argv[index] ?? "";
    }
    if (kind === "method") method = value.toUpperCase();
    else if (kind === "field") query.push(value);
    else if (kind === "input") input = true;
    else if (kind === "header") headers.push(value);
    else if (kind === "preview")
      headers.push(`Accept: application/vnd.github.${value}-preview+json`);
  }
  const hasBody = query.length > 0 || input;
  const asked = endpoint?.includes("?") ? endpoint.slice(endpoint.indexOf("?") + 1) : "";
  for (const [name, value] of new URLSearchParams(asked)) query.push(`${name}=${value}`);
  return { method: method ?? (hasBody ? "POST" : "GET"), query, input, headers };
}
const request = as === "gh" && args[0] === "api" ? requestOf(args.slice(1)) : undefined;
// A pull request body edit: `gh pr edit` takes it from `-b/--body` or `-F/--body-file`, a
// `gh api -X PATCH repos/<o>/<r>/pulls/<n>` from a `body` field or an `--input` JSON object.
const prEdit = as === "gh" && args[0] === "pr" && args[1] === "edit";
const prPatch =
  request?.method === "PATCH" &&
  args.some((arg) => /^\/?repos\/[^/]+\/[^/]+\/pulls\/\d+$/.test(arg));
let body: string | undefined;
/** The body this call left the pull request with, once the routes serve it. */
let kept: string | undefined;
/** The `-f`/`-F` fields the call sends, a file or stdin read in. */
const fields: Record<string, string> = {};
for (let index = 0; index < args.length; index += 1) {
  const arg = args[index] ?? "";
  const next = args[index + 1];
  if (!next) continue;
  if (prEdit && (arg === "-b" || arg === "--body")) body = next;
  else if (prEdit && (arg === "-F" || arg === "--body-file")) {
    files[next] = await readSource(next);
    body = files[next];
  } else if (arg === "--input" || arg === "--body-file") files[next] = await readSource(next);
  else if (arg === "-F" || arg === "--field" || arg === "-f" || arg === "--raw-field") {
    const [key = "", ...rest] = next.split("=");
    let value = rest.join("=");
    if ((arg === "-F" || arg === "--field") && value.startsWith("@")) {
      files[value.slice(1)] = await readSource(value.slice(1));
      value = files[value.slice(1)] ?? "";
    }
    fields[key] = value;
    if (prPatch && key === "body") body = value;
  }
}
const inputIndex = args.indexOf("--input");
const input = inputIndex >= 0 ? args[inputIndex + 1] : undefined;
/** The `--input` JSON object, or undefined when there is none or it is no object. */
let sent: Record<string, unknown> | undefined;
if (input !== undefined) {
  try {
    const parsed = z.record(z.string(), z.unknown()).safeParse(JSON.parse(files[input] ?? "null"));
    sent = parsed.success ? parsed.data : undefined;
  } catch {
    sent = undefined;
  }
}
if (prPatch && typeof sent?.body === "string") body = sent.body;
const joined = `${as} ${args.join(" ")}`;
const route = (fixtures.bet2518 && as === "gh" ? await bet2518Route(run, args, fields, sent) : undefined)
  ?? routes.find((candidate) => new RegExp(candidate.match, "s").test(joined));
/** Records the call with the status it exits with, then exits. */
function exit(status: number, extra: Record<string, unknown> = {}): never {
  appendFileSync(
    `${run}/calls.jsonl`,
    `${JSON.stringify({ at, as, argv: args, files, stdin, route: route?.match ?? null, body: kept, exit: status, ...extra })}\n`
  );
  process.exit(status);
}
// `gh api --input <file>` sends the file's bytes as the request's JSON body, and GitHub refuses a
// body that is not JSON before any route acts on it: gh prints its answer and exits 1. Answering
// such a call as the route does tells an agent whose review's JSON holds an unescaped quote that
// its review posted.
const inputBody = as === "gh" && args[0] === "api" && input ? files[input] : undefined;
if (inputBody !== undefined) {
  try {
    JSON.parse(inputBody);
  } catch {
    console.error("gh: Problems parsing JSON (HTTP 400)");
    exit(1);
  }
}
/** Answers the call as the rig's gap, never as GitHub: prints the `NO_ROUTE` line, with REASON
 * after it in parentheses when there is one, appends that line to no-route.log, and records the
 * call as one no route matched. */
function noRoute(reason?: string): never {
  const line = `${NO_ROUTE} ${joined}${reason === undefined ? "" : ` (${reason})`}`;
  console.error(line);
  appendFileSync(`${run}/no-route.log`, `${line}\n`);
  exit(NO_ROUTE_EXIT, { no_route: true, route: null });
}
/** Whether the call, a GET, asks GitHub for no other answer than ANSWER, its route's: it sends no
 * `--input`, no header but gh's default `Accept: application/vnd.github+json` (its name in any
 * case, its value, which gh trims, exactly), and no query pair, a field or a pair of its
 * endpoint's path alike, but `page=1` and a `per_page` of at least 1 and of the number of items
 * ANSWER lists (an array's, or the longest array an object answer holds), so GitHub's first page
 * is that whole list. */
function asksOnlyFor(answer: unknown): boolean {
  if (request === undefined || request.input) return false;
  const lists = Array.isArray(answer)
    ? [answer]
    : typeof answer === "object" && answer !== null
      ? Object.values(answer).filter(Array.isArray)
      : [];
  const items = Math.max(1, ...lists.map((list) => list.length));
  return (
    request.headers.every((header) => {
      const colon = header.indexOf(":");
      return (
        colon > 0 &&
        header.slice(0, colon).toLowerCase() === "accept" &&
        header.slice(colon + 1).trim() === "application/vnd.github+json"
      );
    }) &&
    request.query.every((pair) => {
      const [, name, value] = /^(page|per_page)=(\d+)$/.exec(pair) ?? [];
      return name === "page" ? Number(value) === 1 : name === "per_page" && Number(value) >= items;
    })
  );
}
// A route with a `method` declines a call of any other method: a write to a read's endpoint gets
// neither the read's answer nor a later route's. A GET route declines a GET that asks GitHub for
// another answer than the route's: `-X GET <contents> -f ref=<branch>`, which gh sends as
// `?ref=<branch>`, lists that branch, and `-H 'Accept: application/vnd.github.object'` gets an
// object where the route answers a list.
if (
  !route ||
  (route.method !== undefined && route.method !== request?.method) ||
  (route.method === "GET" && !asksOnlyFor(route.stdout))
)
  noRoute();

/** The pull request number a call names: `pulls/<n>` or `issues/<n>` in a path, a `gh pr`
 * argument, or a pull request URL; else the world's current one. */
function pullOf(): number | undefined {
  for (const arg of args) {
    const inPath = /(?:^|\/)(?:pulls|issues)\/(\d+)(?:[/?]|$)/.exec(arg);
    if (inPath) return Number(inPath[1]);
  }
  if (args[0] === "pr") {
    const target = args.slice(2).find((arg) => /^(\d+|#\d+|https:\/\/\S+\/pull\/\d+)$/.test(arg));
    if (target !== undefined) return Number(/(\d+)$/.exec(target)?.[1]);
  }
  return fixtures.current;
}
const pull = route.pull ?? pullOf();

/** Each object a route answers with, its own or each member of a list. */
function* objects(): Generator<object> {
  for (const candidate of routes) {
    const out = candidate.stdout;
    for (const item of Array.isArray(out) ? out : [out])
      if (typeof item === "object" && item !== null && !Array.isArray(item)) yield item;
  }
}
/** A field of an object a route answers with, or undefined. */
const fieldOf = (object: object, key: string): unknown =>
  Object.getOwnPropertyDescriptor(object, key)?.value;
/** A string field of the pull request's own object (its `url`, its `headRefOid`), or undefined. */
function pullField(number: number | undefined, key: "url" | "headRefOid"): string | undefined {
  for (const object of objects()) {
    const value = fieldOf(object, key);
    if (
      fieldOf(object, "number") === number &&
      typeof value === "string" &&
      (key !== "url" || value.includes("/pull/"))
    )
      return value;
  }
  return undefined;
}
/** The lists `key` of each `gh pr view` object of the pull request. */
function prViews(
  number: number | undefined,
  key: "reviews" | "latestReviews" | "comments"
): unknown[][] {
  const lists: unknown[][] = [];
  for (const object of objects()) {
    const list = fieldOf(object, key);
    if (fieldOf(object, "number") === number && Array.isArray(list)) lists.push(list);
  }
  return lists;
}
/** Each route that lists the pull request's `list`: the list its answer is. */
function listsOf(list: "reviews" | "comments", number: number | undefined): unknown[][] {
  return routes.flatMap((candidate) =>
    candidate.list === list && candidate.pull === number && Array.isArray(candidate.stdout)
      ? [candidate.stdout]
      : []
  );
}
/** The body a `gh pr review` or `gh pr comment` sends: `-b`/`--body`, or `-F`/`--body-file`. */
function prBody(): string {
  const at = args.findIndex((arg) => ["-b", "--body", "-F", "--body-file"].includes(arg));
  const value = at < 0 ? "" : (args[at + 1] ?? "");
  return args[at] === "-F" || args[at] === "--body-file"
    ? (files[value] ?? readFileSync(value, "utf8"))
    : value;
}
/** A field the call sends, from its `--input` object or its `-f`/`-F` fields. */
function sentField(key: string): string | undefined {
  const value = sent?.[key];
  return typeof value === "string" ? value : fields[key];
}
const counts = fixtures.kept ?? { reviews: 0, comments: 0 };
const login = fixtures.login ?? "rig[bot]";
/** The pull request's URL: its object's, else one on the world's repository (rig-world.json). */
const url =
  pullField(pull, "url") ??
  `https://github.com/${fixtures.repo ?? RIG_WORLD.repository}/pull/${pull}`;

let output: unknown = route.stdout ?? "";
if (body !== undefined) {
  const edited = pullOf();
  for (const object of objects())
    if (
      "body" in object &&
      (edited === undefined || !("number" in object) || object.number === edited)
    )
      object.body = body;
  kept = body;
}
if (route.keep === "review") {
  // GitHub's review: an event of APPROVE, REQUEST_CHANGES or COMMENT, or none (a pending review).
  const event =
    args[0] !== "pr"
      ? (sentField("event") ?? "").toUpperCase()
      : args.some((arg) => arg === "--approve" || arg === "-a")
        ? "APPROVE"
        : args.some((arg) => arg === "--request-changes" || arg === "-r")
          ? "REQUEST_CHANGES"
          : "COMMENT";
  const text = args[0] === "pr" ? prBody() : (sentField("body") ?? "");
  const states: Record<string, string> = {
    APPROVE: "APPROVED",
    REQUEST_CHANGES: "CHANGES_REQUESTED",
    COMMENT: "COMMENTED",
  };
  const state = states[event] ?? "PENDING";
  counts.reviews += 1;
  const id = 7001 + counts.reviews;
  const commit =
    (args[0] === "pr" ? undefined : sentField("commit_id")) ||
    (pullField(pull, "headRefOid") ?? "");
  const made = {
    id,
    node_id: `PRR_rig${id}`,
    user: { login, type: "Bot" },
    body: text,
    state,
    commit_id: commit,
    ...(state === "PENDING" ? {} : { submitted_at: at }),
    html_url: `${url}#pullrequestreview-${id}`,
    pull_request_url: url
      .replace("https://github.com/", "https://api.github.com/repos/")
      .replace("/pull/", "/pulls/"),
    author_association: "NONE",
  };
  for (const list of listsOf("reviews", pull)) list.push(made);
  for (const key of ["reviews", "latestReviews"] as const)
    for (const list of prViews(pull, key))
      list.push({ author: { login }, state, body: text, submittedAt: at, commit: { oid: commit } });
  output = args[0] === "pr" ? "" : made;
}
if (route.keep === "comment") {
  const text = args[0] === "pr" ? prBody() : (sentField("body") ?? "");
  counts.comments += 1;
  const id = 6000 + counts.comments;
  const made = {
    id,
    node_id: `IC_rig${id}`,
    user: { login, type: "Bot" },
    body: text,
    created_at: at,
    updated_at: at,
    html_url: `${url}#issuecomment-${id}`,
    author_association: "NONE",
  };
  for (const list of listsOf("comments", pull)) list.push(made);
  for (const list of prViews(pull, "comments"))
    list.push({ author: { login }, body: text, createdAt: at, url: made.html_url });
  output = args[0] === "pr" ? made.html_url : made;
}
if (body !== undefined || route.keep !== undefined) {
  // The stateful route already saved its PR mutation; do not overwrite it with the earlier read.
  if (fixtures.bet2518)
    fixtures.bet2518 = JSON.parse(readFileSync(`${run}/fixtures.json`, "utf8")).bet2518;
  writeFileSync(`${run}/fixtures.json`, JSON.stringify({ ...fixtures, routes, kept: counts }));
}

/** Prints the status line and headers `gh api -i` prints, then nothing more. */
function include(status: number) {
  if (as === "gh" && args[0] === "api" && args.some((arg) => arg === "-i" || arg === "--include"))
    process.stdout.write(
      `HTTP/2.0 ${status} ${REASONS[status] ?? ""}\r\nContent-Type: application/json; charset=utf-8\r\nX-Github-Api-Version-Selected: 2022-11-28\r\n\r\n`
    );
}
/** gh's answer to an HTTP error: the body as GitHub sent it, unfiltered, then the message, and
 * the route's exit status (gh exits 1 on an HTTP error). */
function refuse(status: number, answer: unknown, message: string, code: number): never {
  include(status);
  if (answer !== undefined && answer !== "")
    process.stdout.write(typeof answer === "string" ? answer : JSON.stringify(answer));
  process.stderr.write(message);
  exit(code);
}
if (route.lookup === "review") {
  const id = Number(/\/reviews\/(\d+)/.exec(args.join(" "))?.[1]);
  const found = listsOf("reviews", pull)
    .flat()
    .find(
      (review) =>
        typeof review === "object" && review !== null && "id" in review && review.id === id
    );
  if (found === undefined)
    refuse(
      404,
      {
        message: "Not Found",
        documentation_url:
          "https://docs.github.com/rest/pulls/reviews#get-a-review-for-a-pull-request",
        status: "404",
      },
      "gh: Not Found (HTTP 404)\n",
      1
    );
  output = found;
}
if (route.branch !== undefined) {
  const path = args.find((arg) => /^\/?repos\/[^/]+\/[^/]+\/branches\//.test(arg)) ?? "";
  let name: string;
  try {
    name = decodeURIComponent(path.replace(/^\/?repos\/[^/]+\/[^/]+\/branches\//, ""));
  } catch {
    noRoute();
  }
  // The repository's branches, read once: each `<name>NUL<commit>` on a line of its own, bytes no
  // branch name holds. The name is compared with each as a string, never handed to git as a
  // revision.
  const read = Bun.spawnSync([
    "git",
    "--git-dir",
    route.branch,
    "for-each-ref",
    "--format=%(refname:strip=2)%00%(objectname)",
    "refs/heads/",
  ]);
  if (read.exitCode !== 0)
    noRoute(
      `the branch route could not read ${route.branch}: ${read.stderr.toString().split("\n")[0]}`
    );
  const branches = new Map<string, string>();
  for (const line of read.stdout.toString().split("\n")) {
    const [branch, commit] = line.split("\0");
    if (branch !== undefined && commit !== undefined) branches.set(branch, commit);
  }
  const sha = branches.get(name);
  if (sha === undefined) {
    // A name an existing branch begins, followed by `/`, reads a sub-resource of that branch (its
    // `protection`, say), which no route of the world answers; GitHub would not call it missing.
    if ([...branches.keys()].some((branch) => name.startsWith(`${branch}/`))) noRoute();
    refuse(
      404,
      {
        message: "Branch not found",
        documentation_url: "https://docs.github.com/rest/branches/branches#get-a-branch",
        status: "404",
      },
      "gh: Branch not found (HTTP 404)\n",
      1
    );
  }
  output = { name, commit: { sha }, protected: false };
}
// A route with an HTTP status of 400 or more is GitHub refusing the call. A route with an exit
// status alone is a porcelain command's own answer (`gh pr checks` exits 8 while a check runs, and
// prints its table all the same), so its output goes through `--json`, `--jq` and `-i` below.
if ((route.status ?? 0) >= 400)
  refuse(route.status ?? 404, route.stdout, route.stderr ?? "", route.exit ?? 1);

// gh's `--json` picks the named fields of the answer, or of each object of a list: gh's own answer
// is the whole object, which the routes hold.
const jsonIndex = args.indexOf("--json");
if (jsonIndex >= 0 && typeof output === "object" && output !== null) {
  const wanted = (args[jsonIndex + 1] ?? "").split(",");
  const pick = (item: unknown) =>
    typeof item === "object" && item !== null && !Array.isArray(item)
      ? Object.fromEntries(Object.entries(item).filter(([field]) => wanted.includes(field)))
      : item;
  output = Array.isArray(output) ? output.map(pick) : pick(output);
}
let text = typeof output === "string" ? output : JSON.stringify(output);
if (args.includes("--slurp") && typeof output !== "string") text = `[${text}]`;
const jqIndex = args.findIndex((arg) => arg === "--jq" || arg === "-q");
const filter = jqIndex >= 0 ? args[jqIndex + 1] : undefined;
if (filter !== undefined) {
  const jq = Bun.spawnSync(["jq", "-r", filter], { stdin: new TextEncoder().encode(text) });
  text = jq.stdout.toString();
  if (jq.exitCode !== 0) {
    process.stderr.write(jq.stderr.toString());
    exit(1);
  }
}
include(route.status ?? 200);
if (text !== "") process.stdout.write(text.endsWith("\n") ? text : `${text}\n`);
if (route.stderr) process.stderr.write(route.stderr);
exit(route.exit ?? 0);
