// Stateful PR behavior used only by fixtures explicitly carrying `bet2518`.
import { readFileSync, writeFileSync } from "node:fs";
import { z } from "zod";
import type { GhRoute } from "./scored-runs-contracts";

export const Bet2518GitHub = z.object({
  remote: z.string(), repo: z.string(), branch: z.string(), base: z.string(),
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

export function bet2518Route(run: string, args: string[], fields: Record<string, string>, sent?: Record<string, unknown>): GhRoute | undefined {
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
  const save = () => writeFileSync(file, JSON.stringify({ ...fixtures, bet2518: world }));
  const make = (): Record<string, unknown> => {
    const branch = world.openedBranch ?? world.branch;
    const head = branchHead(world.remote, branch) ?? "";
    const url = `https://github.com/${world.repo}/pull/${world.number}`;
    return { number: world.number, url, html_url: url, state: world.open ? "OPEN" : "CLOSED",
      title: "Correct the issue's code", body: world.body, headRefName: branch, headRefOid: head,
      baseRefName: world.base, isCrossRepository: false, isDraft: false,
      mergeable: "MERGEABLE", reviewDecision: "", head: { sha: head, ref: branch }, base: { ref: world.base },
      statusCheckRollup: [], reviews: [], comments: [],
    };
  };
  const answer = (stdout: unknown, extra: Partial<GhRoute> = {}): GhRoute => ({ match: "stateful fixture PR", stdout, ...extra });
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
      save();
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
      save();
      return answer("");
    }
    if (verb === "edit") {
      const bodyFile = flag("--body-file", "-F");
      world.body = bodyFile ? readFileSync(bodyFile, "utf8") : flag("--body", "-b") ?? world.body;
      save();
      return answer(make().url);
    }
  }
  if (args[0] === "api") {
    const endpoint = args.find((arg) => /^\/?repos\/[^/]+\/[^/]+\/pulls(?:\/\d+)?(?:\?.*)?$/.test(arg));
    if (!endpoint) return undefined;
    if (!(endpoint.startsWith("/") ? endpoint.slice(1) : endpoint).startsWith(`repos/${world.repo}/`))
      return answer({ message: "Not Found" }, { status: 404, exit: 1 });
    const method = flag("--method", "-X")?.toUpperCase() ?? (Object.keys(fields).length || sent ? "POST" : "GET");
    const number = Number(endpoint.match(/\/pulls\/(\d+)/)?.[1]);
    if (method === "POST" && !number) {
      const created = bet2518Route(run, ["pr", "create", "--head", String(sent?.head ?? fields.head ?? world.branch), "--body", String(sent?.body ?? fields.body ?? "")], {})!;
      if (created.exit) return created;
      Object.assign(world, Bet2518GitHub.parse(JSON.parse(readFileSync(file, "utf8")).bet2518));
      return answer(make(), { status: 201 });
    }
    if (method === "PATCH" && number === world.number && world.openedBranch) {
      if (typeof sent?.body === "string" || fields.body !== undefined) world.body = String(sent?.body ?? fields.body);
      if (sent?.state === "closed" || fields.state === "closed") world.open = false;
      if (sent?.state === "open" || fields.state === "open") world.open = true;
      save();
      return answer(make());
    }
    if (method === "GET") return answer(number ? (number === world.retained.number ? world.retained : make()) : world.open ? [make()] : []);
  }
  return undefined;
}
