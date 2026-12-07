// Session attribution for jj commits, shared by the harness plugins.
//
// At root bootstrap the extension exports JJ_CONFIG = <user config chain> +
// a generated overlay that sets three jj templates, so every jj commit made
// from the root session — and from every phase worker, since workers are
// subagents sharing the root process environment — automatically carries the
// pair: an `Omp-Session: <root-session-id>` line, then a `Legion-Role: <role>`
// line. The role is `LEGION_ROLE` when it names a role (`isTrailerRole`), and
// a pane without one gets the session line alone. `templates.commit_trailers`
// gives the pair to `jj commit`, `jj describe` and `jj split`. `jj revert` and
// `jj duplicate` write their descriptions from `templates.revert_description`
// and `templates.duplicate_description` and read no trailer template, so the
// overlay sets those two to jj's own text with the pair added. A duplicate
// takes the pair only where the commit it copies is Legion's: one holding a
// `Legion-Role` line, or one whose author is the pane's own identity,
// `JJ_EMAIL`. A duplicate of anyone else's commit, such as a contributor's
// pull request commit or a person's commit that carries the session line
// alone, keeps its source's description as it is: before each push
// `legion jj` gives a commit the author of the role its first `Legion-Role`
// line names (packages/daemon/cmd/legion/jj.go), so a line added there would
// push that person's work as the role's. Attribution rides the commit itself;
// no worker compliance and no host-specific jj config needed.
//
// JJ_CONFIG replaces jj's default config lookup, so an existing JJ_CONFIG (or
// jj's own `config path --user` output, chained in printed order) must come
// first; the overlay layers last and wins for its three keys. Attribution
// must degrade to *no* trailer, never a *wrong* one: stale attribution
// overlays already present in the inherited chain (this extension's or the
// dotfiles session-env extension's — both use the omp-attribution-*.toml
// filename grammar) are stripped before the current overlay is appended, and
// the overlay is written atomically. Failure to resolve jj or write the
// overlay is non-fatal and must never block root bootstrap, so the jj call is
// bounded: a jj that never answers (a PATH wrapper that loops) degrades to no
// trailer instead of holding the rest of the claim's boot, the Envoy role
// claim and `claims/ready`, which run after it.
//
// For a pane whose issue sits on a repository the deployment names, the
// overlay's `commit_trailers` carries one more line, `Dispatch: <KEY>`, so a
// squash landing message carries the issue key. That line rides a
// `[[--scope]]` table whose `--when.repositories` names the jj repository of
// the pane's own workspace, the clone's `.jj/repo`, and the unscoped
// `[templates]` table keeps the pair alone: a commit the pane's shell makes in
// any other jj repository carries the pair and no issue key, so a clone of a
// public repository never carries this deployment's issue key.
//
// The scope names the repository, not the workspace, because every working
// copy of an issue is a jj workspace of one clone: the issue's own, which
// `LEGION_WORKSPACE` names, and, from the release that adopts a task's branch
// on, each task's beside it. A workspace's `.jj/repo` names the clone's
// (`resolvedRepository`), so a commit in any of them carries the issue key,
// and a commit in a repository a role creates inside one of them, which has a
// `.jj/repo` of its own, does not.
//
// What that clone holds is the runtime's. In a Kubernetes issue pod it is the
// pod's own, so its workspaces are the issue's working copies alone. Under
// tmux it is the one clone of the repository on the host, and every issue's
// working copy of that repository is a workspace of it, so a commit the pane
// makes in another issue's working copy of that repository carries this
// pane's key too. No scope can be narrower there: the writer knows only
// `LEGION_WORKSPACE`, the tasks' working copies, from that release on, are
// made after the overlay, and jj matches `--when.workspaces` as a path
// prefix, while a task's working copy sits beside the issue's under a name of
// its own, as every other issue's working copy does.
//
// The scoped table repeats the pair before the issue line, because a scoped
// `templates.commit_trailers` replaces the key rather than adding to it: a
// scope carrying the issue line alone would drop the pair from every commit
// it stamps. The scope sets no other template, so inside it `jj revert` and
// `jj duplicate` use the unscoped two, which never write the issue key.
//
// jj matches the scope against the real path of the repository it loaded,
// as a path prefix on whole path components, so the path written must be the
// real, absolute one. A repository path the writer cannot contain — one
// holding a character a TOML basic string cannot carry raw — and a workspace
// with no repository that resolves both leave the pair alone, rather than a
// scope jj refuses: a scope jj cannot parse breaks every `jj` command in the
// pane, which is far worse than a missing trailer.
import { readFileSync, realpathSync, statSync } from "node:fs";
import { mkdir, rename, writeFile } from "node:fs/promises";
import path from "node:path";
import { isStepRole } from "@legion/contracts";
import { SESSION_ID_PATH_SEGMENT } from "@legion/envoy-client/dispatch-session-directory";
import { killGroup } from "@legion/envoy-client/process-group";

const UUID = "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}";
/** The bound on `jj config path --user`, which reads no repository and answers in milliseconds:
 * well inside the 30 s Oh My Pi gives the session_start handler that awaits it. */
export const JJ_CONFIG_PATH_TIMEOUT_MS = 10_000;
const TOP_LEVEL_TRANSCRIPT = new RegExp(`^\\d{4}-\\d{2}-\\d{2}T[\\d-]+Z_(${UUID})\\.jsonl$`);
const ATTRIBUTION_OVERLAY = /^omp-attribution-.*\.toml$/;
/** The whole value of an issue key, as the gated base branch's rule accepts one: a project part of
 * two to ten characters, then the number. Not `DISPATCH_KEY_PATTERN`
 * (`@legion/contracts/legion-roles`), which caps nothing and so accepts a key that rule refuses.
 * The match is containment as much as correctness: the value is interpolated into a jj template
 * inside a TOML literal, so a quote, a backslash or a newline would write a template jj cannot
 * parse and break every `jj describe` in the pane. */
const ISSUE_KEY = /^[A-Z][A-Z0-9]{1,9}-[0-9]+$/;
/** A `JJ_EMAIL` the duplicate template may compare a source's author with: a local part holding no
 * `@`, an `@`, then the rest, with no whitespace, control character, double or single quote, or
 * backslash anywhere. The match is containment, as the issue key's is: the value is interpolated
 * into a jj string inside a TOML `'''` literal, where a `"` or a `\` would end or escape the jj
 * string, and a `'` or a control character could end the literal or make it one TOML refuses. The
 * local part refuses `@` so that the match is linear: with `@` in both classes, a value such as
 * `!@!@!@…` that fails at its end is tried at each of its `@`s (CodeQL's
 * `js/polynomial-redos`). */
const PANE_EMAIL = /^[^\s\p{Cc}"'\\@]+@[^\s\p{Cc}"'\\]+$/u;
/** The first code point a TOML basic string carries raw, and the one it cannot: every control
 * character below the space, and the DEL. */
const FIRST_RAW_CODE = 0x20;
const DEL_CODE = 0x7f;
/** `LEGION_ROLE` in the controller's process (`legion controller start`): it is no `LegionRole`,
 * and a commit the controller makes names it all the same. */
const CONTROLLER_ROLE = "controller";
/** jj's default `templates.revert_description` (`jj config list --include-defaults templates`,
 * verified against jj 0.46.0-sami), one argument of its `concat` per entry, copied as jj writes
 * them. jj writes a revert's description from this template alone and adds no `commit_trailers`
 * to it, so the overlay's revert template is these parts, then a blank line and the pair. */
const JJ_REVERT_PARTS = [
  `'Revert "' ++ description.first_line() ++ '"' ++ "\\n"`,
  `"\\n"`,
  `"This reverts commit " ++ commit_id ++ ".\\n"`,
];
/** The duplicate template's test for a source holding a `Legion-Role` line. Such a source is a
 * role's commit whatever the line's value, so a pane with no role, or with another role, must
 * still treat it as Legion's, and the test reads the key alone. An `Omp-Session` line alone does
 * not make a source Legion's: a person's own panes write that line alone too. */
const HOLDS_ROLE_LINE = `trailers.any(|t| t.key() == "Legion-Role")`;

/** A trailer the overlay writes: its key, then a value the writer checked. */
type Trailer = readonly [key: string, value: string];

export function sessionIdFromTranscript(sessionFile: string): string | undefined {
  return TOP_LEVEL_TRANSCRIPT.exec(path.basename(sessionFile))?.[1];
}

/** The real, absolute path of `workspace` — what `jj root` prints in the pane, and where
 * `resolvedRepository` reads the workspace's `.jj/repo` — or undefined for an empty, unset or
 * unresolvable one. A relative path and a path that does not exist match no scope and say
 * nothing, so neither may ever reach the overlay. */
export function resolvedWorkspace(workspace: string | undefined): string | undefined {
  if (!workspace) return undefined;
  try {
    return realpathSync(workspace);
  } catch {
    return undefined;
  }
}

/** The real, absolute path of the jj repository of `workspace` — the store every jj workspace of
 * one clone shares, and so what jj matches a `--when.repositories` scope against — or undefined
 * where there is none. A workspace's `.jj/repo` is that directory in the clone's own workspace,
 * and in each workspace `jj workspace add` made a file naming it, relative to that `.jj`. */
export function resolvedRepository(workspace: string | undefined): string | undefined {
  const root = resolvedWorkspace(workspace);
  if (root === undefined) return undefined;
  const store = path.join(root, ".jj", "repo");
  try {
    const named = statSync(store).isDirectory() ? store : readFileSync(store, "utf8").trim();
    return named === "" ? undefined : realpathSync(path.resolve(path.join(root, ".jj"), named));
  } catch {
    return undefined;
  }
}

/** `value` as a TOML basic string, quotes included, or undefined when it holds a character such a
 * string cannot carry raw and no escape of ours should guess at: a scope jj cannot parse would
 * break every `jj` command in the pane, so the caller writes no scope and the pair alone. */
function tomlBasicString(value: string): string | undefined {
  for (let at = 0; at < value.length; at += 1) {
    const code = value.charCodeAt(at);
    if (code < FIRST_RAW_CODE || code === DEL_CODE) return undefined;
  }
  return `"${value.replaceAll("\\", "\\\\").replaceAll('"', '\\"')}"`;
}

/** Whether `role` may reach the overlay's `Legion-Role:` line: a role of the step grammar
 * (`isStepRole`: one of Legion's six or a role of the deployment) or the controller's. The match
 * is containment as much as correctness, as the issue key's is: the value is interpolated into a
 * jj template inside a TOML literal, and the grammar holds no quote, backslash or newline. */
function isTrailerRole(role: string | undefined): role is string {
  return role !== undefined && (isStepRole(role) || role === CONTROLLER_ROLE);
}

/** Whether `email` may reach the duplicate template's author test: a `PANE_EMAIL`, which holds
 * nothing that could end the jj string or the TOML literal the value is interpolated into. */
function isPaneEmail(email: string | undefined): email is string {
  return email !== undefined && PANE_EMAIL.test(email);
}

/** `templates.commit_trailers` giving `trailers`, one line each in order. The `\n` between them is
 * the two characters jj's template language reads as a newline, inside a TOML literal. */
function commitTrailers(trailers: readonly Trailer[]): string {
  return `commit_trailers = '"${trailers.map(([key, value]) => `${key}: ${value}`).join("\\n")}"'\n`;
}

/** The unscoped `[templates]` table: the three templates that give `pair` to `jj commit`,
 * `jj describe`, `jj split` and `jj revert`, and to a `jj duplicate` of a source that holds a
 * `Legion-Role` trailer (`HOLDS_ROLE_LINE`) or, given `email`, whose author's email is `email`.
 * The two multi-line templates are TOML `'''` literals, because jj's own revert text holds `'`. */
function templatesTable(pair: readonly Trailer[], email: string | undefined): string {
  const revert = [
    ...JJ_REVERT_PARTS,
    `"\\n"`,
    ...pair.map(([key, value]) => `"${key}: ${value}\\n"`),
  ];
  // A duplicate of a commit of Legion's keeps the description of its source and adds each line of
  // the pair that no trailer of the source holds with the same key and value. A description with
  // no trailer holds no line of the pair, so it takes a blank line before them. An empty
  // description stays empty.
  const legionSource =
    email === undefined ? HOLDS_ROLE_LINE : `(${HOLDS_ROLE_LINE} || author.email() == "${email}")`;
  const missing = pair.map(([key, value]) => {
    const held = `trailers.any(|t| t.key() == "${key}" && t.value() == "${value}")`;
    return `    if(!${held}, "${key}: ${value}\\n"),\n`;
  });
  return (
    "[templates]\n" +
    commitTrailers(pair) +
    `revert_description = '''\nconcat(\n${revert.map((part) => `  ${part},\n`).join("")})\n'''\n` +
    `duplicate_description = '''\nconcat(\n  description,\n  if(description && ${legionSource}, concat(\n` +
    `    if(!trailers, "\\n"),\n${missing.join("")}  )),\n)\n'''\n`
  );
}

/** The `[[--scope]]` table that gives `pair`, then `Dispatch: <issueKey>`, to the commits of each
 * workspace of `repository` alone, or "" when the key's whole value is no key or there is no
 * repository a TOML basic string can carry. A scoped `templates.commit_trailers` replaces the
 * unscoped one, so it repeats the pair. */
function scopeTable(
  pair: readonly Trailer[],
  issueKey: string | undefined,
  repository: string | undefined
): string {
  if (issueKey === undefined || !ISSUE_KEY.test(issueKey) || !repository) return "";
  const scopedTo = tomlBasicString(repository);
  if (scopedTo === undefined) return "";
  return (
    `\n[[--scope]]\n--when.repositories = [${scopedTo}]\n[--scope.templates]\n` +
    commitTrailers([...pair, ["Dispatch", issueKey]])
  );
}

function withoutOverlays(chain: string): string {
  return chain
    .split(":")
    .filter((entry) => entry && !ATTRIBUTION_OVERLAY.test(path.basename(entry)))
    .join(":");
}

/**
 * The user config chain `jj config path --user` prints, joined with `:`, or undefined when jj
 * gives no answer within `timeoutMs`, fails or prints nothing. jj runs in a group of its own,
 * which is killed once its leader exits or the wait ends, so no helper it forked outlives the
 * call. `giveUp` ends the wait at once, as `timeoutMs` passing does: a test drives it once the
 * fact it waits for holds, where a bound of its own would race the wrapper it runs.
 */
export async function userConfigChain(
  timeoutMs = JJ_CONFIG_PATH_TIMEOUT_MS,
  env: NodeJS.ProcessEnv = process.env,
  giveUp?: AbortSignal
): Promise<string | undefined> {
  try {
    const child = Bun.spawn(["jj", "config", "path", "--user"], {
      detached: true,
      env,
      stdin: "ignore",
      stdout: "pipe",
      stderr: "pipe",
    });
    // Every descendant belongs to this call's group. Kill it as soon as the leader exits, before
    // either its output can answer successfully or a non-zero exit can answer unsuccessfully.
    const exited = child.exited.finally(() => killGroup(child.pid));
    // Include both streams in the deadline: a wrapper can fork a helper that inherits them after
    // its leader exits, and attribution must never wait for that helper.
    const completed = Promise.all([
      exited,
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
    ]);
    const stdout = await new Promise<string | undefined>((resolve) => {
      const stop = () => {
        clearTimeout(timer);
        killGroup(child.pid);
        resolve(undefined);
      };
      const timer = setTimeout(stop, timeoutMs);
      if (giveUp?.aborted) stop();
      giveUp?.addEventListener("abort", stop, { once: true });
      void completed.then(
        ([code, output]) => {
          clearTimeout(timer);
          giveUp?.removeEventListener("abort", stop);
          resolve(code === 0 ? output : undefined);
        },
        () => {
          clearTimeout(timer);
          giveUp?.removeEventListener("abort", stop);
          resolve(undefined);
        }
      );
    });
    if (stdout === undefined) return undefined;
    const paths = stdout.split("\n").filter(Boolean);
    return paths.length > 0 ? paths.join(":") : undefined;
  } catch {
    return undefined;
  }
}

/** What a pane adds to its overlay beyond the session line. Leave out a field that has no value,
 * and do not set it to undefined: claude-envoy type-checks this file under
 * `exactOptionalPropertyTypes`, which refuses undefined in an optional field. */
export interface PaneAttribution {
  /** The issue key for the `Dispatch:` line. */
  readonly issueKey?: string;
  /** The real, absolute path of the jj repository of the pane's workspace
   * (`resolvedRepository`): each workspace of it gets the `Dispatch:` line. */
  readonly repository?: string;
  /** The pane's role, for the `Legion-Role:` line. */
  readonly role?: string;
  /** The pane's own identity, its `JJ_EMAIL`, for the duplicate template's author test. */
  readonly email?: string;
}

/** Writes the overlay for `sessionId` under `stateDir` and returns the chain it exported into
 * `env.JJ_CONFIG`, or undefined when it exported none: a session id that is not one
 * (`SESSION_ID_PATH_SEGMENT`: the id reaches both the TOML literal and the overlay's file name,
 * so an id that is not one passes nothing on), no base chain to layer over, or a failed write —
 * which still degrades `env.JJ_CONFIG` to the base, since no overlay is active.
 * `options.role` adds the `Legion-Role:` line after the session line, only when it names a role a
 * commit may carry (`isTrailerRole`). `options.issueKey` and `options.repository` add the
 * `Dispatch:` line, scoped to the workspaces of that repository, only when the key's whole value
 * is a key and the path is one a TOML basic string can carry; `options.repository` is the resolved
 * path (`resolvedRepository`), which is what jj matches a scope against. `options.email` adds the
 * duplicate template's author test (`templatesTable`), only when it is a `PANE_EMAIL`. */
export async function exportJjSessionAttribution(
  sessionId: string,
  stateDir: string,
  options: PaneAttribution & {
    env?: NodeJS.ProcessEnv;
    resolveBase?: () => Promise<string | undefined>;
  } = {}
): Promise<string | undefined> {
  const {
    issueKey,
    repository,
    role,
    email,
    env = process.env,
    resolveBase = userConfigChain,
  } = options;
  // The id reaches both a TOML literal and a file name here: a single quote would end the literal
  // and break every `jj` command in the pane, and a `/` would move the overlay out of the state
  // directory. Oh My Pi's id is the transcript's UUID; Claude Code's is whatever its hook input
  // carries, which its schema caps at nothing.
  if (!SESSION_ID_PATH_SEGMENT.test(sessionId)) return undefined;
  const overlay = path.join(stateDir, `omp-attribution-${sessionId}.toml`);
  // Bracket access, not a dot: claude-envoy type-checks this source under
  // noPropertyAccessFromIndexSignature, which refuses a dot on an index signature.
  // biome-ignore-start lint/complexity/useLiteralKeys: claude-envoy's tsconfig refuses dot access
  const active = env["JJ_CONFIG"];
  // Already active — never rewrite a live layer; the caller still learns the live chain.
  if (active?.split(":").includes(overlay)) return active;
  const base = (active ? withoutOverlays(active) : "") || (await resolveBase());
  if (!base) return undefined;
  // The session line, then the role line: a caller's role and email are checked again here, as the
  // key is, because each value reaches a jj template inside a TOML literal.
  const pair: Trailer[] = [["Omp-Session", sessionId]];
  if (isTrailerRole(role)) pair.push(["Legion-Role", role]);
  const contents =
    templatesTable(pair, isPaneEmail(email) ? email : undefined) +
    scopeTable(pair, issueKey, repository);
  try {
    await mkdir(stateDir, { recursive: true });
    const tmp = `${overlay}.${process.pid}.tmp`;
    await writeFile(tmp, contents);
    await rename(tmp, overlay);
    const chain = `${base}:${overlay}`;
    env["JJ_CONFIG"] = chain;
    return chain;
  } catch {
    env["JJ_CONFIG"] = base; // degrade to no trailer, never a stale one
    return undefined;
  }
  // biome-ignore-end lint/complexity/useLiteralKeys: see above
}

/** The writer's `issueKey`, `repository`, `role` and `email` for a Legion pane, from the variables
 * of the pane's environment that give them: the rules both harnesses' callers follow, in one
 * place.
 *
 * The key is `LEGION_ISSUE_TRAILER` alone, never `LEGION_ISSUE`: a pane works an issue of this
 * deployment's own Dispatch project, and only the daemon knows whether its repository is one the
 * deployment names, so a key reaches a commit only when the daemon put it in this variable
 * (dispatch://INFRA-472). Absent or empty is no key, and the overlay carries the pair alone.
 *
 * The repository is that of `LEGION_WORKSPACE` (`resolvedRepository`), the clone every working
 * copy of the issue is a workspace of, since jj matches the scope against the real path of the
 * repository it loaded: a caller that passed the raw variable would write a scope that silently
 * matches nothing. Without one the overlay carries the pair alone too — the issue key belongs to
 * the issue's own clone, not to whatever else the pane's shell commits in.
 *
 * The role is `LEGION_ROLE`, only when it names a role a commit may carry (`isTrailerRole`: a
 * role of the step grammar, or the controller's). Any other value is no role, and the pair is the
 * session line alone. This is the one place that reads the role for the overlay.
 *
 * The email is `JJ_EMAIL`, the identity jj stamps on the pane's commits (the daemon sets it in
 * every pane), only when it is a `PANE_EMAIL`. Any other value is no email, and the duplicate
 * template has no author test. */
export function paneAttributionOptions(env: NodeJS.ProcessEnv): PaneAttribution {
  // biome-ignore-start lint/complexity/useLiteralKeys: claude-envoy's tsconfig refuses dot access
  const issueKey = env["LEGION_ISSUE_TRAILER"];
  const repository = resolvedRepository(env["LEGION_WORKSPACE"]);
  const role = env["LEGION_ROLE"];
  const email = env["JJ_EMAIL"];
  // biome-ignore-end lint/complexity/useLiteralKeys: see above
  return {
    ...(issueKey ? { issueKey } : {}),
    ...(repository ? { repository } : {}),
    ...(isTrailerRole(role) ? { role } : {}),
    ...(isPaneEmail(email) ? { email } : {}),
  };
}
