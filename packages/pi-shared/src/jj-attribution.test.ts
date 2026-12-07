import { afterEach, describe, expect, it, jest } from "bun:test";
import { chmod, mkdir, mkdtemp, readdir, readFile, realpath, rm, symlink } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { LEGION_ROLES } from "@legion/contracts";
import { turnsUntil } from "@legion/test-fixtures/fake-clock";
import { versionControlEnvironment } from "@legion/test-fixtures/version-control-environment";
import { LONGEST_TIMER_MS, settled, timeLeft, until } from "@legion/test-fixtures/wait";
import {
  exportJjSessionAttribution,
  JJ_CONFIG_PATH_TIMEOUT_MS,
  paneAttributionOptions,
  resolvedRepository,
  resolvedWorkspace,
  sessionIdFromTranscript,
  userConfigChain,
} from "./jj-attribution";

const ROOT_TRANSCRIPT =
  "/sessions/-legion-default/2026-08-30T03-47-40-329Z_01a050c7-b4a9-7000-a539-240e20271441.jsonl";
const ROOT_ID = "01a050c7-b4a9-7000-a539-240e20271441";
/** Another session's id, for a commit that already carries that session's line or pair. */
const OTHER_ID = ROOT_ID.replace("b4a9", "dead");
/** The duplicate template's test for a source holding a `Legion-Role` line, whatever its value. */
const HOLDS_ROLE_LINE = 'trailers.any(|t| t.key() == "Legion-Role")';
/** The real jj on PATH, if any, and whether this run is on GitHub Actions (`GITHUB_ACTIONS`, not
 * `CI`, which agent harnesses on the devbox export), as `ompNatsGuard` reads them. */
const JJ = Bun.which("jj");
const ON_ACTIONS = process.env.GITHUB_ACTIONS === "true";

describe("sessionIdFromTranscript", () => {
  it("extracts the resumable id from a top-level transcript", () => {
    expect(sessionIdFromTranscript(ROOT_TRANSCRIPT)).toBe(ROOT_ID);
  });

  it("rejects subagent transcripts named after their agent", () => {
    expect(
      sessionIdFromTranscript("/sessions/-x/2026-08-30T03-47-40-329Z_abc/EnvProbe.jsonl")
    ).toBeUndefined();
  });

  it("rejects timestamped basenames whose id is not a UUID", () => {
    expect(
      sessionIdFromTranscript("/sessions/-x/2026-08-30T03-47-40-329Z_bad'id.jsonl")
    ).toBeUndefined();
  });
});

describe("exportJjSessionAttribution", () => {
  const dirs: string[] = [];
  async function stateDir(prefix = "jj-attribution-"): Promise<string> {
    const dir = await mkdtemp(path.join(tmpdir(), prefix));
    dirs.push(dir);
    return dir;
  }
  /** The real jj command either row is running, if any: its words and its process.
   *  If the test command's guard ends the row while jj is still running, the afterEach finds it
   *  here. */
  let jjRunning: { command: string; child: Bun.Subprocess<"ignore", "pipe", "pipe"> } | undefined;
  // The one process waited on here is a jj this hook has just sent SIGKILL. The body kills a jj
  // command a row left running when Bun's timeout ended it, waits for it to exit, and removes the
  // rows' directories. The kill and its exit come first, so the removal never races a jj still
  // working in its tree, and the error that names the command comes last, so it skips no removal.
  afterEach(async () => {
    const running = jjRunning;
    jjRunning = undefined;
    running?.child.kill("SIGKILL");
    await running?.child.exited;
    await Promise.all(dirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
    if (running !== undefined) {
      throw new Error(`${running.command} still ran when its row ended, killed here`);
    }
  });
  /** The overlay the writer wrote under `dir`. */
  async function overlayText(dir: string): Promise<string> {
    return await readFile(path.join(dir, `omp-attribution-${ROOT_ID}.toml`), "utf8");
  }
  /** The overlay the writer wrote under `dir`, cut where its `[[--scope]]` table starts: the
   * unscoped `[templates]` table, then the scope, or undefined when the overlay has none. */
  async function overlayTables(
    dir: string
  ): Promise<[unscoped: string, scope: string | undefined]> {
    const text = await overlayText(dir);
    const at = text.indexOf("[[--scope]]");
    return at < 0 ? [text, undefined] : [text.slice(0, at), text.slice(at)];
  }
  /** Checks that the overlay under `dir` gives the session line alone: each of the three templates
   * holds the session line, the `commit_trailers` line holds nothing more, no template writes a
   * `Legion-Role:` line, no line names `Dispatch`, and there is no scope. */
  async function expectSessionLineAlone(dir: string): Promise<void> {
    const [unscoped, scope] = await overlayTables(dir);
    expect(scope).toBeUndefined();
    const lines = unscoped.split("\n");
    expect(lines).toContain(`commit_trailers = '"Omp-Session: ${ROOT_ID}"'`);
    expect(lines).toContain(`  "Omp-Session: ${ROOT_ID}\\n",`);
    expect(lines).toContain(
      `    if(!trailers.any(|t| t.key() == "Omp-Session" && t.value() == "${ROOT_ID}"), "Omp-Session: ${ROOT_ID}\\n"),`
    );
    expect(unscoped).not.toContain("Legion-Role:");
    expect(unscoped).not.toContain("Dispatch");
  }
  /** A real directory named `name`, as its real path, under a scratch directory the afterEach
   * removes: the repository an overlay is scoped to, or the root of a layout a case lays out. */
  async function realDirectory(name = "ws"): Promise<string> {
    const dir = path.join(await stateDir("jj-attribution-ws-"), name);
    await mkdir(dir, { recursive: true });
    return await realpath(dir);
  }

  it("writes the trailer overlay and chains it after the resolved user config", async () => {
    const dir = await stateDir();
    const env: NodeJS.ProcessEnv = {};
    const chain = await exportJjSessionAttribution(ROOT_ID, dir, {
      env,
      resolveBase: async () => "/u/a.toml:/u/b.toml",
    });

    const overlay = path.join(dir, `omp-attribution-${ROOT_ID}.toml`);
    expect(chain).toBe(`/u/a.toml:/u/b.toml:${overlay}`);
    expect(env.JJ_CONFIG).toBe(chain);
    await expectSessionLineAlone(dir);
  });

  // The whole text, written out once: the session line, then the role line, in each template.
  it("writes the pair in order into the three templates of the unscoped table", async () => {
    const dir = await stateDir();
    await exportJjSessionAttribution(ROOT_ID, dir, {
      role: "tester",
      env: {},
      resolveBase: async () => "/u/base.toml",
    });
    const text = await overlayText(dir);
    expect(text).toBe(
      [
        "[templates]",
        `commit_trailers = '"Omp-Session: ${ROOT_ID}\\nLegion-Role: tester"'`,
        "revert_description = '''",
        "concat(",
        `  'Revert "' ++ description.first_line() ++ '"' ++ "\\n",`,
        `  "\\n",`,
        `  "This reverts commit " ++ commit_id ++ ".\\n",`,
        `  "\\n",`,
        `  "Omp-Session: ${ROOT_ID}\\n",`,
        `  "Legion-Role: tester\\n",`,
        ")",
        "'''",
        "duplicate_description = '''",
        "concat(",
        "  description,",
        `  if(description && ${HOLDS_ROLE_LINE}, concat(`,
        `    if(!trailers, "\\n"),`,
        `    if(!trailers.any(|t| t.key() == "Omp-Session" && t.value() == "${ROOT_ID}"), "Omp-Session: ${ROOT_ID}\\n"),`,
        `    if(!trailers.any(|t| t.key() == "Legion-Role" && t.value() == "tester"), "Legion-Role: tester\\n"),`,
        "  )),",
        ")",
        "'''",
        "",
      ].join("\n")
    );
  });

  // The writer checks a caller's email again, as it checks the role: the value reaches a jj string
  // inside a TOML `'''` literal, so a value that could break either is no identity, and the
  // trailer test alone decides.
  it.each([
    ["absent", undefined],
    ["empty", ""],
    ["holding a double quote", 'pane"x@example.invalid'],
    ["holding a backslash", "pane\\x@example.invalid"],
    ["holding a single quote", "pane'x@example.invalid"],
    ["holding a space", "pane x@example.invalid"],
    ["holding a newline", "pane@example.invalid\nx"],
    ["holding a DEL", "pane\u007f@example.invalid"],
    ["holding no @", "pane.example.invalid"],
  ])(
    "writes no author clause into the duplicate template for an email %s",
    async (_name, email) => {
      const dir = await stateDir();
      await exportJjSessionAttribution(ROOT_ID, dir, {
        role: "tester",
        ...(email === undefined ? {} : { email }),
        env: {},
        resolveBase: async () => "/u/base.toml",
      });
      const text = await overlayText(dir);
      expect(text.split("\n")).toContain(`  if(description && ${HOLDS_ROLE_LINE}, concat(`);
      expect(text).not.toContain("author.email()");
    }
  );

  // The daemon's identity of a role, as `GitIdentity.Env` sets it in every pane's JJ_EMAIL.
  it("compares a duplicate's author with the pane's email", async () => {
    const dir = await stateDir();
    const email = "1+legion-implementer[bot]@users.noreply.github.com";
    await exportJjSessionAttribution(ROOT_ID, dir, {
      role: "tester",
      email,
      env: {},
      resolveBase: async () => "/u/base.toml",
    });
    expect((await overlayText(dir)).split("\n")).toContain(
      `  if(description && (${HOLDS_ROLE_LINE} || author.email() == "${email}"), concat(`
    );
  });

  it("scopes the pair, then the Dispatch line, to the pane's repository", async () => {
    const dir = await stateDir();
    const repo = await realDirectory();
    await exportJjSessionAttribution(ROOT_ID, dir, {
      issueKey: "ACME-7",
      repository: repo,
      role: "tester",
      env: {},
      resolveBase: async () => "/u/base.toml",
    });
    const [unscoped, scope] = await overlayTables(dir);
    expect(unscoped.split("\n")).toContain(
      `commit_trailers = '"Omp-Session: ${ROOT_ID}\\nLegion-Role: tester"'`
    );
    expect(unscoped).not.toContain("Dispatch");
    // The scope, written out once: the pair, then the issue line, for this repository alone.
    expect(scope).toBe(
      [
        "[[--scope]]",
        `--when.repositories = ["${repo}"]`,
        "[--scope.templates]",
        `commit_trailers = '"Omp-Session: ${ROOT_ID}\\nLegion-Role: tester\\nDispatch: ACME-7"'`,
        "",
      ].join("\n")
    );
  });

  // `legion controller start` sets LEGION_ROLE=controller, which is no LegionRole.
  it("writes Legion-Role: controller for the controller", async () => {
    const dir = await stateDir();
    await exportJjSessionAttribution(ROOT_ID, dir, {
      ...paneAttributionOptions({ LEGION_ROLE: "controller" }),
      env: {},
      resolveBase: async () => "/u/base.toml",
    });
    const lines = (await overlayText(dir)).split("\n");
    expect(lines).toContain(
      `commit_trailers = '"Omp-Session: ${ROOT_ID}\\nLegion-Role: controller"'`
    );
    expect(lines).toContain(`  "Legion-Role: controller\\n",`);
    expect(lines).toContain(
      `    if(!trailers.any(|t| t.key() == "Legion-Role" && t.value() == "controller"), "Legion-Role: controller\\n"),`
    );
  });

  // A role of the deployment, `checker`, is a claim's role as Legion's six are, and its commits
  // carry it as theirs do.
  it("writes Legion-Role: checker for a role of the deployment", async () => {
    const dir = await stateDir();
    await exportJjSessionAttribution(ROOT_ID, dir, {
      ...paneAttributionOptions({ LEGION_ROLE: "checker" }),
      env: {},
      resolveBase: async () => "/u/base.toml",
    });
    const lines = (await overlayText(dir)).split("\n");
    expect(lines).toContain(`commit_trailers = '"Omp-Session: ${ROOT_ID}\\nLegion-Role: checker"'`);
    expect(lines).toContain(`  "Legion-Role: checker\\n",`);
  });

  // The role is read from LEGION_ROLE in one place, and only a role name passes it on: a role of
  // the step grammar (`isStepRole`) or the controller's.
  it.each([
    ["unset", undefined],
    ["empty", ""],
    ["outside the role grammar", "Bogus"],
    ['x"y', 'x"y'],
  ])("writes the session line alone for LEGION_ROLE %s", async (_name, role) => {
    const dir = await stateDir();
    const options = paneAttributionOptions(role === undefined ? {} : { LEGION_ROLE: role });
    expect(options).not.toHaveProperty("role");
    await exportJjSessionAttribution(ROOT_ID, dir, {
      ...options,
      env: {},
      resolveBase: async () => "/u/base.toml",
    });
    await expectSessionLineAlone(dir);
  });

  // Containment, as for the issue key: the role is interpolated into a jj template inside a TOML
  // literal, so the writer checks a caller's value again.
  it.each([
    ["a value outside the role grammar", "Bogus"],
    ["a value holding a double quote", 'x"y'],
    ["a role with a trailing newline", "tester\n"],
  ])("writes the session line alone for %s passed as the role", async (_name, role) => {
    const dir = await stateDir();
    await exportJjSessionAttribution(ROOT_ID, dir, {
      role,
      env: {},
      resolveBase: async () => "/u/base.toml",
    });
    await expectSessionLineAlone(dir);
  });

  it("scopes the Dispatch line to the pane's repository for a key of the accepted shape", async () => {
    const dir = await stateDir();
    const repo = await realDirectory();
    const env: NodeJS.ProcessEnv = {};
    await exportJjSessionAttribution(ROOT_ID, dir, {
      issueKey: "ACME-7",
      repository: repo,
      env,
      resolveBase: async () => "/u/base.toml",
    });
    const [unscoped, scope] = await overlayTables(dir);
    expect(unscoped).not.toContain("Dispatch");
    const scoped = scope?.split("\n");
    expect(scoped).toContain(`--when.repositories = ["${repo}"]`);
    expect(scoped).toContain(`commit_trailers = '"Omp-Session: ${ROOT_ID}\\nDispatch: ACME-7"'`);
  });

  // Without a workspace there is nothing to scope the key to, and an unscoped key would stamp
  // this deployment's issue into every jj repository the pane's shell commits in.
  it("writes no scope for an accepted key with no workspace", async () => {
    const dir = await stateDir();
    const env: NodeJS.ProcessEnv = {};
    await exportJjSessionAttribution(ROOT_ID, dir, {
      issueKey: "ACME-7",
      env,
      resolveBase: async () => "/u/base.toml",
    });
    await expectSessionLineAlone(dir);
  });

  // jj matches a scope against the real path of the repository it loaded, so a workspace reached
  // through a symlink, whose `.jj/repo` names the clone's by a relative path as `jj workspace add`
  // writes it, scopes to the clone's real store.
  it("scopes to the clone's real store when the workspace is reached through a symlink", async () => {
    const dir = await stateDir();
    const root = await realDirectory("layout");
    const store = path.join(root, "repos", "widgets", ".jj", "repo");
    await mkdir(store, { recursive: true });
    const ws = path.join(root, "workspaces", "acme-7");
    await mkdir(path.join(ws, ".jj"), { recursive: true });
    await Bun.write(path.join(ws, ".jj", "repo"), "../../../repos/widgets/.jj/repo");
    const link = path.join(root, "link-ws");
    await symlink(ws, link);
    const env: NodeJS.ProcessEnv = {};
    await exportJjSessionAttribution(ROOT_ID, dir, {
      ...paneAttributionOptions({ LEGION_ISSUE_TRAILER: "ACME-7", LEGION_WORKSPACE: link }),
      env,
      resolveBase: async () => "/u/base.toml",
    });
    const [, scope] = await overlayTables(dir);
    expect(scope?.split("\n")).toContain(`--when.repositories = ["${await realpath(store)}"]`);
  });

  it("writes no scope for a workspace path that does not exist", async () => {
    const dir = await stateDir();
    const env: NodeJS.ProcessEnv = {};
    await exportJjSessionAttribution(ROOT_ID, dir, {
      issueKey: "ACME-7",
      repository: resolvedRepository(path.join(dir, "no-such-workspace")),
      env,
      resolveBase: async () => "/u/base.toml",
    });
    await expectSessionLineAlone(dir);
  });

  // The path goes into a TOML basic string inside an array; a raw quote would end that string
  // and a raw backslash would open an escape, leaving jj a file it refuses.
  it("escapes a repository path holding a double quote and a backslash", async () => {
    const dir = await stateDir();
    const repo = await realDirectory('ws "quoted\\odd');
    const env: NodeJS.ProcessEnv = {};
    await exportJjSessionAttribution(ROOT_ID, dir, {
      issueKey: "ACME-7",
      repository: repo,
      env,
      resolveBase: async () => "/u/base.toml",
    });
    // The last name of the path, `ws "quoted\odd`, with its `"` and its `\` escaped for TOML.
    const [, scope] = await overlayTables(dir);
    expect(scope?.split("\n")).toContain(
      `--when.repositories = ["${path.dirname(repo)}/ws \\"quoted\\\\odd"]`
    );
  });

  // No escape of ours is worth guessing at here: a scope jj cannot parse breaks every `jj`
  // command in the pane, which is far worse than a missing trailer.
  it.each([
    ["a newline", "/ws/line\nbreak"],
    ["a tab", "/ws/tab\there"],
    ["a DEL", "/ws/del\u007fhere"],
  ])("writes no scope for a repository path holding %s", async (_name, repo) => {
    const dir = await stateDir();
    const env: NodeJS.ProcessEnv = {};
    await exportJjSessionAttribution(ROOT_ID, dir, {
      issueKey: "ACME-7",
      repository: repo,
      env,
      resolveBase: async () => "/u/base.toml",
    });
    await expectSessionLineAlone(dir);
  });

  // Containment as much as correctness: the value is interpolated into a jj template inside a
  // TOML literal, so anything but a whole key writes the session line alone.
  it.each([
    ["no key", undefined],
    ["an empty key", ""],
    ["a key with a prefix", "legion/ACME-7"],
    ["a key with a trailing space", "ACME-7 "],
    ["a value holding a single quote", "ACME-7'"],
    ["a value holding a backslash", "ACME\\-7"],
    ["a value holding a newline", "ACME-7\nDispatch: OTHER-1"],
    ["a project part over ten characters", "ABCDEFGHIJK-7"],
    ["a lowercase key", "acme-7"],
  ])("writes the session line alone for %s", async (_name, issueKey) => {
    const dir = await stateDir();
    const env: NodeJS.ProcessEnv = {};
    await exportJjSessionAttribution(ROOT_ID, dir, {
      issueKey,
      repository: await realDirectory(),
      env,
      resolveBase: async () => "/u/base.toml",
    });
    await expectSessionLineAlone(dir);
  });

  it("carries a state directory holding a space and a single quote whole", async () => {
    const dir = path.join(await stateDir(), "state 'dir");
    const repo = await realDirectory();
    const env: NodeJS.ProcessEnv = {};
    const chain = await exportJjSessionAttribution(ROOT_ID, dir, {
      issueKey: "ACME-7",
      repository: repo,
      env,
      resolveBase: async () => "/u/base.toml",
    });
    const overlay = path.join(dir, `omp-attribution-${ROOT_ID}.toml`);
    expect(chain).toBe(`/u/base.toml:${overlay}`);
    expect(await readFile(overlay, "utf8")).toStartWith("[templates]\n");
  });

  it("strips stale attribution overlays from an inherited JJ_CONFIG, keeping user layers", async () => {
    const dir = await stateDir();
    const env: NodeJS.ProcessEnv = {
      JJ_CONFIG: `/u/base.toml:/home/x/.cache/omp/jj/omp-attribution-${ROOT_ID.replace("b4a9", "dead")}.toml`,
    };
    await exportJjSessionAttribution(ROOT_ID, dir, {
      env,
      resolveBase: async () => {
        throw new Error("must not resolve");
      },
    });
    expect(env.JJ_CONFIG).toBe(`/u/base.toml:${path.join(dir, `omp-attribution-${ROOT_ID}.toml`)}`);
  });

  it("re-resolves the base when the inherited chain was only stale overlays", async () => {
    const dir = await stateDir();
    const env: NodeJS.ProcessEnv = { JJ_CONFIG: "/tmp/omp-attribution-old.toml" };
    await exportJjSessionAttribution(ROOT_ID, dir, {
      env,
      resolveBase: async () => "/u/base.toml",
    });
    expect(env.JJ_CONFIG).toBe(`/u/base.toml:${path.join(dir, `omp-attribution-${ROOT_ID}.toml`)}`);
  });

  it("returns the live chain and leaves the file alone when the overlay is already chained", async () => {
    const dir = await stateDir();
    const env: NodeJS.ProcessEnv = {};
    const first = await exportJjSessionAttribution(ROOT_ID, dir, {
      issueKey: "ACME-7",
      env,
      resolveBase: async () => "/u/base.toml",
    });
    const overlay = path.join(dir, `omp-attribution-${ROOT_ID}.toml`);
    const written = await readFile(overlay, "utf8");

    const again = await exportJjSessionAttribution(ROOT_ID, dir, {
      issueKey: "OTHER-9",
      env,
      resolveBase: async () => {
        throw new Error("must not resolve");
      },
    });
    expect(again).toBe(first);
    expect(env.JJ_CONFIG).toBe(first);
    expect(await readFile(overlay, "utf8")).toBe(written);
  });

  it("publishes the clean base and exports nothing when the overlay cannot be written", async () => {
    const dir = await stateDir();
    const blocked = path.join(dir, "not-a-directory");
    await Bun.write(blocked, "occupied");
    const env: NodeJS.ProcessEnv = { JJ_CONFIG: "/u/base.toml:/tmp/omp-attribution-old.toml" };
    const chain = await exportJjSessionAttribution(ROOT_ID, path.join(blocked, "nested"), {
      issueKey: "ACME-7",
      env,
    });
    expect(chain).toBeUndefined();
    expect(env.JJ_CONFIG).toBe("/u/base.toml"); // stale overlay gone, no new one
    expect(await readFile(blocked, "utf8")).toBe("occupied");
  });

  it("leaves the environment untouched when jj is unavailable", async () => {
    const dir = await stateDir();
    const env: NodeJS.ProcessEnv = {};
    expect(
      await exportJjSessionAttribution(ROOT_ID, dir, { env, resolveBase: async () => undefined })
    ).toBeUndefined();
    expect(env.JJ_CONFIG).toBeUndefined();
  });

  // The id reaches both the TOML literal and the overlay's file name, so an id that is not one
  // (`SESSION_ID_PATH_SEGMENT`) passes nothing on: a single quote would end the literal and break
  // every `jj` command in the pane, and a `/` would move the overlay out of the state directory.
  it.each([
    ["an empty session id", ""],
    ["a session id holding a single quote", "s'1"],
    ["a session id holding a slash", "../s-1"],
    ["a session id holding a backslash", "s\\1"],
    ["a session id over 128 characters", "s".repeat(129)],
  ])("leaves the environment untouched and writes nothing for %s", async (_name, sessionId) => {
    const dir = await stateDir();
    const env: NodeJS.ProcessEnv = {};
    expect(
      await exportJjSessionAttribution(sessionId, dir, {
        env,
        resolveBase: async () => "/u/base.toml",
      })
    ).toBeUndefined();
    expect(env.JJ_CONFIG).toBeUndefined();
    expect(await readdir(dir)).toEqual([]);
  });

  /** The jj commands the templates row below runs. The row checks the commands it ran (`ran`)
   *  against this count. A command added past the count fails the row naming that command. A
   *  command lost fails the count check at the row's end. */
  const TEMPLATE_ROW_JJ_COMMANDS = 64;
  /** Runs real jj in `cwd` under `env` and returns its standard output. `ran` counts the
   *  commands. A command past `limit` or one that exits with a nonzero code throws, naming it. */
  function countedJj(jj: string, env: NodeJS.ProcessEnv, limit: number) {
    let count = 0;
    return {
      run: async (cwd: string, ...args: string[]): Promise<string> => {
        const command = `jj ${args.join(" ")} in ${cwd}`;
        count += 1;
        if (count > limit) {
          throw new Error(`${command} is past the ${limit} commands this row counts`);
        }
        const child = Bun.spawn([jj, ...args], {
          cwd,
          env,
          stdin: "ignore",
          stdout: "pipe",
          stderr: "pipe",
        });
        jjRunning = { command, child };
        try {
          const [code, stdout, stderr] = await Promise.all([
            child.exited,
            new Response(child.stdout).text(),
            new Response(child.stderr).text(),
          ]);
          if (code !== 0) throw new Error(`${command} exited ${code}: ${stderr}`);
          return stdout;
        } finally {
          if (jjRunning?.child === child) jjRunning = undefined;
        }
      },
      ran: () => count,
    };
  }

  // The first of the two cases here that run the real jj, which is not on every host: each skips
  // where PATH has none, except on GitHub Actions, where the pi-shared job installs one and a
  // skip would hide the only run of the check (as `ompNatsGuard` does for Oh My Pi,
  // `test/omp-harness.ts`). Real jj has no deadline of its own: only the test command's guard
  // ends the row if jj hangs, and the describe's first afterEach kills jj and names the command.
  it.skipIf(JJ === null && !ON_ACTIONS)(
    "the overlay's three templates give each jj command the running pair",
    async () => {
      if (JJ === null) throw new Error("no jj on PATH on GitHub Actions (install-jj installs one)");
      const root = await stateDir("jj-attribution-jj-");
      // A base chain and a home of the test's own, so no jj or git configuration of the host
      // reaches the repository, and the identity jj needs comes from JJ_USER and JJ_EMAIL. The
      // writer gets that JJ_EMAIL as the pane's own identity, as `paneAttributionOptions` passes it.
      const base = path.join(root, "base.toml");
      await Bun.write(base, 'ui.color = "never"\n');
      const email = "attribution-test@example.invalid";
      const env: NodeJS.ProcessEnv = {
        PATH: process.env.PATH ?? "",
        HOME: root,
        XDG_CONFIG_HOME: path.join(root, "config"),
        JJ_USER: "Attribution Test",
        JJ_EMAIL: email,
      };
      const state = path.join(root, "state");
      const chain = await exportJjSessionAttribution(ROOT_ID, state, {
        role: "tester",
        email,
        env,
        resolveBase: async () => base,
      });
      expect(chain).toBe(`${base}:${path.join(state, `omp-attribution-${ROOT_ID}.toml`)}`);
      const repo = path.join(root, "repo");
      await mkdir(repo);
      const counted = countedJj(JJ, env, TEMPLATE_ROW_JJ_COMMANDS);
      const jj = (...args: string[]): Promise<string> => counted.run(repo, ...args);
      const description = (revision: string) =>
        jj("log", "--no-graph", "-r", revision, "-T", "description");
      const pair = `Omp-Session: ${ROOT_ID}\nLegion-Role: tester\n`;

      await jj("git", "init");
      await Bun.write(path.join(repo, "a"), "a\n");
      await jj("commit", "-m", "commit message");
      expect(await description("@-")).toBe(`commit message\n\n${pair}`);
      await jj("describe", "-m", "describe message");
      expect(await description("@")).toBe(`describe message\n\n${pair}`);
      await Bun.write(path.join(repo, "b"), "b\n");
      await Bun.write(path.join(repo, "c"), "c\n");
      await jj("split", "-m", "split message", "b");
      expect(await description("@-")).toBe(`split message\n\n${pair}`);
      const split = (await jj("log", "--no-graph", "-r", "@-", "-T", "commit_id")).trim();
      await jj("revert", "-r", "@-", "--insert-before", "@");
      expect(await description("@-")).toBe(
        `Revert "split message"\n\nThis reverts commit ${split}.\n\n${pair}`
      );

      // Each source is made with no trailer template, so its description is the one given, and
      // its duplicate is the one commit the duplicate adds. A source given an `author` is the
      // commit of a person outside Legion, as a contributor's pull request commit or a person's
      // commit from main is. jj alone keeps a duplicate's author, which the overlay cannot change,
      // so the row reads each duplicate's description alone. One that takes no pair shows its
      // source's author is not the pane's own identity, `email`.
      const changes = async () =>
        (await jj("log", "--no-graph", "-r", "all()", "-T", 'change_id ++ "\\n"'))
          .split("\n")
          .filter(Boolean);
      const duplicateOf = async (message: string | undefined, author?: string): Promise<string> => {
        const given = message === undefined ? [] : ["-m", message];
        const by =
          author === undefined
            ? []
            : ["--config", 'user.name="Outside Author"', "--config", `user.email="${author}"`];
        await jj("new", ...by, "--config", 'templates.commit_trailers=""', ...given, "root()");
        expect(await description("@")).toBe(message === undefined ? "" : `${message}\n`);
        const before = new Set(await changes());
        await jj("duplicate", "@");
        const [duplicate, ...more] = (await changes()).filter((change) => !before.has(change));
        expect(more).toEqual([]);
        if (duplicate === undefined) throw new Error("jj duplicate added no commit");
        return await description(duplicate);
      };
      const other = `Omp-Session: ${OTHER_ID}\nLegion-Role: implementer\n`;
      // This source's author is the pane's own identity (JJ_EMAIL, given to the writer as `email`)
      // and it holds no line of a pair, so it takes the pair through the author test alone.
      expect(await duplicateOf("own, no trailer")).toBe(`own, no trailer\n\n${pair}`);
      expect(await duplicateOf(`another pair\n\n${other.trimEnd()}`)).toBe(
        `another pair\n\n${other}${pair}`
      );
      expect(await duplicateOf(`the running pair\n\n${pair.trimEnd()}`)).toBe(
        `the running pair\n\n${pair}`
      );
      expect(await duplicateOf(undefined)).toBe("");
      // A commit of a person outside Legion that holds no Legion-Role line, a session line alone
      // included, keeps its description whole, so the push, which sets the author of a commit from
      // its first Legion-Role line, keeps its author too (packages/daemon/cmd/legion/jj.go). One
      // that holds a Legion-Role line is Legion's whatever its role, and takes the running pair
      // after it.
      const outside = "outside@example.invalid";
      expect(await duplicateOf("outside, no trailer", outside)).toBe("outside, no trailer\n");
      const signedOff = `outside, signed off\n\nSigned-off-by: Outside Author <${outside}>`;
      expect(await duplicateOf(signedOff, outside)).toBe(`${signedOff}\n`);
      const sessionLine = `outside, a session line\n\nOmp-Session: ${OTHER_ID}`;
      expect(await duplicateOf(sessionLine, outside)).toBe(`${sessionLine}\n`);
      const roleLine = "outside, a role line\n\nLegion-Role: implementer";
      expect(await duplicateOf(roleLine, outside)).toBe(`${roleLine}\n${pair}`);
      expect(await duplicateOf(`outside, another pair\n\n${other.trimEnd()}`, outside)).toBe(
        `outside, another pair\n\n${other}${pair}`
      );
      // A command lost from the row fails this check. One added past the count failed at its call.
      expect(counted.ran()).toBe(TEMPLATE_ROW_JJ_COMMANDS);
    }
  );

  /** The number of jj commands the working-copies row below checks that it ran. */
  const COPIES_ROW_JJ_COMMANDS = 15;

  // Each task of an issue works in a jj workspace of its own beside the issue's, all of them
  // workspaces of the issue's clone, and the pane's LEGION_WORKSPACE names the issue's alone. So
  // the issue key belongs in a commit of each working copy of that clone, and in no commit of
  // another clone of the same repository. Under tmux that clone is the repository's one clone on
  // the host, and another issue's working copy is a workspace of it too, so a commit there carries
  // this pane's key as well: the scope is the clone, as the file's header says. Real jj, skipped
  // and refused as the templates row is; the clone and its workspaces are made before the overlay
  // is written, as provisioning makes them before the pane starts.
  it.skipIf(JJ === null && !ON_ACTIONS)(
    "the issue key is in a commit of each working copy of the issue's clone",
    async () => {
      if (JJ === null) throw new Error("no jj on PATH on GitHub Actions (install-jj installs one)");
      const root = await stateDir("jj-attribution-copies-");
      // The pane's JJ_CONFIG is the suite's own jj configuration, the base the overlay layers on.
      const env: NodeJS.ProcessEnv = {
        PATH: process.env.PATH ?? "",
        ...versionControlEnvironment(path.join(root, "home")),
      };
      const base = env.JJ_CONFIG;
      const { run: jj, ran } = countedJj(JJ, env, COPIES_ROW_JJ_COMMANDS);

      // The issue's clone, the issue's working copy and a task's beside it, both jj workspaces of
      // that clone, another issue's working copy of that clone, as the tmux runtime's shared clone
      // holds it, and a second clone of the same repository, which is no clone of the pane's.
      const clone = path.join(root, "repos", "widgets");
      const issue = path.join(root, "workspaces", "acme-7");
      const task = path.join(root, "workspaces", "acme-7.b");
      const otherIssue = path.join(root, "workspaces", "acme-8");
      const second = path.join(root, "elsewhere", "widgets");
      await mkdir(clone, { recursive: true });
      await mkdir(path.dirname(issue));
      await mkdir(path.dirname(second));
      await jj(clone, "git", "init");
      await Bun.write(path.join(clone, "a"), "a\n");
      await jj(clone, "commit", "-m", "base");
      await jj(clone, "bookmark", "create", "main", "-r", "@-");
      await jj(clone, "workspace", "add", issue, "--name", "acme-7");
      await jj(clone, "workspace", "add", task, "--name", "acme-7.b");
      await jj(clone, "workspace", "add", otherIssue, "--name", "acme-8");
      await jj(path.dirname(second), "git", "clone", clone, second);

      const state = path.join(root, "state");
      const chain = await exportJjSessionAttribution(ROOT_ID, state, {
        ...paneAttributionOptions({
          LEGION_ISSUE_TRAILER: "ACME-7",
          LEGION_WORKSPACE: issue,
          LEGION_ROLE: "implementer",
        }),
        env,
        resolveBase: async () => {
          throw new Error("must not resolve: the pane's JJ_CONFIG is the base");
        },
      });
      expect(chain).toBe(`${base}:${path.join(state, `omp-attribution-${ROOT_ID}.toml`)}`);

      const pair = `Omp-Session: ${ROOT_ID}\nLegion-Role: implementer\n`;
      for (const [name, dir, trailers] of [
        ["the issue's working copy", issue, `${pair}Dispatch: ACME-7\n`],
        ["another issue's working copy of the same clone", otherIssue, `${pair}Dispatch: ACME-7\n`],
        ["a task's working copy beside it", task, `${pair}Dispatch: ACME-7\n`],
        ["a second clone of the same repository", second, pair],
      ] as const) {
        await Bun.write(path.join(dir, "work"), `${name}\n`);
        await jj(dir, "commit", "-m", "work");
        expect(await jj(dir, "log", "--no-graph", "-r", "@-", "-T", "description"), name).toBe(
          `work\n\n${trailers}`
        );
      }
      // A command lost from the row fails this check. One added past the count failed at its call.
      expect(ran()).toBe(COPIES_ROW_JJ_COMMANDS);
    }
  );
});

describe("paneAttributionOptions", () => {
  it.each([...LEGION_ROLES, "controller"])("passes LEGION_ROLE=%s on as the role", (role) => {
    expect(paneAttributionOptions({ LEGION_ROLE: role })).toEqual({ role });
  });

  // The daemon's identity of a role, as `GitIdentity.Env` sets it in every pane.
  it("passes a usable JJ_EMAIL on as the email", () => {
    const email = "1+legion-implementer[bot]@users.noreply.github.com";
    expect(paneAttributionOptions({ JJ_EMAIL: email, LEGION_ROLE: "tester" })).toEqual({
      role: "tester",
      email,
    });
    // Only the local part refuses an `@`: one after the first is the domain's.
    expect(paneAttributionOptions({ JJ_EMAIL: "a@b@c" })).toEqual({ email: "a@b@c" });
  });

  it.each([
    ["absent", undefined],
    ["empty", ""],
    ["holding a double quote", 'pane"x@example.invalid'],
  ])("passes no email on for a JJ_EMAIL %s", (_name, email) => {
    expect(
      paneAttributionOptions(email === undefined ? {} : { JJ_EMAIL: email })
    ).not.toHaveProperty("email");
  });

  it('refuses a JJ_EMAIL of 50,000 `!@` and a `"` in under a second', () => {
    const started = performance.now();
    const options = paneAttributionOptions({ JJ_EMAIL: `${"!@".repeat(50_000)}"` });
    expect(performance.now() - started).toBeLessThan(1_000);
    expect(options).not.toHaveProperty("email");
  });
});

describe("resolvedWorkspace", () => {
  const dirs: string[] = [];
  afterEach(async () => {
    await Promise.all(dirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
  });
  async function scratch(): Promise<string> {
    const dir = await mkdtemp(path.join(tmpdir(), "jj-attribution-resolve-"));
    dirs.push(dir);
    return await realpath(dir);
  }

  it("answers the real path of an existing directory", async () => {
    const dir = await scratch();
    expect(resolvedWorkspace(dir)).toBe(dir);
  });

  it("follows a symlink to the path jj would resolve the workspace to", async () => {
    const dir = await scratch();
    const real = path.join(dir, "real");
    await mkdir(real);
    const link = path.join(dir, "link");
    await symlink(real, link);
    expect(resolvedWorkspace(link)).toBe(real);
  });

  // A relative path matches no scope and says nothing about it, so the absolute one is written.
  it("answers an absolute path for a relative one", async () => {
    const dir = await scratch();
    const relative = path.relative(process.cwd(), dir);
    expect(path.isAbsolute(relative)).toBe(false);
    expect(resolvedWorkspace(relative)).toBe(dir);
  });

  it.each([
    ["an unset workspace", undefined],
    ["an empty workspace", ""],
  ])("answers undefined for %s", (_name, workspace) => {
    expect(resolvedWorkspace(workspace)).toBeUndefined();
  });

  it("answers undefined for a path that does not exist", async () => {
    expect(resolvedWorkspace(path.join(await scratch(), "gone"))).toBeUndefined();
  });
});

describe("resolvedRepository", () => {
  const dirs: string[] = [];
  afterEach(async () => {
    await Promise.all(dirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
  });
  /** A clone at `repos/widgets` whose own `.jj/repo` is a directory, under a scratch directory. */
  async function clone(): Promise<{ root: string; store: string }> {
    const root = await realpath(await mkdtemp(path.join(tmpdir(), "jj-attribution-repo-")));
    dirs.push(root);
    const store = path.join(root, "repos", "widgets", ".jj", "repo");
    await mkdir(store, { recursive: true });
    return { root, store };
  }
  /** A workspace at `workspaces/<name>` whose `.jj/repo` file holds `named`. */
  async function workspaceNaming(root: string, name: string, named: string): Promise<string> {
    const ws = path.join(root, "workspaces", name);
    await mkdir(path.join(ws, ".jj"), { recursive: true });
    await Bun.write(path.join(ws, ".jj", "repo"), named);
    return ws;
  }

  it("is the clone's own store for the clone's workspace", async () => {
    const { root, store } = await clone();
    expect(resolvedRepository(path.join(root, "repos", "widgets"))).toBe(store);
  });

  // `jj workspace add` writes the store's path relative to the workspace's `.jj`.
  it("is the clone's store for a workspace whose .jj/repo names it by a relative path", async () => {
    const { root, store } = await clone();
    expect(
      resolvedRepository(
        await workspaceNaming(root, "acme-7.b", "../../../repos/widgets/.jj/repo\n")
      )
    ).toBe(store);
  });

  it("is the clone's store for a workspace whose .jj/repo names it by an absolute path", async () => {
    const { root, store } = await clone();
    expect(resolvedRepository(await workspaceNaming(root, "acme-7", store))).toBe(store);
  });

  it.each([
    ["an empty file", ""],
    ["a store that does not exist", "../../../repos/gone/.jj/repo"],
  ])("is undefined for a workspace whose .jj/repo names %s", async (_name, named) => {
    const { root } = await clone();
    expect(resolvedRepository(await workspaceNaming(root, "acme-7", named))).toBeUndefined();
  });

  it("is undefined for a directory that is no jj workspace, and for none", async () => {
    const { root } = await clone();
    expect(resolvedRepository(root)).toBeUndefined();
    expect(resolvedRepository(path.join(root, "no-such-workspace"))).toBeUndefined();
    expect(resolvedRepository(undefined)).toBeUndefined();
  });
});

describe("userConfigChain", () => {
  const dirs: string[] = [];
  /**
   * A closed environment whose PATH finds a `jj` running `body` first: PATH and a home of the
   * test's own, so nothing the developer's environment holds reaches the stub.
   */
  async function withJj(body: string): Promise<NodeJS.ProcessEnv> {
    const dir = await mkdtemp(path.join(tmpdir(), "jj-attribution-bin-"));
    dirs.push(dir);
    await Bun.write(path.join(dir, "jj"), `#!/bin/sh\n${body}\n`);
    await chmod(path.join(dir, "jj"), 0o755);
    return { PATH: `${dir}:${process.env.PATH ?? ""}`, HOME: dir };
  }
  /** How long a wrapper's child sleeps: far past the row's deadline, which ends every wait here,
   *  so a child the group kill missed is still running when `reaped` or `afterEach` looks. A
   *  `sleep 30` ended by itself inside a 30 s wait for it, which read as a kill. */
  const CHILD_SLEEP_S = 3_600;
  /** The pidfiles a row's fake jj writes its pid to, each recorded when the row makes it, before
   *  anything the row awaits can hang: the afterEach below kills every pid it finds in them, so a
   *  child the code under test fails to kill is collected whether the row returns or the runner
   *  abandons it at the command's guard — a `userConfigChain` that never returns included. A
   *  pidfile leaves this list once `reaped` has seen its pid gone, so a green row leaves the
   *  afterEach no pid to kill. */
  const pidFiles: string[] = [];
  /** A pidfile for one fake jj, in a directory of its own, recorded for the afterEach. */
  async function childPidFile(): Promise<string> {
    const dir = await mkdtemp(path.join(tmpdir(), "jj-attribution-child-"));
    dirs.push(dir);
    const pidFile = path.join(dir, "pid");
    pidFiles.push(pidFile);
    return pidFile;
  }
  /** Advanced by the afterEach below. Each row that waits on its fake jj takes it at its first
   *  line, before any await, and hands it to `onRow`, whose probe ends that row's wait once the
   *  row has ended: a wait that a body Bun's timeout abandoned starts only after that, inside the
   *  next row, and ends there at once. */
  let rowGeneration = 0;
  /** The pid in `pidFile`, or undefined while the wrapper has not written one. */
  async function pidIn(pidFile: string): Promise<number | undefined> {
    const pid = await readFile(pidFile, "utf8")
      .then((value) => Number(value.trim()))
      .catch(() => 0);
    return Number.isInteger(pid) && pid > 0 ? pid : undefined;
  }
  afterEach(async () => {
    rowGeneration += 1;
    // A row that holds Bun's fake clock and is ended by the command's guard never reaches its own
    // `finally`, so the real clock comes back here too, before the next row.
    jest.useRealTimers();
    const survivors: number[] = [];
    for (const pidFile of pidFiles.splice(0)) {
      const pid = await pidIn(pidFile);
      if (pid === undefined || !(await running(pid))) continue;
      survivors.push(pid);
      try {
        process.kill(pid, "SIGKILL");
      } catch {
        // It ended between the look and the kill.
      }
    }
    await Promise.all(dirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
    if (survivors.length > 0) {
      throw new Error(`the wrapper's child ${survivors.join(", ")} outlived its row, killed here`);
    }
  });
  // The wrapper's pidfile and the kernel reaping its child are external OS state, which Bun's
  // fake timers cannot advance, so each helper reads that state until it holds, and fails at the
  // row's deadline naming what it waited for: a pidfile that is never written, or a child the
  // kill misses, fails the row there, and the afterEach above kills the fake jj's sleep either
  // way instead of leaving it for an hour. Bun's timeout can still end a row inside an await that
  // is no such wait, and the body it abandons may reach a wait after its row has ended. So each
  // probe first checks `rowGeneration`, which the afterEach advances, against the generation its
  // row took at its first line, and throws once they differ: that wait ends at once rather than
  // run on inside the next row.
  /** A probe for `until` that throws once the row that took generation `row` has ended, and
   *  otherwise answers what `read` answers: a truthy value once the fact holds, else undefined. */
  function onRow<T>(row: number, what: string, read: () => Promise<T>): () => Promise<T> {
    return async () => {
      if (row !== rowGeneration) throw new Error(`stopped waiting for ${what}: the row ended`);
      return await read();
    };
  }

  /** The wrapper's child pid, once it has written it to `pidFile`, which `childPidFile` recorded
   *  for the afterEach before the row started the wrapper. */
  async function pidFrom(row: number, pidFile: string): Promise<number> {
    const what = `the jj wrapper to write ${pidFile}`;
    return await until(
      what,
      onRow(row, what, () => pidIn(pidFile))
    );
  }

  /** Whether `pid` runs: signal 0 reaches it and `/proc` shows it no zombie, which nothing will
   *  run again. */
  async function running(pid: number): Promise<boolean> {
    const stat = await readFile(`/proc/${pid}/stat`, "utf8").catch(() => undefined);
    if (stat !== undefined && stat[stat.lastIndexOf(")") + 2] === "Z") return false;
    try {
      process.kill(pid, 0);
      return true;
    } catch {
      return false;
    }
  }

  /** Resolves once the child is gone, and drops `pidFile` from the afterEach's list then, so the
   *  afterEach never signals a pid the kernel has since given another process; a child that lives
   *  on fails the wait naming it, so it reads as that, not as the row's timeout. */
  async function reaped(row: number, pidFile: string, pid: number): Promise<void> {
    const what = `the wrapper's child ${pid} to be gone after the group kill`;
    await until(
      what,
      onRow(row, what, async () => !(await running(pid)))
    );
    const at = pidFiles.indexOf(pidFile);
    if (at >= 0) pidFiles.splice(at, 1);
  }

  /**
   * Runs `call` on Bun's fake clock and moves the clock a millisecond a turn until `call` settles,
   * answering how far it moved; at `capMs` it stops and answers the cap. The call's bound is its
   * own timer, which only this clock moves, while jj runs in real time beside it, so a call that
   * waits for jj rather than for its timer reads as the cap however loaded the machine.
   */
  async function settlesAfterMs(call: () => Promise<unknown>, capMs: number): Promise<number> {
    jest.useFakeTimers();
    try {
      const began = Date.now();
      let done = false;
      const end = () => {
        done = true;
      };
      void call().then(end, end);
      await turnsUntil(
        () => done || Date.now() - began >= capMs,
        "the call to settle, or the fake clock to reach its cap",
        { each: () => jest.advanceTimersByTime(1) }
      );
      return Date.now() - began;
    } finally {
      jest.useRealTimers();
    }
  }

  it("forgets a child once it is seen gone, so afterEach signals no pid reaped already", async () => {
    const row = rowGeneration;
    const pidFile = await childPidFile();
    const child = Bun.spawn(["true"]);
    await child.exited;
    await Bun.write(pidFile, `${child.pid}\n`);
    await reaped(row, pidFile, child.pid);
    expect(pidFiles).not.toContain(pidFile);
  });

  it("chains the user config files jj prints, in order", async () => {
    const env = await withJj("printf '/u/a.toml\\n/u/b.toml\\n'");
    // The bound is the time left before the row's deadline (`timeLeft`), which the command's guard
    // sets: how long a loaded host takes to start the fake jj, which answers at once, is no part of
    // this row's subject. A `jj` that never prints ends there and fails the row on its undefined.
    expect(await userConfigChain(timeLeft(), env)).toBe("/u/a.toml:/u/b.toml");
  });

  // Each of the three rows below runs a fake jj whose sleep, CHILD_SLEEP_S, is far past the guard
  // this file's command sets. So a `userConfigChain` that stopped bounding its wait reads, in the
  // first, as the fake clock's cap, and a kill that leaves the forked child behind holds the shared
  // wait for the child's end until the row's deadline, failing by its own message: what tells a
  // correct run from the defect is not a reading of the real clock.
  it("gives up on a jj that never answers, so attribution never holds bootstrap", async () => {
    const row = rowGeneration;
    const pidFile = await childPidFile();
    const env = await withJj(`echo $$ > ${JSON.stringify(pidFile)} && exec sleep ${CHILD_SLEEP_S}`);
    const dir = await mkdtemp(path.join(tmpdir(), "jj-attribution-"));
    dirs.push(dir);
    const exported: NodeJS.ProcessEnv = {};
    // The call ends at its own 200 ms timer, never at jj's sleep.
    const tookMs = await settlesAfterMs(
      () =>
        exportJjSessionAttribution(ROOT_ID, dir, {
          env: exported,
          resolveBase: () => userConfigChain(200, env),
        }),
      5_000
    );
    expect(tookMs).toBeGreaterThanOrEqual(200);
    expect(tookMs).toBeLessThan(5_000);
    expect(exported.JJ_CONFIG).toBeUndefined();
    // The resolve gave up, so its bound killed the fake jj's group. A pid the jj wrote before that
    // is waited out here, which drops its pidfile; a jj killed before it wrote one is gone and left
    // nothing to collect, so this row never waits on a pidfile that may not come.
    const pid = await pidIn(pidFile);
    if (pid !== undefined) await reaped(row, pidFile, pid);
    // What can hang here is a resolve that waits the whole sleep out, which reads as the fake
    // clock's cap, or a fake jj the kill misses, which `reaped` fails at the row's deadline.
  });

  it("kills a wrapper's forked child when jj times out", async () => {
    const row = rowGeneration;
    const pidFile = await childPidFile();
    // The child records itself: `sh -c` writes its own pid and only then becomes the `sleep`, so a
    // kill that reaches the wrapper at any moment leaves no `sleep` unrecorded. A wrapper that
    // wrote `$!` after forking left a window in which a kill narrowed to the wrapper missed the
    // child and no pid was written.
    const env = await withJj(
      `sh -c 'echo $$ > "$1" && exec sleep ${CHILD_SLEEP_S}' sh ${JSON.stringify(pidFile)} & wait`
    );
    // The give-up comes once the wrapper has forked its child and the child has written its pid
    // (`giveUp`, which takes the same path the bound does), so how long the host takes to fork
    // decides nothing: a bound raced the fork, and a fork took up to 33478 ms at 240 busy loops on
    // one pod, past the production 10 s. The bound passed is the longest a timer takes, so the
    // code's own timer never answers inside the row: the answer must come from the give-up, and a
    // `userConfigChain` that ignores it fails the `settled` below at the row's deadline, by name.
    // The give-up is signalled once the pid is in, or once the wait for it fails, so a wrapper that
    // never forks fails that wait by name and is not left running. Undefined is the give-up, which
    // is this row's premise.
    const giveUp = new AbortController();
    const chain = userConfigChain(LONGEST_TIMER_MS, env, giveUp.signal);
    const pid = await pidFrom(row, pidFile).finally(() => giveUp.abort());
    expect(await settled("the chain to answer its give-up", chain)).toBeUndefined();
    // The check: this returns only once the child is gone, and the child's own sleep outlives the
    // row, so a kill that never reached it fails the row at the wait's deadline, naming the pid,
    // and the afterEach above collects the child.
    await reaped(row, pidFile, pid);
    // What can hang here is an unbounded wait on the wrapper, a pidfile that is never written, or
    // a forked child the kill misses.
  });

  it("kills a wrapper's detached child after jj returns a config path", async () => {
    const row = rowGeneration;
    const pidFile = await childPidFile();
    // The child records itself, as in the row above: `sh -c` writes its own pid and only then
    // becomes the `sleep`, so no `sleep` runs before its pid is on disk. The wrapper answers only
    // once the pidfile holds that pid as a whole line, for which `read` needs the newline. If the
    // row ends first, the afterEach removes the pidfile's directory. A child that has not written
    // by then fails its write, and `&&` keeps it from the `sleep`. The wrapper's wait sees the
    // directory gone and exits, and `userConfigChain` kills its group on that exit.
    const quotedDir = JSON.stringify(path.dirname(pidFile));
    const quotedFile = JSON.stringify(pidFile);
    const env = await withJj(
      [
        `sh -c 'echo $$ > "$1" && exec sleep ${CHILD_SLEEP_S}' sh ${quotedFile} </dev/null >/dev/null 2>&1 &`,
        `until read -r pid 2>/dev/null <${quotedFile}; do`,
        `  [ -d ${quotedDir} ] || exit 1`,
        "  sleep 0.01",
        "done",
        "printf '/u/a.toml\\n'",
      ].join("\n")
    );
    // This row's subject is that the detached child is killed after jj answers, and `killGroup`
    // runs off the wrapper's own exit, so the bound is no part of it. The production default of
    // 10 s was tried here: a starved host fired it before the fake jj printed, failing a correct
    // run 1 time in 20 at 240 busy loops on this two-CPU pod, and reproducibly when the fake jj
    // answers one second late. So the bound is the time left before the row's deadline
    // (`timeLeft`), which the command's guard sets: it ends a `jj` that never prints, and the row
    // then fails on the undefined it answers.
    const paths = await userConfigChain(timeLeft(), env);
    expect(paths).toBe("/u/a.toml");
    // The wrapper answered, so the pidfile holds its child's pid: one read finds it.
    const pid = await pidIn(pidFile);
    if (pid === undefined) throw new Error(`the jj wrapper answered with no pid in ${pidFile}`);
    // The check, as above: the detached child's 3600 s sleep outlives the row unless it is killed.
    await reaped(row, pidFile, pid);
    // What can hang here is a pidfile that is never written, which the wrapper waits on, or a
    // detached child the kill misses.
  });

  it("bounds jj at 10 s, inside the 30 s Oh My Pi gives the session_start handler", () => {
    expect(JJ_CONFIG_PATH_TIMEOUT_MS).toBe(10_000);
    expect(JJ_CONFIG_PATH_TIMEOUT_MS).toBeLessThan(30_000);
  });
});
