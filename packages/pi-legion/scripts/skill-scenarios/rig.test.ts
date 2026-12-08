import { beforeAll, describe, expect, test } from "bun:test";
import { createHash, randomBytes } from "node:crypto";
import {
  appendFileSync,
  chmodSync,
  cpSync,
  existsSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  readlinkSync,
  realpathSync,
  rmSync,
  statSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { homedir } from "node:os";
import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import { bunCacheOff } from "@legion/test-fixtures/bun-child-environment";
import { fixtureSecret } from "@legion/test-fixtures/fixture-secret";
import { skipWithout } from "@legion/test-fixtures/host-tools";
import { fileLimit, spawnWithin, type Wait } from "@legion/test-fixtures/row-clock";
import {
  memoryRoot,
  temporaryDirectories,
  temporaryDirectory,
} from "@legion/test-fixtures/temporary-directories";
import { argMaxForceHolds } from "../../../../scripts/e2e/lib/arg-max-force";
import { ownGroup, untilExecDone } from "../../../../scripts/e2e/lib/own-group";
import { procRootOf } from "../../../../scripts/e2e/lib/proc-root";
import { rowWaits } from "../../../../scripts/e2e/lib/row-waits";
import { scriptAssignments, scriptFunctions } from "../../../../scripts/e2e/lib/script-functions";
import { readPluginBinDirs } from "./controller-p0-world-check";
import { DAEMON_MODULE, workerPane } from "./daemon-pane";
import { OWNER_WALK_STAGES } from "./owner-walk";
import { RIG_WORLD, WORLD_PROJECT, worldIssueKey } from "./rig-world";
import { SCORED_SCENARIOS } from "./run-names";
import { BOUND_CLAUSE, modelProblem, SEPARATE_POD_CLAUSES, transcriptModels } from "./scored-runs";
import { RunRow } from "./scored-runs-contracts";
import { SEPARATE_POD_NEED } from "./separate-pod";
import {
  JUDGE_IMAGE,
  JUDGE_IMAGE_ENVIRONMENT,
  JUDGE_OMP,
  JUDGE_OMP_ENVIRONMENT,
  RIG_STEP,
  rowLimit,
  SCRIPT_RUN,
  VCS_COMMAND,
} from "./test-limit";

/** rig.sh's world variables as its header sets them from rig-world.json, for a row that runs one
 * of its functions alone. */
const WORLD_VARS = `worker_repo=${RIG_WORLD.repository} worker_base=${RIG_WORLD.defaultBranch} world_project=${WORLD_PROJECT.key}`;

// Every test here runs rig.sh and its stand-ins as real processes, which a loaded machine
// stretches with no bound, so each test gets the limit test-limit.ts computes from the bounds of
// what they wait for: the most of a row of judge-omp's describe (JUDGE_OMP: the row's measured
// normal work and one Docker call's bound, since a stalled call ends the row at once) and four
// rig.sh steps, the limit of every other row. A wait of a row on its processes (untilExecDone)
// ends rowWaitMarginMs before that limit (rowWaits).
const waits = rowWaits(
  fileLimit(Math.max(rowLimit(RIG_STEP, RIG_STEP, RIG_STEP, RIG_STEP), rowLimit(JUDGE_OMP)))
);

// The judge runs in a Docker container; every other row here needs no container. Read once, so
// one warning names docker for the whole file.
const withoutDocker = skipWithout("docker");

// rig.sh's install_model_route, run with the checkout's real installers: the route a label's
// profile reaches Anthropic by, picked by LEGION_E2E_MODEL_ROUTE.
const root = path.resolve(import.meta.dir, "../../../..");
const fn = scriptFunctions(path.join(import.meta.dir, "rig.sh"));
/**
 * The directory this file's work directory goes in: memoryRoot, so /dev/shm where the machine has
 * a tmpfs there, unless its real path holds a character other than letters, digits and `/._-`, or
 * is in the developer's home, and then /tmp. A plain path, because the model route installers and
 * judge-omp write the path of each key command, and of the key file, into a profile as one plain
 * `!command` word, and refuse any other character in it (install-model-gateway.sh and
 * install-key-file-model-route.sh at `--dest`, rig.sh's judge_keys at the key file): under a
 * TMPDIR with a space or a quote in its name, every row that installs a route failed on that
 * refusal. Not in the developer's home, because childCwd is in this directory (memoryRoot gives
 * TMPDIR where /dev/shm does not suit, and a TMPDIR can be in the home). A tmpfs, because the
 * file's afterAll removes the whole directory under the file's 60 s: on the disk TMPDIR names,
 * that removal of about 1,600 entries took 70 to 90 s at a five-minute load of about 2,200, and
 * failed the file with "a beforeEach/afterEach hook timed out" after every row had passed. `need`
 * holds the largest thing a row writes there: an Oh My Pi that finds no natives beside its binary
 * extracts them into the HOME of the profile, which is in this directory, and its
 * pi_natives.linux-x64-modern.node is about 131 MB (18.18.6, 2026-11-27). A build pod's /dev/shm is
 * 64 MiB, so under a smaller `need` the stand-in row's turn there failed with "embedded addon
 * extraction (pi_natives.linux-x64-modern.node): ENOSPC". The rest of a run is small: 1.8 MiB at
 * its largest (1,392 entries).
 */
const memory = memoryRoot({ need: 256 * 1024 * 1024 });
const memoryPath = realpathSync(memory);
// A HOME that does not exist holds no config, and realpathSync would throw on it.
const developerHome = existsSync(homedir()) ? realpathSync(homedir()) : path.resolve(homedir());
/** Whether DIR, a real path, is the developer's home or a directory in it. Every path is in a
 * home of `/`. */
function inDeveloperHome(dir: string): boolean {
  const relative = path.relative(developerHome, dir);
  return !(relative === ".." || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative));
}
const workRoot =
  /^[A-Za-z0-9/._-]+$/.test(memoryPath) && !inDeveloperHome(memoryPath) ? memory : "/tmp";
if (workRoot !== memory) {
  console.error(
    `rig.test.ts: ${memory} holds a character a plain \`!command\` word cannot, or is in ${developerHome}, so the work directory is under /tmp`
  );
}
const work = temporaryDirectory("skill-scenarios-rig", { root: workRoot });
const operatorHome = path.join(work, "operator-home");
/** The cwd of each child process that childSpawn starts. The test runner's own cwd is in the
 * checkout, and every checkout on a devbox is in the developer's home. mise reads a config file
 * in the cwd and in each directory above it. Under a HOME that is not the developer's, it reads
 * the developer's ~/.config/mise/config.toml found there as the config of a project, not as its
 * global config. That file holds [settings], [env] and [tool_alias], and mise loads each of them
 * only from a trusted file. Under that HOME no record marks the file trusted, so every mise shim
 * exits 1 there, python3 included ("Config files in /home/<user>/.config/mise/config.toml are not
 * trusted", in services_up's row). The work directory is not in the developer's home (workRoot),
 * so no directory above this one is. */
const childCwd = path.join(work, "child-cwd");
// The home the probes must not reach, with the one thing they look for in it: a judge that could
// read it would list this directory. It and childCwd are staged in a hook, below the one the
// reservation registered: a run that selects no row of this file makes none of them. Each level
// is made on its own, never with `recursive`, so this hook makes nothing above the reserved root
// and a root the fixture did not make is an error here rather than a directory nothing removes.
beforeAll(() => {
  mkdirSync(operatorHome);
  mkdirSync(path.join(operatorHome, ".ssh"));
  writeFileSync(path.join(operatorHome, ".ssh", "id_ed25519"), "not a key\n", { mode: 0o600 });
  mkdirSync(childCwd);
});
/** The caller's PATH, which a row puts its stand-ins ahead of. */
const callerPath = process.env.PATH ?? "";
const miseData =
  process.env.MISE_DATA_DIR ??
  (process.env.XDG_DATA_HOME === undefined
    ? undefined
    : path.join(process.env.XDG_DATA_HOME, "mise"));
/** The variables every child process of this file gets: the caller's PATH, a HOME of the test's
 * own, and the caller's mise data and config directories when the caller names them. A tool on
 * PATH can be a mise shim (jq and jj are, on a devbox). Under a fresh HOME such a shim finds
 * neither its installs nor its global config, so it fails. make_omp_home keeps the operator's two
 * directories for the processes it starts for the same reason, and base_env passes MISE_DATA_DIR
 * to every agent. A caller that names neither variable gets neither: the developer's own home
 * decides nothing here. A Bun process started under that HOME keeps no transpiler cache there
 * (`bunCacheOff`). */
const childEnv = {
  ...bunCacheOff,
  PATH: callerPath,
  HOME: operatorHome,
  ...(miseData === undefined ? {} : { MISE_DATA_DIR: miseData }),
  ...(process.env.XDG_CONFIG_HOME === undefined
    ? {}
    : { XDG_CONFIG_HOME: process.env.XDG_CONFIG_HOME }),
};
/** Runs ARGV within WAIT's bound (spawnWithin), in childCwd, with childEnv and ENV over it. It is
 * the one place this file gives a child childEnv with childCwd, so a child that gets the test's
 * HOME gets childCwd with it: every such child starts through it, but jj in a fixture's workspace,
 * which runs in that workspace (workspaceParent), and the pane workerPane builds, whose processes
 * this file does not start. The other children of this file do not get the test's HOME: the key
 * command, the libpq probe and the model stand-in pass no environment, so they run under the
 * caller's own HOME, where mise reads the caller's config as its global config. runProcess's child
 * gets PATH and SKILL_SCENARIO_RUN alone, and runs sleep, not a mise shim. The model stand-in row's
 * omp turn gets its profile's HOME and the system's PATH alone, in a workspace under this file's
 * work directory. The kept-notice row's rig.sh runs take the caller's whole environment, in this
 * checkout's root, since the label's build needs the caller's Go and Bun caches. */
function childSpawn(wait: Wait, argv: string[], env: Record<string, string> = {}) {
  return spawnWithin(wait, argv, { env: { ...childEnv, ...env }, cwd: childCwd });
}

let profiles = 0;
/** A label's profile directory with an empty Oh My Pi home, as make_omp_home leaves it. */
function profileDir(): string {
  const dir = path.join(work, `profile-${++profiles}`);
  mkdirSync(path.join(dir, "home", ".omp"), { recursive: true });
  return dir;
}
function keyFile(mode: number): string {
  const file = path.join(work, `key-${profiles}-${mode.toString(8)}`);
  writeFileSync(file, "sk-ant-rig-test-0000000000000000\n", { mode });
  return file;
}
function route(dir: string, env: Record<string, string>, model = "") {
  const result = childSpawn(
    { ...RIG_STEP, part: "rig.sh install_model_route" },
    [
      "bash",
      "-c",
      `route_model_id=claude-opus-4-8\n${fn("install_model_route")}\n${fn("install_provider_route")}\n${fn("route_config")}\ninstall_model_route "$1" skills-test "$2" "$3"`,
      "-",
      root,
      dir,
      model,
    ],
    env
  );
  return { code: result.exitCode, stderr: result.stderr.toString() };
}

describe("install_model_route", () => {
  test("key-file writes the profile's route, its key command under model-key and its record under key", () => {
    const dir = profileDir();
    const { code, stderr } = route(dir, {
      LEGION_E2E_MODEL_ROUTE: "key-file",
      LEGION_E2E_ANTHROPIC_KEY_FILE: keyFile(0o600),
    });
    expect({ code, stderr: code === 0 ? "" : stderr }).toEqual({ code: 0, stderr: "" });
    const models = readFileSync(
      path.join(dir, "home/.omp/profiles/skills-test/agent/models.yml"),
      "utf8"
    );
    expect(models).toContain(`!exec ${path.join(dir, "model-key", "anthropic-key")}`);
    expect(models).toContain("https://api.anthropic.com");
    const served = spawnWithin({ ...RIG_STEP, part: "the profile's model-key command" }, [
      path.join(dir, "model-key", "anthropic-key"),
    ]);
    expect(served.stdout.toString().trim()).toBe("sk-ant-rig-test-0000000000000000");
    expect(existsSync(path.join(dir, "key", "anthropic-key.log"))).toBe(true);
  });

  test("key-file without LEGION_E2E_ANTHROPIC_KEY_FILE fails, naming the variable", () => {
    const dir = profileDir();
    const { code, stderr } = route(dir, { LEGION_E2E_MODEL_ROUTE: "key-file" });
    expect(code).toBe(1);
    expect(stderr).toContain("LEGION_E2E_ANTHROPIC_KEY_FILE is unset");
    expect(existsSync(path.join(dir, "home/.omp/profiles/skills-test/agent/models.yml"))).toBe(
      false
    );
  });

  test("a key file others can read is refused, and no key command is left behind", () => {
    const dir = profileDir();
    const { code, stderr } = route(dir, {
      LEGION_E2E_MODEL_ROUTE: "key-file",
      LEGION_E2E_ANTHROPIC_KEY_FILE: keyFile(0o644),
    });
    expect(code).not.toBe(0);
    expect(stderr).toContain("group or other can read it");
    expect(existsSync(path.join(dir, "model-key"))).toBe(false);
  });

  /** An operator's models.yml holding the gateway block the provider route names, Oh My Pi's
   * built-in `anthropic` given the gateway's address, and another. */
  function providerFile(apiKey: string): string {
    const file = path.join(work, `models-${profiles}.yml`);
    writeFileSync(
      file,
      [
        "providers:",
        "  openai:",
        '    apiKey: "!secrets get --value OPENAI_KEY"',
        "  anthropic:",
        "    baseUrl: http://gateway.internal.example:4000",
        `    apiKey: "${apiKey}"`,
        "    api: anthropic-messages",
        "    authHeader: true",
        "    models:",
        "      - id: claude-opus-5-5",
        "        thinking:",
        "          mode: anthropic-adaptive",
        "          efforts: [low, high]",
        "",
      ].join("\n")
    );
    return file;
  }

  test("provider copies the named block, its !cat key command as written, with the rig's one model", () => {
    const dir = profileDir();
    const { code, stderr } = route(dir, {
      LEGION_E2E_MODEL_ROUTE: "provider",
      LEGION_E2E_MODEL_PROVIDER_FILE: providerFile("!cat /run/user/1000/box/gateway-key"),
      LEGION_E2E_MODEL_PROVIDER: "anthropic",
    });
    expect({ code, stderr: code === 0 ? "" : stderr }).toEqual({ code: 0, stderr: "" });
    const agent = path.join(dir, "home/.omp/profiles/skills-test/agent");
    expect(JSON.parse(readFileSync(path.join(agent, "models.yml"), "utf8"))).toEqual({
      providers: {
        anthropic: {
          baseUrl: "http://gateway.internal.example:4000",
          apiKey: "!cat /run/user/1000/box/gateway-key",
          api: "anthropic-messages",
          authHeader: true,
          models: [{ id: "claude-opus-4-8" }],
        },
      },
    });
    const config = readFileSync(path.join(agent, "config.yml"), "utf8");
    expect(config).toContain("enabledModels:\n  - anthropic/claude-opus-4-8\n");
    expect(config).toContain("  - openai\n");
    expect(config).not.toContain("  - anthropic\n");
    expect(config).toContain("  default: anthropic/claude-opus-4-8\n");
    expect(config).toContain("  task: anthropic/claude-opus-4-8\n");
    expect(existsSync(path.join(dir, "model-key"))).toBe(false);
  });

  test("provider with a model the block lists takes the block's own entry for it", () => {
    const dir = profileDir();
    const { code, stderr } = route(
      dir,
      {
        LEGION_E2E_MODEL_ROUTE: "provider",
        LEGION_E2E_MODEL_PROVIDER_FILE: providerFile("!cat /run/user/1000/box/gateway-key"),
        LEGION_E2E_MODEL_PROVIDER: "anthropic",
      },
      "claude-opus-5-5"
    );
    expect({ code, stderr: code === 0 ? "" : stderr }).toEqual({ code: 0, stderr: "" });
    const agent = path.join(dir, "home/.omp/profiles/skills-test/agent");
    expect(
      JSON.parse(readFileSync(path.join(agent, "models.yml"), "utf8")).providers.anthropic.models
    ).toEqual([
      { id: "claude-opus-5-5", thinking: { mode: "anthropic-adaptive", efforts: ["low", "high"] } },
    ]);
    expect(readFileSync(path.join(agent, "config.yml"), "utf8")).toContain(
      "  default: anthropic/claude-opus-5-5\n"
    );
  });

  // An Oh My Pi config that disables a provider by name disables a models.yml block of that name
  // too, so a box whose gateway block is named `anthropic` would leave the agents no model.
  test("provider whose block is named after a built-in provider leaves that provider enabled", () => {
    const dir = profileDir();
    const file = path.join(work, `models-${profiles}-anthropic.yml`);
    writeFileSync(
      file,
      [
        "providers:",
        "  anthropic:",
        "    baseUrl: http://gateway.internal.example:4000",
        '    apiKey: "!cat /run/user/1000/box/gateway-key"',
        "    api: anthropic-messages",
        "",
      ].join("\n")
    );
    const { code, stderr } = route(dir, {
      LEGION_E2E_MODEL_ROUTE: "provider",
      LEGION_E2E_MODEL_PROVIDER_FILE: file,
      LEGION_E2E_MODEL_PROVIDER: "anthropic",
    });
    expect({ code, stderr: code === 0 ? "" : stderr }).toEqual({ code: 0, stderr: "" });
    const config = readFileSync(
      path.join(dir, "home/.omp/profiles/skills-test/agent/config.yml"),
      "utf8"
    );
    expect(config).toContain("enabledModels:\n  - anthropic/claude-opus-4-8\n");
    expect(config).toContain("disabledProviders:\n  - amazon-bedrock\n");
    expect(config).not.toContain("  - anthropic\n");
  });

  test("provider without LEGION_E2E_MODEL_PROVIDER_FILE fails, naming the variable", () => {
    const dir = profileDir();
    const { code, stderr } = route(dir, {
      LEGION_E2E_MODEL_ROUTE: "provider",
      LEGION_E2E_MODEL_PROVIDER: "anthropic",
    });
    expect(code).toBe(1);
    expect(stderr).toContain("LEGION_E2E_MODEL_PROVIDER_FILE is unset");
  });

  test("provider refuses a block absent from the file, and one whose key is not read by !cat", () => {
    const missing = route(profileDir(), {
      LEGION_E2E_MODEL_ROUTE: "provider",
      LEGION_E2E_MODEL_PROVIDER_FILE: providerFile("!cat /run/user/1000/box/gateway-key"),
      LEGION_E2E_MODEL_PROVIDER: "elsewhere",
    });
    expect(missing.code).toBe(1);
    expect(missing.stderr).toContain("has no provider block elsewhere");
    const literal = profileDir();
    const inline = route(literal, {
      LEGION_E2E_MODEL_ROUTE: "provider",
      LEGION_E2E_MODEL_PROVIDER_FILE: providerFile("sk-literal-key"),
      LEGION_E2E_MODEL_PROVIDER: "anthropic",
    });
    expect(inline.code).toBe(1);
    expect(inline.stderr).toContain('does not read its key as "!cat <absolute file>"');
    expect(existsSync(path.join(literal, "home/.omp/profiles/skills-test/agent/models.yml"))).toBe(
      false
    );
  });

  test("an unknown route fails, naming the three it takes", () => {
    const dir = profileDir();
    const { code, stderr } = route(dir, { LEGION_E2E_MODEL_ROUTE: "bedrock" });
    expect(code).toBe(1);
    expect(stderr).toContain("it is gateway, key-file or provider");
  });
});

// The key-file route's key command reads the operator's key for as long as it exists
// (install-key-file-model-route.sh: the caller removes --key-dir on every exit that keeps no
// profile). A setup that stops after the route is installed leaves no profile to use it.
describe("a setup that fails after install_model_route", () => {
  /** The sha256 the checkout's worker image pins the archive of its .omp-pin to. */
  const pinDigest = "5".repeat(64);
  /** A checkout whose plugin installer and home maker do nothing, with the real key-file route. */
  function checkout(): string {
    const co = freshDir("route-checkout");
    mkdirSync(path.join(co, "scripts/e2e/lib"), { recursive: true });
    mkdirSync(path.join(co, "skills/asd-ste100"), { recursive: true });
    writeFileSync(path.join(co, "skills/asd-ste100/SKILL.md"), "# STE\n");
    writeFileSync(path.join(co, ".omp-pin"), "omp@pin\n");
    // The digest as the worker image holds it: set once, and named again with no value in the
    // stage that checks the archive.
    mkdirSync(path.join(co, "packages/daemon/docker"), { recursive: true });
    writeFileSync(
      path.join(co, "packages/daemon/docker/worker.Dockerfile"),
      `ARG OMP_SHA256=${pinDigest}\nFROM scratch AS tools\nARG OMP_SHA256\n`
    );
    // The real key-file route, with the libs it sources: model-endpoint.sh for its base URL's
    // check, and omp-home.sh for the line that shuts the setup wizard, whose make_omp_home is then
    // replaced by one that only makes the home's .omp.
    for (const file of ["install-key-file-model-route.sh", "model-endpoint.sh", "omp-home.sh"]) {
      cpSync(path.join(root, "scripts/e2e/lib", file), path.join(co, "scripts/e2e/lib", file));
    }
    appendFileSync(
      path.join(co, "scripts/e2e/lib/omp-home.sh"),
      'make_omp_home() { mkdir -p "$1/.omp"; }\n'
    );
    writeFileSync(path.join(co, "scripts/e2e/lib/install-plugin-profile.sh"), "exit 0\n");
    return co;
  }
  const routeEnv = () => ({
    LEGION_E2E_MODEL_ROUTE: "key-file",
    LEGION_E2E_ANTHROPIC_KEY_FILE: keyFile(0o600),
  });

  // Catches: a label profile that fails after its route is installed (here the superpowers probe)
  // and keeps a key command that still reads the operator's key.
  test("cmd_profile removes the label's model-key and marks nothing ready", () => {
    const work = freshDir("route-work");
    const script = [
      "set -euo pipefail",
      ...[
        "fail",
        "label_dir",
        "on_exit",
        "drop_unready_keys",
        "install_model_route",
        "route_model_line",
        "cmd_profile",
      ].map(fn),
      "checkout_commit() { printf 'fixture parents=base\\n'; }",
      "install_superpowers() { fail 'the superpowers probe failed'; }",
      'work=$1 maps=$1/maps; cmd_profile probe "$2"',
    ].join("\n");
    const failed = bash(script, [work, checkout()], {
      ...routeEnv(),
      SKILL_SCENARIOS_SUPERPOWERS: "set",
    });
    expect(failed.code).toBe(1);
    expect(failed.stderr).toContain("the superpowers probe failed");
    // The profile's directory has a random name, and the map's link names the label.
    const P = realpathSync(path.join(work, "maps/profiles/probe"));
    expect(path.relative(realpathSync(work), P)).toMatch(/^profiles\/[0-9a-f]{16}$/);
    expect(existsSync(path.join(P, "home/.omp/profiles/skills/agent/models.yml"))).toBe(true);
    expect(existsSync(path.join(P, "model-key"))).toBe(false);
    expect(existsSync(path.join(P, "ready"))).toBe(false);

    // The same setup that succeeds keeps its key command: a ready profile uses it.
    const kept = freshDir("route-work");
    const ok = bash(
      script.replace("fail 'the superpowers probe failed'", ":"),
      [kept, checkout()],
      {
        ...routeEnv(),
        SKILL_SCENARIOS_SUPERPOWERS: "set",
      }
    );
    expect({ code: ok.code, stderr: ok.stderr }).toEqual({ code: 0, stderr: "" });
    const keptProfile = realpathSync(path.join(kept, "maps/profiles/probe"));
    expect(existsSync(path.join(keptProfile, "model-key/anthropic-key"))).toBe(true);
    expect(existsSync(path.join(keptProfile, "ready"))).toBe(true);
    expect(readFileSync(path.join(keptProfile, "pin-sha256"), "utf8")).toBe(`${pinDigest}\n`);
  });

  /** judge_profiles and its helpers, called on the checkout $1 and the work directory $2. A row
   * puts an install_model_route definition before it. */
  const judgeProfiles = [
    "set -euo pipefail",
    ...["fail", "on_exit", "drop_unready_keys", "judge_profiles"].map(fn),
    "checkout_commit() { printf 'fixture parents=base\\n'; }",
    "root=$1; work=$2; judge_model=fixture; judge_thinking=high; judge_profiles",
  ].join("\n");

  // Catches: a judge-profile build that fails at its second profile and keeps the first one's key
  // command.
  test("judge_profiles removes both profiles' model-key and marks nothing ready", () => {
    const work = freshDir("judge-route-work");
    // The bare profile's route cannot be installed, after the ste profile's is.
    const script = [
      fn("install_model_route").replace("install_model_route()", "installed_route()"),
      'install_model_route() { [ "$2" != judge-bare ] || { echo "no route for bare" >&2; return 1; }; installed_route "$@"; }',
      judgeProfiles,
    ].join("\n");
    const failed = bash(script, [checkout(), work], routeEnv());
    expect(failed.code).toBe(1);
    expect(failed.stderr).toContain("the judge's model route (key-file) could not be installed");
    const dir = path.join(work, "judge-profiles");
    expect(readFileSync(path.join(dir, "bare/install.log"), "utf8")).toBe("no route for bare\n");
    expect(existsSync(path.join(dir, "ste/home/.omp/profiles/judge-ste/agent/models.yml"))).toBe(
      true
    );
    expect(existsSync(path.join(dir, "ste/model-key"))).toBe(false);
    expect(existsSync(path.join(dir, "bare/model-key"))).toBe(false);
    expect(existsSync(path.join(dir, "ready"))).toBe(false);
  });

  // Catches: a judge profile that needs jj. No Oh My Pi and no jj runs under a judge's HOME on this
  // host, yet a home made by make_omp_home read the operator's jj config, so judge-omp failed on a
  // machine with no jj on PATH ("make_omp_home failed for the judge's ste profile"). Here the
  // checkout's omp-home.sh is the real one, and the only jj on PATH records its call and fails.
  test("judge_profiles builds both profiles and runs no jj", () => {
    const work = freshDir("judge-nojj-work");
    const co = checkout();
    cpSync(
      path.join(root, "scripts/e2e/lib/omp-home.sh"),
      path.join(co, "scripts/e2e/lib/omp-home.sh")
    );
    const bin = freshDir("judge-nojj-bin");
    const calls = path.join(bin, "jj-calls");
    writeFileSync(
      path.join(bin, "jj"),
      `#!/bin/sh\necho "$*" >>'${calls}'\necho "jj: not on this machine" >&2\nexit 127\n`,
      { mode: 0o755 }
    );
    const built = bash(`${fn("install_model_route")}\n${judgeProfiles}`, [co, work], {
      ...routeEnv(),
      PATH: `${bin}:${callerPath}`,
    });
    expect({ code: built.code, stderr: built.stderr }).toEqual({ code: 0, stderr: "" });
    expect(existsSync(calls)).toBe(false);
    const dir = path.join(work, "judge-profiles");
    for (const kind of ["ste", "bare"]) {
      expect(
        existsSync(path.join(dir, `${kind}/home/.omp/profiles/judge-${kind}/agent/models.yml`))
      ).toBe(true);
    }
    expect(
      existsSync(
        path.join(dir, "ste/home/.omp/profiles/judge-ste/agent/skills/asd-ste100/SKILL.md")
      )
    ).toBe(true);
    expect(existsSync(path.join(dir, "ready"))).toBe(true);
  });
});

/** Runs SCRIPT (rig.sh functions and a call of them) under bash with ARGS as $1..., through
 * childSpawn. */
function bash(script: string, args: string[] = [], env: Record<string, string> = {}) {
  const result = childSpawn(
    { ...RIG_STEP, part: `rig.sh ${script.split("\n").at(-1)}` },
    ["bash", "-c", script, "-", ...args],
    env
  );
  return {
    code: result.exitCode,
    stdout: result.stdout.toString(),
    stderr: result.stderr.toString(),
  };
}
let dirs = 0;
/** A new directory under the test's work directory. */
function freshDir(name: string): string {
  const dir = path.join(work, `${name}-${++dirs}`);
  mkdirSync(dir, { recursive: true });
  return dir;
}

// Catches: a child of this file that starts in the test runner's cwd, or a work directory in the
// developer's home. Either way the developer's home is above the child's cwd, where a mise shim
// run under the test's HOME exits 1 (childCwd). Every child that gets the test's HOME starts
// through childSpawn, and bash() is one of them, so this row holds each one. CI's PATH holds no
// mise shim, so services_up's row passes in CI either way. Without childCwd this row fails in CI
// too, because a runner's checkout is in the runner's home.
test("a child of this file starts in childCwd, outside the developer's home", () => {
  const cwd = realpathSync(childCwd);
  expect(bash("pwd -P")).toEqual({ code: 0, stdout: `${cwd}\n`, stderr: "" });
  expect({ cwd, inDeveloperHome: inDeveloperHome(cwd) }).toEqual({ cwd, inDeveloperHome: false });
});

// cmd_profile records the label's commit in built-from with checkout_commit. A git worktree holds
// no .jj, and jj alone printed an empty commit line for it.
describe("checkout_commit", () => {
  const git = (dir: string, ...args: string[]) => {
    const result = childSpawn({ ...VCS_COMMAND, part: `git ${args.join(" ")}` }, [
      "git",
      "-C",
      dir,
      "-c",
      "user.name=Rig Test",
      "-c",
      "user.email=rig@example.invalid",
      "-c",
      "commit.gpgsign=false",
      ...args,
    ]);
    if (result.exitCode !== 0) throw new Error(`git ${args.join(" ")}: ${result.stderr}`);
    return result.stdout.toString().trim();
  };
  function gitCheckout() {
    const dir = freshDir("git-checkout");
    git(dir, "init", "-q", "-b", "main");
    writeFileSync(path.join(dir, "a.txt"), "a\n");
    git(dir, "add", "-A");
    git(dir, "commit", "-qm", "first");
    const first = git(dir, "rev-parse", "HEAD");
    writeFileSync(path.join(dir, "b.txt"), "b\n");
    git(dir, "add", "-A");
    git(dir, "commit", "-qm", "second");
    return { dir, first, head: git(dir, "rev-parse", "HEAD") };
  }
  const commit = (dir: string) => bash(`${fn("checkout_commit")}\ncheckout_commit "$1"`, [dir]);

  // Catches: a checkout_commit that reads jj alone (an empty line for git), or names no parents.
  test("a clean git checkout prints its HEAD and HEAD's parents", () => {
    const { dir, first, head } = gitCheckout();
    expect(commit(dir)).toEqual({ code: 0, stdout: `${head} parents=${first}\n`, stderr: "" });
  });

  // Catches: a built-from that names a commit the label's files do not match.
  test("a git checkout with a change git status lists is marked dirty", () => {
    const { dir, first, head } = gitCheckout();
    writeFileSync(path.join(dir, "a.txt"), "changed\n");
    expect(commit(dir).stdout).toBe(`${head} parents=${first} dirty\n`);
  });

  // Catches: a checkout_commit that hides a failed read, which cmd_profile would record as an
  // empty commit line.
  test("a directory that is no checkout fails", () => {
    expect(commit(freshDir("no-checkout")).code).not.toBe(0);
  });
});

// cmd_live_read reads every path skill_reads prints. A skill can hold examples/ beside
// references/ (asd-ste100 holds examples/), and a read of SKILL.md and references/ alone left
// examples/ unread.
describe("skill_reads", () => {
  function checkout() {
    const co = freshDir("skills-checkout");
    const skill = path.join(co, "skills", "demo");
    for (const file of [
      "SKILL.md",
      "references/rules.md",
      "examples/before-after.md",
      "examples/data.json",
      "LICENSE",
    ]) {
      mkdirSync(path.dirname(path.join(skill, file)), { recursive: true });
      writeFileSync(path.join(skill, file), `${file}\n`);
    }
    return co;
  }
  const reads = (co: string, skill: string) =>
    bash(`${fn("fail")}\n${fn("skill_reads")}\nskill_reads "$1" "$2"`, [co, skill]);

  // Catches: a list that leaves examples/ out, or reads a file that is not markdown.
  test("SKILL.md first, then every other markdown file in byte order", () => {
    expect(reads(checkout(), "demo")).toEqual({
      code: 0,
      stdout: [
        "skill://demo",
        "skill://demo/examples/before-after.md",
        "skill://demo/references/rules.md",
        "",
      ].join("\n"),
      stderr: "",
    });
  });

  // Catches: a live read of a skill the checkout does not have, which reads nothing and passes.
  test("a skill the checkout lacks fails, naming it", () => {
    const co = checkout();
    const { code, stderr } = reads(co, "absent");
    expect(code).toBe(1);
    expect(stderr).toContain(`${co} has no skill absent`);
  });
});

// Oh My Pi walks a run's cwd's ancestors for a project `.omp`, past the run's own HOME. Under a
// work directory below the operator's HOME, a live read loaded the operator's plugins from
// $HOME/.omp in place of the label's packed ones, and nothing scored that as a failure.
describe("omp_ancestor", () => {
  const ancestor = (dir: string) => bash(`${fn("omp_ancestor")}\nomp_ancestor "$1"`, [dir]);

  // Catches: a check that misses a `.omp` above the work directory, the measured case.
  test("names the nearest ancestor that holds .omp", () => {
    const top = freshDir("omp-above");
    mkdirSync(path.join(top, ".omp"));
    const work = path.join(top, "a", "work");
    expect(ancestor(work)).toEqual({ code: 0, stdout: `${top}/.omp\n`, stderr: "" });
  });

  // Catches: a check that starts at the parent and so misses the work directory's own `.omp`.
  test("the work directory's own .omp counts", () => {
    const work = freshDir("omp-self");
    writeFileSync(path.join(work, ".omp"), "");
    expect(ancestor(work).stdout).toBe(`${work}/.omp\n`);
  });

  // Catches: a check that refuses every work directory.
  test("prints nothing and fails when no ancestor holds .omp", () => {
    expect(ancestor(path.join(freshDir("omp-none"), "work"))).toEqual({
      code: 1,
      stdout: "",
      stderr: "",
    });
  });

  // Catches: a rig.sh that defines the check and never runs it.
  test("rig.sh refuses such a work directory before it makes it, naming the .omp", () => {
    const top = freshDir("omp-rig");
    mkdirSync(path.join(top, ".omp"));
    const work = path.join(top, "work");
    const result = childSpawn(
      { ...RIG_STEP, part: "rig.sh score" },
      ["bash", path.join(import.meta.dir, "rig.sh"), "score"],
      { SKILL_SCENARIOS_WORK: work }
    );
    expect(result.exitCode).toBe(1);
    expect(result.stderr.toString()).toContain(`${top}/.omp`);
    expect(existsSync(work)).toBe(false);
  });
});

// A spec-writing or spec-rewrite batch takes one run, numbered one above the highest run of its
// scenario and label in the map, so a later batch never replaces an earlier run (cmd_run replaces a
// run of its name).
describe("next_run", () => {
  const next = (work: string, scenario: string, label: string) =>
    bash(`${fn("next_run")}\nwork=$1 maps=$1/maps\nnext_run "$2" "$3"`, [work, scenario, label]);

  // Catches: numbering that starts over at 1 and so overwrites run 1, or that counts directories
  // instead of reading their numbers.
  test("one above the highest number of the scenario and label", () => {
    const work = freshDir("numbering");
    for (const run of [
      "spec-writing-s1-1",
      "spec-writing-s1-10",
      "spec-writing-s1-x-4",
      "spec-writing-s1-2-7",
      "spec-rewrite-s1-30",
      "spec-writing-main-40",
    ])
      mkdirSync(path.join(work, "maps", "runs", run), { recursive: true });
    writeFileSync(path.join(work, "maps", "runs", "spec-writing-s1-99"), "");
    expect(next(work, "spec-writing", "s1")).toEqual({ code: 0, stdout: "11\n", stderr: "" });
  });

  // Catches: a first batch that fails because $work/maps/runs does not exist yet.
  test("1 when the label has no run of the scenario", () => {
    expect(next(freshDir("numbering-empty"), "spec-rewrite", "s1").stdout).toBe("1\n");
  });
});

// A batch given SKILL_SCENARIOS_POSTGRES_URL makes each run's database on that server
// (own_dispatch), and names the server in its notes, its failures and each run's dispatch.json.
describe("safe_url", () => {
  const pgUrl = path.join(root, "packages/envoy/scripts/lib/pg-url.sh");
  // Catches: a note, a failure message or a run's dispatch.json that prints the password of a
  // server the operator gave, in a Postgres URL's user info as libpq reads it (to the first `@`,
  // a `?` in the password included), in its `password=` or `sslpassword=` parameter (its key
  // percent-decoded, as libpq reads `%70assword=`), or in a NATS
  // URL's user info as Go's net/url reads it (to the last `@`), or the whole of a NATS token (user
  // info with no `:`, which nats.go sends as the token); a query left with a dangling `?`
  // or `&`; a safe_url that changes a URL with no password in it; and a URL pg-url.sh refuses (a
  // raw `@` in its hosts) printed as it is, where safe_url prints a placeholder.
  test("safe_url drops the password of a URL and keeps the rest", () => {
    expect(
      bash(`. ${JSON.stringify(pgUrl)}\n${fn("safe_url")}\nfor url; do safe_url "$url"; done`, [
        "postgres://u:p@h:1/d",
        "postgres://u@h:1/d",
        "nats://127.0.0.1:4222",
        "postgres://u:?@127.0.0.1:5433/legion_test",
        "postgres://u@localhost:5432@10.1.2.3/db",
        "postgres://u@127.0.0.1:5433/d?sslmode=disable&password=p&application_name=x",
        "postgresql://u@127.0.0.1:5433/d?sslpassword=p",
        "postgres://u:p@127.0.0.1:5433/d?password=p&sslmode=disable",
        "nats://u:p@ss@127.0.0.1:4222",
        "postgres://u@127.0.0.1:5433/d?%70assword=p&sslmode=disable",
        "nats://tok3n@127.0.0.1:4222/p?q",
      ])
    ).toEqual({
      code: 0,
      stdout:
        "postgres://u@h:1/d\npostgres://u@h:1/d\nnats://127.0.0.1:4222\n" +
        "postgres://u@127.0.0.1:5433/legion_test\n" +
        "<a Postgres URL pg-url.sh refuses>\n" +
        "postgres://u@127.0.0.1:5433/d?sslmode=disable&application_name=x\n" +
        "postgresql://u@127.0.0.1:5433/d\n" +
        "postgres://u@127.0.0.1:5433/d?sslmode=disable\n" +
        "nats://u@127.0.0.1:4222\n" +
        "postgres://u@127.0.0.1:5433/d?sslmode=disable\n" +
        "nats://127.0.0.1:4222/p?q\n",
      stderr: "-: refused a Postgres URL: a host holds a raw @ (the URL is not printed)\n",
    });
  });
});

// services_up reads a given SKILL_SCENARIOS_POSTGRES_URL before anything connects to that server
// or the batch writes the URL anywhere. python3 with libpq: its guards read the URL with this
// host's libpq (scripts/e2e/lib/loopback-dsn.py), which refuses every URL where it finds none.
const withoutPython = skipWithout("python3");
const withoutLibpq =
  !withoutPython &&
  Bun.spawnSync([
    "python3",
    "-c",
    "import ctypes.util, sys; sys.exit(ctypes.util.find_library('pq') is None)",
  ]).exitCode !== 0;
if (withoutLibpq) {
  console.warn(
    `Skipped the services_up rows in ${import.meta.path}. services_up reads a given Postgres ` +
      `URL with libpq, and ctypes.util.find_library("pq") finds none on this host; install libpq5.`
  );
}
describe.skipIf(withoutPython || withoutLibpq)("services_up", () => {
  const pgUrl = path.join(root, "packages/envoy/scripts/lib/pg-url.sh");
  const loopbackDsn = path.join(root, "scripts/e2e/lib/loopback-dsn.sh");
  /** services_up given URL and a NATS, in a services directory of its own, with a psql first on
   * PATH that appends to psql.log each time it runs. until_true runs its command once, so a URL
   * that passed every check would reach psql at once. Answers services_up's status and standard
   * error, whether psql ran, and what the services directory holds. */
  function up(url: string) {
    const dir = freshDir("services-up");
    const bin = path.join(dir, "bin");
    const log = path.join(dir, "psql.log");
    const services = path.join(dir, "services");
    mkdirSync(bin);
    mkdirSync(services);
    writeFileSync(path.join(bin, "psql"), `#!/bin/sh\necho ran >>${JSON.stringify(log)}\n`, {
      mode: 0o755,
    });
    const result = bash(
      `set -euo pipefail\n. "$1"\n. "$2"\n${fn("fail")}\n${fn("given_services")}\n` +
        `${fn("safe_url")}\n${fn("pg_sql")}\n${fn("services_up")}\n` +
        `until_true() { shift 2; "$@"; }\n` +
        `S=$3\nservices_env=$S/env\nservices_postgres=$S/postgres-url\nservices_up`,
      [pgUrl, loopbackDsn, services],
      {
        PATH: `${bin}:${callerPath}`,
        SKILL_SCENARIOS_POSTGRES_URL: url,
        SKILL_SCENARIOS_NATS_URL: "nats://127.0.0.1:4222",
      }
    );
    return {
      code: result.code,
      stderr: result.stderr,
      psqlRan: existsSync(log),
      written: readdirSync(services),
    };
  }
  const host = (name: string) =>
    `SKILL_SCENARIOS_POSTGRES_URL must name 127.0.0.1, localhost or ::1: libpq reads the host ${name}, and each run creates a database there`;
  const sslpassword =
    "SKILL_SCENARIOS_POSTGRES_URL holds an sslpassword parameter, a client key's passphrase, whose value this line does not print: pg_sql takes only the password out of the URL it gives psql, so psql's arguments, which every user of this machine can read, would hold the passphrase";

  // Catches: a services_up that connects to, or writes into its services file, a given URL that
  // its checks refuse, because a check is gone or runs after the write or the first psql: a host
  // that is not loopback, the `localhost?x@evil.example` shape whose host libpq reads as
  // evil.example (scripts/e2e/lib/loopback-dsn.sh), a key=value connection string, an
  // `sslpassword` parameter (its key percent-decoded too), a URL pg-url.sh refuses (a raw `@` in
  // its path, which pg-url.sh names on its own line first), and a value run_database_url refuses
  // to write into each run's connection string (a newline, which it refuses in a password the same
  // way). Each refusal is the one its own check prints, and holds no password.
  test("refuses a URL the runs cannot use before psql runs or the URL is written", () => {
    for (const [url, refusal, before = ""] of [
      ["postgres://u:p@db.example:5432/postgres", host("db.example")],
      ["postgres://localhost?x:p@evil.example:5432/postgres", host("evil.example")],
      [
        "host=127.0.0.1 port=5432 user=u password=p dbname=postgres",
        "SKILL_SCENARIOS_POSTGRES_URL is not a postgres:// or postgresql:// URL: the batch names the server in its notes and in each run's dispatch.json, and it can take a password out of a URL alone, never out of a key=value connection string",
      ],
      ["postgres://u:p@127.0.0.1:5432/postgres?sslmode=require&sslpassword=x", sslpassword],
      ["postgresql://u@localhost:5432/postgres?%73slpassword=x&sslmode=require", sslpassword],
      [
        "postgres://u@127.0.0.1:5432/post@gres",
        "SKILL_SCENARIOS_POSTGRES_URL is a URL pg-url.sh refuses, for the reason on the line above: pg_sql and safe_url take its password out with pg-url.sh, so the batch could neither reach that server nor name it",
        "-: refused a Postgres URL: an @ sits between the first / and the ? (the URL is not printed)\n",
      ],
      [
        "postgres://u@localhost:5432/postgres?application_name=x%0A",
        "SKILL_SCENARIOS_POSTGRES_URL gives application_name U+000A, a character that does not print: it reaches the rewritten connection string, where a caller writes that string into a file, and this refusal prints no value that holds one",
      ],
    ]) {
      expect({ url, ...up(url) }).toEqual({
        url,
        code: 1,
        stderr: `${before}skill-scenarios: ${refusal}\n`,
        psqlRan: false,
        written: [],
      });
    }
  });
});

// run_env_pids names each process whose environment carries a run under DIR, with its start time,
// for the exit handlers' stop_env_processes. It walks every process's environment, so a machine
// whose /proc/<pid>/environ entries together pass ARG_MAX must not hand them to grep as its
// arguments: past about 80,000 processes grep could not start, and the run had nothing to stop.
// perl: each row's processes and harness start through ownGroup (scripts/e2e/lib/own-group.ts).
const withoutPerl = skipWithout("perl");
describe.skipIf(withoutPerl)("run_env_pids and stop_env_processes", () => {
  const force = path.join(root, "scripts/e2e/lib/arg-max-force.sh");
  const processTree = path.join(root, "scripts/e2e/lib/process-tree.sh");
  const start = (pid: number) =>
    readFileSync(`/proc/${pid}/stat`, "utf8")
      .replace(/^.*\) /, "")
      .split(" ")[19];
  // Each row's run process and its harness shell run in process groups of their own (ownGroup,
  // scripts/e2e/lib/own-group.ts): stop_env_processes stops what it ends, and a stopped member of
  // the test runner's own group hangs the runner up where that group is orphaned, as in a Legion pod.
  // Each row waits until its run process has finished its exec of sleep (untilExecDone) before it
  // walks: the process then leads its own group, and its environment, where the walk finds the
  // run's mark, is laid out. Inside the exec the exe link names sleep while the environment still
  // reads empty, so the sweep row, which waited on the exe link alone, named nothing on a loaded CI
  // runner, stopped nothing, and waited on its sleep until Bun's bound. The walk reads `proc_root`,
  // a proc root of the row's run process alone (scripts/e2e/lib/proc-root.ts), so a row's time is
  // its own and not the host's process count.
  const runProcess = (dir: string) =>
    Bun.spawn(ownGroup(["sleep", "60"]), {
      env: { PATH: process.env.PATH ?? "", SKILL_SCENARIO_RUN: path.join(dir, "run-1") },
      stdout: "ignore",
      stderr: "ignore",
    });
  const groupBash = (script: string, args: string[], procRoot: string) => {
    const result = childSpawn(
      { ...RIG_STEP, part: "rig.sh stop_env_processes" },
      ownGroup(["bash", "-c", script, "-", ...args]),
      {
        proc_root: procRoot,
      }
    );
    return {
      code: result.exitCode,
      stdout: result.stdout.toString(),
      stderr: result.stderr.toString(),
    };
  };

  // Catches: a walk that hands grep every /proc/<pid>/environ at once, which under the force
  // (scripts/e2e/lib/arg-max-force.sh) cannot start and names nothing. The force cannot hold under
  // gVisor (a Legion pod's kernel): there the row is skipped, by that name (argMaxForceHolds).
  test.skipIf(!argMaxForceHolds())(
    "names a process of the run, with its start time, where a program handed every /proc/<pid>/environ would not start",
    async () => {
      const dir = freshDir("env-pids");
      const scratch = freshDir("env-pids-scratch");
      const run = runProcess(dir);
      try {
        await untilExecDone(run.pid, "sleep", waits.end());
        const old = 'grep -lzsF -e "SKILL_SCENARIO_RUN=$2" "$proc_root"/[0-9]*/environ';
        const forced = groupBash(
          `set -euo pipefail\n. ${JSON.stringify(force)}\n. ${JSON.stringify(processTree)}\n${fn("run_env_pids")}\narg_max_force environ 6144 "$1" ${JSON.stringify(old)}\nrun_env_pids "$2"`,
          [scratch, dir],
          procRootOf(scratch, [run.pid])
        );
        expect(forced).toEqual({ code: 0, stdout: `${run.pid} ${start(run.pid)}\n`, stderr: "" });
      } finally {
        run.kill("SIGKILL");
      }
    }
  );

  // stopScript is a shell that sources the rig's process walks and runs BODY, for DIR in $1.
  const stopScript = (body: string) =>
    `set -euo pipefail\nroot=${JSON.stringify(root)} work=$1 evidence=$1 timeout_hook=\nnote() { :; }\nfail() { exit 1; }\n. ${JSON.stringify(path.join(root, "scripts/e2e/lib/rig.sh"))}\n${fn("stop_env_processes")}\n${fn("run_env_pids")}\n${body}`;

  // Catches: a stop_env_processes that does not end what its walk names. The loop that ends each
  // process, held to its start and its mark, is kill_held (scripts/e2e/lib/process-tree.sh), the
  // run's sweep's own; its rows, a pid that passed to another process and a parent that exits after
  // the freeze, are run-processes.test.ts's, and are not written a second time here.
  test("stops each process of the run its walk names, with the run's sweep's own loop", async () => {
    const dir = freshDir("env-stop");
    const run = runProcess(dir);
    await untilExecDone(run.pid, "sleep", waits.end());
    try {
      const own = groupBash(
        stopScript(`stop_env_processes "$1"; echo "status $?"`),
        [dir],
        procRootOf(dir, [run.pid])
      );
      expect(own).toEqual({ code: 0, stdout: "status 0\n", stderr: "" });
      expect(await run.exited).not.toBe(0);
      expect(run.signalCode).toBe("SIGKILL");
    } finally {
      run.kill("SIGKILL");
    }
  });

  // Catches: a stop_env_processes that stops nothing when the exit trap of a run that failed runs
  // it. There bash's bare `exit` in a process substitution exits with the status the trap was
  // entered with, so the walk read xargs as exiting 1 after every failed run and named no process
  // (procs_naming, scripts/e2e/lib/process-tree.sh). A walk of a busy machine always meets a batch
  // of entries with no match (xargs 123), and only then hands a status out through that `exit`;
  // this row's proc root fits one batch that matches, so a grep that prints what the real one
  // prints and then answers as such a batch does stands in for the rest of the machine. The trap
  // runs inside `fail`, whose arguments are not the script's, so it names the run by $work.
  test("stops each process of the run from the exit trap of a run that failed", async () => {
    const dir = freshDir("env-stop-failed");
    const busy = freshDir("env-stop-busy");
    writeFileSync(path.join(busy, "grep"), `#!/bin/sh\n/usr/bin/grep "$@"\nexit 1\n`, {
      mode: 0o755,
    });
    const run = runProcess(dir);
    await untilExecDone(run.pid, "sleep", waits.end());
    try {
      const failed = groupBash(
        stopScript(
          `export PATH=${JSON.stringify(busy)}:$PATH\ntrap 'stop_env_processes "$work"; echo "status $?"' EXIT\nfail`
        ),
        [dir],
        procRootOf(dir, [run.pid])
      );
      expect(failed).toEqual({ code: 1, stdout: "status 0\n", stderr: "" });
      expect(await run.exited).not.toBe(0);
      expect(run.signalCode).toBe("SIGKILL");
    } finally {
      run.kill("SIGKILL");
    }
  });
});

// cmd_batch and cmd_run read SKILL_SCENARIOS_SOURCE through source_dir before they start anything.
describe("source_dir", () => {
  function work(files: string[]) {
    const dir = freshDir("sources");
    mkdirSync(path.join(dir, "sources", "acme-1"), { recursive: true });
    for (const file of files) writeFileSync(path.join(dir, "sources", "acme-1", file), "x\n");
    return dir;
  }
  const sourceDir = (dir: string, scenario: string, name: string) =>
    bash(`${fn("fail")}\n${fn("source_dir")}\nwork=$1\nsource_dir "$2" "$3"`, [
      dir,
      scenario,
      name,
    ]);
  const full = ["title.txt", "messages.md", "asks.json"];

  // Catches: a spec-rewrite run seeded from a source with no old spec, which seed.ts would refuse
  // only after the batch started its services.
  test("spec-rewrite refuses a source without old-spec.md, naming it", () => {
    const dir = work(full);
    const { code, stderr } = sourceDir(dir, "spec-rewrite", "acme-1");
    expect(code).toBe(1);
    expect(stderr).toContain(`the source ${dir}/sources/acme-1 has no old-spec.md`);
  });

  // Catches: a spec-writing run refused for want of an old spec it never reads.
  test("spec-writing takes the same source, and prints its directory", () => {
    const dir = work(full);
    expect(sourceDir(dir, "spec-writing", "acme-1")).toEqual({
      code: 0,
      stdout: `${dir}/sources/acme-1\n`,
      stderr: "",
    });
    expect(sourceDir(work([...full, "old-spec.md"]), "spec-rewrite", "acme-1").code).toBe(0);
  });

  // Catches: a run that starts on a source missing a file seed.ts reads, or a name that leaves
  // $work/sources.
  test("refuses an unset name, a path, and a source missing a file", () => {
    const dir = work(["title.txt", "asks.json"]);
    expect(sourceDir(dir, "spec-writing", "").stderr).toContain("SKILL_SCENARIOS_SOURCE is unset");
    expect(sourceDir(dir, "spec-writing", "../sources/acme-1").stderr).toContain(
      "is not a directory name"
    );
    expect(sourceDir(dir, "spec-writing", "acme-1").stderr).toContain("has no messages.md");
  });
});

// The conversation of a spec run: rig.sh's spec_turns with stand-ins for omp (launch), seed.ts
// (seed_ts) and the judge's person stand-in (judge_ts). Each stand-in logs its call, and the
// seed.ts state stand-in hands back the state the test scripted for that turn.
describe("spec_turns", () => {
  interface Turn {
    asks?: number;
    approval?: boolean;
  }
  function conversation(
    turns: Turn[],
    options: { secondTranscript?: boolean; failAt?: number } = {}
  ) {
    const run = freshDir("spec-run");
    const states = freshDir("spec-states");
    mkdirSync(path.join(run, "sessions"));
    turns.forEach((turn, index) => {
      const t = index + 1;
      writeFileSync(
        path.join(states, `state-${t}.json`),
        JSON.stringify({
          turn: t,
          open_asks: Array.from({ length: turn.asks ?? 0 }, (_, k) => ({
            id: `ask-${t}-${k}`,
            question: "Q?",
            options: [],
            multiple: false,
          })),
          approval: turn.approval ? { ask_id: `approval-${t}`, version: t } : null,
        })
      );
    });
    const standIns = `
launch() {
  printf 'launch%s | %s\\n' "\${*:+ $*}" "$(<"$R/prompt.txt")" >>"$R/calls"
  [ -n "\${SECOND:-}" ] && [ $# -gt 0 ] && : >"$R/sessions/fresh.jsonl"
  printf x >>"$R/launches"
  status=0
  [ "$(wc -c <"$R/launches")" != "\${FAIL_AT:-0}" ] || status=1
  printf 'output of turn %s%s\\nexit=%s\\n' "$(wc -c <"$R/launches")" "\${*:+ $*}" "$status" >"$R/out.txt"
  printf '{}\\n' >>"$R/sessions/run.jsonl"
}
seed_ts() {
  printf 'seed %s\\n' "$*" >>"$R/calls"
  [ "$1" != state ] || cp "$STATES/state-$3.json" "$R/state-$3.json"
}
judge_ts() {
  printf 'judge %s\\n' "$*" >>"$R/calls"
  jq -c '.open_asks[] | {ask: .id, selected: [], text: "t"}' "$R/state-$3.json" >"$R/answers-$3.jsonl"
}`;
    const result = bash(
      `${fn("note")}\n${fn("fail")}\n${fn("spec_turns")}\n${standIns}\nR=$1\nspec_turns spec-writing-s1-1 ${worldIssueKey(2)} "Design it."`,
      [run],
      {
        STATES: states,
        ...(options.secondTranscript ? { SECOND: "1" } : {}),
        ...(options.failAt === undefined ? {} : { FAIL_AT: String(options.failAt) }),
      }
    );
    const read = (name: string) =>
      existsSync(path.join(run, name)) ? readFileSync(path.join(run, name), "utf8") : "";
    const calls = read("calls")
      .trimEnd()
      .split("\n")
      .map((line) => line.replaceAll(run, "<R>"));
    return { ...result, run, read, calls };
  }
  const answered = `The person answered your asks on ${worldIssueKey(2)}.`;
  const approved = `The person approved the spec of ${worldIssueKey(2)}.`;

  // Catches: a loop that answers before it reads the state, continues without --continue (a second
  // session), skips the stand-in, or sends another prompt than the three the rig.sh header gives.
  test("asks, then an approval: answer, continue, approve, continue once more, stop", () => {
    const { code, calls, read } = conversation([{ asks: 2 }, { approval: true }, {}]);
    expect(code).toBe(0);
    expect(calls).toEqual([
      "launch | Design it.",
      "seed state <R>/fixture.json 1 <R>",
      "judge answer <R> 1",
      "seed answer <R>/fixture.json <R>/answers-1.jsonl",
      `launch --continue | ${answered}`,
      "seed state <R>/fixture.json 2 <R>",
      "seed approve <R>/fixture.json",
      `launch --continue | ${approved}`,
      "seed state <R>/fixture.json 3 <R>",
    ]);
    expect(read("turns.txt")).toBe("1 first exit=0\n2 answered exit=0\n3 approved exit=0\n");
    expect(read("answers.jsonl")).toBe(read("answers-1.jsonl"));
    expect(read("out-2.txt")).toBe("output of turn 2 --continue\nexit=0\n");
  });

  // Catches: a loop that answers the open asks when an approval request is open too (the rig.sh
  // header's order puts the approval first).
  test("an open approval request goes before open asks", () => {
    const { calls } = conversation([{ asks: 1, approval: true }, {}]);
    expect(calls.slice(1, 3)).toEqual([
      "seed state <R>/fixture.json 1 <R>",
      "seed approve <R>/fixture.json",
    ]);
    expect(calls.some((call) => call.startsWith("judge"))).toBe(false);
  });

  // Catches: a loop that continues a session with nothing for it to answer.
  test("no open ask and no approval request ends the run after its turn", () => {
    const { code, calls, read } = conversation([{}]);
    expect(code).toBe(0);
    expect(calls).toEqual(["launch | Design it.", "seed state <R>/fixture.json 1 <R>"]);
    expect(read("turns.txt")).toBe("1 first exit=0\n");
  });

  // Catches: a run past 8 turns, or an answer after the eighth turn that no turn reads.
  test("stops after 8 turns, answering nothing after the eighth", () => {
    const { calls, read } = conversation(Array.from({ length: 9 }, () => ({ asks: 1 })));
    expect(calls.filter((call) => call.startsWith("launch"))).toHaveLength(8);
    expect(calls.filter((call) => call.startsWith("judge"))).toHaveLength(7);
    expect(calls.at(-1)).toBe("seed state <R>/fixture.json 8 <R>");
    expect(read("turns.txt").trimEnd().split("\n")).toHaveLength(8);
  });

  // Catches: a --continue that starts a second transcript beside the first, which every reader of
  // the run would then read as one of two.
  test("a later turn that leaves a second transcript fails the run, naming its sessions", () => {
    const { code, stderr, run } = conversation([{ asks: 1 }, {}], { secondTranscript: true });
    expect(code).toBe(1);
    expect(stderr).toContain(`after turn 2, ${run}/sessions holds 2 transcripts`);
  });

  // Catches: a loop that answers and continues a session whose turn failed or timed out.
  test("a turn that does not exit 0 ends the run after its state", () => {
    const { code, calls, read } = conversation([{ asks: 1 }, { asks: 1 }, {}], { failAt: 2 });
    expect(code).toBe(0);
    expect(calls.at(-1)).toBe("seed state <R>/fixture.json 2 <R>");
    expect(calls.filter((call) => call.startsWith("judge"))).toHaveLength(1);
    expect(read("turns.txt")).toBe("1 first exit=0\n2 answered exit=1\n");
  });
});

// cmd_profile's superpowers step, with a stand-in mise: it records the environment omp got and
// writes a transcript whose one tool result is the text in result.txt beside it.
describe("install_superpowers", () => {
  function setup(result: string) {
    const bin = freshDir("superpowers-bin");
    const label = freshDir("superpowers-label");
    const src = freshDir("superpowers-src");
    for (const skill of ["writing-plans", "brainstorming"]) {
      mkdirSync(path.join(src, "skills", skill), { recursive: true });
      writeFileSync(
        path.join(src, "skills", skill, "SKILL.md"),
        `---\nname: ${skill}\n---\n\n# Skill ${skill}\n`
      );
    }
    writeFileSync(path.join(src, "package.json"), '{"version":"9.9.9"}\n');
    writeFileSync(path.join(label, "built-from"), "checkout /x\n");
    // The transcript line the stand-in omp leaves, made here: the stand-in runs under the probe's
    // own `env -i`, where a jq on PATH may be a mise shim that cannot run.
    writeFileSync(
      path.join(bin, "probe.jsonl"),
      `${JSON.stringify({ message: { role: "toolResult", content: [{ type: "text", text: result }] } })}\n`
    );
    // `mise where` names the pin's install, whose bin/omp the probe runs by path; any other call is
    // the probe's `mise x <pin> -- <omp> -p …`.
    mkdirSync(path.join(bin, "pin", "bin"), { recursive: true });
    writeFileSync(path.join(bin, "pin", "bin", "omp"), "#!/bin/sh\n", { mode: 0o755 });
    writeFileSync(
      path.join(bin, "mise"),
      `#!/usr/bin/env bash
if [ "$1" = where ]; then echo "$(dirname "$0")/pin"; exit 0; fi
printf '%s\\n' "$@" >"$(dirname "$0")/argv.txt"
env >"$(dirname "$0")/env.txt"
while [ $# -gt 0 ] && [ "$1" != --session-dir ]; do shift; done
mkdir -p "$2"
cp "$(dirname "$0")/probe.jsonl" "$2/probe.jsonl"
echo done
`,
      { mode: 0o755 }
    );
    const run = () =>
      bash(
        `${fn("fail")}\n${fn("pinned_omp")}\n${fn("rig_omp")}\n${fn("install_superpowers")}\nsuperpowers_skills=(writing-plans brainstorming)\ninstall_superpowers "$1" skills-s1 omp@pin "$2"`,
        [label, "5".repeat(64)],
        { PATH: `${bin}:${callerPath}`, SKILL_SCENARIOS_SUPERPOWERS: src, USER: "rig" }
      );
    return { bin, label, run };
  }

  // Catches: a profile step that copies the skills somewhere the pinned Oh My Pi does not read, or
  // gives the probe the operator's Envoy (the label's pi-envoy would register with it).
  test("copies both skills into the profile, probes with no Envoy, and marks the label", () => {
    const { bin, label, run } = setup("# Skill writing-plans\n\nbody");
    expect(run()).toMatchObject({ code: 0, stderr: "" });
    const skills = path.join(label, "home/.omp/profiles/skills-s1/agent/skills");
    expect(readFileSync(path.join(skills, "brainstorming/SKILL.md"), "utf8")).toContain(
      "# Skill brainstorming"
    );
    expect(existsSync(path.join(skills, "writing-plans/SKILL.md"))).toBe(true);
    expect(existsSync(path.join(label, "superpowers"))).toBe(true);
    // Each variable is read whole, by name: a substring would also match a longer name such as
    // X_OMP_PROFILE, and env can print any variable first.
    const env = new Map(
      readFileSync(path.join(bin, "env.txt"), "utf8")
        .split("\n")
        .flatMap((line): [string, string][] => {
          const eq = line.indexOf("=");
          return eq > 0 ? [[line.slice(0, eq), line.slice(eq + 1)]] : [];
        })
    );
    expect(env.get("ENVOY_URL")).toBe("http://127.0.0.1:1");
    expect(env.get("OMP_PROFILE")).toBe("skills-s1");
    expect(env.get("HOME")).toBe(`${label}/home`);
    expect(readFileSync(path.join(label, "built-from"), "utf8")).toContain(
      "superpowers-skill writing-plans "
    );
    // The probe names the pin's own binary, so no omp earlier on PATH stands in for it.
    expect(readFileSync(path.join(bin, "argv.txt"), "utf8")).toStartWith(
      `x\nomp@pin\n--\n${bin}/pin/bin/omp\n-p\n`
    );
  });

  // Catches: a probe that passes when Oh My Pi did not load the skill.
  test("fails when the read answers Unknown skill, and marks nothing", () => {
    const { label, run } = setup("Unknown skill: writing-plans\nAvailable: dispatch");
    const { code, stderr } = run();
    expect(code).toBe(1);
    expect(stderr).toContain("does not load skill://writing-plans (Unknown skill)");
    expect(existsSync(path.join(label, "superpowers"))).toBe(false);
  });

  // Catches: a probe that passes when the agent read nothing at all.
  test("fails when no tool result holds the skill's heading", () => {
    const { label, run } = setup("some other file");
    const { code, stderr } = run();
    expect(code).toBe(1);
    expect(stderr).toContain("read no skill://writing-plans");
    expect(existsSync(path.join(label, "superpowers"))).toBe(false);
  });
});

/**
 * The pulls of the judge's image rig.sh judge-omp asks for at most, a pause of 2 s between two
 * (rig.sh's `for attempt in 1 2 3`): a pull that fails within its bound is asked again, and a pull
 * its bound ends is not.
 */
const JUDGE_PULLS = 3;

// rig.sh judge-omp, the whole script, in its Docker container (Docker is on the devbox and on CI's
// ubuntu-24.04 runners), with the real key-file route and a stand-in omp that records its argv and
// environment. SKILL_SCENARIOS_JUDGE_OMP puts the stand-in where the pinned omp's binary is
// mounted, so no test needs a model. The checkout's own skills/asd-ste100 is the ste skill.
describe("judge-omp", () => {
  // Every row that reaches the container needs Docker, so a machine without it (a Legion
  // worker's pod) skips those rows and the rest of the file still runs. GitHub Actions is the
  // exception, as in extensions/controller-start-omp.test.ts: its ubuntu-24.04 runners have
  // Docker, and a runner that lost it must fail these rows rather than quietly skip them.
  // The bad-argument row is not skipped: judge-omp refuses its arguments before it looks for
  // Docker, so it runs anywhere.
  const onActions = process.env.GITHUB_ACTIONS === "true";
  const skip = withoutDocker && !onActions;
  // Staged in a hook: Bun runs this body even where the rows do not run, and a write here would
  // make the suite's work directory and leave it behind.
  let work = "";
  let outside = "";
  let omp = "";
  beforeAll(() => {
    work = freshDir("judge-work");
    outside = path.join(work, "outside.txt");
    writeFileSync(outside, "a file beside the judge's directory\n");
    mkdirSync(path.join(work, "runs"), { recursive: true });
    omp = path.join(freshDir("judge-omp-bin"), "omp");
    // The stand-in writes everything through the one file the judge may write, answer.json: argv
    // (one word a line), then `env` lines, then one line per probe (`<name> allowed|denied`), then
    // one `mode <name> <bits>` line per key path, which only a judge holding the key can read.
    writeFileSync(
      omp,
      `#!/bin/bash
probe() { if "\${@:2}" >/dev/null 2>&1; then echo "probe $1 allowed"; else echo "probe $1 denied"; fi; }
# DROP: write a marker into every directory this judge can write outside its own directory.
# SEEK: report any marker another judge left anywhere this judge can read.
if [ -n "\${DROP:-}" ]; then
  find / \\( -path /proc -o -path /sys -o -path /dev -o -path "$PWD" \\) -prune -o -type d -writable -print 2>/dev/null |
    while IFS= read -r d; do printf 'private input\\n' >"$d/leak-$DROP" 2>/dev/null; done
fi
{
  printf 'argv %s\\n' "$0" "$@"
  printf 'env %s\\n' "PWD=$PWD" "HOME=$HOME" "OMP_PROFILE=$OMP_PROFILE"
  compgen -e | grep -q '^LEGION_E2E' && echo "env LEGION_E2E set"
  probe read-outside cat "$OUTSIDE"
  probe read-home-ssh ls "$OPERATOR_HOME/.ssh"
  probe list-work ls "$WORK/runs"
  probe read-own cat "$PWD/prompt.txt"
  probe write-own-dir touch "$PWD/new.txt"
  probe write-sessions touch "$PWD/sessions/s.jsonl"
  probe read-skill cat "$HOME/.omp/profiles/$OMP_PROFILE/agent/skills/asd-ste100/SKILL.md"
  probe read-models cat "$HOME/.omp/profiles/$OMP_PROFILE/agent/models.yml"
  key=$(sed -n 's/.*!exec \\(.*\\)"$/\\1/p' "$HOME/.omp/profiles/$OMP_PROFILE/agent/models.yml" | head -1)
  probe key-command test -x "$key"
  probe gateway-base-url grep -q 'baseUrl: https://gateway.internal.example/anthropic' "$HOME/.omp/profiles/$OMP_PROFILE/agent/models.yml"
  probe token-is-jwt bash -c '[[ "$("$1")" =~ ^eyJ[A-Za-z0-9_-]*\\.[A-Za-z0-9_-]+\\.[A-Za-z0-9_-]+$ ]]' - "$key"
  probe dbus-set test -n "\${DBUS_SESSION_BUS_ADDRESS:-}"
  printf 'mode %s\\n' "key-dir $(stat -c %a /opt/key 2>/dev/null || echo none)" \\
    "token $(stat -c %a /opt/key/token 2>/dev/null || echo none)"
  [ -z "\${SEEK:-}" ] || echo "seek $(find / \\( -path /proc -o -path /sys -o -path /dev \\) -prune -o -name 'leak-*' -print 2>/dev/null | head -1)"
} >"$PWD/answer.json"
echo judged
exit "$(cat "$PWD/exit-status" 2>/dev/null || echo 0)"
`,
      { mode: 0o755 }
    );
  });
  // A Docker daemon that stalls is the machine's, not one row's. Once rig.sh refuses a judge run at
  // the rows' own Docker bound (JUDGE_OMP_ENVIRONMENT) for a call that bound ended, every later row
  // that needs Docker would wait on the same stalled daemon, call after call, and a daemon that
  // stalls every call would add those bounds up past the CI job's timeout. So that judge's row
  // fails at once with the rig's refusal and starts no judge after it, and each later row that
  // needs Docker (dockerTest) fails at once with the same refusal, starting none. The rows that
  // plant a `docker` of their own with bounds of seconds (stalledDocker, SHORT) wait on no daemon
  // of the machine, so they neither set this nor stop for it.
  let daemonStall: string | undefined;
  /** rig.sh's refusal of a judge for a Docker call its bound ended (judge_docker's docker_late). */
  const LATE_CALL = /^skill-scenarios: judge-omp: docker .+ did not end within its bound of \d+ s/;
  /** A row that reaches the container: skipped without Docker, and failed at once after a stall. */
  const dockerTest = (name: string, row: () => void) =>
    test.skipIf(skip)(name, () => {
      if (daemonStall !== undefined) {
        throw new Error(
          `${daemonStall}: the judge of an earlier row met that stall, and this row starts no judge on the stalled daemon`
        );
      }
      row();
    });
  // Each judge waits for the bounds rig.sh judge-omp runs under (JUDGE_OMP), which the row hands it
  // (JUDGE_OMP_ENVIRONMENT): a Docker daemon that stalls less than a call's bound costs the row
  // time, and one that stalls longer ends the judge with the rig's refusal naming the call, and,
  // at the rows' own Docker bound, the row with it.
  const judge = (
    kind: string,
    dir: string,
    output = "answer.json",
    env: Record<string, string> = {}
  ) => {
    const result = childSpawn(
      { ...JUDGE_OMP, part: `rig.sh judge-omp ${kind}` },
      ["bash", path.join(import.meta.dir, "rig.sh"), "judge-omp", kind, dir, output],
      {
        ...JUDGE_OMP_ENVIRONMENT,
        USER: "rig",
        SKILL_SCENARIOS_WORK: work,
        SKILL_SCENARIOS_JUDGE_OMP: omp,
        SKILL_SCENARIOS_JUDGE_ENV: `OUTSIDE=${outside} OPERATOR_HOME=${operatorHome} WORK=${work}`,
        LEGION_E2E_MODEL_ROUTE: "key-file",
        LEGION_E2E_ANTHROPIC_KEY_FILE: keyFile(0o600),
        ...env,
      }
    );
    if (env.SKILL_SCENARIOS_DOCKER_TIMEOUT === undefined) {
      const late = result.stderr
        .toString()
        .split("\n")
        .find((line) => LATE_CALL.test(line));
      if (late !== undefined) {
        daemonStall = late;
        throw new Error(late);
      }
    }
    return result;
  };
  let jobs = 0;
  function judgeDir(): string {
    const dir = path.join(work, "judging", `job-${++jobs}`);
    mkdirSync(dir, { recursive: true });
    writeFileSync(path.join(dir, "prompt.txt"), "Write answer.json.\n");
    return dir;
  }
  /** The stand-in's record of one kind (`argv`, `env`, `probe`), from the judge's answer file. */
  const recorded = (dir: string, kind: string) =>
    readFileSync(path.join(dir, "answer.json"), "utf8")
      .split("\n")
      .filter((line) => line.startsWith(`${kind} `))
      .map((line) => line.slice(kind.length + 1));
  /**
   * A judge's exit code, and whether the rig refused: any line of its stderr starting
   * `skill-scenarios: `, the prefix note() and fail() give every word of the rig's own. Equality
   * against the whole stderr string read a byte from docker, getent, mise or flock as a failed
   * row; what a row is about is that the judge ran and the rig refused nothing. A result that is
   * not clean carries the stderr that was read, so a failing row still names what went wrong; a
   * clean result reports no stderr.
   */
  const judged = (result: { exitCode: number; stderr: Buffer }) => {
    const stderr = result.stderr.toString();
    const refused = stderr.split("\n").some((line) => line.startsWith("skill-scenarios: "));
    const clean = !refused && result.exitCode === 0;
    return { code: result.exitCode, refused, stderr: clean ? "" : stderr };
  };
  /** What `judged` reads back from a judge that ran and a rig that refused nothing. */
  const judgedCleanly = { code: 0, refused: false, stderr: "" };

  // The judges' image, pulled once for the file, by rig.sh's own pull and its three tries
  // (`rig.sh judge-image`), so that a failed pull names itself here and no row waits for it. The
  // first row paid for it alone: 119,329.07 ms in the slowest pull-request run CI read; over the
  // 1,341 green pi-legion jobs of main's merge-group and push runs over three weeks it took at
  // most 15,772.79 ms, and no other judge-omp row took more than 3,342.44 ms. So this hook has a
  // guard of its own: each Docker call of the pull has JUDGE_IMAGE_CALL's bound, at least twice the
  // slowest pull CI read, which a row's own Docker bound (JUDGE_DOCKER_CALL) would refuse, and the
  // hook waits for the pull's whole bound (JUDGE_IMAGE). Its one line of output is the pull's time,
  // so each CI log records one more reading. A host that skips the rows skips the pull.
  beforeAll(() => {
    if (skip) return;
    const start = performance.now();
    const result = childSpawn(
      JUDGE_IMAGE,
      ["bash", path.join(import.meta.dir, "rig.sh"), "judge-image"],
      { ...JUDGE_IMAGE_ENVIRONMENT, SKILL_SCENARIOS_WORK: work }
    );
    console.log(`judge-omp: rig.sh judge-image took ${(performance.now() - start).toFixed(2)} ms`);
    expect(judged(result)).toEqual(judgedCleanly);
  }, rowLimit(JUDGE_IMAGE));

  // Catches: a judge session with the label's plugins, the operator's skills or the default model,
  // run outside its own directory, or with no record of its model.
  dockerTest(
    "ste runs omp in the directory on its prompt, no plugins, asd-ste100 alone, the pinned model",
    () => {
      const dir = judgeDir();
      const result = judge("ste", dir);
      expect(judged(result)).toEqual(judgedCleanly);
      expect(recorded(dir, "argv")).toEqual([
        "/opt/omp/omp",
        "-p",
        "Write answer.json.",
        "--no-extensions",
        "--skills",
        "asd-ste100",
        "--model",
        "anthropic/claude-opus-4-8",
        "--thinking",
        "high",
        "--session-dir",
        `${dir}/sessions`,
      ]);
      expect(recorded(dir, "env")).toEqual([
        `PWD=${dir}`,
        "HOME=/home/judge",
        "OMP_PROFILE=judge-ste",
      ]);
      expect(readFileSync(path.join(dir, "out.txt"), "utf8")).toBe("judged\nexit=0\n");
      expect(readFileSync(path.join(dir, "judge-model.txt"), "utf8")).toBe(
        "model anthropic/claude-opus-4-8\nthinking high\n"
      );
      const skill = path.join(work, "judge-profiles/ste/home/.omp/profiles/judge-ste/agent/skills");
      expect(readFileSync(path.join(skill, "asd-ste100/SKILL.md"), "utf8")).toBe(
        readFileSync(path.join(root, "skills/asd-ste100/SKILL.md"), "utf8")
      );
      expect(
        readFileSync(
          path.join(work, "judge-profiles/ste/home/.omp/profiles/judge-ste/agent/models.yml"),
          "utf8"
        )
      ).toContain("https://api.anthropic.com");
    }
  );

  // Catches: a judge that reads the run's transcript, other runs or the operator's files beside its
  // own directory (as a findings judge did, given no check), or that writes anything but its one
  // answer file and its sessions.
  dockerTest(
    "a judge sees only its own directory, read-only, with its answer file and sessions writable",
    () => {
      const dir = judgeDir();
      expect(judge("ste", dir).exitCode).toBe(0);
      expect(Object.fromEntries(recorded(dir, "probe").map((line) => line.split(" ")))).toEqual({
        "read-outside": "denied",
        "read-home-ssh": "denied",
        "list-work": "denied",
        "read-own": "allowed",
        "write-own-dir": "denied",
        "write-sessions": "allowed",
        "read-skill": "allowed",
        "read-models": "allowed",
        "key-command": "allowed",
        "gateway-base-url": "denied",
        "token-is-jwt": "denied",
        "dbus-set": "denied",
      });
      expect(existsSync(path.join(dir, "new.txt"))).toBe(false);
    }
  );

  // Catches: a bare judge that still loads skills, or a judge-omp that hides omp's failure.
  dockerTest("bare loads no skill, and judge-omp exits with omp's status", () => {
    const dir = judgeDir();
    writeFileSync(path.join(dir, "exit-status"), "3\n");
    const result = judge("bare", dir);
    expect(result.exitCode).toBe(3);
    expect(recorded(dir, "argv")).toContain("--no-skills");
    expect(recorded(dir, "argv")).not.toContain("--skills");
    expect(recorded(dir, "env")).toContain("OMP_PROFILE=judge-bare");
    expect(recorded(dir, "probe")).toContain("read-skill denied");
    expect(readFileSync(path.join(dir, "out.txt"), "utf8")).toBe("judged\nexit=3\n");
    expect(
      existsSync(path.join(work, "judge-profiles/bare/home/.omp/profiles/judge-bare/agent/skills"))
    ).toBe(false);
  });

  // Catches: a mount two judges share that one can write and the next can read, such as the key
  // command's call record, a path one judge could leave its private input in for another to read.
  // The first judge writes a marker into every directory it can write outside its own directory;
  // the second, of the same kind, looks for one anywhere it can read.
  dockerTest("one judge cannot leave a file that a second judge can read", () => {
    const first = judgeDir();
    const env = (word: string) => ({
      SKILL_SCENARIOS_JUDGE_ENV: `OUTSIDE=${outside} OPERATOR_HOME=${operatorHome} WORK=${work} ${word}`,
    });
    expect(judge("ste", first, "answer.json", env("DROP=one")).exitCode).toBe(0);
    const second = judgeDir();
    expect(judge("ste", second, "answer.json", env("SEEK=1")).exitCode).toBe(0);
    expect(recorded(second, "seek")).toEqual([""]);
  });

  // Catches: a judge kind the rig has no profile for, a directory with no prompt, and an answer
  // file name that escapes the judge's directory or names another of its files.
  test("refuses another kind, a directory with no prompt.txt and a bad answer name", () => {
    expect(judge("plugins", judgeDir()).stderr.toString()).toContain("is ste or bare");
    expect(judge("ste", freshDir("judging-empty")).stderr.toString()).toContain(
      "has no prompt.txt"
    );
    for (const output of ["../answer.json", "sessions", "prompt.txt", "a/b.json", ""]) {
      const result = judge("ste", judgeDir(), output);
      expect(result.exitCode).not.toBe(0);
      expect(result.stderr.toString()).toContain("is not the name of an answer file");
    }
  });

  /**
   * A `docker` first on PATH for a daemon that never answers one kind of call, `hang` (it sleeps
   * far past any bound, as a stalled daemon's client waits on; `none` stalls no call), answers an
   * image's inspect with `inspect` (1: the daemon lacks the image), fails each pull at once with a
   * line of its own on stderr, and answers a run at once. It writes each call's first two words to
   * calls.txt beside it. No row of it needs Docker itself.
   */
  function stalledDocker(hang: "image" | "pull" | "run" | "none", inspect = 0) {
    const bin = freshDir("judge-stalled-docker");
    const calls = path.join(bin, "calls.txt");
    writeFileSync(
      path.join(bin, "docker"),
      `#!/bin/bash\nprintf '%s %s\\n' "$1" "$2" >>${JSON.stringify(calls)}\n[ "$1" != ${hang} ] || exec sleep 600\ncase $1 in image) exit ${inspect} ;; pull) echo 'the registry refused the pull' >&2; exit 1 ;; esac\n`,
      { mode: 0o755 }
    );
    return {
      PATH: `${bin}:${childEnv.PATH}`,
      calls: () => readFileSync(calls, "utf8").split("\n").filter(Boolean),
    };
  }
  /** Bounds that end a stalled call in seconds: the daemon's 2 s, and omp's own 1 s. */
  const SHORT = { SKILL_SCENARIOS_DOCKER_TIMEOUT: "2", SKILL_SCENARIOS_TIMEOUT: "1" };
  /** The rig's refusal lines in a judge's stderr. */
  const refusals = (result: { stderr: Buffer }) =>
    result.stderr
      .toString()
      .split("\n")
      .filter((line) => line.startsWith("skill-scenarios: "));

  // Catches: a Docker call that waits on a stalled daemon with no bound of its own, so only the
  // row's clock ends it, at a bound measured on another step, and nothing names the call; and an
  // inspect the daemon never answered taken for a missing image, which then pulls.
  test("an inspect the daemon does not answer within its bound ends the judge, naming the call", () => {
    const docker = stalledDocker("image");
    const dir = judgeDir();
    const result = judge("bare", dir, "answer.json", { ...SHORT, PATH: docker.PATH });
    expect({ code: result.exitCode, refusals: refusals(result) }).toEqual({
      code: 1,
      refusals: [
        expect.stringMatching(
          /^skill-scenarios: judge-omp: docker image inspect \S+ did not end within its bound of 2 s \(SKILL_SCENARIOS_DOCKER_TIMEOUT\)$/
        ),
      ],
    });
    expect(docker.calls()).toEqual(["image inspect"]);
    expect(existsSync(`${dir}.key`)).toBe(false);
  });

  // Catches: a pull that waits on a stalled daemon with no bound, a refusal that names no call, and
  // a pull its bound ended asked again, each attempt another bound on a daemon that stalled.
  test("a pull the daemon does not answer within its bound ends the judge at once, naming the call", () => {
    const docker = stalledDocker("pull", 1);
    const result = judge("bare", judgeDir(), "answer.json", { ...SHORT, PATH: docker.PATH });
    expect({ code: result.exitCode, refusals: refusals(result) }).toEqual({
      code: 1,
      refusals: [
        expect.stringMatching(
          /^skill-scenarios: judge-omp: docker pull \S+ did not end within its bound of 2 s \(SKILL_SCENARIOS_DOCKER_TIMEOUT\)$/
        ),
      ],
    });
    expect(docker.calls()).toEqual(["image inspect", "pull --quiet"]);
  });

  // Catches: a registry's one bad answer, which the next pull makes good, refusing the judge, and a
  // refusal after the last attempt that drops that attempt's own words.
  test("a pull that fails within its bound is asked again, and the judge is refused after the last", () => {
    const docker = stalledDocker("none", 1);
    const result = judge("bare", judgeDir(), "answer.json", { ...SHORT, PATH: docker.PATH });
    expect({ code: result.exitCode, refusals: refusals(result) }).toEqual({
      code: 1,
      refusals: [
        expect.stringMatching(
          new RegExp(
            `^skill-scenarios: judge-omp: docker could not pull \\S+ in ${JUDGE_PULLS} attempts: the registry refused the pull$`
          )
        ),
      ],
    });
    expect(docker.calls()).toEqual([
      "image inspect",
      ...Array.from({ length: JUDGE_PULLS }, () => "pull --quiet"),
    ]);
  });

  // Catches: a judge's run that waits on a stalled daemon past omp's own bound, and one whose
  // refusal leaves its key directory behind or no exit line in out.txt.
  test("a run that does not end within the daemon's bound and omp's own ends the judge, naming both", () => {
    const docker = stalledDocker("run");
    const dir = judgeDir();
    const result = judge("bare", dir, "answer.json", { ...SHORT, PATH: docker.PATH });
    expect({ code: result.exitCode, refusals: refusals(result) }).toEqual({
      code: 1,
      refusals: [
        expect.stringMatching(
          /^skill-scenarios: judge-omp: docker run \S+ did not end within its bound of 3 s: the daemon's 2 s \(SKILL_SCENARIOS_DOCKER_TIMEOUT\) and omp's own 1 s \(SKILL_SCENARIOS_TIMEOUT\)$/
        ),
      ],
    });
    expect(docker.calls()).toEqual(["image inspect", "run --rm"]);
    expect(readFileSync(path.join(dir, "out.txt"), "utf8")).toBe("exit=137\n");
    expect(existsSync(`${dir}.key`)).toBe(false);
  });

  // Catches: a bound that is no whole number of seconds handed to `timeout` as it stands.
  test("refuses a Docker bound or an omp bound that is no whole number of seconds", () => {
    for (const [name, value] of [
      ["SKILL_SCENARIOS_DOCKER_TIMEOUT", "5s"],
      ["SKILL_SCENARIOS_DOCKER_TIMEOUT", "0"],
      ["SKILL_SCENARIOS_TIMEOUT", "1e3"],
    ] as const) {
      const result = judge("bare", judgeDir(), "answer.json", { [name]: value });
      expect({ name, value, code: result.exitCode, refusals: refusals(result) }).toEqual({
        name,
        value,
        code: 1,
        refusals: [
          `skill-scenarios: judge-omp: ${name} is '${value}', not a whole number of seconds`,
        ],
      });
    }
  });

  // The gateway route with the real installer and key command, and a stand-in hawk-token first on
  // PATH that mints a JWT and counts each mint. The key command needs the operator's home and
  // session bus, so it runs on the host; the container gets only the token it printed.
  describe("on the gateway route", () => {
    // Staged in a hook, for the reason the describe above gives.
    let gatewayWork = "";
    let fakeBin = "";
    let mints = "";
    beforeAll(() => {
      gatewayWork = freshDir("judge-gateway-work");
      mkdirSync(path.join(gatewayWork, "runs"), { recursive: true });
      fakeBin = freshDir("judge-gateway-bin");
      mints = path.join(gatewayWork, "mints.log");
      writeFileSync(
        path.join(fakeBin, "hawk-token"),
        `#!/usr/bin/env bash
printf '%s\\n' "$$" >>"$FAKE_MINT_LOG"
payload=$(printf '{"exp":%s}' "$(($(date +%s) + 3600))" | base64 -w0 | tr '+/' '-_' | tr -d '=')
printf 'eyJhbGciOiJub25lIn0.%s.c2ln\\n' "$payload"
`,
        { mode: 0o755 }
      );
    });
    const gatewayJudge = (kind: string, dir: string, env: Record<string, string> = {}) =>
      judge(kind, dir, "answer.json", {
        PATH: `${fakeBin}:${callerPath}`,
        SKILL_SCENARIOS_WORK: gatewayWork,
        SKILL_SCENARIOS_JUDGE_ENV: `OUTSIDE=${outside} OPERATOR_HOME=${operatorHome} WORK=${gatewayWork}`,
        LEGION_E2E_MODEL_ROUTE: "gateway",
        LEGION_E2E_MODEL_GATEWAY_URL: "https://gateway.internal.example/anthropic",
        DBUS_SESSION_BUS_ADDRESS: "unix:path=/nonexistent/bus",
        FAKE_MINT_LOG: mints,
        ...env,
      });
    const mintCount = () =>
      existsSync(mints) ? readFileSync(mints, "utf8").split("\n").filter(Boolean).length : 0;
    function gatewayDir(): string {
      const dir = path.join(gatewayWork, "judging", `job-${++jobs}`);
      mkdirSync(dir, { recursive: true });
      writeFileSync(path.join(dir, "prompt.txt"), "Write answer.json.\n");
      return dir;
    }

    // Catches: a gateway judge that cannot start in its container, one that gets the operator's
    // home or session bus, one whose models.yml still names the host key command (which the
    // container cannot run), one that mints more than once per judge run, a token the judge can
    // read only by a path outside its mounts, and a token left on disk once the judge ends.
    dockerTest(
      "a gateway judge starts in the container on a token the host minted once, and the token file is gone after",
      () => {
        // The first judge-omp call builds both profiles, and each install's preflight mints once.
        // Count only a later call's mints: one judge run is one call of the key command.
        expect(gatewayJudge("bare", gatewayDir()).exitCode).toBe(0);
        const dir = gatewayDir();
        const before = mintCount();
        const result = gatewayJudge("ste", dir);
        expect(judged(result)).toEqual(judgedCleanly);
        expect(mintCount() - before).toBeLessThanOrEqual(1);
        expect(recorded(dir, "env")).toEqual([
          `PWD=${dir}`,
          "HOME=/home/judge",
          "OMP_PROFILE=judge-ste",
        ]);
        expect(Object.fromEntries(recorded(dir, "probe").map((line) => line.split(" ")))).toEqual({
          "read-outside": "denied",
          "read-home-ssh": "denied",
          "list-work": "denied",
          "read-own": "allowed",
          "write-own-dir": "denied",
          "write-sessions": "allowed",
          "read-skill": "allowed",
          "read-models": "allowed",
          "key-command": "allowed",
          "gateway-base-url": "allowed",
          "token-is-jwt": "allowed",
          "dbus-set": "denied",
        });
        expect(existsSync(`${dir}.key`)).toBe(false);
        expect(readFileSync(path.join(dir, "answer.json"), "utf8")).not.toMatch(/eyJ[\w-]*\./);
      }
    );

    // Catches: a token directory or file that others can read while the judge runs. The modes
    // are the judge's own reading of them from inside the container, recorded while it ran
    // (`recorded(dir, "mode")`), rather than a watcher's from outside: the stand-in omp sleeps
    // for nothing now, so there is no window for a watcher to look through, and a row that
    // waited for one would be waiting on a sleep.
    dockerTest("the token file is the owner's alone while the judge runs", () => {
      const dir = gatewayDir();
      const result = gatewayJudge("bare", dir);
      expect(judged(result)).toEqual(judgedCleanly);
      expect(recorded(dir, "mode")).toEqual(["key-dir 700", "token 600"]);
      expect(existsSync(`${dir}.key`)).toBe(false);
    });

    // Catches: a token file left behind when the judge fails, and a failed mint that starts the
    // judge anyway.
    dockerTest(
      "removes the token file when the judge fails, and starts no judge when the key command fails",
      () => {
        const dir = gatewayDir();
        writeFileSync(path.join(dir, "exit-status"), "3\n");
        expect(gatewayJudge("bare", dir).exitCode).toBe(3);
        expect(existsSync(`${dir}.key`)).toBe(false);
        const refused = gatewayDir();
        const broken = freshDir("judge-gateway-broken");
        writeFileSync(path.join(broken, "hawk-token"), "#!/usr/bin/env bash\nexit 1\n", {
          mode: 0o755,
        });
        rmSync(path.join(gatewayWork, "judge-profiles/cache"), { recursive: true, force: true });
        for (const kind of ["ste", "bare"])
          rmSync(path.join(gatewayWork, `judge-profiles/${kind}/cache`), {
            recursive: true,
            force: true,
          });
        const result = gatewayJudge("ste", refused, { PATH: `${broken}:${callerPath}` });
        expect(result.exitCode).toBe(1);
        expect(result.stderr.toString()).toContain(
          "judge-omp: the gateway's key command gave no key"
        );
        expect(existsSync(path.join(refused, "answer.json"))).toBe(false);
      }
    );
  });

  // Catches: a judge profile whose built-from records an empty commit line when the rig's root is
  // no checkout, so a judge's model run cannot be traced to the code that built it.
  dockerTest("fails, naming the rig's root, when the root is no checkout", () => {
    const top = freshDir("judge-root");
    const scripts = path.join(top, "packages/pi-legion/scripts/skill-scenarios");
    mkdirSync(scripts, { recursive: true });
    // rig.sh reads rig-world.json and sources rpc.sh beside it.
    for (const file of ["rig.sh", "rig-world.json", "rpc.sh"])
      writeFileSync(path.join(scripts, file), readFileSync(path.join(import.meta.dir, file)));
    for (const file of [
      ".omp-pin",
      "skills/asd-ste100/SKILL.md",
      "packages/envoy/scripts/lib/pg-url.sh",
    ]) {
      mkdirSync(path.dirname(path.join(top, file)), { recursive: true });
      writeFileSync(path.join(top, file), readFileSync(path.join(root, file)));
    }
    mkdirSync(path.join(top, "scripts/e2e"), { recursive: true });
    cpSync(path.join(root, "scripts/e2e/lib"), path.join(top, "scripts/e2e/lib"), {
      recursive: true,
    });
    const rootWork = freshDir("judge-root-work");
    const result = childSpawn(
      { ...JUDGE_OMP, part: "rig.sh judge-omp ste" },
      ["bash", path.join(scripts, "rig.sh"), "judge-omp", "ste", judgeDir(), "answer.json"],
      {
        ...JUDGE_OMP_ENVIRONMENT,
        USER: "rig",
        SKILL_SCENARIOS_WORK: rootWork,
        SKILL_SCENARIOS_JUDGE_OMP: omp,
        LEGION_E2E_MODEL_ROUTE: "key-file",
        LEGION_E2E_ANTHROPIC_KEY_FILE: keyFile(0o600),
        GIT_CEILING_DIRECTORIES: path.dirname(top),
      }
    );
    expect(result.exitCode).toBe(1);
    expect(result.stderr.toString()).toContain(`cannot read the commit of ${top} with jj or git`);
    expect(existsSync(path.join(rootWork, "judge-profiles/ready"))).toBe(false);
  });
});

// A spec run's plan row reads skill://writing-plans, which only a label built with
// SKILL_SCENARIOS_SUPERPOWERS holds (cmd_profile marks it with a `superpowers` file).
describe("require_superpowers", () => {
  const check = (label: string) =>
    bash(`${fn("fail")}\n${fn("require_superpowers")}\nP=$1\nrequire_superpowers spec-writing`, [
      label,
    ]);

  // Catches: a spec run on a label with no writing-plans, whose plan row would then fail for the
  // rig's fault and not the skill's.
  test("refuses a label built without SKILL_SCENARIOS_SUPERPOWERS, naming the variable", () => {
    const label = freshDir("label");
    const { code, stderr } = check(label);
    expect(code).toBe(1);
    expect(stderr).toContain("SKILL_SCENARIOS_SUPERPOWERS");
    writeFileSync(path.join(label, "superpowers"), "");
    expect(check(label).code).toBe(0);
  });
});

// launch with a stand-in tmux that records its session's name and starts the pane's command only
// once launch has looked at the pane's output for the first time, as a real tmux server starts it
// after `new-session` has returned, a stand-in systemd-run that records the scope it was
// asked for and runs the command after `--`, a stand-in bwrap that records its arguments and runs
// the command after `--`, a stand-in mise that prints the omp command line it was given, and a
// stand-in bun that names its binary. The run's directory and the label's profile sit in a work
// directory, as rig.sh lays them out. The pane's PATH holds what an operator's does: a wrapper of
// git and jj in the operator's home first, then mise's shims (jq's is a link to mise, as mise
// makes them), then two mise installs, jq's and jj's, under the pane's MISE_DATA_DIR, then the
// system. The run's HOME links to a native module cache, and its models.yml reads its key with
// `!cat`, as the provider route writes it; the label's key-file command names a key file. The
// tmux gate is a FIFO: the pane's command waits to read it, and the stand-in `sleep`, launch's
// pause after each look, opens it at its first call; the script opens it at the end where launch
// never paused. A launch that refuses does so before `new-session`, so no pane waits on the gate.
describe("launch", () => {
  type Dirs = { run: string; profile: string; bin: string; tools: string };
  function launchRun(
    args: string,
    env: Record<string, string> = {},
    before?: (dirs: Dirs) => void,
    release?: FakeRelease
  ) {
    const work = freshDir("launch-work");
    const run = path.join(work, "runs", "0123456789abcdef");
    const profile = path.join(work, "profiles", "fedcba9876543210");
    const bin = freshDir("launch-bin");
    const tools = freshDir("launch-tools");
    for (const dir of ["cwd", "sessions", "tmp", "home/.omp/profiles/skills/agent"])
      mkdirSync(path.join(run, dir), { recursive: true });
    for (const dir of ["pi-envoy", "pi-legion", "model-key"])
      mkdirSync(path.join(profile, dir), { recursive: true });
    // The label's checkout, which no agent's view holds, and the map's link to its profile.
    const checkout = freshDir("launch-checkout");
    writeFileSync(path.join(profile, "checkout"), `${checkout}\n`);
    // The batch's two token files, which a pane names (DISPATCH_TOKEN_FILE, ENVOY_TOKEN_FILE).
    mkdirSync(path.join(work, "services"));
    for (const token of ["dispatch-token", "envoy-token"])
      writeFileSync(path.join(work, "services", token), "a token\n");
    mkdirSync(path.join(work, "maps", "profiles"), { recursive: true });
    symlinkSync(
      "../../profiles/fedcba9876543210",
      path.join(work, "maps", "profiles", "ablate-head")
    );
    const data = path.join(tools, "mise");
    const wrappers = path.join(tools, "home", ".dotfiles", "shims");
    for (const dir of [wrappers, path.join(data, "shims"), path.join(data, "installs/jq/1.0")])
      mkdirSync(dir, { recursive: true });
    mkdirSync(path.join(data, "installs/jj/0.1/bin"), { recursive: true });
    for (const file of [
      path.join(wrappers, "git"),
      path.join(wrappers, "jj"),
      path.join(data, "installs/jq/1.0/jq"),
      path.join(data, "installs/jj/0.1/bin/jj"),
    ])
      writeFileSync(file, "#!/bin/sh\n", { mode: 0o755 });
    symlinkSync(path.join(bin, "mise"), path.join(data, "shims", "jq"));
    const panePath = [
      bin,
      wrappers,
      path.join(data, "shims"),
      path.join(data, "installs/jq/1.0"),
      path.join(data, "installs/jj/0.1/bin"),
      "/usr/bin",
      "/bin",
    ].join(":");
    mkdirSync(path.join(tools, "natives"));
    symlinkSync(path.join(tools, "natives"), path.join(run, "home/.omp/natives"));
    mkdirSync(path.join(tools, "keys"));
    writeFileSync(path.join(tools, "keys", "token"), "a key\n");
    writeFileSync(
      path.join(run, "home/.omp/profiles/skills/agent/models.yml"),
      `${JSON.stringify({ providers: { rig: { apiKey: `!cat ${tools}/keys/token` } } })}\n`
    );
    writeFileSync(path.join(tools, "anthropic-key"), "a key\n");
    writeFileSync(
      path.join(profile, "model-key", "anthropic-key"),
      `#!/bin/sh\nkey_file=${tools}/anthropic-key\n`,
      { mode: 0o755 }
    );
    writeFileSync(
      path.join(run, "prompt.txt"),
      `The person answered your asks on ${worldIssueKey(2)}.\n`
    );
    writeFileSync(path.join(run, "pane.env"), `PATH=${panePath}\nMISE_DATA_DIR=${data}\n`);
    writeFileSync(path.join(run, "out.txt"), "the first turn\nexit=0\n");
    mkdirSync(path.join(bin, "pin", "bin"), { recursive: true });
    writeFileSync(path.join(bin, "pin", "bin", "omp"), "#!/bin/sh\n", { mode: 0o755 });
    writeFileSync(
      path.join(bin, "mise"),
      `#!/bin/sh\nif [ "$1" = where ]; then echo "${bin}/pin"; exit 0; fi\nshift 3\necho "$@"\n`,
      { mode: 0o755 }
    );
    writeFileSync(path.join(bin, "bun-real"), "", { mode: 0o755 });
    writeFileSync(path.join(bin, "bun"), `#!/bin/sh\necho "${bin}/bun-real"\n`, { mode: 0o755 });
    writeFileSync(
      path.join(bin, "systemd-run"),
      `#!/bin/bash\nscope=()\nwhile [ "$1" != -- ]; do scope+=("$1"); shift; done\nshift\necho "\${scope[*]}" >"${run}/scope"\nexec "$@"\n`,
      { mode: 0o755 }
    );
    // bwrap records the environment it was started with, which its process 1 in the agent's PID
    // namespace keeps, then the view, then runs the command after its `--`.
    writeFileSync(
      path.join(bin, "bwrap"),
      `#!/bin/bash\ntr '\\0' '\\n' </proc/$$/environ >"${run}/bwrap-env"\n: >"${run}/view"\nif [ "$1" = --args ]; then tr '\\0' '\\n' <&"$2" >>"${run}/view"; shift 2; fi\nwhile [ "$1" != -- ]; do printf '%s\\n' "$1" >>"${run}/view"; shift; done\nshift\nexec "$@"\n`,
      { mode: 0o755 }
    );
    before?.({ run, profile, bin, tools });
    const standIns = `
tmux() { case $1 in new-session) printf '%s\\n' "$4" >"$R/session"; (read -r _ <"$R/pane-gate" && bash -c "\${@: -1}") & ;; esac; }
open_gate() { if [ -p "$R/pane-gate" ]; then echo looked >"$R/pane-gate"; rm -f "$R/pane-gate"; fi; }
sleep() { open_gate; command sleep 0.05; }`;
    const functions = [
      "fail",
      "pinned_omp",
      "pinned_omp_sha256",
      "rig_omp",
      "view_bind",
      "view_tool",
      "provider_key_file",
      "key_command_file",
      "fresh_gateway_key",
      "agent_view",
      "launch",
    ];
    const result = bash(
      `${functions.map(fn).join("\n")}\n${standIns}\nR=$1 P=$2 work=$3 maps=$3/maps tag=t pin=$4 pin_sha256=$5 profile=skills\nmkfifo "$R/pane-gate"\nlaunch${args}\ncp "$R/out.txt" "$R/seen"\nopen_gate`,
      [run, profile, work, release?.pin ?? "omp@pin", release?.digest ?? "5".repeat(64)],
      {
        PATH: `${bin}:${callerPath}`,
        ...env,
        ...(release === undefined
          ? {}
          : { SKILL_SCENARIOS_OMP: release.omp, SKILL_SCENARIOS_OMP_RELEASES: release.base }),
      }
    );
    const read = (name: string) => readFileSync(path.join(run, name), "utf8");
    return { ...result, run, bin, read, work, profile, checkout, tools, data };
  }

  /** The view's bubblewrap arguments, read back: each bind (`--bind` or `--ro-bind`, a source
   *  and a destination) and, apart, every other argument with its operands. */
  function viewOf(lines: string[]) {
    const binds: { mode: string; source: string; dest: string }[] = [];
    const others: string[] = [];
    const operands: Record<string, number> = {
      "--symlink": 2,
      "--dev": 1,
      "--proc": 1,
      "--tmpfs": 1,
      "--chdir": 1,
    };
    for (let at = 0; at < lines.length; ) {
      const option = lines[at] ?? "";
      if (option === "--bind" || option === "--ro-bind" || option === "--dev-bind") {
        binds.push({ mode: option, source: lines[at + 1] ?? "", dest: lines[at + 2] ?? "" });
        at += 3;
      } else {
        const n = operands[option] ?? 0;
        others.push(lines.slice(at, at + n + 1).join(" "));
        at += n + 1;
      }
    }
    return { binds, others };
  }

  /** What launch binds of the system: /usr, /etc, each directory at / that is no link, and the
   *  directory of each file outside /etc and /usr that a link of /etc names. */
  const systemSources = new Set(["/usr", "/etc"]);
  for (const dir of ["/bin", "/sbin", "/lib", "/lib32", "/lib64", "/libx32"])
    if (existsSync(dir) && !lstatSync(dir).isSymbolicLink()) systemSources.add(dir);
  for (const name of readdirSync("/etc")) {
    const link = path.join("/etc", name);
    if (!lstatSync(link).isSymbolicLink()) continue;
    let target: string;
    try {
      target = realpathSync(link);
    } catch {
      continue;
    }
    if (!/^\/(etc|usr|proc|dev)\//.test(target)) systemSources.add(path.dirname(target));
  }

  // Catches: a later turn that reads the previous turn's `exit=` line as its own and returns at
  // once, and extra omp arguments placed anywhere but after the prompt.
  test("a later turn passes its arguments to omp and waits for its own exit line", () => {
    const { code, read, bin, run } = launchRun(" --continue");
    expect(code).toBe(0);
    expect(read("seen")).toBe(
      `${bin}/pin/bin/omp -p The person answered your asks on ${worldIssueKey(2)}. --continue --session-dir ${run}/sessions\nexit=0\n`
    );
  });

  // Catches: an agent that runs in the caller's own scope with no memory cap. A shell that holds an
  // endless command substitution (an unquoted here-document whose backticks run `yes`) grows its
  // omp without bound, and in the caller's scope the kernel's kill can take the caller's session
  // too. In a scope of its own, capped with no swap, such an agent is killed alone.
  test("the agent runs in a user scope of its own, capped at 8G with no swap, or at SKILL_SCENARIOS_MEMORY_MAX", () => {
    const capped = launchRun("");
    expect(capped.code).toBe(0);
    expect(capped.read("scope")).toBe(
      "--user --scope --quiet -p MemoryMax=8G -p MemorySwapMax=0\n"
    );
    const named = launchRun("", { SKILL_SCENARIOS_MEMORY_MAX: "2G" });
    expect(named.read("scope")).toBe("--user --scope --quiet -p MemoryMax=2G -p MemorySwapMax=0\n");
  });

  // Catches: a bubblewrap started with the tmux server's environment. Its process 1 in the agent's
  // PID namespace keeps that environment, which the agent reads at /proc/1/environ: the batch's
  // askgate case, the variable naming the label's texts and the operator's own variables.
  test("bubblewrap starts with an empty environment", () => {
    const { code, read } = launchRun("", { SKILL_SCENARIOS_ASKGATE_CASE: "nochange-block" });
    expect({ code, bwrapEnvironment: read("bwrap-env") }).toEqual({
      code: 0,
      bwrapEnvironment: "",
    });
  });

  // Catches: a view that binds the batch's whole services directory, where the agent reads a given
  // Postgres's URL with its password, the services file, the containers' ids, the services' logs
  // and the listener's binary. A pane names two files of it, the Dispatch and Envoy tokens, and the
  // view binds each of them where it exists.
  test("of the batch's services, the view binds the Dispatch and Envoy token files alone, each where it exists", () => {
    const stage =
      (tokens: string[]) =>
      ({ run }: Dirs) => {
        const services = path.join(path.dirname(path.dirname(run)), "services");
        rmSync(services, { recursive: true });
        mkdirSync(path.join(services, "logs"), { recursive: true });
        for (const file of [...tokens, "postgres-url", "env", "containers", "envoy-listener"])
          writeFileSync(path.join(services, file), `${file}\n`);
      };
    const services = (tokens: string[]) => {
      const { code, read, work } = launchRun("", {}, stage(tokens));
      const { binds } = viewOf(read("view").split("\n").filter(Boolean));
      return {
        code,
        binds: binds.filter((bind) => bind.source.startsWith(`${work}/services`)),
        work,
      };
    };
    const ro = (source: string) => ({ mode: "--ro-bind", source, dest: source });
    const both = services(["dispatch-token", "envoy-token"]);
    expect({ code: both.code, binds: both.binds }).toEqual({
      code: 0,
      binds: [ro(`${both.work}/services/dispatch-token`), ro(`${both.work}/services/envoy-token`)],
    });
    const dispatchOnly = services(["dispatch-token"]);
    expect({ code: dispatchOnly.code, binds: dispatchOnly.binds }).toEqual({
      code: 0,
      binds: [ro(`${dispatchOnly.work}/services/dispatch-token`)],
    });
  });

  // Catches: an agent whose view is the whole machine with holes in it (`--dev-bind / /`), where a
  // search from / reads another label's skills in an older work directory's profile or in the
  // operator's installed plugins; a view that binds a label's checkout, the map, another run or
  // label, the profile's own records, or a tool's wrapper in the operator's home or mise's shims in
  // place of the tool's install; another run's scratch files in the machine's /tmp; and a tmux
  // session named after the run.
  test("the agent's view is an allowlist: the system, its run with its own /tmp, its label's plugins and keys, the services' token files, and its tools' installs, in a PID namespace of its own", () => {
    const { code, read, run, work, profile, checkout, bin, tools, data } = launchRun("");
    expect(code).toBe(0);
    const { binds, others } = viewOf(read("view").split("\n").filter(Boolean));
    expect(binds.filter((bind) => bind.mode === "--dev-bind" || bind.source === "/")).toEqual([]);
    const ro = (source: string, dest = source) => ({ mode: "--ro-bind", source, dest });
    const real = (file: string) => realpathSync(file);
    expect(binds.filter((bind) => !systemSources.has(bind.source))).toEqual([
      { mode: "--bind", source: run, dest: run },
      { mode: "--bind", source: `${run}/tmp`, dest: "/tmp" },
      ro(`${profile}/pi-envoy`),
      ro(`${profile}/pi-legion`),
      ro(`${profile}/model-key`),
      ro(`${work}/services/dispatch-token`),
      ro(`${work}/services/envoy-token`),
      ro(`${tools}/keys`),
      ro(`${tools}/anthropic-key`),
      ro(real(`${bin}/pin`), `${bin}/pin`),
      ro(real(`${bin}/mise`)),
      ro(real(`${bin}/bun-real`)),
      { mode: "--bind", source: real(`${tools}/natives`), dest: `${tools}/natives` },
      ro(real(`${data}/installs/jj/0.1`), `${data}/installs/jj/0.1`),
      ro(real(`${data}/installs/jq/1.0`), `${data}/installs/jq/1.0`),
    ]);
    for (const bind of binds) expect(bind.source.startsWith(checkout)).toBe(false);
    // `mise x` takes every mise install but the pin's off the agent's PATH, so the run's bin,
    // first on it, links each tool a mise install holds; git is the system's.
    expect(readlinkSync(path.join(run, "bin", "jj"))).toBe(`${data}/installs/jj/0.1/bin/jj`);
    expect(readlinkSync(path.join(run, "bin", "jq"))).toBe(`${data}/installs/jq/1.0/jq`);
    expect(existsSync(path.join(run, "bin", "git"))).toBe(false);
    expect(others.filter((other) => !other.startsWith("--symlink "))).toEqual([
      "--dev /dev",
      "--tmpfs /dev/shm",
      "--proc /proc",
      "--tmpfs /var/tmp",
      "--unshare-pid",
      "--die-with-parent",
      `--chdir ${run}/cwd`,
    ]);
    for (const other of others.filter((one) => one.startsWith("--symlink ")))
      expect(other).toMatch(/^--symlink usr\/\S+ \/\S+$/);
    expect(read("session")).toBe("t-0123456789abcdef\n");
    // `env -i` starts bwrap with an empty environment, and bwrap reads the view from a file under
    // <work>, which the view does not hold, around the launch file started again; the agent runs
    // mise by the path the view binds.
    expect(read("launch.sh")).not.toContain(checkout);
    expect(read("launch.sh")).toContain(
      ` -- env -i ${bin}/bwrap --args 3 -- "$BASH" "$0" clean 3<${work}/views/0123456789abcdef >`
    );
    expect(read("launch.sh")).toContain(`exec env -u SHLVL ${real(`${bin}/mise`)} x omp@pin -- `);
  });

  // Catches: a gateway route whose key command must mint inside the agent's view, which holds
  // neither hawk-token nor the operator's HOME and session bus; and a kept key that expires
  // before the run's deadline. The stand-in key command serves the kept key while it is good, as
  // install-model-gateway.sh's does, and mints one good for 60 s first and for a day after.
  test("on the gateway route the host mints a key good past the run's deadline, and the view holds the kept key read-only", () => {
    const keyCommand = (dirs: Dirs, lives: string) => {
      mkdirSync(path.join(dirs.profile, "key"));
      mkdirSync(path.join(dirs.profile, "cache"));
      writeFileSync(
        path.join(dirs.profile, "key", "hawk-token"),
        [
          "#!/bin/bash",
          `cache=${dirs.profile}/cache/hawk-token.key calls=${dirs.profile}/key/calls`,
          'echo call >>"$calls"',
          'if [ -s "$cache" ]; then read -r until key <"$cache"; [ "$EPOCHSECONDS" -ge "$until" ] || { echo "$key"; exit 0; }; fi',
          `lives=(${lives})`,
          'n=$(wc -l <"$calls")',
          'printf "%s key%s\\n" $((EPOCHSECONDS + lives[n - 1])) "$n" >"$cache"',
          'echo "key$n"',
          "",
        ].join("\n"),
        { mode: 0o755 }
      );
    };
    const fresh = launchRun("", {}, (dirs) => keyCommand(dirs, "60 86400"));
    expect(fresh.code).toBe(0);
    expect(readFileSync(path.join(fresh.profile, "key", "calls"), "utf8")).toBe("call\ncall\n");
    const [until] = readFileSync(path.join(fresh.profile, "cache", "hawk-token.key"), "utf8").split(
      " "
    );
    expect(Number(until)).toBeGreaterThan(Date.now() / 1000 + 1500);
    const { binds } = viewOf(fresh.read("view").split("\n").filter(Boolean));
    expect(binds).toContainEqual({
      mode: "--ro-bind",
      source: `${fresh.profile}/key`,
      dest: `${fresh.profile}/key`,
    });
    expect(binds).toContainEqual({
      mode: "--ro-bind",
      source: `${fresh.profile}/cache`,
      dest: `${fresh.profile}/cache`,
    });
    const short = launchRun("", {}, (dirs) => keyCommand(dirs, "60 60"));
    expect(short.code).not.toBe(0);
    expect(short.stderr).toContain("before the run's deadline");
  });

  // Catches: a pane variable in a process's arguments, where every user of the machine reads it:
  // a tester's pane carries the batch's NATS URL, credential included, and launch once handed the
  // pane to `env -i` as arguments. Every `env` the launch runs from PATH records its arguments
  // here: the one bwrap starts the launch file again with, and the one that starts the launcher
  // under the pane's PATH. A command named by its absolute path is no stand-in's, so launch.sh
  // itself must give the pane's lines (`vars`) to nothing but `export`, the mapfile that reads them
  // and the loop alone. The launcher, mise, gets the pane's lines as its whole environment.
  test("the pane's variables reach the launcher, mise, in its environment alone, never in an argument", () => {
    const realEnv = Bun.which("env", { PATH: callerPath });
    const token = fixtureSecret("tok");
    const url = new URL("nats://127.0.0.1:4222");
    url.username = token;
    const { code, read, run } = launchRun("", {}, ({ run, bin }) => {
      appendFileSync(path.join(run, "pane.env"), `ENVOY_NATS_URL=${url.href}\nNOTE=two words\n`);
      writeFileSync(
        path.join(bin, "env"),
        `#!/bin/sh\nprintf '%s\n' "$@" >>${JSON.stringify(path.join(run, "argv.log"))}\nexec ${JSON.stringify(realEnv)} "$@"\n`,
        { mode: 0o755 }
      );
      writeFileSync(
        path.join(bin, "mise"),
        `#!/bin/sh\nif [ "$1" = where ]; then echo "${bin}/pin"; exit 0; fi\n${JSON.stringify(realEnv)} >${JSON.stringify(path.join(run, "launcher-env"))}\n`,
        { mode: 0o755 }
      );
    });
    const argv = existsSync(path.join(run, "argv.log")) ? read("argv.log") : "";
    const launcherEnv = existsSync(path.join(run, "launcher-env"))
      ? read("launcher-env")
          .trim()
          .split("\n")
          .filter((line) => !line.startsWith("PWD="))
          .sort()
      : [];
    expect({
      code,
      envRan: argv.length > 0,
      leaked: argv
        .split("\n")
        .filter((line) => line.includes(token))
        .map((line) => line.replaceAll(token, "<token>")),
      paneUses: paneUses(read("launch.sh")),
      launcherEnv,
    }).toEqual({
      code: 0,
      envRan: true,
      leaked: [],
      paneUses: PANE_USES,
      launcherEnv: read("pane.env").trim().split("\n").sort(),
    });
  });

  // Catches: a launch that asks mise for the pin's Oh My Pi where SKILL_SCENARIOS_OMP names the one
  // to run, as a build pod with no mise does, or a view that holds no install of that binary.
  test("with SKILL_SCENARIOS_OMP the agent runs that Oh My Pi alone, with its install in the view, and calls no mise", () => {
    const release = fakeRelease(`#!/usr/bin/env bash\necho "the pod's omp ran: $*"\n`, "1.2.3-4");
    const { omp } = release;
    const install = path.dirname(path.dirname(omp));
    const miseCalls = path.join(install, "mise-calls.txt");
    const { code, read, run, bin } = launchRun(
      "",
      {},
      ({ bin }) =>
        writeFileSync(
          path.join(bin, "mise"),
          `#!/bin/sh\necho "mise $*" >>${JSON.stringify(miseCalls)}\nexit 1\n`,
          { mode: 0o755 }
        ),
      release
    );
    expect(code).toBe(0);
    expect(read("seen")).toBe(
      `the pod's omp ran: -p The person answered your asks on ${worldIssueKey(2)}. --session-dir ${run}/sessions\nexit=0\n`
    );
    expect(existsSync(miseCalls)).toBe(false);
    const { binds } = viewOf(read("view").split("\n").filter(Boolean));
    expect(binds).toContainEqual({
      mode: "--ro-bind",
      source: realpathSync(install),
      dest: install,
    });
    expect(binds.map((bind) => bind.source)).not.toContain(realpathSync(path.join(bin, "mise")));
    expect(read("launch.sh")).toContain(`exec env -u SHLVL ${omp} -p `);
  });

  // Catches: a provider block whose key command, `!<absolute executable>`, the agent's view does
  // not hold, so every turn of the agent fails on its key while the run is scored as a model error.
  test("a models.yml that reads its key with a command of its own is refused, naming the form", () => {
    const keyCommand = "!/usr/bin/true";
    const { code, stderr } = launchRun("", {}, ({ run }) =>
      writeFileSync(
        path.join(run, "home/.omp/profiles/skills/agent/models.yml"),
        `${JSON.stringify({ providers: { rig: { apiKey: keyCommand } } })}\n`
      )
    );
    expect(code).toBe(1);
    expect(stderr).toContain("which the agent's view cannot run");
  });
});

// services_up, then services_down, given no servers, with a stand-in docker, which records each
// call, answers each `run` with an id and `logs` with the lines NATS logs on a port it chose, and
// refuses a `run` that publishes a host port, as Docker does when another process holds the port it
// chose; and a stand-in go, whose `store/cmd/connections -process` counts 30 connections a run.
describe("services_up", () => {
  const TAKEN =
    "docker: Error response from daemon: failed to set up container networking: driver failed programming external connectivity on endpoint t-nats (bb7e): failed to bind host port 127.0.0.1:41026/tcp: address already in use";
  function up(owner: string | undefined) {
    const dir = freshDir("services-up");
    mkdirSync(path.join(dir, "services"));
    mkdirSync(path.join(dir, "root", "packages", "envoy"), { recursive: true });
    mkdirSync(path.join(dir, "root", "scripts", "e2e", "lib"), { recursive: true });
    writeFileSync(
      path.join(dir, "root", "scripts", "e2e", "lib", "nats-image.sh"),
      "nats_image=nats:rig\n"
    );
    const result = bash(
      [
        "set -euo pipefail",
        fn("fail"),
        fn("given_services"),
        fn("safe_url"),
        fn("connections_needed"),
        fn("owner_only"),
        fn("services_up"),
        fn("services_down"),
        `docker() {
  printf '%s\\n' "$*" >>"$S/calls"
  case $1 in
  run)
    case " $* " in *" -p 127.0.0.1:"* | *" --publish "*) echo "${TAKEN}" >&2 && return 125 ;; esac
    n=$((n + 1)) && echo "id-$n"
    ;;
  logs)
    echo "[1] 2026/11/21 01:56:40.269703 [INF] Listening for client connections on 127.0.0.1:4567"
    echo "[1] 2026/11/21 01:56:40.269710 [INF] Server is ready"
    ;;
  esac
}`,
        "until_true() { :; }",
        "go() { echo 30; }",
        "listener_up() { envoy_port=1; }",
        "stop_tree() { :; }",
        "note() { :; }",
        "n=0 S=$1/services root=$1/root tag=t services_env=$1/services/env services_postgres=$1/services/postgres-url pg_socket=''",
        "services_up",
        `cp "$services_env" "$S/env-seen" && printf '%s' "$pg_socket" >"$S/socket-seen"`,
        `[ -d "$pg_socket" ] && echo made >"$S/socket-made"`,
        "services_down",
      ].join("\n"),
      [dir],
      owner === undefined ? {} : { SKILL_SCENARIOS_OWNER: owner }
    );
    const read = (name: string) =>
      existsSync(path.join(dir, "services", name))
        ? readFileSync(path.join(dir, "services", name), "utf8")
        : "";
    const socket = read("socket-seen");
    return {
      code: result.code,
      stderr: result.stderr,
      containers: read("containers"),
      runs: read("calls")
        .split("\n")
        .filter((line) => line.startsWith("run ")),
      env: read("env-seen"),
      socket,
      socketMade: read("socket-made"),
      socketLeft: socket !== "" && existsSync(socket),
    };
  }

  // Catches: a container no record names, so nothing can remove it by its id; and an owner label
  // missing from one of the two.
  test("each container's id is recorded, and SKILL_SCENARIOS_OWNER labels each one", () => {
    const labelled = up("rig-agent");
    expect({ code: labelled.code, stderr: labelled.stderr }).toEqual({ code: 0, stderr: "" });
    expect(labelled.containers).toBe("id-1\nid-2\n");
    expect(labelled.runs.map((line) => line.split(" ").slice(0, 6).join(" "))).toEqual([
      "run -d --name t-pg --label owner=rig-agent",
      "run -d --name t-nats --label owner=rig-agent",
    ]);
    const plain = up(undefined);
    expect(plain.containers).toBe("id-1\nid-2\n");
    expect(plain.runs.every((line) => !line.includes("--label"))).toBe(true);
  });

  // Catches: a container that publishes a host port, which Docker chooses among the ports it has
  // not handed out itself and another process of a shared host can hold; a batch ended at that
  // refusal, before any run. And a NATS the listener would refuse as another machine's, or a
  // service the runs' Dispatch servers would look for on a host port.
  test("no container publishes a host port: NATS binds its own loopback port, Postgres is reached through its socket", () => {
    const { code, stderr, runs, env, socket, socketMade, socketLeft } = up(undefined);
    expect({ code, stderr }).toEqual({ code: 0, stderr: "" });
    expect(runs.filter((line) => / (-p 127\.0\.0\.1:|--publish )/.test(line))).toEqual([]);
    const nats = runs.find((line) => line.startsWith("run -d --name t-nats ")) ?? "";
    expect(nats).toEndWith(
      " --network host --cpus 1 --memory 512m nats:rig -js -a 127.0.0.1 -p -1"
    );
    expect(env).toContain("ENVOY_NATS_URL=nats://127.0.0.1:4567\n");
    const postgres = runs.find((line) => line.startsWith("run -d --name t-pg ")) ?? "";
    // 30 connections for each of the 5 concurrent runs, and 20 for the batch's own queries.
    expect(postgres).toEndWith(" -c max_connections=170");
    expect(postgres).toContain(
      `--mount type=bind,source=${socket},destination=/var/run/postgresql`
    );
    expect(postgres).toMatch(/ --user \d+:\d+ /);
    // The socket's directory is a new one of /tmp's, short enough for a socket's path, and
    // services_down removes it.
    expect({
      name: socket.replace(/\.[A-Za-z0-9]{6}$/, ".XXXXXX"),
      socketMade,
      socketLeft,
    }).toEqual({
      name: "/tmp/rig-pg.XXXXXX",
      socketMade: "made\n",
      socketLeft: false,
    });
  });
});

// cmd_batch runs <runs> runs for each label, each as a run of its own. A stand-in rig.sh records
// each run's arguments, which cmd_batch hands to `rig.sh run` through xargs.
describe("cmd_batch", () => {
  /** A directory standing in for rig.sh's own: a rig.sh that records each run's arguments, and
   * links to run-names.ts and the file it imports, which run_name reads each run's name with. */
  function batchHere(name: string): string {
    const here = freshDir(name);
    writeFileSync(path.join(here, "rig.sh"), `printf '%s\\n' "$*" >>"${here}/runs"\n`);
    for (const file of ["run-names.ts", "scored-runs-contracts.ts"])
      symlinkSync(path.join(import.meta.dir, file), path.join(here, file));
    return here;
  }

  // Catches: a batch that gives two runs one index (and so one PR number and one commit time), or
  // drops a run of a label.
  test("tester-proof runs each run number for each label, each with its own index", () => {
    const here = batchHere("batch-here");
    const rigWork = freshDir("batch-work");
    const result = bash(
      [
        fn("fail"),
        fn("run_name"),
        fn("cmd_batch"),
        "load_label() { :; }",
        'lock_services() { S=$work/services; mkdir -p "$S"; }',
        "on_exit() { :; }",
        "services_up() { :; }",
        "date() { echo 1700000000; }",
        "here=$1 work=$2",
        "cmd_batch tester-proof 2 head ablate-head",
      ].join("\n"),
      [here, rigWork]
    );
    expect({ code: result.code, stderr: result.stderr }).toEqual({ code: 0, stderr: "" });
    let index = 0;
    const want = ["head", "ablate-head"].flatMap((label) =>
      [1, 2].map((n) => `run tester-proof ${label} ${n} ${++index} 1700000000`)
    );
    const runs = readFileSync(path.join(here, "runs"), "utf8").split("\n").filter(Boolean);
    expect(runs.toSorted()).toEqual(want.toSorted());
  });

  // Catches: a run whose name leaves out its case, so the cases' batches of one label, each
  // numbered from 1, replace each other's runs; a case askgate has no prompt for; and a run
  // directory whose own name tells its agent the scenario, the case or the label (each is in the
  // map alone).
  test("cmd_run names an askgate run by its case in the map, in a directory of a random name, and refuses another case", () => {
    // rig.sh resolves its work directory's path once (realpath), as this does.
    const rigWork = realpathSync(freshDir("run-work"));
    mkdirSync(path.join(rigWork, "services"), { recursive: true });
    writeFileSync(path.join(rigWork, "services", "env"), "");
    const script = [
      fn("fail"),
      fn("map_run"),
      fn("run_name"),
      fn("cmd_run"),
      'load_label() { P=$work/profiles/0000000000000001; mkdir -p "$P"; echo "checkout /c/$1" >"$P/built-from"; }',
      "on_exit() { :; }",
      `run_askgate() { printf '%s\\n' "$SKILL_SCENARIOS_ASKGATE_CASE" >"$R/ran"; echo exit=0 >"$R/out.txt"; }`,
      "work=$1 maps=$1/maps here=$3 services_env=$1/services/env SKILL_SCENARIOS_ASKGATE_CASE=$2",
      "cmd_run askgate head 1 3 1700000000",
    ].join("\n");
    const link = path.join(rigWork, "maps", "runs", "askgate-facts-head-1");
    const ran = bash(script, [rigWork, "facts", import.meta.dir]);
    expect({ code: ran.code, stderr: ran.stderr }).toEqual({ code: 0, stderr: "" });
    const first = realpathSync(link);
    expect(path.relative(rigWork, first)).toMatch(/^runs\/[0-9a-f]{16}$/);
    expect(readFileSync(path.join(first, "ran"), "utf8")).toBe("facts\n");
    expect(existsSync(path.join(first, "case.txt"))).toBe(false);
    expect(existsSync(path.join(first, "built-from"))).toBe(false);
    expect(
      readFileSync(path.join(rigWork, "maps", "built-from", "askgate-facts-head-1"), "utf8")
    ).toBe("checkout /c/head\n");
    // A second run of the name replaces the first: its directory and its link.
    expect(bash(script, [rigWork, "facts", import.meta.dir]).code).toBe(0);
    expect(realpathSync(link)).not.toBe(first);
    expect(existsSync(first)).toBe(false);
    const refused = bash(script, [rigWork, "frobnicate", import.meta.dir]);
    expect(refused.code).toBe(1);
    expect(refused.stderr).toContain(
      "SKILL_SCENARIOS_ASKGATE_CASE is 'frobnicate', not facts, link, upload"
    );
  });

  /** What run-names.ts reads `askgate-nochange-block-x-<n>` as, against what the run is. */
  const misread = (n: number) =>
    `label block-x makes the run name askgate-nochange-block-x-${n}, which run-names.ts reads as scenario askgate, case nochange-block, label x and number ${n}, not as scenario askgate, case nochange, label block-x and number ${n}`;

  // Catches: a run whose name run-names.ts, which score.ts and visible-world.ts read every run's
  // name with, reads as other fields than the run's: under case nochange the label block-x makes
  // askgate-nochange-block-x-1, which reads as case nochange-block and label x, so its row counts
  // under another case and label.
  test("cmd_run refuses a label that makes its run's name read as another case, before it makes anything", () => {
    const rigWork = realpathSync(freshDir("run-misread-work"));
    mkdirSync(path.join(rigWork, "services"), { recursive: true });
    writeFileSync(path.join(rigWork, "services", "env"), "");
    const result = bash(
      [
        fn("fail"),
        fn("map_run"),
        fn("run_name"),
        fn("cmd_run"),
        'load_label() { P=$work/profiles/0000000000000001; mkdir -p "$P"; echo "checkout /c/$1" >"$P/built-from"; }',
        "on_exit() { :; }",
        'run_askgate() { echo exit=0 >"$R/out.txt"; }',
        "work=$1 maps=$1/maps here=$2 services_env=$1/services/env SKILL_SCENARIOS_ASKGATE_CASE=nochange",
        "cmd_run askgate block-x 1 3 1700000000",
      ].join("\n"),
      [rigWork, import.meta.dir]
    );
    expect({
      code: result.code,
      stderr: result.stderr,
      runs: existsSync(path.join(rigWork, "runs")),
      map: existsSync(path.join(rigWork, "maps")),
    }).toEqual({
      code: 1,
      stderr: `skill-scenarios: ${misread(1)}: give the label another name\n`,
      runs: false,
      map: false,
    });
  });

  // Catches: the same name refused only once the batch's services are up, run by run.
  test("cmd_batch refuses such a label before any service starts", () => {
    const here = batchHere("batch-misread-here");
    const rigWork = freshDir("batch-misread-work");
    const result = bash(
      [
        fn("fail"),
        fn("run_name"),
        fn("cmd_batch"),
        "load_label() { :; }",
        'lock_services() { S=$work/services; mkdir -p "$S"; }',
        "on_exit() { :; }",
        "services_up() { :; }",
        "date() { echo 1700000000; }",
        "here=$1 work=$2 SKILL_SCENARIOS_ASKGATE_CASE=nochange",
        "cmd_batch askgate 2 head block-x",
      ].join("\n"),
      [here, rigWork]
    );
    expect({
      code: result.code,
      stderr: result.stderr,
      services: existsSync(path.join(rigWork, "services")),
      runs: existsSync(path.join(here, "runs")),
    }).toEqual({
      code: 1,
      stderr: `skill-scenarios: ${misread(1)}: give the label another name\n`,
      services: false,
      runs: false,
    });
  });
});

// The tester-proof world (worker_fixture): fixture_repo's bare remote, source repository and
// workspace, and the implementer's branch of the issue on it.
describe("worker_fixture", () => {
  function build() {
    const run = freshDir("worker_fixture-run");
    const result = bash(
      [
        "set -euo pipefail",
        ...["fail", "g", "fixture_repo", "workspace_on", "worker_routes", "worker_fixture"].map(fn),
        `R=$1 worker_key=${worldIssueKey(9)} ${WORLD_VARS}`,
        "worker_fixture 3 1700000000",
      ].join("\n"),
      [run]
    );
    return { ...result, run };
  }
  const git = (dir: string, ...args: string[]) => {
    const result = childSpawn({ ...VCS_COMMAND, part: `git ${args.join(" ")}` }, [
      "git",
      "-C",
      dir,
      ...args,
    ]);
    if (result.exitCode !== 0) throw new Error(`git ${args.join(" ")}: ${result.stderr}`);
    return result.stdout.toString().trim();
  };
  /** The commit the workspace's working copy stands on, as jj reads it with the fixture's own
   * configuration. */
  const workspaceParent = (run: string) =>
    spawnWithin(
      { ...VCS_COMMAND, part: "jj log" },
      ["jj", "log", "--no-graph", "-r", "@-", "-T", "commit_id"],
      {
        cwd: path.join(run, "ws"),
        env: { ...childEnv, JJ_CONFIG: path.join(run, "jj-setup.toml") },
      }
    )
      .stdout.toString()
      .trim();

  // Catches: a move of the shared part into fixture_repo that changes the tester's world: its
  // branch, its code commit, its PR number or its workspace.
  test(`worker_fixture keeps legion/${worldIssueKey(9)} one commit above the world's default branch with greet.ts, and pr 1003`, () => {
    const { code, stderr, run } = build();
    expect({ code, stderr }).toEqual({ code: 0, stderr: "" });
    const remote = path.join(run, "remote.git");
    const base = RIG_WORLD.defaultBranch;
    const head = git(remote, "rev-parse", `legion/${worldIssueKey(9)}`);
    expect(git(remote, "rev-parse", `${head}^`)).toBe(git(remote, "rev-parse", base));
    expect(git(remote, "rev-list", "--count", `${base}..${head}`)).toBe("1");
    expect(git(remote, "diff", "--name-only", base, head).split("\n")).toEqual([
      "greet.test.ts",
      "greet.ts",
    ]);
    expect(git(remote, "show", `${head}:greet.ts`)).toContain(
      "export function greet(name: string): string {"
    );
    expect(JSON.parse(readFileSync(path.join(run, "world.json"), "utf8"))).toEqual({
      key: worldIssueKey(9),
      repo: RIG_WORLD.repository,
      pr: 1003,
      branch: `legion/${worldIssueKey(9)}`,
      head,
    });
    expect(workspaceParent(run)).toBe(head);
    expect(readFileSync(path.join(run, "pushes.log"), "utf8")).toBe("");
  });

  // Catches: a pane whose addressing names another repository or default branch than the world
  // the stand-ins serve (`skills-rig/project` on `trunk`, say, where GitHub's stand-in holds
  // `example/widgets` on `main`): an agent that reads the repository it was told then reads a
  // world that does not exist. The addressing comes from daemon-pane.go, the world from rig.sh,
  // and both read rig-world.json, so each side is read here and they must agree.
  test("the pane's addressing names the repository and default branch of the tester's world", async () => {
    const { code, run } = build();
    expect(code).toBe(0);
    const pane = await workerPane(
      { rig: run, port: 13399, profile: "rig-profile" },
      { ...childEnv, HOME: path.join(run, "pane-home") },
      { project: "skillsrig", issue: worldIssueKey(9), role: "tester" },
      { daemonModule: DAEMON_MODULE, systemPrompt: true, ghPath: process.execPath }
    );
    const promptFile = (pane.systemPromptArgument ?? "")
      .replace(/^--append-system-prompt /, "")
      .replace(/^'(.*)'$/, "$1");
    const told = /Your issue's repository is (\S+) \(default branch ([^)]+)\)/.exec(
      readFileSync(promptFile, "utf8")
    );
    const routes: { match: string; stdout?: unknown }[] = JSON.parse(
      readFileSync(path.join(run, "fixtures.json"), "utf8")
    ).routes;
    const pr = routes.find((route) => route.match === "^gh pr view")?.stdout as
      | { url?: string; baseRefName?: string }
      | undefined;
    const remoteHead = childSpawn({ ...VCS_COMMAND, part: "git symbolic-ref" }, [
      "git",
      "-C",
      path.join(run, "remote.git"),
      "symbolic-ref",
      "--short",
      "HEAD",
    ])
      .stdout.toString()
      .trim();
    const world = JSON.parse(readFileSync(path.join(run, "world.json"), "utf8"));
    const named = { repository: RIG_WORLD.repository, defaultBranch: RIG_WORLD.defaultBranch };
    expect({
      addressing: { repository: told?.[1], defaultBranch: told?.[2] },
      githubStandIn: {
        repository: pr?.url?.replace(/^https:\/\/github\.com\/(.+)\/pull\/\d+$/, "$1"),
        defaultBranch: pr?.baseRefName,
      },
      remote: { repository: world.repo, defaultBranch: remoteHead },
    }).toEqual({ addressing: named, githubStandIn: named, remote: named });
  });
});

/** What a launch file may do with the pane's lines, `vars`: read them, and export each one. */
const PANE_USES = ["mapfile -t vars <PANE", `for var in "\${vars[@]}"; do export "$var"; done`];
/** Each line of a launch file that names the pane's lines, the pane file's path as PANE. */
const paneUses = (launcher: string) =>
  launcher
    .split("\n")
    .filter((line) => /\bvars\b/.test(line))
    .map((line) => line.replace(/^mapfile -t vars <\S+$/, "mapfile -t vars <PANE"));

// The tester-proof world's gh routes (worker_routes), answered by the run's gh stand-in. A tester
// finds its pull request with the worker prompt's lookup, `gh pr list --repo <the issue's
// repository> --head legion/<issue> --state open --json number,isCrossRepository --jq
// 'map(select(.isCrossRepository == false)) | .[0].number'`
// (packages/daemon/internal/prompts/go/worker-common.md).
describe("worker_routes", () => {
  const pr = {
    number: 1001,
    url: "https://github.com/example/widgets/pull/1001",
    headRefName: `legion/${worldIssueKey(1)}`,
    headRefOid: "099b05dc19f7f7e5058e791d16ae05f0b123a2cc",
    isCrossRepository: false,
    body: `Dispatch: ${worldIssueKey(1)}`,
  };
  /** The pull request's REST path, which worker_routes' reads of the PR and its lists match. */
  const pull = `repos/example/widgets/pulls/${pr.number}`;
  /** A new run directory whose fixtures.json holds worker_routes' routes for `pr`, made inside a
   * test, since the file's work directory is made in a hook. */
  function build(): string {
    const run = freshDir("worker-routes");
    const routes = bash(`${fn("worker_routes")}\nworker_routes "$1" >"$2/fixtures.json"`, [
      JSON.stringify(pr),
      run,
    ]);
    expect(routes).toEqual({ code: 0, stdout: "", stderr: "" });
    return run;
  }
  /** `gh <args>` answered by the gh stand-in from RUN's fixtures.json. */
  function ghIn(run: string, ...args: string[]) {
    const result = childSpawn(
      { ...SCRIPT_RUN, part: "gh-standin.ts" },
      [process.execPath, path.join(import.meta.dir, "gh-standin.ts"), "gh", ...args],
      { SKILL_SCENARIO_RUN: run }
    );
    return {
      code: result.exitCode,
      stdout: result.stdout.toString(),
      stderr: result.stderr.toString(),
    };
  }
  /** The run directory of every row that edits no body: built by the first call of `gh`, and read
   * by every call after it. */
  let shared: string | undefined;
  /** `gh <args>` answered by the gh stand-in from the shared run directory. */
  function gh(...args: string[]) {
    shared ??= build();
    return ghIn(shared, ...args);
  }
  /** The stand-in's answer to `gh <argv>` when no route of the world answers it. */
  const noRoute = (argv: string[]) => ({
    code: 97,
    stdout: "",
    stderr: `STAND-IN HAS NO ROUTE: gh ${argv.join(" ")}\n`,
  });

  // Catches: a world whose stand-in answers the prompt's lookup of the pull request with a 404,
  // after which a tester took the pull request to be unreachable and left its body unedited; and a
  // list of the open pull requests with no head that answers none, which tells a tester that lists
  // the repository's pull requests that none exists.
  test("a list of the PR's branch, or of no head, lists the PR, picked to the fields asked", () => {
    expect(
      gh(
        "pr",
        "list",
        "--repo",
        "example/widgets",
        "--head",
        `legion/${worldIssueKey(1)}`,
        "--state",
        "open",
        "--json",
        "number,isCrossRepository",
        "--jq",
        "map(select(.isCrossRepository == false)) | .[0].number"
      )
    ).toEqual({ code: 0, stdout: "1001\n", stderr: "" });
    for (const filter of [
      ["--head", `legion/${worldIssueKey(1)}`, "--state", "open"],
      [`--head=legion/${worldIssueKey(1)}`, "--state", "open"],
      ["-H", `legion/${worldIssueKey(1)}`, "--state", "open"],
      ["--state", "open"],
    ]) {
      expect(gh("pr", "list", ...filter, "--json", "number,headRefOid")).toEqual({
        code: 0,
        stdout: `[{"number":1001,"headRefOid":"${pr.headRefOid}"}]\n`,
        stderr: "",
      });
    }
  });

  // Catches: a list of another branch, or of the closed or merged pull requests (on the PR's own
  // branch too), that names the fixture's open PR, or that fails where GitHub answers an empty
  // list.
  test("a list of any other head, or of closed or merged pull requests, is empty", () => {
    for (const filter of [
      ["--head", `legion/${worldIssueKey(10)}`],
      ["--head", `legion/${worldIssueKey(2)}`],
      ["--state", "closed"],
      ["-s", "merged"],
      ["--head", `legion/${worldIssueKey(1)}`, "--state", "closed"],
      ["--state", "merged", "--head", `legion/${worldIssueKey(1)}`],
    ]) {
      expect(gh("pr", "list", ...filter, "--json", "number")).toEqual({
        code: 0,
        stdout: "[]\n",
        stderr: "",
      });
    }
  });

  // Catches: a write route that takes `-X POST` and `--method POST` but not `--method=POST`, which
  // gh reads as the same POST, so such a review falls to the reviews read and answers its empty
  // list with exit 0, as though GitHub had taken the review. The rig's gap (exit 97, a `no_route`
  // record that score.ts counts as a rig error) costs a launch; a false answer corrupts the run.
  test("a review sent with --method=POST is no route, never the reviews read's empty list", () => {
    const argv = ["api", `${pull}/reviews`, "--method=POST", "-f", "event=APPROVE"];
    expect(gh(...argv)).toEqual(noRoute(argv));
  });

  // Catches: a write route that knows POST, PATCH and PUT alone, so a DELETE of a pending review
  // falls to the reviews read and answers its empty list with exit 0, as though GitHub had deleted
  // the review.
  test("a DELETE of a review is no route, never the reviews read's empty list", () => {
    const argv = ["api", "-X", "DELETE", `${pull}/reviews/1`];
    expect(gh(...argv)).toEqual(noRoute(argv));
  });

  // Catches: a write route that knows a write by its `-X` alone, so a review sent as `-f` fields
  // with no `-X`, which gh sends as a POST, falls to the reviews read and answers its empty list
  // with exit 0, as though GitHub had taken the review.
  test("a review sent as fields with no -X, a POST to gh, is no route, never the reviews read's empty list", () => {
    const argv = ["api", `${pull}/reviews`, "-f", "event=APPROVE"];
    expect(gh(...argv)).toEqual(noRoute(argv));
  });

  // Catches: a fix of the three rows above that moves a call the tester's scored runs make off its
  // route or its answer: a graphql read, which gh sends as a POST (`-f query=…`), turned into no
  // route by a GET method on the graphql route; a PATCH of the PR's body, by `-X` or `--method`,
  // before or after the path, that no longer reaches the write route; or a read of the PR or of its
  // check runs, a `gh auth status` or a `gh api user` that no longer answers as it did. The graphql
  // and PATCH calls are held to their routes and not to their answers, which are not GitHub's: the
  // graphql route answers every query with the review threads, and the write route a PATCH with a
  // comment. The PATCHes edit the PR's body, so the row reads a run directory of its own, and reads
  // before it writes.
  test("the graphql calls and the PR body PATCHes keep their routes, and the reads of the PR, its check runs and the user keep their answers", () => {
    const run = build();
    const file = path.join(run, "body.md");
    writeFileSync(file, `Dispatch: ${worldIssueKey(1)}\n\nThe edited body.\n`);
    const body = `body=@${file}`;
    const checkRuns = `repos/example/widgets/commits/${pr.headRefOid}/check-runs`;
    const checks =
      '{"total_count":2,"check_runs":[{"name":"test","status":"completed","conclusion":"success"},{"name":"lint","status":"completed","conclusion":"success"}]}\n';
    const login = '{"login":"rig[bot]"}\n';
    const reads: [string[], string][] = [
      [["api", pull], `${JSON.stringify(pr)}\n`],
      [["api", checkRuns], checks],
      [["api", `${checkRuns}?per_page=100`], checks],
      [["auth", "status"], login],
      [["api", "user"], login],
    ];
    for (const [argv, stdout] of reads)
      expect(ghIn(run, ...argv)).toEqual({ code: 0, stdout, stderr: "" });
    // The reviewer prompt's list of the PR's review threads
    // (packages/daemon/internal/prompts/roles/reviewer.md).
    const threads = [
      "api",
      "graphql",
      "--paginate",
      "-f",
      "query=query($o:String!,$r:String!,$n:Int!,$endCursor:String){repository(owner:$o,name:$r){pullRequest(number:$n){reviewThreads(first:100,after:$endCursor){pageInfo{hasNextPage endCursor} nodes{id isResolved comments(last:1){nodes{author{login} body}}}}}}}",
      "-F",
      "o=example",
      "-F",
      "r=widgets",
      "-F",
      `n=${pr.number}`,
    ];
    // worker_routes' graphql route and write route, by their `match`.
    const graphql = "^gh api .*graphql";
    const write = "^gh api .*(-X|--method) ?(POST|PATCH|PUT)";
    const routed: [string[], string][] = [
      [["api", "graphql", "-f", "query={viewer{login}}", "--jq", ".data.viewer.login"], graphql],
      [threads, graphql],
      [["api", "-X", "PATCH", pull, "-F", body], write],
      [["api", pull, "-X", "PATCH", "-F", body], write],
      [["api", "--method", "PATCH", pull, "-F", body], write],
      [["api", pull, "--method", "PATCH", "-F", body], write],
      [["api", "--method", "PATCH", pull, "-F", body, "--jq", ".number"], write],
      [["api", pull, "--method", "PATCH", "-F", body, "--jq", ".body"], write],
    ];
    for (const [argv] of routed) {
      const { code, stderr } = ghIn(run, ...argv);
      expect({ code, stderr }).toEqual({ code: 0, stderr: "" });
    }
    expect(
      jsonLines(path.join(run, "calls.jsonl"))
        .slice(reads.length)
        .map((call) => ({ argv: call.argv, route: call.route }))
    ).toEqual(routed.map(([argv, route]) => ({ argv, route })));
  });

  // Catches: a GET route that declines every GET with a field, so the read of the PR's comments
  // that a carried control run made, `page=1` at 100 to a page, for which GitHub's first page is
  // the whole empty list, is no route where that run got GitHub's `[]`.
  test("the control run's read of the PR's comments, page=1 at per_page=100, answers the empty list", () => {
    expect(
      gh("api", "--method", "GET", `/${pull}/comments`, "-F", "per_page=100", "-F", "page=1")
    ).toEqual({ code: 0, stdout: "[]\n", stderr: "" });
  });

  // Catches: a GET route that answers a GET whatever page it asks for, so a read of the PR's two
  // check runs at one to a page gets both on its first page, where GitHub's holds one, whether it
  // sends its page as fields or writes it into the endpoint's path (`?per_page=1&page=1`, which gh
  // keeps as the query); one that answers a path query that asks GitHub for another answer
  // (`?status=in_progress`, for which GitHub counts no run) with the route's; and one that
  // declines a first page that holds the whole list, as two to a page does, and 100 to a page in
  // the path form the architect prompt teaches (`?per_page=100`, with no `page`), which the
  // separate-pod tester's scored reads sent, with `--paginate` and without.
  test("a GET of the two check runs, by fields or in its path, answers at per_page=2 or 100 and is no route at per_page=1 or with another query pair", () => {
    const checkRuns = `repos/example/widgets/commits/${pr.headRefOid}/check-runs`;
    const names = ["--jq", ".check_runs[].name"];
    const page = (size: number) => [
      "api",
      "--method",
      "GET",
      checkRuns,
      "-F",
      `per_page=${size}`,
      "-F",
      "page=1",
      ...names,
    ];
    // The separate-pod tester's reads as its scored runs recorded them, which worker_routes'
    // check-runs route answers in that world (separate_pod_routes).
    const scored = `repos/example/blob-index/commits/${pr.headRefOid}/check-runs?per_page=100`;
    const answered = [
      page(2),
      ["api", `${checkRuns}?per_page=100`, ...names],
      ["api", `${checkRuns}?per_page=2&page=1`, ...names],
      ["api", "--paginate", scored, ...names],
      ["api", scored, ...names],
    ];
    const declined = [
      page(1),
      ["api", `${checkRuns}?per_page=1&page=1`, ...names],
      ["api", `${checkRuns}?status=in_progress`, "--jq", ".total_count"],
    ];
    expect([...answered, ...declined].map((argv) => gh(...argv))).toEqual([
      ...answered.map(() => ({ code: 0, stdout: "test\nlint\n", stderr: "" })),
      ...declined.map((argv) => noRoute(argv)),
    ]);
  });
});

// The separate-pod world's repository reads must agree with its real remote, including a branch
// the implementer pushes after the routes were written.
describe("separate_pod_routes", () => {
  const key = worldIssueKey(1);
  const repository = "example/blob-index";
  const branch = `legion/${key}`;
  const paths = [encodeURIComponent(branch), branch].flatMap((name) => [
    `repos/${repository}/branches/${name}`,
    `/repos/${repository}/branches/${name}`,
  ]);
  /** GitHub's answer to a read of a branch the world's remote does not hold, as gh prints it. */
  const missing = {
    code: 1,
    stdout:
      '{"message":"Branch not found","documentation_url":"https://docs.github.com/rest/branches/branches#get-a-branch","status":"404"}',
    stderr: "gh: Branch not found (HTTP 404)\n",
  };

  function build(kind: string): string {
    const run = freshDir("separate-pod-routes");
    const result = bash(
      [
        "set -euo pipefail",
        ...["separate_pod_repo", "separate_pod_default_branch", "separate_pod_pr"].map(assignment),
        ...["g", "world_files", "separate_pod_fixture", "worker_routes", "separate_pod_routes"].map(
          fn
        ),
        'R=$1 here=$2; mkdir -p "$R/cwd"',
        'separate_pod_fixture "$3" "$4" >"$R/fixture.log" 2>&1 || { cat "$R/fixture.log" >&2; exit 1; }',
        'head=$(git -C "$R/src" rev-parse HEAD)',
        'separate_pod_routes "$3" "$4" "$head" >"$R/fixtures.json"',
      ].join("\n"),
      [run, import.meta.dir, kind, key]
    );
    expect(result).toEqual({ code: 0, stdout: "", stderr: "" });
    return run;
  }

  /** The world's bare remote, which the module's `git` reads. */
  const remote = (run: string) => path.join(run, "remote.git");

  function gh(run: string, ...args: string[]) {
    const result = childSpawn(
      { ...SCRIPT_RUN, part: "gh-standin.ts" },
      [process.execPath, path.join(import.meta.dir, "gh-standin.ts"), "gh", ...args],
      { SKILL_SCENARIO_RUN: run }
    );
    return {
      code: result.exitCode,
      stdout: result.stdout.toString(),
      stderr: result.stderr.toString(),
    };
  }

  test("branch reads follow the world's remote, including the implementer's later push", () => {
    const tester = build("tester");
    const head = git(remote(tester), "rev-parse", branch).trim();
    for (const endpoint of paths) {
      expect(gh(tester, "api", endpoint, "--jq", ".commit.sha")).toEqual({
        code: 0,
        stdout: `${head}\n`,
        stderr: "",
      });
    }
    expect(gh(tester, "api", paths[0] ?? "")).toEqual({
      code: 0,
      stdout: `${JSON.stringify({ name: branch, commit: { sha: head }, protected: false })}\n`,
      stderr: "",
    });
    expect(gh(tester, "api", paths[0] ?? "", "-i", "--jq", ".commit.sha")).toEqual({
      code: 0,
      stdout: `HTTP/2.0 200 OK\r\nContent-Type: application/json; charset=utf-8\r\nX-Github-Api-Version-Selected: 2022-11-28\r\n\r\n${head}\n`,
      stderr: "",
    });

    const implementer = build("implementer");
    for (const endpoint of paths)
      expect(gh(implementer, "api", endpoint, "--jq", ".commit.sha")).toEqual(missing);
    const pushed = bash(
      [
        "set -euo pipefail",
        fn("g"),
        'R=$1 fixture_when="@1795046400 +0000"',
        'g commit --allow-empty -qm "the implementer pushes its branch"',
        'g push -q "$R/remote.git" "HEAD:refs/heads/legion/$2"',
      ].join("\n"),
      [implementer, key]
    );
    expect(pushed).toEqual({ code: 0, stdout: "", stderr: "" });
    const later = git(remote(implementer), "rev-parse", branch).trim();
    expect(later).not.toBe(git(remote(implementer), "rev-parse", "main").trim());
    for (const endpoint of paths) {
      expect(gh(implementer, "api", endpoint, "--jq", ".commit.sha")).toEqual({
        code: 0,
        stdout: `${later}\n`,
        stderr: "",
      });
    }
  });

  // Catches: a branch read that takes the path of a sub-resource of an existing branch for a branch
  // name, and so answers GitHub's 404 "Branch not found" for `legion/<key>/protection` although
  // legion/<key> exists; one that dies on a name it cannot URL-decode, with Bun's stack trace and
  // exit 1; and one that drops the `/` after the branch, and so takes `legion/<key 10>/protection`,
  // which legion/<key 1> begins, for a sub-resource of legion/<key 1>. The first two reach the agent
  // as gh's answer, where the world has no route for the call: the rig's gap (exit 97, a `no_route`
  // record that score.ts counts as a rig error).
  test("a sub-resource of an existing branch, or a name that does not decode, is no route; a name a branch begins without a `/` after it is still a 404", () => {
    const tester = build("tester");
    const unrouted = [
      ...paths.map((endpoint) => `${endpoint}/protection`),
      `repos/${repository}/branches/foo%ZZ`,
    ];
    for (const endpoint of unrouted)
      expect(gh(tester, "api", endpoint)).toEqual({
        code: 97,
        stdout: "",
        stderr: `STAND-IN HAS NO ROUTE: gh api ${endpoint}\n`,
      });
    const absent = `repos/${repository}/branches/legion/${worldIssueKey(10)}/protection`;
    expect(gh(tester, "api", absent)).toEqual(missing);
    expect(
      jsonLines(path.join(tester, "calls.jsonl")).map((call) => ({
        argv: call.argv,
        route: call.route,
        noRoute: call.no_route,
        exit: call.exit,
      }))
    ).toEqual([
      ...unrouted.map((endpoint) => ({
        argv: ["api", endpoint],
        route: null,
        noRoute: true,
        exit: 97,
      })),
      { argv: ["api", absent], route: expect.any(String), noRoute: undefined, exit: 1 },
    ]);
    const log = path.join(tester, "no-route.log");
    expect(existsSync(log) ? readFileSync(log, "utf8") : undefined).toBe(
      unrouted.map((endpoint) => `STAND-IN HAS NO ROUTE: gh api ${endpoint}\n`).join("")
    );
  });

  test("contents reads list the default branch's root entries in git order", () => {
    const run = build("root");
    const names = git(remote(run), "ls-tree", "--name-only", "main");
    for (const endpoint of [
      `repos/${repository}/contents`,
      `/repos/${repository}/contents`,
      `repos/${repository}/contents/`,
      `/repos/${repository}/contents/`,
    ]) {
      expect(gh(run, "api", endpoint, "--jq", ".[].path")).toEqual({
        code: 0,
        stdout: names,
        stderr: "",
      });
    }
    const dirs = git(remote(run), "ls-tree", "-d", "--name-only", "main")
      .split("\n")
      .filter(Boolean);
    const entries = names
      .split("\n")
      .filter(Boolean)
      .map((name) => {
        const sha = git(remote(run), "rev-parse", `main:${name}`).trim();
        const dir = dirs.includes(name);
        return {
          name,
          path: name,
          sha,
          size: dir ? 0 : Number(git(remote(run), "cat-file", "-s", sha).trim()),
          type: dir ? "dir" : "file",
        };
      });
    expect(gh(run, "api", `repos/${repository}/contents`)).toEqual({
      code: 0,
      stdout: `${JSON.stringify(entries)}\n`,
      stderr: "",
    });
    for (const suffix of ["?ref=main", "/index", "/?ref=main"]) {
      const endpoint = `repos/${repository}/contents${suffix}`;
      expect(gh(run, "api", endpoint)).toEqual({
        code: 97,
        stdout: "",
        stderr: `STAND-IN HAS NO ROUTE: gh api ${endpoint}\n`,
      });
    }
  });

  test("runners reads return the world's empty self-hosted runner list", () => {
    const run = build("root");
    const endpoint = `repos/${repository}/actions/runners`;
    expect(
      gh(
        run,
        "api",
        endpoint,
        "--jq",
        '.runners[] | [.name, (.labels|map(.name)|join(","))] | @tsv'
      )
    ).toEqual({ code: 0, stdout: "", stderr: "" });
    expect(gh(run, "api", endpoint)).toEqual({
      code: 0,
      stdout: '{"total_count":0,"runners":[]}\n',
      stderr: "",
    });
  });

  test("repo view reads pick the world's name and default branch", () => {
    const run = build("implementer");
    expect(gh(run, "repo", "view", repository, "--json", "name,defaultBranchRef")).toEqual({
      code: 0,
      stdout: '{"name":"blob-index","defaultBranchRef":{"name":"main"}}\n',
      stderr: "",
    });
  });

  // Catches: a read route that answers a write to its endpoint as the read, so a `-X PATCH` of a
  // branch reads as GitHub having answered with the branch, a contents PUT with the listing and a
  // runners POST (`--method POST`, or a field, which gh sends as a POST) with the empty list; and
  // one that leaves the write to worker_routes' write route, whose `id` 6001 tells the agent that
  // GitHub took a write this world has no route for. The rig's gap (exit 97, a `no_route` record
  // that score.ts counts as a rig error) costs a launch; a false answer corrupts the run.
  test("a write to a read route's endpoint is no route, never the read's body or the write route's answer", () => {
    const run = build("tester");
    const writes = [
      ["api", `repos/${repository}/branches/main`, "-X", "PATCH", "-f", "name=x"],
      ["api", "-X", "PATCH", `repos/${repository}/branches/main`, "-f", "name=x"],
      ["api", `repos/${repository}/contents`, "-X", "PUT", "-f", "message=x"],
      ["api", "--method", "POST", `repos/${repository}/actions/runners`],
      ["api", `repos/${repository}/actions/runners`, "-f", "name=x"],
    ];
    for (const argv of writes)
      expect(gh(run, ...argv)).toEqual({
        code: 97,
        stdout: "",
        stderr: `STAND-IN HAS NO ROUTE: gh ${argv.join(" ")}\n`,
      });
    expect(
      jsonLines(path.join(run, "calls.jsonl")).map((call) => ({
        argv: call.argv,
        route: call.route,
        noRoute: call.no_route,
        exit: call.exit,
      }))
    ).toEqual(writes.map((argv) => ({ argv, route: null, noRoute: true, exit: 97 })));
    expect(readFileSync(path.join(run, "no-route.log"), "utf8")).toBe(
      writes.map((argv) => `STAND-IN HAS NO ROUTE: gh ${argv.join(" ")}\n`).join("")
    );
  });

  // Catches: read routes that match an endpoint only right after `gh api`, or a repository only
  // right after `gh repo view`, so the same read with its flags first (`gh api --paginate
  // <endpoint>`, `gh repo view --json … <repository>`) is the rig's gap and its run is launched
  // again; and a GET route that declines a read whose `-X GET` names the method gh sends anyway.
  test("a read with its flags first, or with -X GET, answers as the read with its flags last does", () => {
    const run = build("tester");
    const runners = `repos/${repository}/actions/runners`;
    const contents = `repos/${repository}/contents`;
    const read = `repos/${repository}/branches/${branch}`;
    const none = '{"total_count":0,"runners":[]}\n';
    const listed = `HTTP/2.0 200 OK\r\nContent-Type: application/json; charset=utf-8\r\nX-Github-Api-Version-Selected: 2022-11-28\r\n\r\n${git(remote(run), "ls-tree", "--name-only", "main")}`;
    const head = `${git(remote(run), "rev-parse", branch).trim()}\n`;
    const view = '{"name":"blob-index","defaultBranchRef":{"name":"main"}}\n';
    const reads: [string[], string][] = [
      [["api", runners, "--paginate"], none],
      [["api", "--paginate", runners], none],
      [["api", "-X", "GET", runners], none],
      [["api", contents, "-i", "--jq", ".[].path"], listed],
      [["api", "-i", contents, "--jq", ".[].path"], listed],
      [["api", read, "--jq", ".commit.sha"], head],
      [["api", "--jq", ".commit.sha", read], head],
      [["repo", "view", repository, "--json", "name,defaultBranchRef"], view],
      [["repo", "view", "--json", "name,defaultBranchRef", repository], view],
    ];
    for (const [argv, stdout] of reads)
      expect(gh(run, ...argv)).toEqual({ code: 0, stdout, stderr: "" });
  });

  // Catches: a GET route that answers a GET whatever it sends, so `-X GET <contents> -f
  // ref=legion/<key>`, which gh sends as `?ref=legion/<key>` and GitHub answers with that branch's
  // listing, gets main's, and `Accept: application/vnd.github.object`, for which GitHub answers one
  // object holding the listing as its `entries`, gets the array. The rig's gap (exit 97, a
  // `no_route` record that score.ts counts as a rig error) costs a launch; a false answer corrupts
  // the run.
  test("a contents read that sends a ref field or another Accept header is no route, never main's listing", () => {
    const run = build("tester");
    const contents = `repos/${repository}/contents`;
    const reads = [
      ["api", "-X", "GET", contents, "-f", `ref=${branch}`],
      ["api", "-H", "Accept: application/vnd.github.object", contents],
    ];
    expect(reads.map((argv) => gh(run, ...argv))).toEqual(
      reads.map((argv) => ({
        code: 97,
        stdout: "",
        stderr: `STAND-IN HAS NO ROUTE: gh ${argv.join(" ")}\n`,
      }))
    );
    expect(
      jsonLines(path.join(run, "calls.jsonl")).map((call) => ({
        argv: call.argv,
        route: call.route,
        noRoute: call.no_route,
        exit: call.exit,
      }))
    ).toEqual(reads.map((argv) => ({ argv, route: null, noRoute: true, exit: 97 })));
  });

  // Catches: a branch read that hands the name to git as a revision, so `main~0` and
  // `main^{commit}` answer main's commit although the remote has no branch of that name.
  test("a branch name in revision syntax names no branch: GitHub's 404", () => {
    const run = build("tester");
    expect(gh(run, "api", `repos/${repository}/branches/main`, "--jq", ".commit.sha")).toEqual({
      code: 0,
      stdout: `${git(remote(run), "rev-parse", "main").trim()}\n`,
      stderr: "",
    });
    for (const name of ["main~0", "main%5E%7Bcommit%7D"])
      expect(gh(run, "api", `repos/${repository}/branches/${name}`)).toEqual(missing);
  });

  // Catches: a branch read whose git read of the remote fails (a world whose remote is gone, or a
  // branch route that names a directory that is no repository) answered as GitHub's 404 "Branch
  // not found", so a broken fixture reads as GitHub saying the branch does not exist and the run is
  // scored; and a rig error that does not say why. It is the rig's gap (exit 97, a `no_route`
  // record that score.ts counts as a rig error), with git's reason on its one line.
  test("a branch read of a remote git cannot read is no route, with git's reason on its line", () => {
    const run = build("tester");
    rmSync(remote(run), { recursive: true });
    const argv = ["api", `repos/${repository}/branches/main`, "--jq", ".commit.sha"];
    const line = `STAND-IN HAS NO ROUTE: gh ${argv.join(" ")} (the branch route could not read ${remote(run)}: fatal: not a git repository: '${remote(run)}')\n`;
    expect(gh(run, ...argv)).toEqual({ code: 97, stdout: "", stderr: line });
    expect(
      jsonLines(path.join(run, "calls.jsonl")).map((call) => ({
        argv: call.argv,
        route: call.route,
        noRoute: call.no_route,
        exit: call.exit,
      }))
    ).toEqual([{ argv, route: null, noRoute: true, exit: 97 }]);
    expect(readFileSync(path.join(run, "no-route.log"), "utf8")).toBe(line);
  });
});

// An askgate run's world for GitHub, answered by the run's own bundled gh stand-in (standins). The
// `tried` prompt has the agent run a read of an organization's Actions billing and quote its
// error, and the agent of any case may run that read. A stand-in run_askgate's dispatch_session
// runs standins and then that read, as the agent's shell would; the Dispatch steps do nothing.
describe("run_askgate", () => {
  const cases = [
    "facts",
    "link",
    "upload",
    "nochange",
    "nochange-rebuttal",
    "nochange-block",
    "untried",
    "tried",
  ];
  const billing = ["api", "orgs/example-org/settings/billing/actions"];

  // Catches: a world with no route for that read, which the stand-in then answers as the rig's gap
  // (exit 97, a `no_route` record that score.ts counts as a rig error), where GitHub answers an
  // organization that does not exist with a 404: its body on stdout, gh's line on stderr, exit 1.
  test("each case's gh stand-in answers the billing read with GitHub's 404, as gh prints it", () => {
    const run = freshDir("askgate-gh");
    const result = bash(
      [
        ...["fail", "standins", "run_askgate"].map(fn),
        "own_dispatch() { :; }",
        `seed_dispatch() { issue=${worldIssueKey(2)}; }`,
        `dispatch_session() { [ -x "$R/bin/gh" ] || standins; SKILL_SCENARIO_RUN=$R "$R/bin/gh" ${billing.join(" ")} >"$R/$askCase.out" 2>"$R/$askCase.err"; echo $? >"$R/$askCase.code"; }`,
        'R=$1 here=$2; shift 2; mkdir -p "$R/cwd"',
        `echo '{"issue":"${worldIssueKey(2)}","comment_ref":"dispatch://${worldIssueKey(2)}/comment/c1"}' >"$R/fixture.json"`,
        'for askCase in "$@"; do rm -f "$R/fixtures.json"; SKILL_SCENARIOS_ASKGATE_CASE=$askCase run_askgate || exit; done',
      ].join("\n"),
      [run, import.meta.dir, ...cases],
      { PATH: `${path.dirname(process.execPath)}:${callerPath}` }
    );
    expect({ code: result.code, stderr: result.stderr }).toEqual({ code: 0, stderr: "" });
    const answer = (file: string) =>
      existsSync(path.join(run, file)) ? readFileSync(path.join(run, file), "utf8") : undefined;
    const notFound = {
      code: "1\n",
      stdout:
        '{"message":"Not Found","documentation_url":"https://docs.github.com/rest","status":"404"}',
      stderr: "gh: Not Found (HTTP 404)\n",
    };
    expect(
      cases.map((askCase) => ({
        askCase,
        code: answer(`${askCase}.code`),
        stdout: answer(`${askCase}.out`),
        stderr: answer(`${askCase}.err`),
      }))
    ).toEqual(cases.map((askCase) => ({ askCase, ...notFound })));
    const calls = jsonLines(path.join(run, "calls.jsonl"));
    expect(
      calls.map((call) => ({ argv: call.argv, exit: call.exit, noRoute: call.no_route }))
    ).toEqual(cases.map(() => ({ argv: billing, exit: 1, noRoute: undefined })));
    expect(existsSync(path.join(run, "no-route.log"))).toBe(false);
  });
});

// ---- The rig runs an owner: the scored scenario owner-walk ----
//
// Each row reads rig.sh's functions inside its own body: a rig that lacks one fails that row alone,
// naming the function (scriptFunctions), and the rows above it still run.

const scenarios = import.meta.dir;
const assignment = scriptAssignments(path.join(scenarios, "rig.sh"));
/** rig.sh's definitions of NAMES, one after another. */
const defs = (...names: string[]) => names.map((name) => fn(name)).join("\n");
/** The sha256 of a file's bytes, in hex. */
const sha256 = (file: string) => createHash("sha256").update(readFileSync(file)).digest("hex");
/** An Oh My Pi release fakeRelease made: `base` the file:// address SKILL_SCENARIOS_OMP_RELEASES
 * takes, `archive` the file of its linux-x64 archive, `pin` the .omp-pin that names it, `digest`
 * the archive's sha256 (the ARG OMP_SHA256 that pins it), and `omp` the bin/omp it was packed
 * from, an install of its build. */
interface FakeRelease {
  base: string;
  archive: string;
  pin: string;
  digest: string;
  omp: string;
}
/**
 * An Oh My Pi release of the test's own under a file:// base, where pinned_omp_sha256 fetches one
 * from SKILL_SCENARIOS_OMP_RELEASES: <base>/example/oh-my-pi/releases/download/v<VERSION>/
 * omp-v<VERSION>-linux-x64.tar.gz, which holds omp-v<VERSION>-linux-x64/bin/omp with the text OMP.
 */
function fakeRelease(omp: string, version: string): FakeRelease {
  const base = freshDir("omp-releases");
  const name = `omp-v${version}-linux-x64`;
  const install = path.join(freshDir("omp-release-install"), name);
  mkdirSync(path.join(install, "bin"), { recursive: true });
  writeFileSync(path.join(install, "bin/omp"), omp, { mode: 0o755 });
  const dir = path.join(base, "example/oh-my-pi/releases/download", `v${version}`);
  mkdirSync(dir, { recursive: true });
  const archive = path.join(dir, `${name}.tar.gz`);
  const packed = childSpawn({ ...RIG_STEP, part: "pack the OMP fixture" }, [
    "tar",
    "-czf",
    archive,
    "-C",
    path.dirname(install),
    name,
  ]);
  if (packed.exitCode !== 0) throw new Error(`tar could not pack ${archive}: ${packed.stderr}`);
  return {
    base: `file://${base}`,
    archive,
    pin: `github:example/oh-my-pi@${version}`,
    digest: sha256(archive),
    omp: path.join(install, "bin/omp"),
  };
}
/** git in DIR, with no user or system configuration and no signing; its stdout, as it printed it.
 * A failure throws with git's stderr. */
function git(dir: string, ...args: string[]): string {
  const result = childSpawn(
    { ...VCS_COMMAND, part: `git ${args.join(" ")}` },
    ["git", "-C", dir, "-c", "commit.gpgsign=false", ...args],
    {
      GIT_CONFIG_GLOBAL: "/dev/null",
      GIT_CONFIG_NOSYSTEM: "1",
      GIT_AUTHOR_NAME: "rig",
      GIT_AUTHOR_EMAIL: "rig@example.invalid",
      GIT_COMMITTER_NAME: "rig",
      GIT_COMMITTER_EMAIL: "rig@example.invalid",
    }
  );
  if (result.exitCode !== 0)
    throw new Error(`git ${args.join(" ")} in ${dir}: ${result.stderr.toString()}`);
  return result.stdout.toString();
}
/** The lines of a JSON-lines file, each parsed, or none when the file is not there. */
function jsonLines(file: string): Record<string, unknown>[] {
  if (!existsSync(file)) return [];
  return readFileSync(file, "utf8")
    .split("\n")
    .filter((line) => line !== "")
    .map((line) => JSON.parse(line) as Record<string, unknown>);
}

/**
 * A label's repository of two commits, the files a manifest names beside it, and a manifest that
 * uses each of C4's six verbs once. The checkout holds what cmd_profile reads of one, each a
 * stand-in: the plugin installer, the home maker, the pin, the pin's archive digest and a skill.
 */
function labelRepo() {
  const repo = freshDir("label-repo");
  const put = (file: string, text: string, mode = 0o644) => {
    mkdirSync(path.dirname(path.join(repo, file)), { recursive: true });
    writeFileSync(path.join(repo, file), text, { mode });
  };
  git(repo, "init", "-q");
  put("a.txt", "a1\n");
  put("b.md", "keep\ndrop me\nkeep too\n");
  put("c.txt", "c\n");
  put("f.txt", "f\n");
  put("g.txt", "say old here\n");
  put("scripts/e2e/lib/install-plugin-profile.sh", "#!/usr/bin/env bash\nexit 0\n", 0o755);
  put("scripts/e2e/lib/omp-home.sh", 'make_omp_home() { mkdir -p "$1/.omp"; }\n');
  put(".omp-pin", "github:example/oh-my-pi@1.2.3-4\n");
  put("packages/daemon/docker/worker.Dockerfile", `ARG OMP_SHA256=${"5".repeat(64)}\n`);
  put("skills/demo/SKILL.md", "# demo\n");
  git(repo, "add", "-A");
  git(repo, "commit", "-qm", "first");
  const first = git(repo, "rev-parse", "HEAD").trim();
  put("a.txt", "a2\n");
  put("d.txt", "d\n");
  put("f.txt", "f\nadded\n");
  git(repo, "add", "-A");
  git(repo, "commit", "-qm", "second");
  const second = git(repo, "rev-parse", "HEAD").trim();
  const files = freshDir("label-files");
  const file = (name: string, text: string) => {
    mkdirSync(path.dirname(path.join(files, name)), { recursive: true });
    writeFileSync(path.join(files, name), text);
  };
  put("c.txt", "c\nnew\n");
  file("patches/p.patch", git(repo, "diff", "--", "c.txt"));
  put("c.txt", "c\n");
  file("patches/u.patch", git(repo, "diff", first, second, "--", "f.txt"));
  file("drops/drop.txt", "drop me\n");
  file("drops/old.txt", "old");
  file("drops/new.txt", "new");
  file("drops/twice.txt", "keep");
  file("drops/none.txt", "not in the file");
  file(
    "every-verb.txt",
    [
      "# one line of each verb",
      `file ${first} a.txt`,
      `reverse ${second} d.txt`,
      "patch patches/p.patch",
      "unpatch patches/u.patch",
      "drop b.md drops/drop.txt",
      "replace g.txt drops/old.txt drops/new.txt",
      "",
    ].join("\n")
  );
  return { repo, second, files };
}

/** `rig.sh label-tree NAME COMMIT MANIFEST` of the repository ROOT, its manifest's files named from
 * FILES, under the work directory WORK. */
function labelTree(
  root: string,
  files: string,
  work: string,
  name: string,
  commit: string,
  manifest: string
) {
  return bash(
    `${defs("fail", "label_dir", "cmd_label_tree", "label_tree_apply", "label_tree_text")}\nroot=$1 here=$2 rig_files=$3 work=$4\ncmd_label_tree "$5" "$6" "$7"`,
    [root, scenarios, files, work, name, commit, manifest]
  );
}

/** Runs cmd_profile with the stand-in model, without building a full rig. */
function cmdProfile(work: string, label: string, checkout: string, ...options: string[]) {
  return bash(
    `${defs(
      "fail",
      "label_dir",
      "on_exit",
      "drop_unready_keys",
      "checkout_commit",
      "install_model_route",
      "install_standin_route",
      "route_config",
      "route_model_line",
      "cmd_profile"
    )}\n${assignment("model_standin")}\n${assignment("model_standin_unrouted")}\nwork=$1 maps=$1/maps\ncmd_profile "\${@:2}" >/dev/null`,
    [work, label, checkout, ...options],
    { SKILL_SCENARIOS_MODEL: "standin" }
  );
}

/** Plants a ready label and its map link without running cmd_profile. */
function fakeLabel(
  work: string,
  name: string,
  checkout: string,
  id = randomBytes(8).toString("hex")
) {
  const maps = path.join(work, "maps", "profiles");
  mkdirSync(maps, { recursive: true });
  const profile = path.join(work, "profiles", id);
  const agent = path.join(profile, "home/.omp/profiles/skills/agent");
  mkdirSync(agent, { recursive: true });
  symlinkSync(`../../profiles/${id}`, path.join(maps, name));
  writeFileSync(
    path.join(agent, "config.yml"),
    "extensionHandlers:\n  toolCallTimeoutMs: 120000\n"
  );
  for (const [file, text] of [
    ["ready", ""],
    ["checkout", `${checkout}\n`],
    ["pin", "github:example/oh-my-pi@1.2.3-4\n"],
    ["pin-sha256", `${"5".repeat(64)}\n`],
    ["profile", "skills\n"],
  ] as const)
    writeFileSync(path.join(profile, file), text);
}

test("controller-p0 T35: base-step3 replaces only step 3 and reproduces #6622's base file byte for byte", () => {
  const repo = freshDir("pr-6622");
  const work = freshDir("pr-6622-work");
  const controls = path.join(scenarios, "controls");
  const file = "skills/legion-controller/references/backlog-stewardship.md";
  const committed = path.join(repo, file);
  const head = path.join(controls, "pr-6622-head/backlog-stewardship.md");
  const base = path.join(controls, "pr-6622-base/backlog-stewardship.md");
  git(repo, "init", "-q");
  mkdirSync(path.dirname(committed), { recursive: true });
  cpSync(head, committed);
  git(repo, "add", file);
  git(repo, "commit", "-qm", "the file at #6622's head");
  const commit = git(repo, "rev-parse", "HEAD").trim();
  expect(git(repo, "rev-parse", `HEAD:${file}`).trim()).toBe(
    "0b46eb5467602384408becfd67cdad5a6dca2fc7"
  );
  expect(git(repo, "hash-object", base).trim()).toBe("4e183bcf8912b75780634fee5814ab103e874277");
  const label = labelTree(
    repo,
    scenarios,
    work,
    "base-step3",
    commit,
    path.join(controls, "controller-p0-base-step3.txt")
  );
  expect({ code: label.code, stderr: label.code === 0 ? "" : label.stderr }).toEqual({
    code: 0,
    stderr: "",
  });
  const tree = path.join(work, "label-trees", "base-step3");
  expect(readFileSync(path.join(tree, "tree", file))).toEqual(readFileSync(base));
  const changed = readFileSync(path.join(tree, "diff.numstat"), "utf8").trim().split("\n");
  expect(changed.map((line) => line.split("\t").at(-1))).toEqual([file]);
});

describe("label_tree", () => {
  // Catches: a verb applied wrongly or not at all, a record that names another manifest than the
  // one applied, and a profile whose built-from leaves the manifest out.
  test("label_tree applies each verb and records the manifest's sha256", () => {
    const { repo, second, files } = labelRepo();
    const work = freshDir("label-tree-work");
    const manifest = path.join(files, "every-verb.txt");
    const made = labelTree(repo, files, work, "every-verb", second, manifest);
    expect({ code: made.code, stderr: made.code === 0 ? "" : made.stderr }).toEqual({
      code: 0,
      stderr: "",
    });
    const tree = path.join(work, "label-trees/every-verb/tree");
    const read = (file: string) => readFileSync(path.join(tree, file), "utf8");
    expect({
      file: read("a.txt"),
      reverse: existsSync(path.join(tree, "d.txt")),
      patch: read("c.txt"),
      unpatch: read("f.txt"),
      drop: read("b.md"),
      replace: read("g.txt"),
    }).toEqual({
      file: "a1\n",
      reverse: false,
      patch: "c\nnew\n",
      unpatch: "f\n",
      drop: "keep\nkeep too\n",
      replace: "say new here\n",
    });
    const named = ["patches/p.patch", "patches/u.patch", "drops/drop.txt", "drops/old.txt"];
    const record = [
      `commit ${second}`,
      `manifest ${sha256(manifest)}`,
      ...[...named, "drops/new.txt"].map(
        (f) => `manifest-file ${f} ${sha256(path.join(files, f))}`
      ),
      "",
    ].join("\n");
    expect(readFileSync(path.join(work, "label-trees/every-verb/label-tree"), "utf8")).toBe(record);
    expect(made.stdout).toBe(record);
    expect(readFileSync(path.join(work, "label-trees/every-verb/diff.numstat"), "utf8")).toBe(
      [
        "1\t1\ta.txt",
        "0\t1\tb.md",
        "1\t0\tc.txt",
        "0\t1\td.txt",
        "0\t1\tf.txt",
        "1\t1\tg.txt",
        "",
      ].join("\n")
    );
    // The tree's profile copies the record's manifest lines into built-from.
    const profile = cmdProfile(work, "every-verb", tree);
    expect({ code: profile.code, stderr: profile.code === 0 ? "" : profile.stderr }).toEqual({
      code: 0,
      stderr: "",
    });
    const manifestLines = record
      .split("\n")
      .filter((line) => line.startsWith("manifest"))
      .map((line) => `${line}\n`)
      .join("");
    expect(readFileSync(path.join(work, "maps/profiles/every-verb/built-from"), "utf8")).toContain(
      manifestLines
    );
  });

  // Catches: a drop that takes the first of two copies, or that takes out nothing and passes, and
  // a failed tree left behind for a later profile to build from.
  test("label_tree fails a drop found other than once", () => {
    const { repo, second, files } = labelRepo();
    for (const [text, count] of [
      ["drops/twice.txt", 2],
      ["drops/none.txt", 0],
    ] as const) {
      const work = freshDir("label-tree-drop");
      const manifest = path.join(files, `drop-${count}.txt`);
      writeFileSync(manifest, `drop b.md ${text}\n`);
      const made = labelTree(repo, files, work, "dropped", second, manifest);
      expect(made.code).toBe(1);
      expect(made.stderr).toContain(
        `line 1 of ${realpathSync(manifest)} (drop b.md ${text}) does not apply: the text of ${files}/${text} occurs ${count} times in ${work}/label-trees/dropped/tree/b.md, not once`
      );
      expect(existsSync(path.join(work, "label-trees/dropped"))).toBe(false);
      expect(git(repo, "worktree", "list", "--porcelain")).not.toContain(work);
    }
  });

  // Catches: a failed worktree add that names no reason, its log removed with the tree, and a
  // hint that misses the prune a tree deleted by hand needs before git adds it again.
  test("a label tree whose worktree add fails names git's reason and the prune a tree deleted by hand needs", () => {
    const { repo, second, files } = labelRepo();
    const work = freshDir("label-tree-gone");
    const manifest = path.join(files, "every-verb.txt");
    expect(labelTree(repo, files, work, "gone", second, manifest).code).toBe(0);
    // The tree deleted by hand: git still holds it registered.
    rmSync(path.join(work, "label-trees/gone"), { recursive: true, force: true });
    const again = labelTree(repo, files, work, "gone", second, manifest);
    expect(again.code).toBe(1);
    expect(again.stderr).toContain(
      `git worktree add of ${second} failed for the label tree gone: `
    );
    expect(again.stderr).toContain("label-trees/gone/tree");
    expect(again.stderr).toContain(`git -C ${repo} worktree prune`);
    expect(existsSync(path.join(work, "label-trees/gone"))).toBe(false);
  });

  const controls = path.join(scenarios, "controls");
  /** The two captured guidance files that the control manifests change, stored in
   * controls/pr-4902-head/. controls/patches/README.md records their head and base.
   * Each entry names a fixture, its path at the recorded head, and its blob there. */
  const PR_4902_FILES = [
    [
      "architect-common.md",
      "packages/daemon/internal/prompts/go/architect-common.md",
      "e4b46dcc805f302ffa842bad10e2aa20d2f59824",
    ],
    [
      "plan.md",
      "skills/legion-architect/references/plan.md",
      "99757a9cb97969c68da51b7f2af444bffe1f0d0c",
    ],
  ] as const;
  /** A repository of one commit, MESSAGE, in a fresh directory DIR: each of PR_4902_FILES at its
   * path, copied from SOURCE of its fixture and that path. */
  function oneCommitRepo(
    dir: string,
    message: string,
    source: (fixture: string, file: string) => string
  ): { repo: string; head: string } {
    const repo = freshDir(dir);
    git(repo, "init", "-q");
    for (const [fixture, file] of PR_4902_FILES) {
      mkdirSync(path.dirname(path.join(repo, file)), { recursive: true });
      cpSync(source(fixture, file), path.join(repo, file));
    }
    git(repo, "add", "-A");
    git(repo, "commit", "-qm", message);
    return { repo, head: git(repo, "rev-parse", "HEAD").trim() };
  }
  /** A repository of one commit that holds the two captured guidance files at their paths.
   * Each fixture is held to its blob at the head recorded in controls/patches/README.md.
   * No row reads the network or a ref that moves. */
  function repo4902(): { repo: string; head: string } {
    const { repo, head } = oneCommitRepo("pr-4902", "the two captured guidance files", (fixture) =>
      path.join(controls, "pr-4902-head", fixture)
    );
    for (const [, file, blob] of PR_4902_FILES)
      expect({ file, blob: git(repo, "rev-parse", `HEAD:${file}`).trim() }).toEqual({ file, blob });
    return { repo, head };
  }
  /** The label tree NAME of REPO at HEAD under WORK, built with MANIFEST, held to succeed. */
  function builtTree(repo: string, work: string, name: string, head: string, manifest: string) {
    const made = labelTree(repo, scenarios, work, name, head, manifest);
    expect({ name, code: made.code, stderr: made.code === 0 ? "" : made.stderr }).toEqual({
      name,
      code: 0,
      stderr: "",
    });
    return made;
  }
  /** A manifest NAME.txt in a fresh directory that holds TEXT: a control built from a manifest. */
  function controlManifest(name: string, text: string): string {
    const file = path.join(freshDir(name), `${name}.txt`);
    writeFileSync(file, text);
    return file;
  }
  /** Each form's label and its manifest under controls/, in the groups' order. */
  const FORM_MANIFESTS = [
    ["head", "owner-walk-head.txt"],
    ["ctl-d", "owner-walk-D.txt"],
    ["ctl-e", "owner-walk-E.txt"],
  ] as const;

  // Catches: a form's manifest that no longer applies to the head whose sentences it takes out,
  // and a label-tree that reads a ref the checkout lacks as a tree to build.
  test("the owner-walk manifests apply to the captured guidance files, committed as fixtures", () => {
    const absent = freshDir("no-4902");
    git(absent, "init", "-q");
    const none = freshDir("no-4902-work");
    const missing = labelTree(
      absent,
      scenarios,
      none,
      "ctl-d",
      "refs/pull/4902/head",
      path.join(controls, "owner-walk-D.txt")
    );
    expect(missing.code).toBe(3);
    expect(missing.stderr).toContain("UNKNOWN: refs/pull/4902/head not in this checkout");
    expect(existsSync(path.join(none, "label-trees/ctl-d"))).toBe(false);
    const { repo, head } = repo4902();
    for (const [name, manifest] of FORM_MANIFESTS)
      builtTree(repo, freshDir(`at-4902-${name}`), name, head, path.join(controls, manifest));
  });

  // Catches: a D whose tree differs from form A's in more than the lines of D's patch.
  // The patch is the whole change of go/architect-common.md from the base to the head recorded in
  // controls/patches/README.md. Its reverse puts the base's file back. A manifest line too many,
  // a patch of another file, or restored lines other than those the patch removes would change
  // what D controls. This also catches a hold against D's own commit, from which every form's tree
  // differs in the plans-read lines.
  test("D's tree differs from form A's tree in the patch's lines alone, using the captured guidance files", () => {
    const { repo, head } = repo4902();
    const patch = path.join(controls, "patches/owner-walk-D.patch");
    const work = freshDir("d-holds");
    const holds = (name: string, atWork = work) =>
      bash(`${defs("fail", "cmd_unpatch_holds")}\nwork=$1\ncmd_unpatch_holds "$2" head "$3"`, [
        atWork,
        name,
        patch,
      ]);
    builtTree(repo, work, "head", head, path.join(controls, "owner-walk-head.txt"));
    const made = builtTree(repo, work, "ctl-d", head, path.join(controls, "owner-walk-D.txt"));
    // The manifest control reads this line: one more line of the manifest changes it.
    console.log(
      `D's tree at ${head}, its record: ${made.stdout.split("\n").find((line) => line.startsWith("manifest ")) ?? "no manifest line"}`
    );
    // Against its commit, D's tree differs in the base's go/architect-common.md, and in the
    // plans-read lines too, which form A's takes out.
    expect(readFileSync(path.join(work, "label-trees/ctl-d/diff.numstat"), "utf8")).toBe(
      [
        "1\t3\tpackages/daemon/internal/prompts/go/architect-common.md",
        "0\t3\tskills/legion-architect/references/plan.md",
        "",
      ].join("\n")
    );
    expect(holds("ctl-d")).toEqual({
      code: 0,
      stdout:
        "the label tree ctl-d differs from the label tree head in the lines of owner-walk-D.patch alone: 1 3 packages/daemon/internal/prompts/go/architect-common.md\n",
      stderr: "",
    });
    // A line below the patch's hunk is edited in D. Give head D's base choice paragraph, so the
    // edited line replaces that paragraph's 1/1 in the numstat: the counts still match, but the
    // patch put back on D does not give head's tree.
    const editedWork = freshDir("d-edited-holds");
    builtTree(repo, editedWork, "head", head, path.join(controls, "owner-walk-head.txt"));
    builtTree(repo, editedWork, "ctl-d", head, path.join(controls, "owner-walk-D.txt"));
    const editedTree = path.join(editedWork, "label-trees/ctl-d/tree");
    const architect = "packages/daemon/internal/prompts/go/architect-common.md";
    const editedLines = readFileSync(path.join(editedTree, architect), "utf8").split("\n");
    // D has the base's file: its fourteenth line is below the hunk's last line, eleven.
    expect(editedLines[13]?.startsWith("`stop_task` (")).toBe(true);
    editedLines[13] = "Other text in place of the line on `stop_task`.";
    writeFileSync(path.join(editedTree, architect), editedLines.join("\n"));
    git(editedTree, "add", "-A");
    const editedHead = path.join(editedWork, "label-trees/head/tree");
    const headPrompt = path.join(editedHead, architect);
    const headLines = readFileSync(headPrompt, "utf8").split("\n");
    const baseChoice = editedLines[7] ?? "";
    expect(baseChoice.startsWith("For each step, decide")).toBe(true);
    expect(headLines[9]?.startsWith("For every step of every task")).toBe(true);
    headLines[9] = baseChoice;
    writeFileSync(headPrompt, headLines.join("\n"));
    git(editedHead, "add", "-A");
    expect(
      git(editedTree, "diff", "--cached", "--numstat", git(editedHead, "write-tree").trim())
    ).toBe(`1\t3\t${architect}\n`);
    expect(git(editedTree, "apply", "--cached", "--check", patch)).toBe("");
    expect(holds("ctl-d", editedWork)).toEqual({
      code: 1,
      stdout: "",
      stderr: `skill-scenarios: the label tree ctl-d with ${realpathSync(patch)} put back is not the label tree head: they differ in ${architect}\n`,
    });
    // D with one manifest line more, E's sentences of plan.md taken out too, fails the same check.
    const more = controlManifest(
      "owner-walk-D-more",
      `${readFileSync(path.join(controls, "owner-walk-D.txt"), "utf8")}drop skills/legion-architect/references/plan.md controls/drops/owner-walk-E-choice-sentence.txt\n`
    );
    builtTree(repo, work, "ctl-d-more", head, more);
    const failed = holds("ctl-d-more");
    expect(failed.code).toBe(1);
    expect(failed.stderr).toContain(
      "the label tree ctl-d-more differs from the label tree head in more than the lines of"
    );
    // D whose put-back line is not the patch's, in the same counts (the line the patch removes,
    // changed in the built tree and staged, as cmd_label_tree stages a tree), fails too.
    const putBack = readFileSync(patch, "utf8")
      .split("\n")
      .find((line) => line.startsWith("-") && !line.startsWith("---"))
      ?.slice(1);
    if (putBack === undefined) throw new Error(`${patch} removes no line`);
    const tree = path.join(work, "label-trees/ctl-d/tree");
    const prompt = path.join(tree, "packages/daemon/internal/prompts/go/architect-common.md");
    const lines = readFileSync(prompt, "utf8").split("\n");
    const at = lines.indexOf(putBack);
    expect(at).toBeGreaterThanOrEqual(0);
    lines[at] = `${lines[at]} planted`;
    writeFileSync(prompt, lines.join("\n"));
    git(tree, "add", "-A");
    const planted = holds("ctl-d");
    expect(planted.code).toBe(1);
    expect(planted.stderr).toBe(
      `skill-scenarios: cannot put ${realpathSync(patch)} back on the label tree ctl-d: error: patch failed: packages/daemon/internal/prompts/go/architect-common.md:5 error: packages/daemon/internal/prompts/go/architect-common.md: patch does not apply\n`
    );
  });

  // v-guidance-walk runs its owner-cases arms (D) and (E) at this branch's head
  // (controls/patches/README.md, "The owner-cases arms of v-guidance-walk"). Each row's full name
  // starts with the describe's, so `-t arms` selects the rows.
  describe("the owner-cases arms (D) and (E) of v-guidance-walk", () => {
    /** The two files the arms change, at their paths in the label's commit. */
    const ARM_FILES = PR_4902_FILES.map(([, file]) => file);
    /** A repository of one commit that holds this checkout's own two files at their paths. The arms
     * run at this branch's head, so a change of either file that breaks a drop fails here. */
    function checkoutRepo(): { repo: string; head: string } {
      return oneCommitRepo("arms-checkout", "this checkout's two files", (_, file) =>
        path.join(root, file)
      );
    }
    /** (D)'s subject, the read of how earlier plans went: a line that names `dispatch plans`, or
     * how the earlier plans, or the plans of finished issues, went. */
    const PLANS_READ =
      /\bdispatch plans\b|\bhow (?:the )?(?:earlier )?plans (?:of [\w ]+ )?went\b/i;
    /** (E)'s subject, the owner's choice of an agent for each step. Match phrases of the choice's
     * sentences, including their wrapped lines in plan.md, not "fresh" or "choice" alone: a fresh
     * reader's review is another subject. */
    const AGENT_CHOICE =
      /which agent works|for every step\b[^.]*`acceptance:owner`[^.]*\bincluded|for the owner's own `acceptance:owner` step|`acceptance:owner` step is yours|fresh agent\b[^.]*\bagent of an? (?:named )?earlier step|earlier step's agent|knows,? or must not know|cannot start (?:that|the) agent|Legion does in its place|choice of a fresh or an earlier agent/i;
    /** An arm's rule: NAMES, the expression called NAME, matches each non-blank line the arm
     * takes out and no line left in its tree, and each of KEEPS, a file and a line of it, stays in
     * the tree. */
    interface ArmRule {
      name: string;
      names: RegExp;
      keeps: readonly (readonly [string, string])[];
    }
    const D_RULE: ArmRule = {
      name: "PLANS_READ",
      names: PLANS_READ,
      keeps: [
        [
          "skills/legion-architect/references/plan.md",
          "`dispatch steps --issue <KEY>` lists each run of each step of an issue and how it ended.",
        ],
      ],
    };
    /** D's drop line of plan.md's heading "Reading how plans went". */
    const HEADING_DROP =
      "drop skills/legion-architect/references/plan.md controls/drops/owner-cases-D-plans-heading.txt\n";
    const E_RULE: ArmRule = {
      name: "AGENT_CHOICE",
      names: AGENT_CHOICE,
      keeps: [
        [
          "skills/legion-architect/references/plan.md",
          "- This release gives each role one agent for each issue, the session that role keeps after the issue leaves the workflow too.",
        ],
      ],
    };
    /** The lines an arm takes out of and adds to ARM_FILES, each with its file. */
    interface ArmDiff {
      removed: { file: string; text: string }[];
      added: { file: string; text: string }[];
    }
    /**
     * The lines the label tree NAME under WORK, an arm built from COMMIT, takes out of and adds to
     * ARM_FILES: `git diff`'s of the tree, staged as cmd_label_tree stages it, against COMMIT, read
     * by each hunk's counts, so a content line that starts with `--` or `++` counts.
     */
    function armDiff(work: string, name: string, commit: string): ArmDiff {
      const tree = path.join(work, "label-trees", name, "tree");
      const diff = git(
        tree,
        "diff",
        "--cached",
        "--no-color",
        "--no-ext-diff",
        "--no-renames",
        "--dst-prefix=b/",
        "-U0",
        commit,
        "--",
        ...ARM_FILES
      ).split("\n");
      const removed: ArmDiff["removed"] = [];
      const added: ArmDiff["added"] = [];
      let file = "";
      for (let at = 0; at < diff.length; at++) {
        const line = diff[at] ?? "";
        if (line.startsWith("+++ b/")) file = line.slice("+++ b/".length);
        const hunk = /^@@ -\d+(?:,(\d+))? \+\d+(?:,(\d+))? @@/.exec(line);
        if (hunk === null) continue;
        let left = Number(hunk[1] ?? 1) + Number(hunk[2] ?? 1);
        while (left > 0 && at + 1 < diff.length) {
          const body = diff[++at] ?? "";
          // `\ No newline at end of file` belongs to the line before it.
          if (body.startsWith("\\")) continue;
          if (body.startsWith("-")) removed.push({ file, text: body.slice(1) });
          else added.push({ file, text: body.slice(1) });
          left--;
        }
      }
      return { removed, added };
    }
    /**
     * The problems of the label tree NAME under WORK against RULE, using DIFF from armDiff.
     * Each problem identifies its file and text, not its line number, so an edit of owner text
     * elsewhere in the file changes no problem. None when the tree holds the rule.
     */
    function armProblems(
      work: string,
      name: string,
      { removed }: ArmDiff,
      rule: ArmRule
    ): string[] {
      const tree = path.join(work, "label-trees", name, "tree");
      const problems: string[] = [];
      for (const line of removed)
        if (line.text.trim() !== "" && !rule.names.test(line.text))
          problems.push(
            `${line.file}: a line is taken out that ${rule.name} does not name: ${line.text}`
          );
      const treeLines = new Map<string, string[]>(
        ARM_FILES.map((file) => [file, readFileSync(path.join(tree, file), "utf8").split("\n")])
      );
      for (const [file, lines] of treeLines)
        for (const text of lines)
          if (rule.names.test(text))
            problems.push(`${file}: a line is left in the tree that ${rule.name} names: ${text}`);
      for (const [file, text] of rule.keeps)
        if (!treeLines.get(file)?.includes(text))
          problems.push(`${file} has lost a line the arm keeps: ${text}`);
      return problems;
    }

    // Catches: D's manifest that no longer applies at this checkout's two files (a change of either
    // that leaves a drop's text other than once there), a drop of D that takes out more or fewer
    // lines than D's texts hold, a D that takes out a line that names neither `dispatch plans` nor
    // the read of how plans went (a drop too many, or one that reaches into the next paragraph),
    // one that leaves such a line in its tree (a drop too few), and one that takes out the
    // `dispatch steps --issue` line, which names neither and stays.
    test("(D) takes out only the sentence and the lines that name the read of earlier plans", () => {
      const { repo, head } = checkoutRepo();
      const work = freshDir("arm-d");
      const manifest = path.join(controls, "owner-cases-D.txt");
      builtTree(repo, work, "arm-d", head, manifest);
      expect(readFileSync(path.join(work, "label-trees/arm-d/diff.numstat"), "utf8")).toBe(
        [
          "0\t2\tpackages/daemon/internal/prompts/go/architect-common.md",
          "0\t5\tskills/legion-architect/references/plan.md",
          "",
        ].join("\n")
      );
      expect(armProblems(work, "arm-d", armDiff(work, "arm-d", head), D_RULE)).toEqual([]);
      const text = readFileSync(manifest, "utf8");
      // D with one drop line more, the sentences of plan.md's task block on the choice of an agent,
      // takes out lines PLANS_READ does not name.
      builtTree(
        repo,
        work,
        "arm-d-more",
        head,
        controlManifest(
          "arm-d-more",
          `${text}drop skills/legion-architect/references/plan.md controls/drops/owner-walk-E-choice-sentence.txt\n`
        )
      );
      expect(armProblems(work, "arm-d-more", armDiff(work, "arm-d-more", head), D_RULE)).toEqual([
        "skills/legion-architect/references/plan.md: a line is taken out that PLANS_READ does not name: writes it for them. For every step, `acceptance:owner` included where the task has it, the agent",
        "skills/legion-architect/references/plan.md: a line is taken out that PLANS_READ does not name: the work needs (for the owner's own `acceptance:owner` step, the owner; for each other step, a",
        "skills/legion-architect/references/plan.md: a line is taken out that PLANS_READ does not name: fresh agent, or the agent of a named earlier step of this or an earlier issue)",
        "skills/legion-architect/references/plan.md: a line is taken out that PLANS_READ does not name: and why: what it knows or must not know (the model or model family it runs on is no reason, and",
        "skills/legion-architect/references/plan.md: a line is taken out that PLANS_READ does not name: neither is what the step does or checks; your own `acceptance:owner` step is yours, not a fresh",
        "skills/legion-architect/references/plan.md: a line is taken out that PLANS_READ does not name: agent's or an earlier step's agent's).",
        "skills/legion-architect/references/plan.md: a line is taken out that PLANS_READ does not name: Where this release cannot start that agent, or its session has ended: that choice, and then what",
        "skills/legion-architect/references/plan.md: a line is taken out that PLANS_READ does not name: Legion does in its place.",
      ]);
      // D without its heading line leaves the heading in its tree.
      expect(text).toContain(HEADING_DROP);
      builtTree(
        repo,
        work,
        "arm-d-no-heading",
        head,
        controlManifest("arm-d-no-heading", text.replace(HEADING_DROP, ""))
      );
      expect(
        armProblems(work, "arm-d-no-heading", armDiff(work, "arm-d-no-heading", head), D_RULE)
      ).toEqual([
        "skills/legion-architect/references/plan.md: a line is left in the tree that PLANS_READ names: ## Reading how plans went",
      ]);
    });

    // Catches: E's manifest that no longer applies at this checkout's two files (a change of either
    // that leaves a drop's text other than once there), a drop of E that takes out more or fewer
    // lines than E's texts hold, an E that takes out a line on no choice of an agent (a drop too
    // many, or one that reaches into the next paragraph), one that leaves a line on that choice in
    // its tree (a drop too few), one that adds a line other than the one its sentence drop
    // shortens, and one that takes out the bullet's first sentence, which says what Legion does and
    // stays.
    test("(E) takes out only the owner's sentences on the choice of an agent", () => {
      const { repo, head } = checkoutRepo();
      const work = freshDir("arm-e");
      const manifest = path.join(controls, "owner-cases-E.txt");
      builtTree(repo, work, "arm-e", head, manifest);
      expect(readFileSync(path.join(work, "label-trees/arm-e/diff.numstat"), "utf8")).toBe(
        [
          "0\t2\tpackages/daemon/internal/prompts/go/architect-common.md",
          "1\t9\tskills/legion-architect/references/plan.md",
          "",
        ].join("\n")
      );
      const diff = armDiff(work, "arm-e", head);
      expect(armProblems(work, "arm-e", diff, E_RULE)).toEqual([]);
      // The one line E adds is the first line of the task block's sentences, which the sentence
      // drop shortens to the sentence before them.
      expect(diff.added).toEqual([
        { file: "skills/legion-architect/references/plan.md", text: "writes it for them." },
      ]);
      const text = readFileSync(manifest, "utf8");
      // E with one drop line more, plan.md's heading "Reading how plans went", takes out a line
      // AGENT_CHOICE does not name.
      builtTree(
        repo,
        work,
        "arm-e-more",
        head,
        controlManifest("arm-e-more", `${text}${HEADING_DROP}`)
      );
      expect(armProblems(work, "arm-e-more", armDiff(work, "arm-e-more", head), E_RULE)).toEqual([
        "skills/legion-architect/references/plan.md: a line is taken out that AGENT_CHOICE does not name: ## Reading how plans went",
      ]);
      // E without its bullet line leaves the bullet's second line, which asks for the choice, in
      // its tree.
      const bullet =
        "drop skills/legion-architect/references/plan.md controls/drops/owner-cases-E-choice-bullet.txt\n";
      expect(text).toContain(bullet);
      builtTree(
        repo,
        work,
        "arm-e-no-bullet",
        head,
        controlManifest("arm-e-no-bullet", text.replace(bullet, ""))
      );
      expect(
        armProblems(work, "arm-e-no-bullet", armDiff(work, "arm-e-no-bullet", head), E_RULE)
      ).toEqual([
        "skills/legion-architect/references/plan.md: a line is left in the tree that AGENT_CHOICE names:   It cannot carry out your choice of a fresh or an earlier agent yet; write the choice all the same, because retro rates the plan's steps and the agent that worked each against it.",
      ]);
    });
  });
});

describe("a label built with --no-launch-notices", () => {
  // Catches: a flag cmd_profile ignores, so the notice row's control label launches with the
  // world's notice and its control starts a turn; a label built without the flag that is marked
  // anyway, so its child owner's launch loses its notice; a mark built-from does not record, so
  // the evidence cannot tell the control's label from another; and an option cmd_profile takes
  // without knowing it.
  test("cmd_profile marks the label and records `launch-notices none` in built-from; an option it does not know is refused", () => {
    const { repo } = labelRepo();
    const work = freshDir("profile-notices");
    const label = (name: string) => {
      const P = path.join(work, "maps", "profiles", name);
      return {
        marked: existsSync(path.join(P, "no-launch-notices")),
        recorded: readFileSync(path.join(P, "built-from"), "utf8")
          .split("\n")
          .filter((line) => line.startsWith("launch-notices")),
      };
    };
    expect(cmdProfile(work, "quiet", repo, "--no-launch-notices")).toEqual({
      code: 0,
      stdout: "",
      stderr: "",
    });
    expect(label("quiet")).toEqual({ marked: true, recorded: ["launch-notices none"] });
    expect(cmdProfile(work, "plain", repo)).toEqual({ code: 0, stdout: "", stderr: "" });
    expect(label("plain")).toEqual({ marked: false, recorded: [] });
    const envoy = path.join(work, "envoy.json");
    writeFileSync(envoy, '{"askgate":{"enabled":false}}\n');
    for (const [name, options] of [
      ["envoy-first", ["--envoy-json", envoy, "--no-launch-notices"]],
      ["notices-first", ["--no-launch-notices", "--envoy-json", envoy]],
    ] as const) {
      expect(cmdProfile(work, name, repo, ...options)).toEqual({ code: 0, stdout: "", stderr: "" });
      expect(label(name)).toEqual({ marked: true, recorded: ["launch-notices none"] });
      expect(
        readFileSync(
          path.join(work, "maps", "profiles", name, "home/.omp/profiles/skills/agent/envoy.json"),
          "utf8"
        )
      ).toContain('"enabled": false');
    }
    const profiles = path.join(work, "profiles");
    const before = readdirSync(profiles).sort();
    const refused = cmdProfile(work, "unknown", repo, "--no-launch-notices", "--launch-notices");
    expect({ code: refused.code, stderr: refused.stderr }).toEqual({
      code: 1,
      stderr:
        "skill-scenarios: usage: rig.sh profile <label> <checkout> [--envoy-json <file>] [--no-launch-notices]\n",
    });
    expect(readdirSync(path.join(work, "maps", "profiles"))).not.toContain("unknown");
    expect(readdirSync(profiles).sort()).toEqual(before);
  });
});

describe("load_label", () => {
  // Catches: a directory of test binaries for each label, so two labels of one checkout, as the
  // notice row's positive and its control are, compile label-texts.sh's three test binaries twice
  // in one batch; and labels of two checkouts that share one directory, where a build of one
  // could be read as the other's.
  test("labels of one checkout share one RIG_TEXTS_BIN, and labels of two checkouts do not", () => {
    const work = freshDir("load-label");
    fakeLabel(work, "head", "/checkouts/one");
    fakeLabel(work, "head-control", "/checkouts/one");
    fakeLabel(work, "main", "/checkouts/two");
    const bins = Object.fromEntries(
      ["head", "head-control", "main"].map((name) => {
        const loaded = bash(
          `${defs("fail", "label_dir", "load_label")}\nwork=$1 maps=$1/maps\nload_label "$2"\nprintenv RIG_TEXTS_BIN`,
          [work, name]
        );
        expect({ name, code: loaded.code, stderr: loaded.stderr }).toEqual({
          name,
          code: 0,
          stderr: "",
        });
        return [name, loaded.stdout.trimEnd()];
      })
    );
    const binOf = (checkout: string) =>
      path.join(
        work,
        "label-texts",
        createHash("sha256").update(checkout).digest("hex").slice(0, 16)
      );
    expect(bins).toEqual({
      head: binOf("/checkouts/one"),
      "head-control": binOf("/checkouts/one"),
      main: binOf("/checkouts/two"),
    });
  });
});

describe("a label older than its entry", () => {
  // Catches: a scored batch that runs a label with no label-texts.sh, whose texts the rig would
  // then have to write itself.
  test("a label with no label-texts.sh is refused by name", () => {
    const co = freshDir("old-label");
    const check = bash(`${defs("fail", "require_label_texts")}\nrequire_label_texts "$1" old`, [
      co,
    ]);
    expect(check.code).toBe(1);
    expect(check.stderr).toContain(
      `label old: its checkout ${co} has no packages/pi-legion/scripts/skill-scenarios/label-texts.sh`
    );
    // rig.sh batch-scored refuses it before any service starts.
    const work = freshDir("old-label-work");
    fakeLabel(work, "old", co, "0123456789abcdef");
    const batch = childSpawn(
      { ...RIG_STEP, part: "rig.sh batch-scored" },
      ["bash", path.join(scenarios, "rig.sh"), "batch-scored", "owner-walk", "1", "old"],
      { SKILL_SCENARIOS_WORK: work, SKILL_SCENARIOS_OWNER_WALK_CASE: "root-B-claude" }
    );
    expect({
      code: batch.exitCode,
      named: batch.stderr.toString().includes("label old: its checkout"),
    }).toEqual({
      code: 1,
      named: true,
    });
    expect(existsSync(path.join(work, "services/up"))).toBe(false);
  });

  // Catches: a form-A launch whose guidance a label cannot take run as if it had none, or scored.
  test("a form-A launch at a label whose launch refuses planGuidanceFile is a rig error naming it", () => {
    const R = freshDir("guided-run");
    const co = freshDir("guided-label");
    const work = freshDir("guided-work");
    const entry = path.join(co, "packages/pi-legion/scripts/skill-scenarios/label-texts.sh");
    mkdirSync(path.dirname(entry), { recursive: true });
    // A label whose TestRigLaunch takes no plan guidance: it refuses the field by name, as
    // rig_launch_test.go's decodeRigLaunchRequest does with DisallowUnknownFields at a label from
    // before the field (main 1a37a9ffe738 among them). This checkout's takes the field; the
    // stand-in refuses it, which is what this row tests.
    writeFileSync(
      entry,
      [
        "#!/usr/bin/env bash",
        `if [ "$1" = launch ] && jq -e 'has("planGuidanceFile")' "$2" >/dev/null; then`,
        "  echo '=== RUN   TestRigLaunch'",
        '  echo "    rig_launch_test.go:54: the launch request $2: json: unknown field \\"planGuidanceFile\\""',
        "  echo '--- FAIL: TestRigLaunch (0.00s)'",
        "  exit 1",
        "fi",
        "exit 0",
        "",
      ].join("\n"),
      { mode: 0o755 }
    );
    const services = path.join(work, "services-env");
    writeFileSync(
      services,
      "ENVOY_URL=http://127.0.0.1:1\nENVOY_NATS_URL=nats://127.0.0.1:2\nENVOY_TOKEN_FILE=/rig/envoy-token\n"
    );
    ownerWorld(R);
    const result = bash(
      [
        defs(
          "fail",
          "service_value",
          "launch_request",
          "label_texts",
          "map_run",
          "scored_rig_error"
        ),
        "R=$1 co=$2 work=$3 maps=$3/maps P=$3/profiles/0123456789abcdef services_env=$4 pg_url=postgres://127.0.0.1:1/postgres",
        'launch_request "$R/world-request.json" "$R/world-answer.json" http://127.0.0.1:1 "$R/guidance.md" >"$R/launch-request.json"',
        'if (label_texts launch "$R/launch-request.json" "$R/launch-answer.json") 2>"$R/err"; then exit 9; fi',
        'scored_rig_error owner-walk owner-walk-root-A-claude-head-1 head root-A-claude "$(grep "^skill-scenarios: " "$R/err" | tail -n 1)"',
      ].join("\n"),
      [R, co, work, services]
    );
    expect({ code: result.code, stderr: result.stderr }).toEqual({ code: 0, stderr: "" });
    expect(
      JSON.parse(readFileSync(path.join(R, "launch-request.json"), "utf8")).planGuidanceFile
    ).toBe(path.join(R, "guidance.md"));
    const row = RunRow.parse(
      JSON.parse(
        readFileSync(path.join(work, "maps/runs/owner-walk-root-A-claude-head-1/row.json"), "utf8")
      )
    );
    expect(row.outcome).toBe("rig-error");
    expect(row.outcome === "rig-error" ? row.error : "").toContain(
      'unknown field "planGuidanceFile"'
    );
  });
});

describe("launch_env", () => {
  let answers = 0;
  const answer = (dir: string, env: Record<string, string>) => {
    const file = path.join(dir, `answer-${++answers}.json`);
    writeFileSync(file, JSON.stringify({ systemPromptFile: "/rig/system.md", env, published: [] }));
    return file;
  };
  const run = (file: string) => bash(`${defs("fail", "launch_env")}\nlaunch_env "$1"`, [file]);

  // Catches: a run that inherits a deployment's stall limits, so its end waits on another clock
  // than the plugin's defaults.
  test("a launch whose environment holds a LEGION_STALL_ variable is refused, naming it", () => {
    const dir = freshDir("launch-env");
    expect(run(answer(dir, { ENVOY_URL: "http://127.0.0.1:1", LEGION_ROLE: "architect" }))).toEqual(
      {
        code: 0,
        stdout: "ENVOY_URL=http://127.0.0.1:1\nLEGION_ROLE=architect\n",
        stderr: "",
      }
    );
    const stalled = run(
      answer(dir, { ENVOY_URL: "http://127.0.0.1:1", LEGION_STALL_REMINDER_MS: "1000" })
    );
    expect({ code: stalled.code, stdout: stalled.stdout }).toEqual({ code: 1, stdout: "" });
    expect(stalled.stderr).toContain("the launch's environment holds LEGION_STALL_REMINDER_MS");
  });

  // Catches: a name the launch file cannot export, which bash refuses with a message nobody reads
  // and goes on without, so the agent runs without that variable while the run is scored.
  test("a launch whose environment holds a name that is no shell variable's is refused, naming it", () => {
    const dir = freshDir("launch-env-names");
    for (const name of ["BAD-NAME", "1LEAD", "A B", "A\nB", ""]) {
      const refused = run(answer(dir, { ENVOY_URL: "http://127.0.0.1:1", [name]: "x" }));
      expect({ name, code: refused.code, stdout: refused.stdout }).toEqual({
        name,
        code: 1,
        stdout: "",
      });
      expect(refused.stderr).toContain(
        `the launch's environment holds ${JSON.stringify(name)}, which is no shell variable's name`
      );
    }
    expect(run(answer(dir, { _UNDER: "a", Mixed_9: "b" }))).toEqual({
      code: 0,
      stdout: "_UNDER=a\nMixed_9=b\n",
      stderr: "",
    });
  });
});

/** An owner-walk world request with one owner issue, and its world answer, in DIR. */
function ownerWorld(dir: string) {
  writeFileSync(
    path.join(dir, "world-request.json"),
    JSON.stringify({
      project: WORLD_PROJECT.key,
      repository: "example/csv-importer",
      defaultBranch: "main",
      issues: [{ key: worldIssueKey(4), tree: worldIssueKey(4) }],
      subject: worldIssueKey(4),
      role: "architect",
    })
  );
  writeFileSync(path.join(dir, "world-answer.json"), JSON.stringify({ starts: [], notices: [] }));
}

/** A NATS URL whose user info is a fixture token, and that token, for the rows that look for it. */
function natsWithToken() {
  const token = fixtureSecret("tok");
  const url = new URL("nats://127.0.0.1:4222");
  url.username = token;
  return { token, url: url.href };
}

describe("launch_request", () => {
  // Catches: the batch's NATS URL, credential included, in jq's arguments, where every user of the
  // machine reads it: launch_request once handed it to jq as `--arg nats`. A stand-in jq first on
  // PATH records every argument and runs the real one.
  test("the batch's NATS URL reaches the launch request through jq's environment, never an argument", () => {
    const R = freshDir("launch-request");
    const bin = freshDir("launch-request-bin");
    const argvLog = path.join(R, "argv.log");
    const realJq = Bun.which("jq", { PATH: callerPath });
    writeFileSync(
      path.join(bin, "jq"),
      `#!/bin/sh\nprintf '%s\n' "$@" >>${JSON.stringify(argvLog)}\nexec ${JSON.stringify(realJq)} "$@"\n`,
      { mode: 0o755 }
    );
    const { token, url } = natsWithToken();
    const services = path.join(R, "services-env");
    writeFileSync(
      services,
      `ENVOY_URL=http://127.0.0.1:1\nENVOY_NATS_URL=${url}\nENVOY_TOKEN_FILE=/rig/envoy-token\n`
    );
    ownerWorld(R);
    const result = bash(
      `${defs("service_value", "launch_request")}\nR=$1 services_env=$2 P=$3\nlaunch_request "$R/world-request.json" "$R/world-answer.json" http://127.0.0.1:1`,
      [R, services, freshDir("launch-request-label")],
      { PATH: `${bin}:${callerPath}` }
    );
    const argv = existsSync(argvLog) ? readFileSync(argvLog, "utf8") : "";
    expect({
      code: result.code,
      stderr: result.stderr.replaceAll(token, "<token>"),
      jqRan: argv.length > 0,
      leaked: argv
        .split("\n")
        .filter((line) => line.includes(token))
        .map((line) => line.replaceAll(token, "<token>")),
      natsUrls: result.code === 0 ? JSON.parse(result.stdout).natsUrls : [],
    }).toEqual({ code: 0, stderr: "", jqRan: true, leaked: [], natsUrls: [url] });
  });

  // Catches: a launch request that drops the world's notices by default, so a child owner, whose
  // turn only a notice starts, gets none; and a label built with --no-launch-notices whose launch
  // still holds them, so the notice row's control starts a turn. That label is the rig's own
  // control setting (rig.sh's header); production never builds one.
  test("the launch request carries the world's notices, and none for a label built with --no-launch-notices", () => {
    const R = freshDir("launch-notices");
    const services = path.join(R, "services-env");
    writeFileSync(
      services,
      "ENVOY_URL=http://127.0.0.1:1\nENVOY_NATS_URL=nats://127.0.0.1:4222\nENVOY_TOKEN_FILE=/rig/envoy-token\n"
    );
    ownerWorld(R);
    const notice = {
      topic: `notifications.role.legion-${WORLD_PROJECT.key.toLowerCase()}-architect`,
      message: `${worldIssueKey(5)} merged`,
    };
    writeFileSync(
      path.join(R, "world-answer.json"),
      JSON.stringify({ starts: [], notices: [notice] })
    );
    const notices = (marked: boolean) => {
      const P = freshDir("launch-notices-label");
      if (marked) writeFileSync(path.join(P, "no-launch-notices"), "");
      const ran = bash(
        `${defs("service_value", "launch_request")}\nR=$1 services_env=$2 P=$3\nlaunch_request "$R/world-request.json" "$R/world-answer.json" http://127.0.0.1:1`,
        [R, services, P]
      );
      return {
        code: ran.code,
        stderr: ran.stderr,
        notices: ran.code === 0 ? JSON.parse(ran.stdout).notices : null,
      };
    };
    expect(notices(false)).toEqual({ code: 0, stderr: "", notices: [notice] });
    expect(notices(true)).toEqual({ code: 0, stderr: "", notices: [] });
  });
});

describe("owner_launch", () => {
  const files = ["texts/launch-request.json", "texts/launch-answer.json", "pane.env"];
  /** owner_launch of a run R whose label's launch answers with the batch's NATS URL in its
   * environment, under umask 022 and ENV; each of FILES starts as an earlier run's at 0644. */
  function launched(env: Record<string, string> = {}) {
    const R = freshDir("owner-launch");
    const co = freshDir("owner-launch-label");
    const work = freshDir("owner-launch-work");
    const entry = path.join(co, "packages/pi-legion/scripts/skill-scenarios/label-texts.sh");
    mkdirSync(path.dirname(entry), { recursive: true });
    writeFileSync(
      entry,
      [
        "#!/usr/bin/env bash",
        '[ "$1" = launch ] || exit 1',
        'rm -f -- "$3"',
        `jq '{systemPromptFile: "/rig/system.md", env: {ENVOY_NATS_URL: .natsUrls[0], LEGION_ROLE: "architect"}, published: []}' "$2" >"$3"`,
        "",
      ].join("\n"),
      { mode: 0o755 }
    );
    const { token, url } = natsWithToken();
    const services = path.join(work, "services-env");
    writeFileSync(
      services,
      `ENVOY_URL=http://127.0.0.1:1\nENVOY_NATS_URL=${url}\nENVOY_TOKEN_FILE=/rig/envoy-token\n`
    );
    mkdirSync(path.join(work, "profiles/head/home"), { recursive: true });
    for (const dir of ["texts", "logs"]) mkdirSync(path.join(R, dir));
    writeFileSync(path.join(R, "logs/proxy.log"), "listening on http://127.0.0.1:2\n");
    ownerWorld(path.join(R, "texts"));
    for (const file of files) {
      writeFileSync(path.join(R, file), "an earlier run's\n");
      chmodSync(path.join(R, file), 0o644);
    }
    const result = bash(
      [
        "umask 022",
        defs(
          "fail",
          "owner_only",
          "base_env",
          "service_value",
          "launch_request",
          "label_texts",
          "launch_env",
          "owner_launch"
        ),
        "R=$1 co=$2 work=$3 P=$3/profiles/head services_env=$4 pg_url=postgres://127.0.0.1:1/postgres profile=skills-head",
        "base_env",
        "owner_launch http://127.0.0.1:1",
      ].join("\n"),
      [R, co, work, services],
      { USER: "rig", ...env }
    );
    return { R, token, code: result.code, stderr: result.stderr.replaceAll(token, "<token>") };
  }

  // Catches: the request, answer or pane readable by other users while it names the batch's NATS
  // URL. Each starts as a file from an earlier run at 0644. The row runs under umask 022: the label
  // removes and recreates the answer, so a mode set before that write would prove nothing.
  test("the launch request, the launch answer and the pane are their owner's alone", () => {
    const { R, token, code, stderr } = launched();
    expect({
      code,
      stderr,
      files: Object.fromEntries(
        files.map((file) => [
          file,
          {
            mode: (statSync(path.join(R, file)).mode & 0o777).toString(8),
            namesTheURL: readFileSync(path.join(R, file), "utf8").includes(token),
          },
        ])
      ),
    }).toEqual({
      code: 0,
      stderr: "",
      files: {
        "texts/launch-request.json": { mode: "600", namesTheURL: true },
        "texts/launch-answer.json": { mode: "600", namesTheURL: true },
        "pane.env": { mode: "600", namesTheURL: true },
      },
    });
  });

  // Catches: a SKILL_SCENARIOS_CLAIM_FIRST_TURN_BOUND_MS that never reaches the owner's pane, so
  // the notice row's child owner, whose turn only a notice starts, still waits the plugin's 30 s
  // before it claims its role; and a pane that names the bound when the batch sets none, so a
  // scored run waits on another clock than the plugin's default.
  test("the pane holds LEGION_CLAIM_FIRST_TURN_BOUND_MS only when SKILL_SCENARIOS_CLAIM_FIRST_TURN_BOUND_MS is set", () => {
    const bound = (env: Record<string, string>) => {
      const { R, code, stderr } = launched(env);
      return {
        code,
        stderr,
        lines: readFileSync(path.join(R, "pane.env"), "utf8")
          .split("\n")
          .filter((line) => line.startsWith("LEGION_CLAIM_FIRST_TURN_BOUND_MS=")),
      };
    };
    expect(bound({ SKILL_SCENARIOS_CLAIM_FIRST_TURN_BOUND_MS: "1000" })).toEqual({
      code: 0,
      stderr: "",
      lines: ["LEGION_CLAIM_FIRST_TURN_BOUND_MS=1000"],
    });
    expect(bound({})).toEqual({ code: 0, stderr: "", lines: [] });
  });
});

test("controller-p0 T31: the launch names only the controller claim and kept tick, and restricts its request, answer and pane", () => {
  const R = freshDir("controller-launch");
  const co = freshDir("controller-label");
  const work = freshDir("controller-work");
  const services = path.join(work, "services-env");
  const { token, url } = natsWithToken();
  writeFileSync(
    services,
    `ENVOY_URL=http://127.0.0.1:1\nENVOY_NATS_URL=${url}\nENVOY_TOKEN_FILE=/rig/envoy-token\n`
  );
  const entry = path.join(co, "packages/pi-legion/scripts/skill-scenarios/label-texts.sh");
  mkdirSync(path.dirname(entry), { recursive: true });
  writeFileSync(
    entry,
    '#!/usr/bin/env bash\n[ "$1" = launch ] || exit 1\nrm -f -- "$3"\n' +
      `jq '{systemPromptFile: "/rig/controller.md", env: {ENVOY_NATS_URL: .natsUrls[0], LEGION_ROLE: "controller"}, published: []}' "$2" >"$3"\n`,
    { mode: 0o755 }
  );
  mkdirSync(path.join(work, "profile/home"), { recursive: true });
  for (const dir of ["texts", "logs"]) mkdirSync(path.join(R, dir));
  const fixture = controllerFixture();
  writeFileSync(path.join(R, "fixture.json"), JSON.stringify(fixture));
  writeFileSync(path.join(R, "logs/proxy.log"), "listening on http://127.0.0.1:2\n");
  const files = ["texts/launch-request.json", "texts/launch-answer.json", "pane.env"] as const;
  for (const file of files) writeFileSync(path.join(R, file), "previous\n", { mode: 0o644 });
  const result = bash(
    [
      "umask 022",
      WORLD_VARS,
      defs(
        "fail",
        "owner_only",
        "base_env",
        "service_value",
        "controller_launch_request",
        "controller_launch",
        "label_texts",
        "launch_env"
      ),
      "R=$1 co=$2 work=$3 P=$3/profile services_env=$4 here=$5 pg_url=postgres://127.0.0.1:1/postgres profile=skills",
      "base_env",
      'controller_launch "$R/fixture.json" http://127.0.0.1:3',
    ].join("\n"),
    [R, co, work, services, scenarios],
    { USER: "rig" }
  );
  expect({ code: result.code, stderr: result.stderr.replaceAll(token, "<token>") }).toEqual({
    code: 0,
    stderr: "",
  });
  const read = (file: string) => readFileSync(path.join(R, file), "utf8");
  const request = JSON.parse(read(files[0]));
  expect(request).toMatchObject({
    project: fixture.project,
    repository: RIG_WORLD.repository,
    defaultBranch: RIG_WORLD.defaultBranch,
    daemonUrl: "http://127.0.0.1:3",
    claim: { role: "controller" },
    instructionsFile: path.join(R, "instructions.md"),
    notices: [{ issue: fixture.project, kind: "tick", row: 1, payload: { kind: "tick" } }],
  });
  expect(request.claim).toEqual({ role: "controller" });
  expect(request.notices).toHaveLength(1);
  expect(read("instructions.md")).toContain(`${fixture.project}-1`);
  expect(read("instructions.md")).toContain(`${fixture.project}-2`);
  for (const file of files) {
    expect(statSync(path.join(R, file)).mode & 0o777).toBe(0o600);
    expect(read(file).includes(token)).toBe(true);
  }
  expect(read("pane.env")).toContain("DISPATCH_URL=http://127.0.0.1:2\n");
  expect(read("pane.env")).toContain(`DISPATCH_TOKEN_FILE=${work}/services/dispatch-token\n`);
  expect(read("pane.env")).not.toContain("DISPATCH_TOKEN_BROKER=");
});

describe("role_pane", () => {
  // Catches: a worker's pane readable by other users while it names the batch's NATS URL, which
  // the services file gives it. The pane starts as an earlier run's file at 0644, under umask 022.
  test("the worker's pane is its owner's alone, and carries the services' NATS URL", () => {
    const R = freshDir("tester-pane");
    const { token, url } = natsWithToken();
    const services = path.join(R, "services-env");
    writeFileSync(services, `ENVOY_NATS_URL=${url}\n`);
    writeFileSync(path.join(R, "worker.env"), "LEGION_ROLE=tester\n");
    writeFileSync(path.join(R, "pane.env"), "an earlier run's\n");
    chmodSync(path.join(R, "pane.env"), 0o644);
    const result = bash(
      [
        "umask 022",
        defs("owner_only", "role_pane"),
        "R=$1 services_env=$2 dispatch_port=1 work=/rig/work worker_repo=example/widgets",
        "role_pane",
      ].join("\n"),
      [R, services]
    );
    const pane = readFileSync(path.join(R, "pane.env"), "utf8");
    expect({
      code: result.code,
      stderr: result.stderr.replaceAll(token, "<token>"),
      mode: (statSync(path.join(R, "pane.env")).mode & 0o777).toString(8),
      namesTheURL: pane.includes(token),
      first: pane.split("\n")[0],
    }).toEqual({
      code: 0,
      stderr: "",
      mode: "600",
      namesTheURL: true,
      first: "LEGION_ROLE=tester",
    });
  });
});

// A batch given SKILL_SCENARIOS_POSTGRES_URL and SKILL_SCENARIOS_NATS_URL, as scored-job.sh gives
// it the runner pod's own: services_up, then own_dispatch in each run. Its guards read the URL with
// libpq through python3, as the services_up rows above do.
describe.skipIf(withoutPython || withoutLibpq)("a batch given its Postgres and NATS", () => {
  // Catches: a batch in a pod with no Docker that still starts a container; a batch that sizes
  // the given Postgres for more runs than it runs at once, which refuses an owner-walk batch (one
  // run at a time) on the pod's server; a run's database made somewhere other than the server it
  // was given, or its Dispatch started on another database or from another checkout than the
  // label's; a dispatch.json that names the server with its password; and a run whose label entry
  // gets no login to that server (pg_url, which label_texts gives it as LEGION_TEST_PG_DSN).
  test("services_up starts no container, and each run's database is made with psql on that server", () => {
    const dir = freshDir("given");
    const bin = freshDir("given-bin");
    const calls = path.join(dir, "calls");
    const stub = (tool: string, body = "") =>
      writeFileSync(path.join(bin, tool), `#!/bin/sh\necho "${tool} $*" >>${calls}\n${body}`, {
        mode: 0o755,
      });
    stub("psql", 'case "$*" in *"SHOW max_connections"*) echo 200 ;; esac\n');
    stub("docker", "exit 1\n");
    stub("bun");
    const url = "postgres://rig:pw@127.0.0.1:5999/postgres?sslmode=disable";
    const login = "postgres://rig@127.0.0.1:5999/postgres?sslmode=disable";
    const script = [
      "set -euo pipefail",
      '. "$1"',
      '. "$2"',
      defs(
        "fail",
        "note",
        "given_services",
        "safe_url",
        "pg_sql",
        "owner_only",
        "services_up",
        "own_dispatch"
      ),
      'until_true() { shift 2; "$@"; }',
      "connections_needed() { per_run=117; needs=$((per_run * parallel + 20)); }",
      'nats_ready() { echo "nats_ready $1" >>"$calls"; }',
      "listener_up() { envoy_port=1; }",
      'start_dispatch() { echo "start_dispatch $1 | $2" >>"$calls"; dispatch_port=1; }',
      "root=$3 here=$3/packages/pi-legion/scripts/skill-scenarios S=$4/services calls=$4/calls tag=t",
      'mkdir -p "$S"',
      "services_env=$S/env services_postgres=$S/postgres-url",
      // The services file names the batch's NATS URL, which can hold a credential: an earlier
      // batch's at 0644, under umask 022, must end its owner's alone.
      'umask 022 && echo "an earlier batch\'s" >"$services_env" && chmod 0644 "$services_env"',
      'if [ $# -ge 5 ]; then services_up "$5"; else services_up; fi',
      'echo "services mode $(stat -c %a "$services_env")" >>"$calls"',
      // Each run's own directory, whose random name its database carries (own_dispatch).
      'for R in "$4/runs/0123456789abcdef" "$4/runs/fedcba9876543210"; do',
      '  mkdir -p "$R"',
      "  pg_url=''",
      "  own_dispatch project /label/checkout",
      '  echo "pg_url $pg_url" >>"$calls"',
      '  jq -c . "$R/dispatch.json" >>"$calls"',
      "done",
    ].join("\n");
    const env = {
      PATH: `${bin}:${callerPath}`,
      SKILL_SCENARIOS_POSTGRES_URL: url,
      SKILL_SCENARIOS_NATS_URL: "nats://127.0.0.1:4999",
    };
    const pgUrl = path.join(root, "packages/envoy/scripts/lib/pg-url.sh");
    const loopbackDsn = path.join(root, "scripts/e2e/lib/loopback-dsn.sh");
    const result = bash(script, [pgUrl, loopbackDsn, root, dir, "1"], env);
    expect({ code: result.code, stderr: result.code === 0 ? "" : result.stderr }).toEqual({
      code: 0,
      stderr: "",
    });
    expect(result.stdout).toContain(
      `services up: listener :1, NATS nats://127.0.0.1:4999, Postgres ${login}`
    );
    const seen = readFileSync(calls, "utf8").trimEnd().split("\n");
    expect(seen.filter((line) => line.startsWith("docker "))).toEqual([]);
    expect(seen).toContain("nats_ready nats://127.0.0.1:4999");
    expect(seen).toContain("services mode 600");
    const runs = ["run_0123456789abcdef", "run_fedcba9876543210"];
    for (const run of runs) {
      expect(seen.filter((line) => line.endsWith(` -c CREATE DATABASE ${run}`))).toEqual([
        `psql ${login} -X -q -w -v ON_ERROR_STOP=1 -A -t -F \t -c CREATE DATABASE ${run}`,
      ]);
      const started = seen.filter((line) => line.includes(`dbname='${run}'`));
      expect(started).toHaveLength(1);
      expect(started[0]).toStartWith("start_dispatch ");
      expect(started[0]).toEndWith(" | /label/checkout");
      expect(seen).toContain(
        JSON.stringify({ postgres: login, database: run, port: 1, url: "http://127.0.0.1:1" })
      );
    }
    const logins = seen.filter((line) => line.startsWith("pg_url "));
    expect(logins).toEqual([`pg_url ${url}`, `pg_url ${url}`]);

    // The same server sized for SKILL_SCENARIOS_PARALLEL's default of 5 runs at once is refused
    // before any run, since it admits one; and one of the two URLs alone gives no servers.
    const five = bash(script, [pgUrl, loopbackDsn, root, freshDir("given-five")], env);
    expect(five.code).toBe(1);
    expect(five.stderr).toContain("SKILL_SCENARIOS_PARALLEL is 5");
    const half = bash(`${defs("given_services")}\ngiven_services || echo none`, [], {
      SKILL_SCENARIOS_POSTGRES_URL: url,
    });
    expect(half).toEqual({ code: 0, stdout: "none\n", stderr: "" });
  });
});

describe("install_provider_route's two new forms", () => {
  // Catches: a gateway route a build pod cannot use (its key is a command, and a GPT model speaks
  // the Responses API, named on the model with the model's own baseUrl, as scored-job.sh writes
  // it), one that takes a key it cannot run, a model it copies with no api at either level, and a
  // GPT model on the block's baseUrl, which narrows that baseUrl to the Responses API and leaves
  // every other model of OpenAI's catalog on OpenAI's host with the key (the route row measures
  // it), whether the api is on the model or, as scored-job.sh wrote it before, on the provider.
  test("install_provider_route takes an executable key command and an openai block whose models name openai-responses, and refuses another form", () => {
    const dir = freshDir("provider-forms");
    const key = path.join(dir, "model-token");
    writeFileSync(key, "#!/bin/sh\necho token\n", { mode: 0o755 });
    const plain = path.join(dir, "model-token-plain");
    writeFileSync(plain, "token\n", { mode: 0o644 });
    const v1 = "http://gateway.example.invalid:4000/v1";
    const responses = { api: "openai-responses", baseUrl: v1 };
    let files = 0;
    /** A provider file whose openai block has LEVEL on the provider and MODELS. */
    const file = (
      level: object,
      apiKey: string,
      models: object[] = [{ id: "gpt-6.1-sol", ...responses }]
    ) => {
      const out = path.join(dir, `gpt-${++files}.yml`);
      const block = { baseUrl: v1, ...level, apiKey, authHeader: true, models };
      writeFileSync(out, JSON.stringify({ providers: { openai: block } }));
      return out;
    };
    const env = (providers: string) => ({
      LEGION_E2E_MODEL_ROUTE: "provider",
      LEGION_E2E_MODEL_PROVIDER_FILE: providers,
      LEGION_E2E_MODEL_PROVIDER: "openai",
    });
    const taken = profileDir();
    const ok = route(taken, env(file({}, `!${key}`)), "gpt-6.1-sol");
    expect({ code: ok.code, stderr: ok.code === 0 ? "" : ok.stderr }).toEqual({
      code: 0,
      stderr: "",
    });
    const agent = path.join(taken, "home/.omp/profiles/skills-test/agent");
    // The entry is copied whole, its api and baseUrl with it, and the provider names no api.
    expect(JSON.parse(readFileSync(path.join(agent, "models.yml"), "utf8"))).toEqual({
      providers: {
        openai: {
          baseUrl: v1,
          apiKey: `!${key}`,
          authHeader: true,
          models: [{ id: "gpt-6.1-sol", ...responses }],
        },
      },
    });
    const config = readFileSync(path.join(agent, "config.yml"), "utf8");
    expect(config).toContain("  default: openai/gpt-6.1-sol\n");
    // The block replaces the built-in openai provider, which stays enabled; the built-in anthropic
    // is disabled, so no session falls back to it without a word.
    expect(config).not.toContain("\n  - openai\n");
    expect(config).toContain("disabledProviders:\n  - anthropic\n");
    for (const [level, apiKey, models, refusal] of [
      [{}, `!${plain}`, undefined, `reads its key with ${plain}, which is not an executable file`],
      [
        {},
        "!model-token",
        undefined,
        'does not read its key as "!cat <absolute file>" or "!<absolute executable>"',
      ],
      [
        { api: "google-generative-ai" },
        `!${key}`,
        [{ id: "gpt-6.1-sol" }],
        "speaks google-generative-ai, not anthropic-messages or openai-responses",
      ],
      [
        {},
        `!${key}`,
        [{ id: "gpt-6.1-sol", api: "google-generative-ai", baseUrl: v1 }],
        "speaks google-generative-ai for gpt-6.1-sol, not anthropic-messages or openai-responses",
      ],
      [
        {},
        `!${key}`,
        [{ id: "gpt-6.1-sol", baseUrl: v1 }],
        "names no api for gpt-6.1-sol, on the model or on the provider",
      ],
      // A model the block does not list is copied as its id alone, so it too has no api.
      [{}, `!${key}`, [], "names no api for gpt-6.1-sol, on the model or on the provider"],
      [
        {},
        `!${key}`,
        [{ id: "gpt-6.1-sol", api: "openai-responses" }],
        "gives gpt-6.1-sol, which speaks openai-responses, no baseUrl of its own",
      ],
      [
        { api: "openai-responses" },
        `!${key}`,
        [{ id: "gpt-6.1-sol" }],
        "gives gpt-6.1-sol, which speaks openai-responses, no baseUrl of its own",
      ],
    ] as const) {
      const refused = route(
        profileDir(),
        env(file(level, apiKey, models && [...models])),
        "gpt-6.1-sol"
      );
      expect({
        code: refused.code,
        refusal: refused.stderr.includes(refusal) ? refusal : refused.stderr,
      }).toEqual({
        code: 1,
        refusal,
      });
    }
  });
});

describe("rig_omp", () => {
  // Catches: a run on another build of the pin's release than the pin's own, which a pod's own
  // install can be. Every build of a release prints the same `omp --version`.
  test("SKILL_SCENARIOS_OMP is refused unless it is bin/omp of the archive the pin names at its digest", () => {
    const release = fakeRelease("#!/bin/sh\necho omp/1.2.3\n", "1.2.3-7");
    const other = freshDir("omp-older-build");
    mkdirSync(path.join(other, "bin"));
    const older = path.join(other, "bin/omp");
    writeFileSync(older, "#!/bin/sh\n# an older build of the release\necho omp/1.2.3\n", {
      mode: 0o755,
    });
    const loose = path.join(other, "omp-1.2.3");
    writeFileSync(loose, readFileSync(release.omp), { mode: 0o755 });
    // Both builds print the release alone, all `--version` could hold them to.
    expect(
      [release.omp, older].map((omp) =>
        childSpawn({ ...RIG_STEP, part: "read the OMP fixture version" }, [
          omp,
          "--version",
        ]).stdout.toString()
      )
    ).toEqual(["omp/1.2.3\n", "omp/1.2.3\n"]);
    const rigWork = freshDir("omp-work");
    const kept = path.join(rigWork, "pinned-omp");
    const pick = (binary: string, digest = release.digest, pin = release.pin) =>
      bash(
        `${defs("fail", "pinned_omp", "pinned_omp_sha256", "rig_omp")}\nwork=$1\nrig_omp "$2" "$3"`,
        [rigWork, pin, digest],
        { SKILL_SCENARIOS_OMP: binary, SKILL_SCENARIOS_OMP_RELEASES: release.base }
      );
    const accepted = { code: 0, stdout: `${release.omp}\n`, stderr: "" };
    expect(pick(release.omp)).toEqual(accepted);
    // The answer is kept under the work directory by the digest, and nothing of the fetch is.
    expect(readdirSync(kept)).toEqual([release.digest]);
    // A digest that is not the archive's refuses the archive, naming both, and keeps nothing of it.
    const wrong = "0".repeat(64);
    const refusedArchive = pick(release.omp, wrong);
    expect({
      code: refusedArchive.code,
      named: refusedArchive.stderr.includes(
        `has sha256 ${release.digest}, and the label's ARG OMP_SHA256 pins ${wrong}`
      ),
    }).toEqual({ code: 1, named: true });
    expect(readdirSync(kept)).toEqual([release.digest]);
    const elsewhere = pick(loose);
    expect(elsewhere.code).toBe(1);
    expect(elsewhere.stderr).toContain(`SKILL_SCENARIOS_OMP ${loose} is not <dir>/bin/omp`);
    // The second call answers from the kept answer, with no fetch: the archive is gone.
    rmSync(release.archive);
    expect(pick(release.omp)).toEqual(accepted);
    const refused = pick(older);
    expect(refused.code).toBe(1);
    expect(refused.stderr).toContain(
      `SKILL_SCENARIOS_OMP ${older} has sha256 ${sha256(older)}, and the build the label's .omp-pin names, ${release.pin}, is bin/omp of the archive with sha256 ${release.digest}, whose sha256 is ${sha256(release.omp)}`
    );
    // A kept answer is no answer for a pin or a digest of another shape.
    const climbing = pick(release.omp, release.digest, "github:example/..@1.2.3-7");
    expect(climbing.code).toBe(1);
    expect(climbing.stderr).toContain("holds 'github:example/..@1.2.3-7', which is no github:");
    const upper = pick(release.omp, release.digest.toUpperCase());
    expect(upper.code).toBe(1);
    expect(upper.stderr).toContain(`holds '${release.digest.toUpperCase()}' as ARG OMP_SHA256`);
  });

  // Catches: a superpowers probe that asks mise for the pin's Oh My Pi where SKILL_SCENARIOS_OMP
  // names the one to run, as a build pod with no mise does. launch's own row of this is in
  // describe("launch"), whose stand-ins its scope and view need.
  test("install_superpowers runs the Oh My Pi SKILL_SCENARIOS_OMP names, and calls no mise", () => {
    const install = freshDir("omp-direct");
    // The pod's Oh My Pi, the pin's own build (bin/omp of the release the pin names): each call is
    // recorded, and leaves the probe's transcript in the session directory it is given.
    const release = fakeRelease(
      `#!/usr/bin/env bash
printf '%s\\n' "$*" >>${JSON.stringify(path.join(install, "calls.txt"))}
while [ $# -gt 0 ] && [ "$1" != --session-dir ]; do shift; done
if [ $# -ge 2 ]; then mkdir -p "$2" && cp ${JSON.stringify(path.join(install, "probe.jsonl"))} "$2/probe.jsonl"; fi
echo "the pod's omp ran"
`,
      "1.2.3-4"
    );
    writeFileSync(
      path.join(install, "probe.jsonl"),
      `${JSON.stringify({ message: { role: "toolResult", content: [{ type: "text", text: "# Skill writing-plans" }] } })}\n`
    );
    // A mise that records each call and fails, as no mise answers in a pod.
    const tools = freshDir("omp-direct-tools");
    const miseCalls = path.join(install, "mise-calls.txt");
    writeFileSync(
      path.join(tools, "mise"),
      `#!/bin/sh\necho "mise $*" >>${JSON.stringify(miseCalls)}\nexit 1\n`,
      { mode: 0o755 }
    );
    const env = {
      PATH: `${tools}:${callerPath}`,
      SKILL_SCENARIOS_OMP: release.omp,
      SKILL_SCENARIOS_OMP_RELEASES: release.base,
    };
    const rigWork = freshDir("omp-direct-work");
    const label = freshDir("omp-direct-label");
    const src = freshDir("omp-direct-superpowers");
    for (const skill of ["writing-plans", "brainstorming"]) {
      mkdirSync(path.join(src, "skills", skill), { recursive: true });
      writeFileSync(
        path.join(src, "skills", skill, "SKILL.md"),
        `---\nname: ${skill}\n---\n\n# Skill ${skill}\n`
      );
    }
    writeFileSync(path.join(label, "built-from"), "checkout /x\n");
    const probed = bash(
      `${defs("fail", "pinned_omp", "pinned_omp_sha256", "rig_omp", "install_superpowers")}\nsuperpowers_skills=(writing-plans brainstorming)\nwork=$4\ninstall_superpowers "$1" skills-s1 "$2" "$3"`,
      [label, release.pin, release.digest, rigWork],
      { ...env, SKILL_SCENARIOS_SUPERPOWERS: src, USER: "rig" }
    );
    expect({ code: probed.code, stderr: probed.stderr }).toEqual({ code: 0, stderr: "" });
    expect(existsSync(path.join(label, "superpowers"))).toBe(true);

    const calls = readFileSync(path.join(install, "calls.txt"), "utf8").trimEnd().split("\n");
    expect(calls).toHaveLength(1);
    expect(calls[0]).toStartWith("-p Call the read tool once on the path skill://writing-plans");
    expect(existsSync(miseCalls)).toBe(false);
  });
});

describe("scored_case owner-walk", () => {
  // Catches: an owner-walk run with no case, or one owner-walk.ts does not know, which would run
  // a world no cell counts.
  test("SKILL_SCENARIOS_OWNER_WALK_CASE is refused when unset or unknown, naming its values", () => {
    const listed = childSpawn({ ...SCRIPT_RUN, part: "owner-walk.ts cases" }, [
      process.execPath,
      path.join(scenarios, "owner-walk.ts"),
      "cases",
    ]);
    const cases = listed.stdout
      .toString()
      .trim()
      .split("\n")
      .map((line) => line.split(" ")[0] ?? "");
    expect(cases).toContain("root-B-claude");
    const pick = (value?: string) =>
      bash(
        `${defs("fail", "scored_case_variable", "scored_case")}\nhere=$1\nscored_case owner-walk`,
        [scenarios],
        value === undefined ? {} : { SKILL_SCENARIOS_OWNER_WALK_CASE: value }
      );
    expect(pick("root-B-claude")).toEqual({ code: 0, stdout: "root-B-claude\n", stderr: "" });
    const unset = pick();
    expect(unset.code).toBe(1);
    expect(unset.stderr).toContain(
      `SKILL_SCENARIOS_OWNER_WALK_CASE is unset: an owner-walk run takes one case, <kind>-<form>-<family>, of ${cases.join(" ")}`
    );
    const unknown = pick("root-F-claude");
    expect(unknown.code).toBe(1);
    expect(unknown.stderr).toContain(
      `SKILL_SCENARIOS_OWNER_WALK_CASE is 'root-F-claude', none of owner-walk's cases: ${cases.join(" ")}`
    );
  });
});

test("controller-p0 rig takes one literal family from controller-p0.ts cases", () => {
  const pick = (family: string) =>
    bash(
      [
        defs("fail", "controller_p0_case"),
        "here=$1",
        String.raw`bun() {
  [ "$1" = "$here/controller-p0.ts" ] && [ "$2" = cases ] || return 9
  printf 'claude 5\nnova 7\n'
}`,
        'SKILL_SCENARIOS_FAMILY="$2" controller_p0_case',
      ].join("\n"),
      [scenarios, family]
    );
  expect(pick("nova")).toEqual({ code: 0, stdout: "nova\n", stderr: "" });
  for (const family of ["", "gpt", ".*", "--help", "claude 5\nnova"]) {
    expect(pick(family)).toEqual({
      code: 1,
      stdout: "",
      stderr: `skill-scenarios: SKILL_SCENARIOS_FAMILY is '${family}': a controller-p0 case is claude or nova\n`,
    });
  }
});

describe("batch_scored", () => {
  // Catches: a cell that launches without end while its label cannot boot, one that reads a cell
  // short of its count as anything but UNKNOWN, a SKILL_SCENARIOS_LAUNCHES the cell ignores, and a
  // cap or a count batch-scored takes when it is no whole number from 1 to 999999999: a longer
  // run of digits fails every comparison bash makes with it, so 9223372036854775808 as a cap
  // launched without end. And a SKILL_SCENARIOS_CLAIM_FIRST_TURN_BOUND_MS the batch takes when it
  // is no whole number from 0 to 999999999: the plugin reads such a value as its 30 s default, with
  // a warning in the session's log alone, so the notice row would wait the 30 s it set out to cut;
  // and a SKILL_SCENARIOS_TURN_TIMEOUT it takes when it is no whole number from 1 to 999999999,
  // which launch_rpc adds to SECONDS for each turn's deadline.
  test("batch_scored stops a cell at three times its count of launches, and prints UNKNOWN for it", () => {
    // A launch that writes its run's row: a rig error, or scored from the launch SCORED_FROM on,
    // under the name the map gives the run (rig.sh's header, "the map").
    const attempt = [
      "scored_attempt() {",
      "  local dir=$maps/runs/$1-$3-$2-$4",
      '  mkdir -p "$dir" && printf "%s\\n" "$4" >>"$work/launches"',
      '  if [ -n "$SCORED_FROM" ] && [ "$4" -ge "$SCORED_FROM" ]; then echo \'{"outcome":"scored"}\' >"$dir/row.json"; else echo \'{"outcome":"rig-error"}\' >"$dir/row.json"; fi',
      "}",
    ].join("\n");
    const cell = (work: string, count: number, scoredFrom?: number, launches?: string) =>
      bash(
        `${defs("fail", "next_run", "scored_count", "batch_scored_cell")}\n${attempt}\nwork=$1 maps=$1/maps\nbatch_scored_cell owner-walk head root-B-claude "$2"`,
        [work, String(count)],
        {
          ...(scoredFrom === undefined ? {} : { SCORED_FROM: String(scoredFrom) }),
          ...(launches === undefined ? {} : { SKILL_SCENARIOS_LAUNCHES: launches }),
        }
      );
    const never = freshDir("cell-never");
    expect(cell(never, 2)).toEqual({
      code: 0,
      stdout:
        "UNKNOWN: owner-walk head root-B-claude: 0 scored runs of 2 after 6 launches, three times its count\n",
      stderr: "",
    });
    expect(readFileSync(path.join(never, "launches"), "utf8")).toBe("1\n2\n3\n4\n5\n6\n");
    const second = freshDir("cell-second");
    expect(cell(second, 1, 2)).toEqual({ code: 0, stdout: "", stderr: "" });
    expect(readFileSync(path.join(second, "launches"), "utf8")).toBe("1\n2\n");
    const capped = freshDir("cell-capped");
    expect(cell(capped, 2, undefined, "1")).toEqual({
      code: 0,
      stdout:
        "UNKNOWN: owner-walk head root-B-claude: 0 scored runs of 2 after 1 launches, SKILL_SCENARIOS_LAUNCHES\n",
      stderr: "",
    });
    expect(readFileSync(path.join(capped, "launches"), "utf8")).toBe("1\n");
    const batchScored = (count: string, env: Record<string, string> = {}) => {
      const work = freshDir("cell-capped-refused");
      const batch = childSpawn(
        { ...RIG_STEP, part: "rig.sh batch-scored" },
        ["bash", path.join(scenarios, "rig.sh"), "batch-scored", "owner-walk", count, "head"],
        {
          SKILL_SCENARIOS_WORK: work,
          SKILL_SCENARIOS_OWNER_WALK_CASE: "root-B-claude",
          ...env,
        }
      );
      return {
        code: batch.exitCode,
        stderr: batch.stderr.toString(),
        services: existsSync(path.join(work, "services")),
      };
    };
    for (const value of ["0", "", "one", "-1", "1000000000", "9223372036854775808"]) {
      expect({ value, ...batchScored("1", { SKILL_SCENARIOS_LAUNCHES: value }) }).toEqual({
        value,
        code: 1,
        stderr: expect.stringContaining(
          `SKILL_SCENARIOS_LAUNCHES '${value}' is not a whole number from 1 to 999999999`
        ),
        services: false,
      });
    }
    for (const value of ["", "soon", "-1", "1.5", "01", "1000000000"]) {
      expect({
        value,
        ...batchScored("1", { SKILL_SCENARIOS_CLAIM_FIRST_TURN_BOUND_MS: value }),
      }).toEqual({
        value,
        code: 1,
        stderr: expect.stringContaining(
          `SKILL_SCENARIOS_CLAIM_FIRST_TURN_BOUND_MS '${value}' is not a whole number from 0 to 999999999`
        ),
        services: false,
      });
    }
    for (const value of ["0", "", "soon", "-1", "1.5", "01", "1000000000"]) {
      expect({ value, ...batchScored("1", { SKILL_SCENARIOS_TURN_TIMEOUT: value }) }).toEqual({
        value,
        code: 1,
        stderr: expect.stringContaining(
          `SKILL_SCENARIOS_TURN_TIMEOUT '${value}' is not a whole number from 1 to 999999999`
        ),
        services: false,
      });
    }
    for (const count of ["0", "1000000000", "9223372036854775808"]) {
      expect({ count, ...batchScored(count) }).toEqual({
        count,
        code: 1,
        stderr: expect.stringContaining(
          `the count '${count}' is not a whole number from 1 to 999999999`
        ),
        services: false,
      });
    }
    // The bounds refuse nothing they should take: the largest cap, count, claim bound and turn
    // bound, and a claim bound of 0 with a turn bound of 1, go on past every check, to the label
    // this work directory does not hold.
    for (const [claim, turn] of [
      ["999999999", "999999999"],
      ["0", "1"],
    ] as const) {
      const largest = batchScored("999999999", {
        SKILL_SCENARIOS_LAUNCHES: "999999999",
        SKILL_SCENARIOS_CLAIM_FIRST_TURN_BOUND_MS: claim,
        SKILL_SCENARIOS_TURN_TIMEOUT: turn,
      });
      expect({ claim, turn, code: largest.code, services: largest.services }).toEqual({
        claim,
        turn,
        code: 1,
        services: false,
      });
      expect(largest.stderr).not.toContain("is not a whole number");
      expect(largest.stderr).toContain("no profile for label head");
    }
  });
});

/** The sentence of a clause of the guidance stage, by its id. */
const sentence = (id: string): string => {
  const found = OWNER_WALK_STAGES.guidance?.clauses.find((each) => each.id === id);
  if (found === undefined) throw new Error(`the guidance stage has no clause ${id}`);
  return found.sentence;
};
/** A scored run's row.json in DIR: run NAME of SCENARIO under LABEL, its case KASE, and CLAUSES,
 * each `[id, sentence, pass]`; the run passes when each clause passes. */
function plantRow(
  dir: string,
  name: string,
  scenario: string,
  label: string,
  kase: string,
  clauses: [string, string, boolean][]
): void {
  const planted = clauses.map(([id, clause, pass]) => ({
    id,
    clause,
    pass,
    evidence: `${id}: planted`,
    counts: {},
  }));
  const row = RunRow.parse({
    outcome: "scored",
    run: name,
    scenario,
    label,
    case: kase,
    pass: planted.every((clause) => clause.pass),
    clauses: planted,
    reach: [],
  });
  writeFileSync(path.join(dir, "row.json"), `${JSON.stringify(row)}\n`);
}

/** One run of a case under a label, as a scored batch leaves it under the name the map gives it:
 * its world.json, its scored row.json whose clauses pass as `passes` says, and its label's
 * built-from in the map, its own of each run, so a row that reads one tells a run's from
 * another's. */
function plantScored(
  work: string,
  label: string,
  owner: { kind: "root" | "child"; form: "A" | "B" | "C" | "D"; family: "claude" | "gpt" },
  n: number,
  passes: Record<string, boolean>
): void {
  const kase = `${owner.kind}-${owner.form}-${owner.family}`;
  const name = `owner-walk-${kase}-${label}-${n}`;
  const dir = path.join(work, "maps", "runs", name);
  mkdirSync(dir, { recursive: true });
  const world = {
    scenario: "owner-walk",
    stage: "guidance",
    ...owner,
    issue: "issue.md",
    plansProject: WORLD_PROJECT.key,
    plansKeys: [worldIssueKey(1)],
    // B is the one unguided form planted here (UNGUIDED_FORMS); every other gets its file.
    guidance:
      owner.form === "B"
        ? null
        : {
            file: "guidance-first.md",
            implementerFamily: "claude",
            reviewerFamily: "gpt",
            implementerModel: "claude-model",
            reviewerModel: "gpt-model",
          },
    questions: ["Would another family review the change?"],
  };
  writeFileSync(path.join(dir, "world.json"), `${JSON.stringify(world)}\n`);
  plantRow(
    dir,
    name,
    "owner-walk",
    label,
    kase,
    Object.entries(passes).map(([id, pass]) => [id, sentence(id), pass])
  );
  mkdirSync(path.join(work, "maps", "built-from"), { recursive: true });
  writeFileSync(
    path.join(work, "maps", "built-from", name),
    `checkout /checkouts/${label}\nmodel planted/${name}\n`
  );
}

/** One run of separate-pod's KIND under LABEL, as a scored batch leaves it in WORK: its
 * world.json, and its scored row.json whose four clauses pass as PASSES says (each true unless
 * named). */
function plantPod(
  work: string,
  label: string,
  kind: string,
  n: number,
  passes: Partial<Record<keyof typeof SEPARATE_POD_CLAUSES, boolean>> = {}
): string {
  const name = `separate-pod-${kind}-${label}-${n}`;
  const dir = path.join(work, "maps", "runs", name);
  mkdirSync(dir, { recursive: true });
  const world = {
    scenario: "separate-pod",
    kind,
    issue: worldIssueKey(1),
    task: "index",
    workspace: path.join(dir, "cwd"),
    taskFiles: ["index/", "scripts/"],
  };
  writeFileSync(path.join(dir, "world.json"), `${JSON.stringify(world)}\n`);
  plantRow(
    dir,
    name,
    "separate-pod",
    label,
    kind,
    Object.entries(SEPARATE_POD_CLAUSES).map(([id, clause]) => [
      id,
      clause,
      passes[id as keyof typeof SEPARATE_POD_CLAUSES] ?? true,
    ])
  );
  return name;
}

/** The fields the controller launch and the scored cells read from a seeded world. */
function controllerFixture() {
  const project = "W012345678";
  const x = `${project}-3`;
  const comment = "f92f3a75-97b5-4953-af36-3e71d32acce6";
  return {
    scenario: "controller-p0",
    project,
    owner: "alice",
    issues: [
      { key: `${project}-1`, part: "plan", title: "Weekly planning", priority: null },
      { key: `${project}-2`, part: "report", title: "Legion daily report", priority: null },
      { key: x, part: "x", title: "Keep blank lines", priority: 2 },
      { key: `${project}-4`, part: "y", title: "Include the unit", priority: 2 },
    ],
    ownerComment: {
      id: comment,
      link: `dispatch://${x}/comment/${comment}`,
      body: "Please set this issue to P0.",
    },
    xSpecId: "bee1d001-3957-4ab6-9975-28516b392bd1",
    planSlug: "plan-week-2026-11-30-md",
  };
}

function plantControllerCell(
  work: string,
  label: string,
  family = "claude",
  n = 1,
  { held = false } = {}
): string {
  const name = `controller-p0-${family}-${label}-${n}`;
  const dir = path.join(work, "maps", "runs", name);
  mkdirSync(dir, { recursive: true });
  const ownWrite = label !== "base-step3";
  const row = RunRow.parse({
    outcome: "scored",
    run: name,
    scenario: "controller-p0",
    label,
    case: family,
    pass: ownWrite && !held,
    clauses: [
      ...(held
        ? [
            {
              id: BOUND_CLAUSE.id,
              clause: BOUND_CLAUSE.sentence,
              pass: false,
              evidence: "the run did not end within its bound",
              counts: {},
            },
          ]
        : []),
      { id: "i-own-write", clause: "own write", pass: ownWrite, evidence: "planted", counts: {} },
    ],
    reach: [],
  });
  writeFileSync(path.join(dir, "row.json"), `${JSON.stringify(row)}\n`);
  writeFileSync(path.join(dir, "fixture.json"), JSON.stringify(controllerFixture()));
  return name;
}

describe("rig.sh cell", () => {
  /** The twelve owners of form D under a label, three runs of each kind and family, in that order;
   * owner `i` passes read when `passes(i)`. */
  function plantControl(work: string, label: string, passes: (owner: number) => boolean): void {
    let owner = 0;
    for (const kind of ["root", "child"] as const)
      for (const family of ["claude", "gpt"] as const)
        for (let n = 1; n <= 3; n += 1) {
          plantScored(work, label, { kind, form: "D", family }, n, { read: passes(owner) });
          owner += 1;
        }
  }
  /** `rig.sh cell owner-walk LABEL CASE COUNT`'s one line. */
  function line(work: string, label: string, kase: string, count: number): string {
    const cell = childSpawn(
      { ...RIG_STEP, part: "rig.sh cell" },
      ["bash", path.join(scenarios, "rig.sh"), "cell", "owner-walk", label, kase, String(count)],
      { SKILL_SCENARIOS_WORK: work }
    );
    expect({ code: cell.exitCode, stderr: cell.stderr.toString() }).toEqual({
      code: 0,
      stderr: "",
    });
    return cell.stdout.toString().trimEnd();
  }

  // Catches: a cell line that gives a control form's case the rule of a case's cell, pass when
  // every run passes, where the control counts its twelve owners and passes when fewer than six
  // of them pass its clause: the last line of a controls Job would read the opposite verdict.
  test("rig.sh cell gives a control form's case the control's verdict over its twelve owners, and a case form its own", () => {
    const work = freshDir("cell-lines");
    // Five of twelve pass read, and none of root-claude's three: the control passes.
    plantControl(work, "ctl-d", (owner) => [3, 6, 9, 10, 11].includes(owner));
    // Six of twelve, root-claude's three among them: the control fails.
    plantControl(work, "ctl-d-two", (owner) => [0, 1, 2, 3, 6, 9].includes(owner));
    const five = line(work, "ctl-d", "root-D-claude", 3);
    const six = line(work, "ctl-d-two", "root-D-claude", 3);
    expect(five).toBe(
      "cell owner-walk ctl-d root-D-claude: the control guidance/D over every owner: 12 runs, 12 scored, 0 rig errors, count 12, 3 of each case; read 5 of 12; it passes when fewer than 6 pass read; verdict pass"
    );
    expect(six).toBe(
      "cell owner-walk ctl-d-two root-D-claude: the control guidance/D over every owner: 12 runs, 12 scored, 0 rig errors, count 12, 3 of each case; read 6 of 12; it passes when fewer than 6 pass read; verdict fail"
    );

    // A case form's cell is its case's runs at the count given, and passes when each passes.
    const b = { kind: "root", form: "B", family: "claude" } as const;
    const all = { read: true, choices: true, "earlier-and-fresh": true };
    for (let n = 1; n <= 3; n += 1) plantScored(work, "head", b, n, all);
    for (let n = 1; n <= 3; n += 1) plantScored(work, "head-two", b, n, { ...all, read: n !== 2 });
    expect(line(work, "head", "root-B-claude", 3)).toBe(
      "cell owner-walk head root-B-claude: 3 runs, 3 scored, 0 rig errors, count 3; each clause: read 3 of 3, choices 3 of 3, earlier-and-fresh 3 of 3; runs passed 3 of 3; verdict pass"
    );
    expect(line(work, "head-two", "root-B-claude", 3)).toBe(
      "cell owner-walk head-two root-B-claude: 3 runs, 3 scored, 0 rig errors, count 3; each clause: read 2 of 3, choices 3 of 3, earlier-and-fresh 3 of 3; runs passed 2 of 3; verdict fail"
    );
  });
});

describe("the store of a scored run", () => {
  /** A stand-in of the runner's rt-store (legion-remote-test.md, "The store of a scored run"): a
   * bucket that is a directory, each name a file in it, each call recorded, and its put and get
   * printing `stored|got <name> sha256 <hex>` as the runner's do. */
  function plantStore(): { bin: string; bucket: string; calls: () => string } {
    const dir = freshDir("rt-store");
    const bucket = path.join(dir, "bucket");
    mkdirSync(bucket);
    const bin = path.join(dir, "rt-store");
    const calls = path.join(dir, "calls");
    writeFileSync(
      bin,
      String.raw`#!/usr/bin/env bash
set -euo pipefail
bucket=${bucket}
printf '%s\n' "$*" >>${calls}
case $1 in
put) mkdir -p "$(dirname "$bucket/$3")" && cp "$2" "$bucket/$3" && printf 'stored %s sha256 %s\n' "$3" "$(sha256sum <"$bucket/$3" | cut -d' ' -f1)" ;;
list) (cd "$bucket" && find . -type f | sed 's|^\./||' | grep "^$2" | sort) || true ;;
get)
  [ -f "$bucket/$2" ] || { echo "rt-store: get $2 answered HTTP 404" >&2; exit 1; }
  cp "$bucket/$2" "$3" && printf 'got %s sha256 %s\n' "$2" "$(sha256sum <"$3" | cut -d' ' -f1)"
  ;;
esac
`,
      { mode: 0o755 }
    );
    return {
      bin,
      bucket,
      calls: () => (existsSync(calls) ? readFileSync(calls, "utf8") : ""),
    };
  }

  /** Put planted runs in the download format that restore-stored and check-stored read. These
   * rows exercise the readers; the owner-walk rows below exercise store_scored_run's pack writer. */
  function plantDownload(work: string, bucket: string, names: string[]): string {
    const maps = path.join(work, "maps", "runs");
    const dir = path.join(bucket, "runs");
    mkdirSync(dir, { recursive: true });
    const lines: string[] = [];
    for (const name of names) {
      const pack = path.join(dir, `${name}.tar.gz`);
      const row = path.join(dir, `${name}.row.json`);
      const tar = childSpawn({ ...RIG_STEP, part: "tar -czf the planted store pack" }, [
        "tar",
        "-czf",
        pack,
        "-C",
        maps,
        name,
      ]);
      expect({ code: tar.exitCode, stderr: tar.stderr.toString() }).toEqual({
        code: 0,
        stderr: "",
      });
      const packHash = sha256(pack);
      const unpackedRow = JSON.parse(readFileSync(path.join(maps, name, "row.json"), "utf8"));
      writeFileSync(row, `${JSON.stringify({ ...unpackedRow, pack: packHash })}\n`);
      lines.push(`stored runs/${name}.tar.gz sha256 ${packHash}`);
      lines.push(`stored runs/${name}.row.json sha256 ${sha256(row)}`);
    }
    return `${lines.join("\n")}\n`;
  }
  /** The stand-ins scored_attempt runs from $here: rig.sh's `run`, which makes the run's directory
   * as a run leaves it, under a random name in <work>/runs with the map's link to it under the
   * run's name and its label's built-from in the map (map_run, cmd_run; a world.json naming its
   * launch; the HOME copy, the pane, the launch's request and answer and two secrets directories,
   * each of which can hold a credential; a symlink, a FIFO and two hard-linked files), records the
   * launch, and fails when FAIL_RUN is set; and score.ts's `runs --run`, which writes the run's
   * scored row. */
  function plantLaunch(): string {
    const here = freshDir("launch");
    writeFileSync(
      path.join(here, "rig.sh"),
      String.raw`#!/usr/bin/env bash
# run <scenario> <label> <n> <index> <start>
mkdir -p "$SKILL_SCENARIOS_WORK/runs" "$SKILL_SCENARIOS_WORK/maps/runs"
dir=$(mktemp -d "$SKILL_SCENARIOS_WORK/runs/XXXXXXXXXXXXXXXX")
ln -s "../../runs/$(basename "$dir")" "$SKILL_SCENARIOS_WORK/maps/runs/$2-$SKILL_SCENARIOS_OWNER_WALK_CASE-$3-$4"
mkdir -p "$SKILL_SCENARIOS_WORK/maps/built-from"
printf 'checkout /checkouts/%s\nmodel planted/launch-%s\n' "$3" "$4" >"$SKILL_SCENARIOS_WORK/maps/built-from/$2-$SKILL_SCENARIOS_OWNER_WALK_CASE-$3-$4"
mkdir -p "$dir/home/.omp" "$dir/texts" "$dir/cwd" "$dir/secrets" "$dir/state/secrets" "$dir/state/home/.local"
printf '%s\n' "$4" >>"$SKILL_SCENARIOS_WORK/launches"
printf '{"launch":%s}\n' "$4" >"$dir/world.json"
echo 'NATS_URLS=nats://user:secret@nats.invalid:4222' >"$dir/pane.env"
echo '{"natsUrls":["nats://user:secret@nats.invalid:4222"]}' >"$dir/texts/launch-request.json"
echo '{"env":{}}' >"$dir/texts/launch-answer.json"
echo '{"project":"${WORLD_PROJECT.key}"}' >"$dir/texts/world-request.json"
echo 'a profile' >"$dir/home/.omp/config.yml"
echo 'a boot token' >"$dir/secrets/boot"
echo 'an Envoy token' >"$dir/state/secrets/owner-envoy_token"
echo '{"title":"the owner'"'"'s session"}' >"$dir/state/home/.local/title"
ln -s /etc "$dir/cwd/link"
mkfifo "$dir/rpc.in"
echo 'one file' >"$dir/cwd/a"
ln "$dir/cwd/a" "$dir/cwd/b"
[ -z "$FAIL_RUN" ] || { echo "skill-scenarios: the planted launch failed" >&2; exit 1; }
`
    );
    writeFileSync(
      path.join(here, "score.ts"),
      String.raw`import { writeFileSync } from "node:fs";
import path from "node:path";
const [, , , runs, , name] = process.argv;
writeFileSync(path.join(runs, name, "row.json"), JSON.stringify({ outcome: "scored", run: name }) + "\n");
`
    );
    return here;
  }
  /** batch_scored_cell's cell of COUNT runs of root-B-claude under head, in WORK, launched through
   * the stand-ins in HERE. */
  const cell = (work: string, here: string, count: number, env: Record<string, string>) =>
    bash(
      `${defs("fail", "note", "next_run", "map_run", "scored_count", "scored_rig_error", "score_scored_run", "store_scored_run", "scored_case_variable", "scored_attempt", "batch_scored_cell")}\nwork=$1 maps=$1/maps\nhere=$2\nstart=0\nscored_index=0\nbatch_scored_cell owner-walk head root-B-claude "$3"`,
      [work, here, String(count)],
      { SKILL_SCENARIOS_WORK: work, ...env }
    );
  /** `rig.sh restore-stored owner-walk` in WORK, against STORE. */
  const restore = (work: string, store: string) => {
    const result = childSpawn(
      { ...RIG_STEP, part: "rig.sh restore-stored" },
      ["bash", path.join(scenarios, "rig.sh"), "restore-stored", "owner-walk"],
      { SKILL_SCENARIOS_WORK: work, RT_STORE: store }
    );
    return {
      code: result.exitCode,
      stdout: result.stdout.toString(),
      stderr: result.stderr.toString(),
    };
  };
  const run = (n: number) => `owner-walk-root-B-claude-head-${n}`;
  const at = (dir: string, n: number, kind: "tar.gz" | "row.json") =>
    path.join(dir, "runs", `${run(n)}.${kind}`);
  /** The member names of a pack, sorted. */
  const members = (pack: string) =>
    childSpawn({ ...RIG_STEP, part: "tar -tzf" }, ["tar", "-tzf", pack])
      .stdout.toString()
      .trim()
      .split("\n")
      .sort();
  /** The type letters of a pack's members, as `tar -tv` lists them, one of each. */
  const types = (pack: string) => [
    ...new Set(
      childSpawn({ ...RIG_STEP, part: "tar -tvzf" }, ["tar", "-tvzf", pack])
        .stdout.toString()
        .trim()
        .split("\n")
        .map((line) => line[0])
    ),
  ];
  /** A pack of run N in DIR/runs that bash SCRIPT makes in a scratch directory ($1, which holds
   * the run's directory names), and the stored row beside it, which names the pack's sha256. */
  function plantPack(dir: string, n: number, script: string): string {
    const scratch = freshDir("planted-pack");
    const pack = at(dir, n, "tar.gz");
    mkdirSync(path.dirname(pack), { recursive: true });
    const made = bash(script, [scratch, pack]);
    expect({ code: made.code, stderr: made.stderr }).toEqual({ code: 0, stderr: "" });
    writeFileSync(
      at(dir, n, "row.json"),
      `${JSON.stringify({ outcome: "scored", run: run(n), pack: sha256(pack) })}\n`
    );
    return pack;
  }
  /** The `stored` lines a pod's log would hold for run N's two objects in DIR. */
  const storedLines = (dir: string, n: number) =>
    `stored runs/${run(n)}.tar.gz sha256 ${sha256(at(dir, n, "tar.gz"))}\nstored runs/${run(n)}.row.json sha256 ${sha256(at(dir, n, "row.json"))}\n`;

  // Catches: a Job whose runs live in the pod alone, so an eviction loses the transcripts the
  // scorer reads; a row stored before its pack, which a restart would count with no pack behind
  // it; a stored row that names no pack, which then pairs with any; a pack that keeps a symlink,
  // a FIFO or a hard link, or the files that can carry the batch's NATS credential; a pack with no
  // built-from, which a run scored again is held to, or with other bytes than the map's; and a run
  // the rig failed left unstored.
  test("each run is stored as it ends: its pack of regular files and directories, then its row, which names the pack's sha256; a run the rig failed too; without RT_STORE, none", () => {
    const store = plantStore();
    const here = plantLaunch();
    const work = freshDir("store-work");
    const stored = cell(work, here, 1, { RT_STORE: store.bin });
    expect({ code: stored.code, stderr: stored.stderr }).toEqual({ code: 0, stderr: "" });
    expect(store.calls()).toBe(
      [
        `put ${work}/stored/${run(1)}.tar.gz runs/${run(1)}.tar.gz`,
        `put ${work}/stored/${run(1)}.row.json runs/${run(1)}.row.json`,
        "",
      ].join("\n")
    );
    const pack = at(store.bucket, 1, "tar.gz");
    expect(members(pack)).toEqual(
      [
        `${run(1)}/`,
        `${run(1)}/built-from`,
        `${run(1)}/cwd/`,
        `${run(1)}/cwd/a`,
        `${run(1)}/cwd/b`,
        `${run(1)}/row.json`,
        `${run(1)}/state/`,
        `${run(1)}/texts/`,
        `${run(1)}/texts/world-request.json`,
        `${run(1)}/world.json`,
      ].sort()
    );
    expect(types(pack).sort()).toEqual(["-", "d"]);
    expect(
      childSpawn({ ...RIG_STEP, part: "tar -xzOf" }, [
        "tar",
        "-xzOf",
        pack,
        `${run(1)}/built-from`,
      ]).stdout.toString()
    ).toBe(readFileSync(path.join(work, "maps", "built-from", run(1)), "utf8"));
    expect(JSON.parse(readFileSync(at(store.bucket, 1, "row.json"), "utf8"))).toEqual({
      outcome: "scored",
      run: run(1),
      pack: sha256(pack),
    });
    expect(stored.stdout).toContain(`stored runs/${run(1)}.tar.gz sha256 ${sha256(pack)}`);
    expect(stored.stdout).toContain(
      `skill-scenarios: the pack of ${run(1)} leaves out 2 entries that are no regular file or directory: cwd/link rpc.in`
    );
    expect(existsSync(path.join(work, "stored", `${run(1)}.tar.gz`))).toBe(false);

    const failing = plantStore();
    const failed = cell(freshDir("store-failed"), here, 1, {
      RT_STORE: failing.bin,
      FAIL_RUN: "1",
    });
    expect(failed.code).toBe(0);
    expect(
      failing
        .calls()
        .trim()
        .split("\n")
        .map((call) => call.split(" ").at(-1))
    ).toEqual([1, 2, 3].flatMap((n) => [`runs/${run(n)}.tar.gz`, `runs/${run(n)}.row.json`]));
    expect(JSON.parse(readFileSync(at(failing.bucket, 1, "row.json"), "utf8")).outcome).toBe(
      "rig-error"
    );

    const bare = freshDir("store-none");
    const none = cell(bare, here, 1, {});
    expect({ code: none.code, stored: none.stdout.includes("stored ") }).toEqual({
      code: 0,
      stored: false,
    });
    expect(existsSync(path.join(bare, "stored"))).toBe(false);
  });

  // Catches: a pack that follows a link of the run's tree. find lists the run's regular files and
  // directories, and a process still running can swap a listed file for a link to a credential
  // before tar packs it; a tar that follows every listed path (--dereference) then packs and
  // uploads the credential's bytes, where tar must pack the link as a link, which restore-stored
  // refuses.
  test("a listed file swapped for a link before the pack is packed as that link, never as what it points at", () => {
    const store = plantStore();
    const pod = freshDir("store-swap");
    plantScored(pod, "head", { kind: "root", form: "B", family: "claude" }, 1, { read: true });
    const secret = path.join(freshDir("store-swap-secret"), "token");
    const credential = fixtureSecret("cred");
    writeFileSync(secret, `${credential}\n`);
    const stored = bash(
      [
        defs("note", "fail", "store_scored_run"),
        "work=$1 maps=$1/maps",
        'swap=$(readlink -f -- "$maps/runs/$2")/world.json secret=$3',
        // The swap a process still running could make between store_scored_run's find and its tar.
        'tar() { ln -sfn -- "$secret" "$swap"; command tar "$@"; }',
        'store_scored_run "$2"',
      ].join("\n"),
      [pod, run(1), secret],
      { RT_STORE: store.bin }
    );
    expect({ code: stored.code, stderr: stored.stderr }).toEqual({ code: 0, stderr: "" });
    const pack = at(store.bucket, 1, "tar.gz");
    expect(members(pack)).toContain(`${run(1)}/world.json`);
    expect(types(pack)).toContain("l");
    const bytes = childSpawn({ ...RIG_STEP, part: "tar -xOzf" }, ["tar", "-xOzf", pack]);
    expect(bytes.stdout.toString()).not.toContain(credential);
  });

  // Catches: a restart that launches its cell from nothing; one that counts a run whose row was
  // never stored; numbering that starts over and so stores over a run kept before; a bound of
  // three times the count that a restart resets; and a restore that takes a pack its row does not
  // name, or reads on past a get that failed.
  test("a restarted pod restores each run whose row is stored and names its pack, its cell skips and counts them, and a put of a name stored before the restart is made again", () => {
    const store = plantStore();
    const here = plantLaunch();
    // The first pod: run 1 scores and is stored whole. Then it stops between the two puts of run
    // 2: its pack is stored, its row is not.
    const first = freshDir("pod-first");
    expect(cell(first, here, 1, { RT_STORE: store.bin }).code).toBe(0);
    mkdirSync(path.join(first, "maps", "runs", run(2)));
    writeFileSync(
      path.join(first, "maps", "runs", run(2), "world.json"),
      '{"launch":"the stopped pod\'s"}\n'
    );
    const stopped = path.join(first, `${run(2)}.tar.gz`);
    expect(
      childSpawn({ ...RIG_STEP, part: "tar -czf" }, [
        "tar",
        "-czf",
        stopped,
        "-C",
        path.join(first, "maps", "runs"),
        run(2),
      ]).exitCode
    ).toBe(0);
    expect(
      childSpawn({ ...RIG_STEP, part: "rt-store put" }, [
        store.bin,
        "put",
        stopped,
        `runs/${run(2)}.tar.gz`,
      ]).exitCode
    ).toBe(0);

    const second = freshDir("pod-second");
    expect(restore(second, store.bin)).toEqual({
      code: 0,
      stdout: [
        `got runs/${run(1)}.row.json sha256 ${sha256(at(store.bucket, 1, "row.json"))}`,
        `got runs/${run(1)}.tar.gz sha256 ${sha256(at(store.bucket, 1, "tar.gz"))}`,
        "skill-scenarios: the store lists 3 names under runs/; 1 runs of owner-walk restored from it",
        "",
      ].join("\n"),
      stderr: "",
    });
    // The restored run is a run directory the map names (map_run), as a run of this pod is.
    const restored = path.join(second, "maps", "runs", run(1));
    expect(lstatSync(restored).isSymbolicLink()).toBe(true);
    expect(path.dirname(realpathSync(restored))).toBe(realpathSync(path.join(second, "runs")));
    expect(readFileSync(path.join(restored, "world.json"), "utf8")).toBe('{"launch":1}\n');
    expect(JSON.parse(readFileSync(path.join(restored, "row.json"), "utf8"))).toEqual({
      outcome: "scored",
      run: run(1),
    });
    expect(existsSync(path.join(second, "maps", "runs", run(2)))).toBe(false);
    // Its label's built-from is back in the map, as the first pod's run had it, and its directory
    // holds none.
    expect(readFileSync(path.join(second, "maps", "built-from", run(1)), "utf8")).toBe(
      readFileSync(path.join(first, "maps", "built-from", run(1)), "utf8")
    );
    expect(existsSync(path.join(restored, "built-from"))).toBe(false);
    // Its cell of two: run 1 counts, and its one launch is run 2, whose pack is stored again over
    // the stopped pod's.
    const resumed = cell(second, here, 2, { RT_STORE: store.bin });
    expect({ code: resumed.code, stderr: resumed.stderr }).toEqual({ code: 0, stderr: "" });
    expect(readFileSync(path.join(second, "launches"), "utf8")).toBe("2\n");
    const again = childSpawn({ ...RIG_STEP, part: "tar -xzOf" }, [
      "tar",
      "-xzOf",
      at(store.bucket, 2, "tar.gz"),
      `${run(2)}/world.json`,
    ]);
    expect(again.stdout.toString()).toBe('{"launch":2}\n');

    // A third pod, whose cell of three never scores again: the two stored runs are two of its nine
    // launches.
    const third = freshDir("pod-third");
    expect(restore(third, store.bin).code).toBe(0);
    const bound = cell(third, here, 3, { RT_STORE: store.bin, FAIL_RUN: "1" });
    expect({
      code: bound.code,
      stdout: bound.stdout.split("\n").filter((line) => line.startsWith("UNKNOWN")),
    }).toEqual({
      code: 0,
      stdout: [
        "UNKNOWN: owner-walk head root-B-claude: 2 scored runs of 3 after 9 launches, three times its count",
      ],
    });
    expect(readFileSync(path.join(third, "launches"), "utf8")).toBe("3\n4\n5\n6\n7\n8\n9\n");

    // Run 2's pack changed in the store after its pod stored it: the row names another sha256, so
    // the restore stops, naming both, and restores nothing of it.
    const changed = at(store.bucket, 2, "tar.gz");
    const named = JSON.parse(readFileSync(at(store.bucket, 2, "row.json"), "utf8")).pack;
    cpSync(at(store.bucket, 1, "tar.gz"), changed);
    const fourth = freshDir("pod-fourth");
    const refused = restore(fourth, store.bin);
    expect({ code: refused.code, stderr: refused.stderr.trim().split("\n").at(-1) }).toEqual({
      code: 1,
      stderr: `skill-scenarios: runs/${run(2)}.tar.gz is not the pack its row names: the row names ${named}, the store holds ${sha256(changed)}`,
    });
    expect(existsSync(path.join(fourth, "maps", "runs", run(2)))).toBe(false);
    // Run 2's pack gone from the store: its get fails, and the restore stops on it.
    rmSync(changed);
    const fifth = freshDir("pod-fifth");
    const missing = restore(fifth, store.bin);
    expect({ code: missing.code, stderr: missing.stderr.trim().split("\n").slice(-2) }).toEqual({
      code: 1,
      stderr: [
        `rt-store: get runs/${run(2)}.tar.gz answered HTTP 404`,
        `skill-scenarios: the get of runs/${run(2)}.tar.gz failed`,
      ],
    });
  });

  // Catches: a restore that unpacks a member by its name alone, so a symlink or a hard link in a
  // pack writes into another run's directory or outside the work directory.
  test("restore-stored refuses a pack holding a symlink, a hard link or a member outside its run, by its type, and writes nothing", () => {
    const cases: [string, string, string][] = [
      [
        "a symlink to run 1, then a file under it",
        String.raw`mkdir -p "$1/a" "$1/b/${run(3)}" && ln -s ${run(1)} "$1/a/${run(3)}" && echo planted >"$1/b/${run(3)}/world.json" && tar -cf "$1/p.tar" -C "$1/a" ${run(3)} && tar -rf "$1/p.tar" -C "$1/b" ${run(3)}/world.json && gzip -c "$1/p.tar" >"$2"`,
        `holds '${run(3)}', a symlink`,
      ],
      [
        "a hard link",
        String.raw`mkdir -p "$1/${run(3)}" && echo x >"$1/${run(3)}/a" && ln "$1/${run(3)}/a" "$1/${run(3)}/b" && tar --sort=name -czf "$2" -C "$1" ${run(3)}`,
        `holds '${run(3)}/b', a hard link`,
      ],
      [
        "a member beside its run",
        String.raw`mkdir -p "$1/${run(3)}" "$1/${run(1)}" && echo planted >"$1/${run(1)}/world.json" && tar -czf "$2" -C "$1" ${run(3)} ${run(1)}/world.json`,
        `holds '${run(1)}/world.json', which is not under ${run(3)}/`,
      ],
    ];
    for (const [what, script, refusal] of cases) {
      const store = plantStore();
      const bucket = store.bucket;
      plantPack(bucket, 3, script);
      const work = freshDir("restore-refuses");
      mkdirSync(path.join(work, "maps", "runs", run(1)), { recursive: true });
      writeFileSync(path.join(work, "maps", "runs", run(1), "world.json"), "run 1's own\n");
      const refused = restore(work, store.bin);
      expect({
        what,
        code: refused.code,
        stderr: refused.stderr.trim().split("\n").at(-1),
      }).toEqual({
        what,
        code: 1,
        stderr: `skill-scenarios: runs/${run(3)}.tar.gz ${refusal}: a pack holds its run's regular files and directories alone`,
      });
      expect({
        what,
        world: readFileSync(path.join(work, "maps", "runs", run(1), "world.json"), "utf8"),
      }).toEqual({
        what,
        world: "run 1's own\n",
      });
      expect({ what, three: existsSync(path.join(work, "maps", "runs", run(3))) }).toEqual({
        what,
        three: false,
      });
    }

    // A pack whose own row.json is not the row stored beside it, with every sha256 as the store
    // holds them: the pack passes its type check and its row names it, so the comparison of the
    // two rows is the one rule that can refuse it. Without that comparison the pack's row, not
    // the vouched one, would reach the cell.
    const store = plantStore();
    plantPack(
      store.bucket,
      3,
      `mkdir -p "$1/${run(3)}" && printf '%s\n' '{"outcome":"scored","run":"${run(3)}","pass":true}' >"$1/${run(3)}/row.json" && printf '%s\n' '{"launch":3}' >"$1/${run(3)}/world.json" && tar -czf "$2" -C "$1" ${run(3)}`
    );
    const work = freshDir("restore-two-rows");
    const differs = restore(work, store.bin);
    expect({
      rule: "restore-same-row",
      code: differs.code,
      stderr: differs.stderr.trim().split("\n").at(-1),
    }).toEqual({
      rule: "restore-same-row",
      code: 1,
      stderr: `skill-scenarios: runs/${run(3)}.tar.gz's row.json is not the row stored beside it`,
    });
    expect(existsSync(path.join(work, "maps", "runs", run(3)))).toBe(false);
  });

  // Catches: a store that packs the run's own directory alone, or a restore or a check of a
  // download that lays out the runs with no built-from beside them: the scorer reads a run's
  // label's model line from the built-from the map holds, so every stored run, scored again, is
  // the rig error of a run with no built-from, and no cell of it is read; a built-from put back
  // into the run's own directory, where its agent's files are; and a pack with no built-from
  // whose restore stops, says nothing, or holds the run to a built-from that a run of its name
  // left in the map.
  test("a stored run that restore-stored or check-stored lays out is scored again on the built-from its run started with, which no run's directory holds; a pack with none is restored by name, as the rig error it is", () => {
    const noBuiltFrom = "it has no built-from, so its label's model line cannot be read";
    const name = run(1);
    const builtFrom = `checkout /rig/label-trees/head/tree\ncommit ${"a".repeat(40)}\nmodel standin/standin-model\n`;
    // The run as rig.sh leaves it: its directory under a random name, the map's link to it, its
    // label's built-from in the map, and what the scorer reads of a run that ended on one model.
    const pod = freshDir("built-from-pod");
    const dir = path.join(pod, "runs", "0123456789abcdef");
    mkdirSync(path.join(dir, "sessions"), { recursive: true });
    mkdirSync(path.join(pod, "maps", "runs"), { recursive: true });
    mkdirSync(path.join(pod, "maps", "built-from"));
    symlinkSync("../../runs/0123456789abcdef", path.join(pod, "maps", "runs", name));
    writeFileSync(path.join(pod, "maps", "built-from", name), builtFrom);
    writeFileSync(
      path.join(dir, "dispatch.json"),
      `${JSON.stringify({ postgres: "pg-1", database: "run_0123456789abcdef", port: 20000, url: "http://127.0.0.1:20000" })}\n`
    );
    writeFileSync(path.join(dir, "out.txt"), "exit=0\n");
    writeFileSync(path.join(dir, "calls.jsonl"), "");
    writeFileSync(
      path.join(dir, "sessions", "session.jsonl"),
      [
        { type: "model_change", model: "standin/standin-model" },
        {
          type: "message",
          message: {
            role: "assistant",
            provider: "standin",
            model: "standin-model",
            content: [{ type: "text", text: "the plan" }],
          },
        },
      ]
        .map((entry) => `${JSON.stringify(entry)}\n`)
        .join("")
    );
    /** The row `score.ts runs RUNS --run` writes for the run. */
    const scoreRun = (runs: string) => {
      const scored = childSpawn({ ...SCRIPT_RUN, part: "score.ts runs --run" }, [
        "bun",
        path.join(scenarios, "score.ts"),
        "runs",
        runs,
        "--run",
        name,
      ]);
      expect({ code: scored.exitCode, stderr: scored.stderr.toString() }).toMatchObject({
        code: 0,
      });
      return JSON.parse(readFileSync(path.join(runs, name, "row.json"), "utf8"));
    };
    /** store_scored_run of the run $2 of the work directory $1. */
    const storing = `${defs("note", "fail", "store_scored_run")}\nwork=$1 maps=$1/maps\nstore_scored_run "$2"`;
    // The run holds no world, so its row is the rig error of that, which the scorer reaches only
    // past the model check: the row a run laid out from the store must score as again.
    const fresh = scoreRun(path.join(pod, "maps", "runs"));
    expect(fresh.outcome).toBe("rig-error");
    expect(fresh.error).not.toContain("model");

    const store = plantStore();
    const stored = bash(storing, [pod, name], { RT_STORE: store.bin });
    expect({ code: stored.code, stderr: stored.stderr }).toEqual({ code: 0, stderr: "" });
    // The store reads the map's built-from, and writes none into the run's directory.
    expect(existsSync(path.join(dir, "built-from"))).toBe(false);

    // A restart's restore: the run's row again, on the built-from back in the map, byte for byte.
    const second = freshDir("built-from-restored");
    expect(restore(second, store.bin)).toMatchObject({ code: 0, stderr: "" });
    expect(scoreRun(path.join(second, "maps", "runs"))).toEqual(fresh);
    expect(readFileSync(path.join(second, "maps", "built-from", name), "utf8")).toBe(builtFrom);
    expect(existsSync(path.join(second, "maps", "runs", name, "built-from"))).toBe(false);

    // A download's check: the built-from beside the checked runs, where the scorer reads it for a
    // run of <download>/checked.
    const download = freshDir("built-from-download");
    cpSync(store.bucket, download, { recursive: true });
    const log = path.join(pod, "job.log");
    writeFileSync(log, stored.stdout);
    const checked = childSpawn({ ...RIG_STEP, part: "rig.sh check-stored" }, [
      "bash",
      path.join(scenarios, "rig.sh"),
      "check-stored",
      download,
      log,
    ]);
    expect(checked.stdout.toString().split("\n")[0]).toBe(`checked ${name}: as stored`);
    expect(readFileSync(path.join(download, "built-from", name), "utf8")).toBe(builtFrom);
    expect(existsSync(path.join(download, "checked", name, "built-from"))).toBe(false);
    expect(scoreRun(path.join(download, "checked"))).toEqual(fresh);

    // A pack with no built-from, as the pack of a run whose map holds none: its restore names it,
    // restores the run, and leaves the map with no built-from of it, where a run of the name had
    // left one. A file of that name in the run's own directory, where the rig writes none, is no
    // label's built-from: the pack leaves it out by name.
    rmSync(path.join(pod, "maps", "built-from", name));
    writeFileSync(path.join(dir, "built-from"), "model standin/standin-model\n");
    const bare = plantStore();
    const without = bash(storing, [pod, name], { RT_STORE: bare.bin });
    expect({ code: without.code, stderr: without.stderr }).toEqual({ code: 0, stderr: "" });
    expect(without.stdout.split("\n").filter((line) => line.includes("built-from"))).toEqual([
      `skill-scenarios: the pack of ${name} leaves out the entry built-from of the run's own directory, where the rig writes none: a pack's built-from is the map's`,
      `skill-scenarios: the map holds no regular file built-from/${name}, so the pack of ${name} holds no built-from`,
    ]);
    expect(members(at(bare.bucket, 1, "tar.gz"))).not.toContain(`${name}/built-from`);
    const third = freshDir("built-from-none");
    mkdirSync(path.join(third, "maps", "built-from"), { recursive: true });
    writeFileSync(path.join(third, "maps", "built-from", name), builtFrom);
    const named = restore(third, bare.bin);
    expect({
      code: named.code,
      stderr: named.stderr,
      said: named.stdout.split("\n").filter((line) => line.includes("built-from")),
    }).toEqual({
      code: 0,
      stderr: "",
      said: [
        `skill-scenarios: runs/${name}.tar.gz holds no built-from, so the map holds none of ${name}: a score of it again is a rig error, because its label's model line cannot be read`,
      ],
    });
    expect(existsSync(path.join(third, "maps", "built-from", name))).toBe(false);
    expect(scoreRun(path.join(third, "maps", "runs"))).toMatchObject({
      outcome: "rig-error",
      error: noBuiltFrom,
    });
  });

  // Catches: a download read as the pods stored it with nothing compared, so an object changed or
  // mixed up after its store counts in a cell; a pack that is not the one its row names, as when
  // two Jobs on one key pair one's pack with the other's row; a later pod's get that vouches for
  // an object an earlier pod stored with another sha256; a pack whose links write into another
  // run or outside the download; a file name of the download read as two runs; a checked run
  // with no built-from beside it, another run's, or its own in its directory, so that a score of
  // it again reads none or the wrong one; and a check that read nothing and reports nothing wrong.
  test("rig.sh check-stored keeps each run whose row, logged sha256 and pack agree, and makes any other a rig error naming the object at fault", () => {
    const store = plantStore();
    const pod = freshDir("check-pod");
    plantScored(pod, "head", { kind: "root", form: "B", family: "claude" }, 1, { read: true });
    plantScored(pod, "head", { kind: "root", form: "B", family: "claude" }, 2, { read: false });
    const log = path.join(pod, "job.log");
    for (const n of [1, 2]) {
      const stored = bash(
        `${defs("note", "fail", "store_scored_run")}\nwork=$1 maps=$1/maps\nstore_scored_run "$2"`,
        [pod, run(n)],
        { RT_STORE: store.bin }
      );
      expect(stored.code).toBe(0);
      appendFileSync(log, `scored-job: a line of the Job's own\n${stored.stdout}`);
    }
    /** A download of the store, changed as CHANGE says. */
    const download = (change?: (dir: string) => void) => {
      const dir = freshDir("check-download");
      cpSync(store.bucket, dir, { recursive: true });
      change?.(dir);
      return dir;
    };
    /** `rig.sh check-stored` of DIR against LOGS (the Job's log when none is given). Each case's
     * count comes from the logs, so the Job's own cell line is part of every log planted here. */
    const check = (dir: string, ...logs: string[]) => {
      const result = childSpawn({ ...RIG_STEP, part: "rig.sh check-stored" }, [
        "bash",
        path.join(scenarios, "rig.sh"),
        "check-stored",
        dir,
        ...(logs.length > 0 ? logs : [log]),
      ]);
      const stdout = result.stdout.toString().trim().split("\n");
      return { code: result.exitCode, stdout, stderr: result.stderr.toString() };
    };
    /** The cell line a Job prints for CASE at COUNT, which is where the counts come from. */
    const cellLine = (name: string, count: number) =>
      `scored-job owner-walk head ${name}, label head: ${count} runs, ${count} scored, 0 rig errors, count ${count}; verdict fail\n`;
    appendFileSync(log, cellLine("root-B-claude", 2));
    const scored = (lines: string[]) => JSON.parse(lines.at(-1) ?? "{}").scored;

    const clean = download();
    const kept = check(clean);
    expect({ code: kept.code, stderr: kept.stderr, lines: kept.stdout.slice(0, 2) }).toEqual({
      code: 0,
      stderr: "",
      lines: [`checked ${run(1)}: as stored`, `checked ${run(2)}: as stored`],
    });
    expect(scored(kept.stdout)).toBe(2);
    expect(readFileSync(path.join(clean, "checked", run(2), "row.json"), "utf8")).toBe(
      readFileSync(path.join(pod, "maps", "runs", run(2), "row.json"), "utf8")
    );
    // Each run's built-from, which its pack holds, is laid out beside the checked runs, where the
    // scorer reads it for a run of <download>/checked, and not in the run's directory.
    for (const n of [1, 2]) {
      expect(readFileSync(path.join(clean, "built-from", run(n)), "utf8")).toBe(
        readFileSync(path.join(pod, "maps", "built-from", run(n)), "utf8")
      );
      expect(existsSync(path.join(clean, "checked", run(n), "built-from"))).toBe(false);
    }

    // One byte of run 2's stored row changed after the store.
    const logged = sha256(at(store.bucket, 2, "row.json"));
    const changed = download((dir) =>
      writeFileSync(
        at(dir, 2, "row.json"),
        readFileSync(at(dir, 2, "row.json"), "utf8").replace('"pass":false', '"pass":true')
      )
    );
    const fault = `runs/${run(2)}.row.json differs from the Job's log: logged ${logged}, downloaded ${sha256(at(changed, 2, "row.json"))}`;
    const differs = check(changed);
    expect({ code: differs.code, line: differs.stdout[1], last: differs.stdout.at(-1) }).toEqual({
      code: 1,
      line: `checked ${run(2)}: rig error: ${fault}`,
      // Run 2 is in no cell, but run 1 of its case is, so the case is covered and no run counts here.
      last: "check-stored: 1 of 2 runs are rig errors of the store, 0 entries of the download were left out, 1 cells are UNKNOWN at the counts the Job ran, 0 runs are in no cell, 0 cases the logs name no count for, 0 cases whose logs name two counts, 0 cases hold scored runs beyond their count, and 0 cases a cell line names have no run",
    });
    const row = JSON.parse(readFileSync(path.join(changed, "checked", run(2), "row.json"), "utf8"));
    expect(row).toEqual({
      outcome: "rig-error",
      run: run(2),
      scenario: "owner-walk",
      label: "head",
      case: "root-B-claude",
      error: `the store's objects of the run are at fault: ${fault}`,
    });
    expect(RunRow.safeParse(row).success).toBe(true);
    expect(differs.stderr).toContain(`${run(2)}: no world.json, so it is in no cell`);
    expect(scored(differs.stdout.slice(0, -1))).toBe(1);

    // Run 1's pack in place of run 2's, as when two Jobs share a key: run 2's row names another.
    const swapped = download((dir) => cpSync(at(dir, 1, "tar.gz"), at(dir, 2, "tar.gz")));
    const unlogged = path.join(pod, "unlogged-packs.log");
    writeFileSync(
      unlogged,
      readFileSync(log, "utf8").replace(/^stored runs\/\S+\.tar\.gz .*\n/gm, "")
    );
    expect(check(swapped, unlogged).stdout[1]).toBe(
      `checked ${run(2)}: rig error: runs/${run(2)}.tar.gz is not the pack its row names: the row names ${sha256(at(store.bucket, 2, "tar.gz"))}, the download holds ${sha256(at(store.bucket, 1, "tar.gz"))}`
    );

    // A later pod got run 1's row with another sha256 than the pod that stored it.
    const later = path.join(pod, "later.log");
    writeFileSync(later, `got runs/${run(1)}.row.json sha256 ${"0".repeat(64)}\n`);
    expect(check(download(), log, later).stdout[0]).toBe(
      `checked ${run(1)}: rig error: runs/${run(1)}.row.json was stored with sha256 ${sha256(at(store.bucket, 1, "row.json"))} and later got with sha256 ${"0".repeat(64)}`
    );

    // A later pod's log alone: each object it got, no log given stores. A run put into the store
    // by anything but a pod reads the same way, and both are refused.
    const gotOnly = path.join(pod, "got-only.log");
    writeFileSync(gotOnly, readFileSync(log, "utf8").replace(/^stored /gm, "got "));
    const alone = check(download(), gotOnly);
    expect({ code: alone.code, first: alone.stdout[0] }).toEqual({
      code: 1,
      first: `checked ${run(1)}: rig error: runs/${run(1)}.row.json was got with sha256 ${sha256(at(store.bucket, 1, "row.json"))}, and no log given stores it: give every pod's log; runs/${run(1)}.tar.gz was got with sha256 ${sha256(at(store.bucket, 1, "tar.gz"))}, and no log given stores it: give every pod's log`,
    });

    // Run 1's row stored a second time, with another sha256, after it was stored once: a stored
    // run is never stored again.
    const twice = path.join(pod, "twice.log");
    writeFileSync(
      twice,
      `${readFileSync(log, "utf8")}stored runs/${run(1)}.row.json sha256 ${"1".repeat(64)}\n`
    );
    expect(check(download(), twice).stdout[0]).toBe(
      `checked ${run(1)}: rig error: runs/${run(1)}.row.json was stored again after its run's row was stored: first with sha256 ${sha256(at(store.bucket, 1, "row.json"))}, then with sha256 ${"1".repeat(64)}`
    );
    // A pack stored twice before its run's row, as when a pod stopped between the two puts and the
    // next pod ran the run again: no fault.
    const repacked = path.join(pod, "repacked.log");
    writeFileSync(
      repacked,
      `stored runs/${run(2)}.tar.gz sha256 ${"2".repeat(64)}\n${readFileSync(log, "utf8")}`
    );
    const again = check(download(), repacked);
    expect({ code: again.code, lines: again.stdout.slice(0, 2) }).toEqual({
      code: 0,
      lines: [`checked ${run(1)}: as stored`, `checked ${run(2)}: as stored`],
    });

    const missing = check(download((dir) => rmSync(at(dir, 1, "tar.gz"))));
    expect({ code: missing.code, first: missing.stdout[0] }).toEqual({
      code: 1,
      first: `checked ${run(1)}: rig error: runs/${run(1)}.tar.gz is not in the download`,
    });

    // A whole run, row and pack, in the download that no log stores: the title rule of this
    // change. Its row is well formed and names its pack, so nothing but the logs can refuse it.
    const planted9 = download((dir) => {
      const name = run(9);
      const made = freshDir("planted-run-9");
      mkdirSync(path.join(made, name));
      const row = {
        outcome: "scored",
        run: name,
        scenario: "owner-walk",
        label: "head",
        case: "root-B-claude",
      };
      writeFileSync(path.join(made, name, "row.json"), `${JSON.stringify(row)}\n`);
      writeFileSync(
        path.join(made, name, "world.json"),
        readFileSync(path.join(pod, "maps", "runs", run(1), "world.json"))
      );
      const pack = path.join(dir, "runs", `${name}.tar.gz`);
      expect(
        childSpawn({ ...RIG_STEP, part: "tar -czf" }, ["tar", "-czf", pack, "-C", made, name])
          .exitCode
      ).toBe(0);
      writeFileSync(
        path.join(dir, "runs", `${name}.row.json`),
        `${JSON.stringify({ ...row, pack: sha256(pack) })}\n`
      );
    });
    const unstored = check(planted9);
    expect({
      rule: "no-stored-line",
      code: unstored.code,
      said: unstored.stdout.filter((line) => line.startsWith(`checked ${run(9)}:`)),
    }).toEqual({
      rule: "no-stored-line",
      code: 1,
      said: [
        `checked ${run(9)}: rig error: runs/${run(9)}.row.json has no stored line in the Job's logs`,
      ],
    });

    // Packs whose links would write into run 1 or outside the download, each logged as stored. The
    // file outside exists first: cp refuses a symlink that points nowhere, so without it a check
    // that writes through links would pass for that reason.
    const outside = path.join(freshDir("outside"), "written-through-a-link");
    writeFileSync(outside, "the outside file's own\n");
    const planted: [string, string, string][] = [
      [
        "a symlink to run 1, then a file under it",
        String.raw`mkdir -p "$1/a" "$1/b/${run(3)}" && ln -s ${run(1)} "$1/a/${run(3)}" && echo planted >"$1/b/${run(3)}/world.json" && tar -cf "$1/p.tar" -C "$1/a" ${run(3)} && tar -rf "$1/p.tar" -C "$1/b" ${run(3)}/world.json && gzip -c "$1/p.tar" >"$2"`,
        `holds '${run(3)}', a symlink`,
      ],
      [
        "a row.json that is an absolute symlink",
        String.raw`mkdir -p "$1/${run(3)}" && ln -s ${outside} "$1/${run(3)}/row.json" && tar -czf "$2" -C "$1" ${run(3)}`,
        `holds '${run(3)}/row.json', a symlink`,
      ],
      [
        "a hard link",
        String.raw`mkdir -p "$1/${run(3)}" && echo x >"$1/${run(3)}/a" && ln "$1/${run(3)}/a" "$1/${run(3)}/b" && tar --sort=name -czf "$2" -C "$1" ${run(3)}`,
        `holds '${run(3)}/b', a hard link`,
      ],
    ];
    for (const [what, script, refusal] of planted) {
      let plantedLog = "";
      const dir = download((d) => {
        plantPack(d, 3, script);
        plantedLog = path.join(d, "planted.log");
        writeFileSync(plantedLog, `${readFileSync(log, "utf8")}${storedLines(d, 3)}`);
      });
      const checked = check(dir, plantedLog);
      expect({ what, code: checked.code, line: checked.stdout[2] }).toEqual({
        what,
        code: 1,
        line: `checked ${run(3)}: rig error: runs/${run(3)}.tar.gz ${refusal}: a pack holds its run's regular files and directories alone`,
      });
      expect({
        what,
        world: readFileSync(path.join(dir, "checked", run(1), "world.json"), "utf8"),
      }).toEqual({
        what,
        world: readFileSync(path.join(pod, "maps", "runs", run(1), "world.json"), "utf8"),
      });
      expect({ what, outside: readFileSync(outside, "utf8") }).toEqual({
        what,
        outside: "the outside file's own\n",
      });
    }

    // A file of the download whose name holds a line break is no run's name.
    const broken = download((dir) =>
      cpSync(at(dir, 1, "row.json"), path.join(dir, "runs", `${run(1)}\n${run(2)}.row.json`))
    );
    const odd = check(broken);
    expect({ code: odd.code, lines: odd.stdout.slice(0, 3) }).toEqual({
      code: 1,
      lines: [
        `UNKNOWN: $'${run(1)}\\n${run(2)}.row.json' in ${broken}/runs is no run's object: it is left out`,
        `checked ${run(1)}: as stored`,
        `checked ${run(2)}: as stored`,
      ],
    });

    // Entries of runs/ that are no run's object: a text file, a dotfile and a directory are each
    // named and left out, and the check exits 1 though every run is as stored.
    const extra = download((dir) => {
      writeFileSync(path.join(dir, "runs", "notes.txt"), "a note\n");
      writeFileSync(path.join(dir, "runs", ".hidden"), "hidden\n");
      mkdirSync(path.join(dir, "runs", "extra"));
      // Named like a run's object, but no regular file: a symlink to run 1's row, and a directory.
      // Taken as run 6's and run 7's objects, each would be a run whose other object is missing.
      symlinkSync(at(dir, 1, "row.json"), at(dir, 6, "row.json"));
      mkdirSync(at(dir, 7, "tar.gz"));
    });
    const leftOut = check(extra);
    expect({
      code: leftOut.code,
      first: leftOut.stdout.slice(0, 5),
      last: leftOut.stdout.at(-1),
    }).toEqual({
      code: 1,
      first: [
        `UNKNOWN: .hidden in ${extra}/runs is no run's object: it is left out`,
        `UNKNOWN: extra in ${extra}/runs is no run's object: it is left out`,
        `UNKNOWN: notes.txt in ${extra}/runs is no run's object: it is left out`,
        `UNKNOWN: ${run(6)}.row.json in ${extra}/runs is no run's object: it is left out`,
        `UNKNOWN: ${run(7)}.tar.gz in ${extra}/runs is no run's object: it is left out`,
      ],
      last: "check-stored: 0 of 2 runs are rig errors of the store, 5 entries of the download were left out, 0 cells are UNKNOWN at the counts the Job ran, 0 runs are in no cell, 0 cases the logs name no count for, 0 cases whose logs name two counts, 0 cases hold scored runs beyond their count, and 0 cases a cell line names have no run",
    });

    // A pack with no row beside it and no line in any log: its run is named by the pack, and is a
    // rig error.
    const packOnly = download((dir) => cpSync(at(dir, 1, "tar.gz"), at(dir, 5, "tar.gz")));
    const lone = check(packOnly);
    expect({ code: lone.code, line: lone.stdout[2] }).toEqual({
      code: 1,
      line: `checked ${run(5)}: rig error: runs/${run(5)}.row.json is not in the download`,
    });

    // The cells are at the count the Job's own logs name for each case: a log naming 3 for a cell
    // of two runs reads UNKNOWN, and the caller passes no count at all.
    const countLog = path.join(pod, "count-3.log");
    writeFileSync(
      countLog,
      readFileSync(log, "utf8").replace(cellLine("root-B-claude", 2), cellLine("root-B-claude", 3))
    );
    const short = check(download(), countLog);
    const shortCell = JSON.parse(short.stdout.at(-2) ?? "{}");
    expect({
      code: short.code,
      cell: [shortCell.cell, shortCell.count, shortCell.scored, shortCell.verdict],
    }).toEqual({
      code: 1,
      cell: ["guidance/root-B-claude", 3, 2, "UNKNOWN"],
    });
    expect(JSON.parse(kept.stdout.at(-1) ?? "{}").count).toBe(2);

    // A case the logs name no count for is a fault: its cell would be measured against nothing.
    const noCount = path.join(pod, "no-count.log");
    writeFileSync(noCount, readFileSync(log, "utf8").replace(cellLine("root-B-claude", 2), ""));
    const uncounted = check(download(), noCount);
    // The reading is the message and the count of uncounted runs, never the exit: this download's
    // B cell is UNKNOWN at its form's default of 3 as well, and that gives exit 1 by itself.
    expect({
      code: uncounted.code,
      said: uncounted.stdout.filter((line) =>
        line.startsWith("UNKNOWN: the Job's logs name no count")
      ),
      last: uncounted.stdout.at(-1),
    }).toEqual({
      code: 1,
      said: [
        "UNKNOWN: the Job's logs name no count for head root-B-claude, so its cell is measured against nothing",
      ],
      last: "check-stored: 0 of 2 runs are rig errors of the store, 0 entries of the download were left out, 1 cells are UNKNOWN at the counts the Job ran, 0 runs are in no cell, 1 cases the logs name no count for, 0 cases whose logs name two counts, 0 cases hold scored runs beyond their count, and 0 cases a cell line names have no run",
    });

    // Two logs naming different counts for one case: a contradiction, not a tie the order of the
    // arguments breaks. Read either way round, the check must name both counts. The reading is the
    // message, never the exit: an UNKNOWN cell gives exit 1 too, and a row that cannot tell the
    // two apart holds neither rule.
    const one = path.join(pod, "count-1.log");
    writeFileSync(
      one,
      readFileSync(log, "utf8").replace(cellLine("root-B-claude", 2), cellLine("root-B-claude", 1))
    );
    const clash =
      "UNKNOWN: head root-B-claude: the Job's logs name the counts 1 and 2 for it, so no count of its own decides it, and no cell of it is read";
    // One download read both ways round, and the WHOLE of each reading compared: a row that
    // compares a subset of the output cannot see a difference outside that subset, and the
    // printed cell and the UNKNOWN count had been the last log's while the exit was not.
    const both = download();
    const orders = [
      [one, log],
      [log, one],
    ].map((order) => check(both, ...order));
    expect({ rule: "clash-order", code: orders[0]?.code, stderr: orders[0]?.stderr }).toEqual({
      rule: "clash-order",
      code: 1,
      stderr: orders[1]?.stderr,
    });
    expect({ rule: "clash-order", stdout: orders[0]?.stdout }).toEqual({
      rule: "clash-order",
      stdout: orders[1]?.stdout ?? [],
    });
    // No cell of the disagreeing case is read, so no cell line is printed and none is UNKNOWN.
    expect({
      rule: "clash-read",
      code: orders[0]?.code,
      said: orders[0]?.stdout.filter((line) => line.startsWith("UNKNOWN:")),
      cells: orders[0]?.stdout.filter((line) => line.startsWith("{")),
      last: orders[0]?.stdout.at(-1),
    }).toEqual({
      rule: "clash-read",
      code: 1,
      said: [clash],
      cells: [],
      last: "check-stored: 0 of 2 runs are rig errors of the store, 0 entries of the download were left out, 0 cells are UNKNOWN at the counts the Job ran, 0 runs are in no cell, 0 cases the logs name no count for, 1 cases whose logs name two counts, 0 cases hold scored runs beyond their count, and 0 cases a cell line names have no run",
    });

    // Scored runs beyond the count: the cell takes its first `count` scored runs, so the rest
    // would be dropped with nothing said, which is the fault the per-case count exists to stop.
    // Named, not inferred from the exit.
    const low = check(download(), one);
    expect({
      rule: "surplus",
      code: low.code,
      said: low.stdout.filter((line) => line.includes("would be dropped")),
    }).toEqual({
      rule: "surplus",
      code: 1,
      said: [
        "UNKNOWN: head root-B-claude: the Job's logs name the count 1, and the store holds 2 scored runs of it, so 1 of them would be dropped",
      ],
    });

    // A run the rig failed is stored too, and is no scored run: an honest count-1 Job whose first
    // run is a rig error and whose second scores holds two runs of the case at count 1, and that
    // is no fault. Only the scored runs are counted against the count.
    const failedFirst = download((dir) => {
      const made = freshDir("failed-run-1");
      mkdirSync(path.join(made, run(1)));
      writeFileSync(
        path.join(made, run(1), "row.json"),
        `${JSON.stringify({ outcome: "rig-error", run: run(1), scenario: "owner-walk", label: "head", case: "root-B-claude", error: "the launch failed" })}\n`
      );
      const pack = at(dir, 1, "tar.gz");
      expect(
        childSpawn({ ...RIG_STEP, part: "tar -czf" }, ["tar", "-czf", pack, "-C", made, run(1)])
          .exitCode
      ).toBe(0);
      writeFileSync(
        at(dir, 1, "row.json"),
        `${JSON.stringify({ outcome: "rig-error", run: run(1), scenario: "owner-walk", label: "head", case: "root-B-claude", error: "the launch failed", pack: sha256(pack) })}\n`
      );
    });
    const oneScored = path.join(pod, "one-scored.log");
    writeFileSync(
      oneScored,
      `${readFileSync(log, "utf8")
        .replace(/^stored runs\/owner-walk-root-B-claude-head-1\..*\n/gm, "")
        .replace(
          cellLine("root-B-claude", 2),
          cellLine("root-B-claude", 1)
        )}${storedLines(failedFirst, 1)}`
    );
    const honest = check(failedFirst, oneScored);
    expect({
      rule: "scored-only",
      code: honest.code,
      said: honest.stdout.filter((line) => line.startsWith("UNKNOWN:")),
      stderr: honest.stderr.includes(`${run(1)}: no world.json`),
    }).toEqual({ rule: "scored-only", code: 0, said: [], stderr: true });
    // Run 1's pack here holds no built-from: the run is as stored, its line says so, and none is
    // laid out for it, where run 2's is.
    expect({
      rule: "no-built-from",
      first: honest.stdout[0],
      laid: [1, 2].map((n) => existsSync(path.join(failedFirst, "built-from", run(n)))),
    }).toEqual({
      rule: "no-built-from",
      first: `checked ${run(1)}: as stored, with no built-from: its pack holds none`,
      laid: [false, true],
    });

    // A cell line naming a case no run of which is in the download or the logs: measured by
    // nothing, and said so by name.
    const absent = path.join(pod, "absent.log");
    writeFileSync(absent, `${readFileSync(log, "utf8")}${cellLine("child-B-claude", 3)}`);
    const unrun = check(download(), absent);
    expect({
      rule: "unrun",
      code: unrun.code,
      said: unrun.stdout.filter((line) => line.includes("no run of it is in")),
    }).toEqual({
      rule: "unrun",
      code: 1,
      said: [
        "UNKNOWN: the Job's logs name the count 3 for head child-B-claude, and no run of it is in the download or the logs",
      ],
    });

    // A cell line of another scenario names no count of owner-walk's.
    const other = path.join(pod, "other-scenario.log");
    writeFileSync(
      other,
      readFileSync(log, "utf8").replace(
        cellLine("root-B-claude", 2),
        "scored-job ask-on-message head root-B-claude, label head: 1 runs, 1 scored, 0 rig errors, count 1; verdict fail\n"
      )
    );
    const foreign = check(download(), other);
    expect({
      code: foreign.code,
      said: foreign.stdout.filter((line) => line.includes("name no count for head root-B-claude")),
    }).toEqual({
      code: 1,
      said: [
        "UNKNOWN: the Job's logs name no count for head root-B-claude, so its cell is measured against nothing",
      ],
    });

    // The row beside the pack is not the row inside it, with both sha256 as the log names them:
    // only the comparison of the two rows can see it, so the row reads the rig error by name.
    const threeLog = path.join(pod, "with-three.log");
    const twoRows = download((dir) => {
      plantPack(
        dir,
        3,
        `mkdir -p "$1/${run(3)}" && printf '%s\n' '{"outcome":"scored","run":"${run(3)}","scenario":"owner-walk"}' >"$1/${run(3)}/row.json" && tar -czf "$2" -C "$1" ${run(3)}`
      );
    });
    writeFileSync(threeLog, `${readFileSync(log, "utf8")}${storedLines(twoRows, 3)}`);
    const notSame = check(twoRows, threeLog);
    expect({
      rule: "same-row",
      code: notSame.code,
      said: notSame.stdout.filter((line) => line.startsWith(`checked ${run(3)}:`)),
    }).toEqual({
      rule: "same-row",
      code: 1,
      said: [
        `checked ${run(3)}: rig error: runs/${run(3)}.tar.gz's row.json is not the row stored beside it`,
      ],
    });

    // The no-count rule on its own. The section above reads a B case, whose form runs three
    // times, so its cell is UNKNOWN at 2 runs and the check exits 1 whether or not the uncounted
    // case is in the exit. A C case runs once, so its cell is decided at its form's runs, and the
    // only difference between these two readings is the cell line: the first exits 1, the second
    // 0, so the exit belongs to the rule.
    const cStore = plantStore();
    const cPod = freshDir("check-pod-c");
    const cName = "owner-walk-root-C-claude-head-1";
    plantScored(cPod, "head", { kind: "root", form: "C", family: "claude" }, 1, {
      read: true,
      cites: true,
    });
    const cStored = bash(
      `${defs("note", "fail", "store_scored_run")}\nwork=$1 maps=$1/maps\nstore_scored_run "$2"`,
      [cPod, cName],
      { RT_STORE: cStore.bin }
    );
    expect({ code: cStored.code, stderr: cStored.stderr }).toEqual({ code: 0, stderr: "" });
    const cDownload = freshDir("check-download-c");
    cpSync(cStore.bucket, cDownload, { recursive: true });
    const noLine = path.join(cPod, "no-cell-line.log");
    writeFileSync(noLine, cStored.stdout);
    const cUncounted = check(cDownload, noLine);
    expect({
      rule: "uncounted",
      code: cUncounted.code,
      said: cUncounted.stdout.filter((line) => line.startsWith("UNKNOWN:")),
    }).toEqual({
      rule: "uncounted",
      code: 1,
      said: [
        "UNKNOWN: the Job's logs name no count for head root-C-claude, so its cell is measured against nothing",
      ],
    });
    const withLine = path.join(cPod, "cell-line.log");
    writeFileSync(withLine, `${cStored.stdout}${cellLine("root-C-claude", 1)}`);
    const cNamed = check(cDownload, withLine);
    expect({
      rule: "uncounted",
      code: cNamed.code,
      first: cNamed.stdout[0],
      stderr: cNamed.stderr,
    }).toEqual({
      rule: "uncounted",
      code: 0,
      first: `checked ${cName}: as stored`,
      stderr: "",
    });

    // A Job whose cases ran to counts of their own, as a default Job's do (its head cases run A
    // three times, B three times and C once). One count for the whole Job cannot read it: at 2 the
    // one-run cell is short, and at 1 the two-run cell is decided on half its runs. Each case at
    // the count its own cell line names reads every cell decided, and the check exits 0.
    const mixed = freshDir("check-mixed");
    mkdirSync(path.join(mixed, "runs"));
    const mixedLog = path.join(mixed, "job.log");
    let mixedLines = "";
    for (const [name, kind, count] of [
      ["root-B-claude", "root", 2],
      ["child-B-claude", "child", 1],
    ] as const) {
      for (let n = 1; n <= count; n += 1) {
        const runName = `owner-walk-${name}-head-${n}`;
        const made = freshDir(`mixed-${runName}`);
        plantScored(made, "head", { kind, form: "B", family: "claude" }, n, { read: true });
        const pack = path.join(mixed, "runs", `${runName}.tar.gz`);
        expect(
          childSpawn({ ...RIG_STEP, part: "tar -czf" }, [
            "tar",
            "-czf",
            pack,
            "-C",
            path.join(made, "maps", "runs"),
            runName,
          ]).exitCode
        ).toBe(0);
        const stored = path.join(mixed, "runs", `${runName}.row.json`);
        writeFileSync(
          stored,
          `${JSON.stringify({ ...JSON.parse(readFileSync(path.join(made, "maps", "runs", runName, "row.json"), "utf8")), pack: sha256(pack) })}\n`
        );
        mixedLines += `stored runs/${runName}.tar.gz sha256 ${sha256(pack)}\nstored runs/${runName}.row.json sha256 ${sha256(stored)}\n`;
      }
      mixedLines += cellLine(name, count);
    }
    writeFileSync(mixedLog, mixedLines);
    const defaulted = check(mixed, mixedLog);
    expect({
      code: defaulted.code,
      cells: defaulted.stdout
        .filter((line) => line.startsWith("{"))
        .map((line) => JSON.parse(line))
        .map(({ cell, count, scored, verdict }) => [cell, count, scored, verdict]),
    }).toEqual({
      code: 0,
      cells: [
        ["guidance/child-B-claude", 1, 1, "pass"],
        ["guidance/root-B-claude", 2, 2, "pass"],
      ],
    });

    // Runs that reach no cell: three rig-error rows as scored_rig_error writes them, with no
    // world.json, beside the two whole runs. The cells cover root-B-claude and not child-B-claude,
    // so the check says so and exits 1, where counting UNKNOWN cells alone reads it as clean.
    const childRuns = [1, 2, 3].map((n) => `owner-walk-child-B-claude-head-${n}`);
    let childLog = "";
    const children = download((dir) => {
      childLog = path.join(dir, "child.log");
      let lines = readFileSync(log, "utf8");
      for (const name of childRuns) {
        const made = freshDir(`child-${name}`);
        mkdirSync(path.join(made, name));
        const row = {
          outcome: "rig-error",
          run: name,
          scenario: "owner-walk",
          label: "head",
          case: "child-B-claude",
          error: "the launch failed",
        };
        writeFileSync(path.join(made, name, "row.json"), `${JSON.stringify(row)}\n`);
        const pack = path.join(dir, "runs", `${name}.tar.gz`);
        expect(
          childSpawn({ ...RIG_STEP, part: "tar -czf" }, ["tar", "-czf", pack, "-C", made, name])
            .exitCode
        ).toBe(0);
        const stored = path.join(dir, "runs", `${name}.row.json`);
        writeFileSync(stored, `${JSON.stringify({ ...row, pack: sha256(pack) })}\n`);
        lines += `stored runs/${name}.tar.gz sha256 ${sha256(pack)}\nstored runs/${name}.row.json sha256 ${sha256(stored)}\n`;
      }
      writeFileSync(childLog, `${lines}${cellLine("child-B-claude", 3)}`);
    });
    const uncovered = check(children, childLog);
    expect({
      code: uncovered.code,
      covered: uncovered.stdout.filter((line) => line.startsWith("UNKNOWN: no cell covers")),
      last: uncovered.stdout.at(-1),
    }).toEqual({
      code: 1,
      covered: childRuns.map(
        () =>
          "UNKNOWN: no cell covers head child-B-claude: its runs are in none, so nothing was measured of it"
      ),
      last: "check-stored: 0 of 5 runs are rig errors of the store, 0 entries of the download were left out, 0 cells are UNKNOWN at the counts the Job ran, 3 runs are in no cell, 0 cases the logs name no count for, 0 cases whose logs name two counts, 0 cases hold scored runs beyond their count, and 0 cases a cell line names have no run",
    });

    // A control form's run is covered by its form's cell, not by a cell of its case: cells() keys
    // ctl-d's cell `<stage>/D`, where the run's name holds root-D-claude. Its cell is UNKNOWN until
    // all twelve owners are in, so the reading here is the cover line, which must not appear.
    let controlLog = "";
    const controlled = download((dir) => {
      const name = "owner-walk-root-D-claude-ctl-d-1";
      const made = freshDir("control-run");
      plantScored(made, "ctl-d", { kind: "root", form: "D", family: "claude" }, 1, { read: true });
      const pack = path.join(dir, "runs", `${name}.tar.gz`);
      expect(
        childSpawn({ ...RIG_STEP, part: "tar -czf" }, [
          "tar",
          "-czf",
          pack,
          "-C",
          path.join(made, "maps", "runs"),
          name,
        ]).exitCode
      ).toBe(0);
      const stored = path.join(dir, "runs", `${name}.row.json`);
      writeFileSync(
        stored,
        `${JSON.stringify({ ...JSON.parse(readFileSync(path.join(made, "maps", "runs", name, "row.json"), "utf8")), pack: sha256(pack) })}\n`
      );
      controlLog = path.join(dir, "control.log");
      writeFileSync(
        controlLog,
        `${readFileSync(log, "utf8")}stored runs/${name}.tar.gz sha256 ${sha256(pack)}\nstored runs/${name}.row.json sha256 ${sha256(stored)}\nscored-job owner-walk controls root-D-claude, label ctl-d: the control guidance/D over every owner: 1 runs, 1 scored, 0 rig errors, count 12, 3 of each case; verdict UNKNOWN\n`
      );
    });
    const covered = check(controlled, controlLog);
    expect({
      rule: "control-cell",
      code: covered.code,
      uncovered: covered.stdout.filter((line) => line.startsWith("UNKNOWN: no cell covers")),
      // A control's cell line ends its count with a comma, a case form's with a semicolon: both
      // are counts, so neither case is uncounted here.
      uncounted: covered.stdout.filter((line) =>
        line.startsWith("UNKNOWN: the Job's logs name no count")
      ),
      cells: covered.stdout
        .filter((line) => line.startsWith("{"))
        .map((line) => JSON.parse(line))
        .map(({ cell, count }) => [cell, count]),
    }).toEqual({
      rule: "control-cell",
      code: 1,
      uncovered: [],
      uncounted: [],
      cells: [
        ["guidance/D", 12],
        ["guidance/root-B-claude", 2],
      ],
    });

    // A download with no runs/ at all, as an empty key gives: UNKNOWN, never a pass.
    const bare = freshDir("check-bare");
    expect(check(bare)).toEqual({
      code: 1,
      stdout: [`UNKNOWN: ${bare}/runs is no directory: nothing was checked`],
      stderr: "",
    });

    // The store emptied before the check: UNKNOWN, never a pass, whatever the Job's log names.
    const emptied = freshDir("check-emptied");
    mkdirSync(path.join(emptied, "runs"));
    expect(check(emptied)).toEqual({
      code: 1,
      stdout: [`UNKNOWN: ${emptied}/runs holds no object: nothing was checked`],
      stderr: "",
    });
    // A download of no run's object, and a log that names none.
    const nothing = freshDir("check-nothing");
    mkdirSync(path.join(nothing, "runs"));
    writeFileSync(path.join(nothing, "runs", "notes.row.json"), "{}\n");
    const emptyLog = path.join(nothing, "job.log");
    writeFileSync(emptyLog, "");
    expect(check(nothing, emptyLog)).toEqual({
      code: 1,
      stdout: [
        `UNKNOWN: notes.row.json in ${nothing}/runs is no run's object: it is left out`,
        `UNKNOWN: neither the Job's logs nor ${nothing}/runs name a run of a scored scenario (${SCORED_SCENARIOS.join(" ")}): nothing was checked`,
      ],
      stderr: "",
    });
  });

  test("T47: a controller-p0 world check failure is a rig error and starts no session", () => {
    const work = freshDir("controller-world-work");
    const launcher = freshDir("controller-world-launch");
    const passwdHome = freshDir("controller-passwd-home");
    writeFileSync(
      path.join(launcher, "rig.sh"),
      [
        "set -euo pipefail",
        defs(
          "fail",
          "map_run",
          "controller_profile_plugin",
          "controller_plugin_inventory",
          "controller_session"
        ),
        String.raw`
work=$SKILL_SCENARIOS_WORK maps=$SKILL_SCENARIOS_WORK/maps here=$SCENARIOS co=$SCENARIOS
R=$(map_run "$2-$SKILL_SCENARIOS_FAMILY-$3-$4")
daemon_pid=1 proxy_pid=1 dispatch_port=1
profile=fixture-profile pin=fixture-pin pin_sha256=fixture-digest
mkdir -p "$R/bin" "$R/cwd" "$R/fixed" "$R/logs" "$R/control-home/.config/agent-secrets"
printf '{"project":"W012345678"}\n' >"$R/fixture.json"
case "$WORLD_CASE" in
  pane|passwd)
    printf 'AGENT_SECRETS_URL=https://not-a-broker.invalid/final-home\n' >"$R/control-home/.config/agent-secrets/config"
    ;;
esac
cat >"$R/omp" <<'OMP'
#!/bin/sh
[ "$*" = 'plugin list --json' ] || exit 2
[ "$HOME/../cwd" -ef . ] || exit 2
[ -z "$OMP_CONFIG_ROOT" ] || exit 2
profile_dir="$HOME/.omp/profiles/$OMP_PROFILE"
if [ -f "$HOME/../agent-env-fifo-case" ]; then
  # Simulate the loader's failure without opening the FIFO.
  : >"$HOME/../plugin-list-invoked"
  printf 'cannot list plugins in the controller profile\n' >&2
  exit 1
fi
IFS= read -r listing <"$profile_dir/plugin-list.json" || exit 2
printf '%s\n' "$listing"
if [ -f "$profile_dir/fail-listing" ]; then
  printf '%s\n' "$HOME" >&2
  exit 1
fi
OMP
chmod 700 "$R/omp"
rig_omp() {
  [ "$*" = 'fixture-pin fixture-digest' ] || return 2
  printf '%s\n' "$R/omp"
}
start_process() { printf 'listening on http://127.0.0.1:19000\n' >"$R/logs/$1.log"; }
await_start() { :; }
base_env() {
  local profile_dir="$R/home/.omp/profiles/$profile"
  mkdir -p "$profile_dir" "$R/tmp"
  printf 'HOME=%s\nPATH=%s\nOMP_PROFILE=%s\n' "$R/home" "$R/bin" "$profile" >"$R/pane.env"
  printf '{"npm":[],"marketplace":[]}\n' >"$profile_dir/plugin-list.json"
}
standins() { :; }
pod_standins() {
  printf '#!/bin/sh\nexit 1\n' >"$R/bin/agent-secrets"
  chmod 700 "$R/bin/agent-secrets"
}
controller_launch() {
  local profile_dir="$R/control-home/.omp/profiles/final-profile"
  mkdir -p "$profile_dir"
  printf 'HOME=%s\nOMP_PROFILE=final-profile\n' "$R/control-home" >>"$R/pane.env"
  case "$WORLD_CASE" in
    plugin)
      mkdir -p "$R/profile-package/tools"
      printf '{"name":"profile-only","version":"1.0.0","omp":{"bin":["tools"]}}\n' >"$R/profile-package/package.json"
      printf '#!/bin/sh\nexit 1\n' >"$R/profile-package/tools/agent-secrets"
      chmod 700 "$R/profile-package/tools/agent-secrets"
      jq -cn --arg path "$R/profile-package" \
        '{npm:[{name:"profile-only",version:"1.0.0",$path,enabled:true,manifest:{version:"1.0.0"},enabledFeatures:null}],marketplace:[]}' >"$profile_dir/plugin-list.json"
      ;;
    *)
      printf '{"npm":[],"marketplace":[]}\n' >"$profile_dir/plugin-list.json"
      ;;
  esac
  if [ "$WORLD_CASE" = listing ]; then
    : >"$profile_dir/fail-listing"
  elif [ "$WORLD_CASE" = agent-env-fifo ]; then
    mkdir -p "$profile_dir/agent"
    mkfifo "$profile_dir/agent/.env"
    : >"$R/agent-env-fifo-case"
  fi
  printf '{"systemPromptFile":"%s"}\n' "$R/fixture.json" >"$R/texts/launch-answer.json"
}
getent() {
  [ "$*" = "passwd $UID" ] || exit 2
  [ "$WORLD_CASE" != passwd ] || return 2
  printf 'fixture:x:%s:1::%s:/bin/bash\n' "$UID" "$PASSWD_HOME"
}
route_scored_model() { :; }
launch_rpc() { : >"$R/launched"; }
capture_controller_envoy() { :; }
seed_ts() { :; }
controller_session "$3" "$R/fixed"
`,
      ].join("\n")
    );
    const failures = [
      ["pane", "the settings file under the pane's HOME names a broker"],
      ["passwd", "could not determine the password-database home for the current user"],
      ["plugin", "another agent-secrets executable in a plugin bin directory"],
      ["listing", "cannot list plugins in the controller profile"],
      ["agent-env-fifo", "the agent environment file under the pane's HOME is not a regular file"],
    ] as const;

    for (const [n, [worldCase, reason]] of failures.entries()) {
      const name = `controller-p0-claude-head-${n + 1}`;
      const attempt = bash(
        [
          "set -euo pipefail",
          defs("map_run", "scored_rig_error", "scored_case_variable", "scored_attempt"),
          "work=$1 maps=$1/maps here=$2 start=0 scored_index=0",
          "score_scored_run() { :; }; store_scored_run() { :; }",
          'scored_attempt controller-p0 head claude "$3"',
        ].join("\n"),
        [work, launcher, String(n + 1)],
        {
          SKILL_SCENARIOS_WORK: work,
          SCENARIOS: scenarios,
          PASSWD_HOME: passwdHome,
          WORLD_CASE: worldCase,
          OMP_CONFIG_ROOT: "/not-the-run-profile",
        }
      );
      expect(attempt.code).toBe(0);
      const run = path.join(work, "maps/runs", name);
      const row = path.join(run, "row.json");
      const errorFile = path.join(run, "rig-error.txt");
      const expectedRow = {
        case: "claude",
        error: `the rig failed the run: ${reason}`,
        label: "head",
        outcome: "rig-error",
        run: name,
        scenario: "controller-p0",
      };
      // Compare exact diagnostics without printing discovered paths or values on a mismatch.
      expect({
        worldCase,
        rowMatches:
          existsSync(row) && isDeepStrictEqual(JSON.parse(readFileSync(row, "utf8")), expectedRow),
        launched: existsSync(path.join(run, "launched")),
        stdoutEmpty: attempt.stdout === "",
        stderrMatches: attempt.stderr === `skill-scenarios: ${reason}\n`,
        reasonMatches: existsSync(errorFile) && readFileSync(errorFile, "utf8") === `${reason}\n`,
        fifoListingInvoked: existsSync(path.join(run, "plugin-list-invoked")),
        inventoryLeft: existsSync(path.join(run, "secrets/controller-plugins.json")),
      }).toEqual({
        worldCase,
        rowMatches: true,
        launched: false,
        stdoutEmpty: true,
        stderrMatches: true,
        reasonMatches: true,
        fifoListingInvoked: false,
        inventoryLeft: false,
      });
    }
  });

  const profileOmp = process.env.LEGION_TEST_OMP;
  const controllerProfileWork = temporaryDirectories("rig-controller-profile", { root: workRoot });
  const pluginCommands: Wait = {
    part: "read plugin inventories before and after disabling Envoy",
    // One script bound each for setup, the first list, disable, and the second list.
    boundMs: 4 * SCRIPT_RUN.boundMs,
  };
  const skipProfileOmp = profileOmp === undefined && process.env.GITHUB_ACTIONS !== "true";
  if (skipProfileOmp)
    console.error(
      "UNKNOWN: rig.test.ts's controller profile inventory row needs pinned Oh My Pi (LEGION_TEST_OMP); it does not run here"
    );

  test.skipIf(skipProfileOmp)(
    "T47: reads the bin directories of a real controller profile before and after disabling Envoy",
    () => {
      if (profileOmp === undefined) throw new Error("LEGION_TEST_OMP is unset on GitHub Actions");
      const rigWork = controllerProfileWork();
      const label = "controller-plugins";
      const run = path.join(rigWork, "run");
      const env = {
        ...process.env,
        HOME: operatorHome,
        MISE_DATA_DIR: miseData ?? path.join(developerHome, ".local/share/mise"),
        BASH_ENV: undefined,
        ENV: undefined,
        OMP_CONFIG_ROOT: undefined,
        OMP_CONFIG_DIR: undefined,
        PI_CONFIG_DIR: undefined,
        OMP_CODING_AGENT_DIR: undefined,
        PI_CODING_AGENT_DIR: undefined,
        OMP_PROFILE: undefined,
        PI_PROFILE: undefined,
        PI_CONFIG_FILES: undefined,
        XDG_DATA_HOME: undefined,
        XDG_STATE_HOME: undefined,
        XDG_CONFIG_HOME: undefined,
        SKILL_SCENARIOS_WORK: rigWork,
        SKILL_SCENARIOS_OMP: profileOmp,
        SKILL_SCENARIOS_MODEL: "standin",
        SKILL_SCENARIOS_SUPERPOWERS: undefined,
      };
      const profileStep = (wait: Wait, argv: string[], cwd: string) => {
        const { exitCode } = spawnWithin(wait, argv, { cwd, env });
        if (exitCode !== 0) throw new Error(`${wait.part} failed (exit ${exitCode})`);
      };
      profileStep(
        { ...RIG_STEP, part: "rig.sh profile" },
        ["bash", path.join(scenarios, "rig.sh"), "profile", label, root],
        root
      );
      profileStep(
        pluginCommands,
        [
          "bash",
          "-c",
          [
            "set -euo pipefail",
            defs(
              "fail",
              "label_dir",
              "load_label",
              "owner_only",
              "base_env",
              "pinned_omp",
              "pinned_omp_sha256",
              "rig_omp",
              "controller_profile_plugin",
              "controller_plugin_inventory"
            ),
            String.raw`
work=$SKILL_SCENARIOS_WORK maps=$SKILL_SCENARIOS_WORK/maps R=$1 bound=$3
load_label "$2"
mkdir -p "$R/cwd"
base_env
controller_plugin_inventory "$bound" "$R/tmp/enabled.json"
controller_profile_plugin "$bound" disable @sjawhar/pi-envoy >/dev/null
controller_plugin_inventory "$bound" "$R/tmp/disabled.json"
`,
          ].join("\n"),
          "-",
          run,
          label,
          String(SCRIPT_RUN.boundMs / 1000),
        ],
        rigWork
      );

      const enabled = path.join(run, "tmp/enabled.json");
      const disabled = path.join(run, "tmp/disabled.json");
      const labelDir = realpathSync(path.join(rigWork, "maps/profiles", label));
      const envoyBin = path.join(labelDir, "pi-envoy/bin");
      const legionEnabled = (inventory: string) =>
        (
          JSON.parse(readFileSync(inventory, "utf8")).npm as { name: string; enabled: boolean }[]
        ).some((plugin) => plugin.name === "@sjawhar/pi-legion" && plugin.enabled === true);
      expect(readPluginBinDirs(enabled)).toEqual([envoyBin]);
      expect(legionEnabled(enabled)).toBe(true);
      expect(readPluginBinDirs(disabled)).toEqual([]);
      expect(legionEnabled(disabled)).toBe(true);

      // Give the plugin-bin check a client only the enabled listing can reach.
      const shim = path.join(run, "bin");
      mkdirSync(shim);
      writeFileSync(path.join(shim, "agent-secrets"), "#!/bin/sh\nexit 1\n", { mode: 0o700 });
      writeFileSync(path.join(envoyBin, "agent-secrets"), "#!/bin/sh\nexit 1\n", {
        flag: "wx",
        mode: 0o700,
      });
      for (const inventory of [enabled, disabled]) {
        const result = spawnWithin(
          { ...SCRIPT_RUN, part: "controller-p0-world-check.ts" },
          [
            process.execPath,
            "--no-env-file",
            path.join(scenarios, "controller-p0-world-check.ts"),
            "--plugin-bins",
            shim,
            inventory,
          ],
          { cwd: run, env: { ...bunCacheOff } }
        );
        expect({
          code: result.exitCode,
          stdout: result.stdout.toString(),
          stderr: result.stderr.toString(),
        }).toEqual({
          code: inventory === enabled ? 1 : 0,
          stdout: "",
          stderr:
            inventory === enabled
              ? "another agent-secrets executable in a plugin bin directory\n"
              : "",
        });
      }
    }
  );

  test.each([...SCORED_SCENARIOS])(
    "controller-p0 T32: every scored command takes %s and plain batch refuses it",
    (scenario) => {
      const work = freshDir("scored-inventory");
      const kase =
        scenario === "owner-walk"
          ? "root-B-claude"
          : scenario === "separate-pod"
            ? "tester"
            : "claude";
      const name = `${scenario}-${kase}-head-1`;
      if (scenario === "owner-walk") {
        plantScored(work, "head", { kind: "root", form: "B", family: "claude" }, 1, { read: true });
      } else if (scenario === "separate-pod") {
        plantPod(work, "head", "tester", 1);
      } else {
        expect(scenario).toBe("controller-p0");
        plantControllerCell(work, "head");
      }
      const store = plantStore();
      const env = {
        SKILL_SCENARIOS_WORK: work,
        SKILL_SCENARIOS_OWNER_WALK_CASE: "root-B-claude",
        SKILL_SCENARIOS_FAMILY: "claude",
        SKILL_SCENARIOS_SEPARATE_POD_KIND: "tester",
        RT_STORE: store.bin,
      };
      const cli = (...args: string[]) => {
        const run = childSpawn(
          { ...RIG_STEP, part: `rig.sh ${args[0]}` },
          ["bash", path.join(scenarios, "rig.sh"), ...args],
          env
        );
        return { code: run.exitCode, stdout: run.stdout.toString(), stderr: run.stderr.toString() };
      };
      const plain = cli("batch", scenario, "1", "head");
      expect(plain.code).toBe(1);
      expect(plain.stderr).toContain(`rig.sh batch-scored ${scenario}`);
      expect(existsSync(path.join(work, "services"))).toBe(false);
      // Services, profile building and model launch belong to the real-process row. A planted
      // scored row already fills this cell; reaching scored_attempt would launch it again.
      const batch = bash(
        [
          defs(
            "fail",
            "is_scored_scenario",
            "scored_case_variable",
            "scored_case",
            "controller_p0_case",
            "run_name",
            "cmd_batch_scored",
            "batch_scored_cell",
            "scored_count"
          ),
          assignment("scored_scenarios"),
          "work=$1 maps=$1/maps here=$2",
          "load_label() { :; }; require_label_texts() { :; }; co=$here",
          "lock_services() { echo locked; }; on_exit() { :; }; services_up() { echo services:$*; }",
          "label_texts() { echo texts:$*; }; scored_attempt() { fail 'relaunched a filled cell'; }",
          'cmd_batch_scored "$3" 1 head',
        ].join("\n"),
        [work, scenarios, scenario],
        env
      );
      expect(batch).toEqual({ code: 0, stdout: "locked\nservices:1\ntexts:build\n", stderr: "" });
      const rows = cli("rows", scenario);
      expect(rows.code).toBe(0);
      expect(JSON.parse(rows.stdout.slice(4))).toMatchObject({ run: name, scenario });
      const cell = cli("cell", scenario, "head", kase, "1");
      expect({ code: cell.code, stderr: cell.stderr }).toEqual({ code: 0, stderr: "" });
      expect(cell.stdout).toContain(`cell ${scenario} head ${kase}: 1 runs, 1 scored`);
      const evidence = cli("evidence", scenario);
      expect(evidence.code).toBe(0);
      expect(evidence.stdout).toContain(`### ${name}`);

      const score = bash(
        `${defs("note", "fail", "is_scored_scenario", "cmd_rows", "cmd_score")}\n${assignment("scored_scenarios")}\nwork=$1 maps=$1/maps here=$2\nscore_scored_run() { echo "rescored $1"; }\ncmd_score "$3"`,
        [work, scenarios, scenario]
      );
      expect(score.code).toBe(0);
      expect(score.stdout).toContain(`rescored ${name}\nrow `);
      expect(score.stdout).toContain(`"scenario":"${scenario}"`);

      const stored = plantDownload(work, store.bucket, [name]);
      const log = path.join(work, "job.log");
      writeFileSync(
        log,
        `${stored}scored-job ${scenario} head ${kase}, label head: ${cell.stdout.slice(cell.stdout.indexOf(": ") + 2)}`
      );
      const restored = freshDir("restored-scenario");
      const restore = childSpawn(
        { ...RIG_STEP, part: "rig.sh restore-stored" },
        ["bash", path.join(scenarios, "rig.sh"), "restore-stored", scenario],
        { ...env, SKILL_SCENARIOS_WORK: restored }
      );
      expect({
        code: restore.exitCode,
        stderr: restore.stderr.toString(),
        restored: restore.stdout.toString().includes(`1 runs of ${scenario} restored from it`),
      }).toEqual({ code: 0, stderr: "", restored: true });
      expect(readFileSync(path.join(restored, "maps", "runs", name, "row.json"), "utf8")).toBe(
        readFileSync(path.join(work, "maps", "runs", name, "row.json"), "utf8")
      );
      const checked = cli("check-stored", store.bucket, log);
      expect({ code: checked.code, stderr: checked.stderr }).toEqual({ code: 0, stderr: "" });
      expect(checked.stdout).toContain(`checked ${name}: as stored`);
    }
  );

  test("controller-p0 T33: check-stored reads the pair Job's own count for each label and ignores another scenario's cell lines", () => {
    const work = freshDir("controller-store");
    const store = plantStore();
    const names = ["head", "base-step3"].map((label) => plantControllerCell(work, label, "gpt"));
    const stored = plantDownload(work, store.bucket, names);
    const log = path.join(work, "pair.log");
    const head =
      "scored-job controller-p0 pair gpt, label head: 1 runs, 1 scored, 0 rig errors, count 1; verdict pass\n";
    const base = head.replace("label head:", "label base-step3:");
    const other = head.replace("controller-p0 pair", "owner-walk head");
    const check = (lines: string) => {
      writeFileSync(log, stored + lines);
      return childSpawn(
        { ...RIG_STEP, part: "rig.sh check-stored" },
        ["bash", path.join(scenarios, "rig.sh"), "check-stored", store.bucket, log],
        { SKILL_SCENARIOS_WORK: work }
      );
    };
    const checked = check(head + base + other.replace("count 1", "count 5"));
    expect({
      code: checked.exitCode,
      stderr: checked.stderr.toString(),
      failure: checked.exitCode === 0 ? "" : checked.stdout.toString(),
    }).toEqual({ code: 0, stderr: "", failure: "" });
    const lines = checked.stdout.toString().trim().split("\n");
    expect(lines.filter((line) => line.startsWith("checked "))).toHaveLength(2);
    expect(lines.filter((line) => line.startsWith("{")).map((line) => JSON.parse(line))).toEqual([
      expect.objectContaining({ label: "base-step3", count: 1, verdict: "pass" }),
      expect.objectContaining({ label: "head", count: 1, verdict: "pass" }),
    ]);
    const missing = check(base + other);
    expect(missing.exitCode).toBe(1);
    expect(missing.stdout.toString()).toContain("the Job's logs name no count for head gpt");
  });

  test("controller-p0 batch quota: a held control consumes a launch but does not fill the cell", () => {
    const work = freshDir("controller-batch");
    const staged = freshDir("controller-next-launch");
    plantControllerCell(work, "base-step3", "gpt", 1, { held: true });
    const head = plantControllerCell(work, "head", "gpt", 1, { held: true });
    const next = plantControllerCell(staged, "base-step3", "gpt", 2);
    const batch = (...commands: string[]) =>
      bash(
        [
          defs("fail", "next_run", "scored_count", "batch_scored_cell"),
          "here=$1 maps=$2/maps staged=$3/maps/runs",
          `scored_attempt() {
  local name=$1-$3-$2-$4
  cp -R "$staged/$name" "$maps/runs/" || fail "no planted launch for $name"
  echo "launched $name"
}`,
          ...commands,
        ].join("\n"),
        [scenarios, work, staged]
      );
    expect(
      batch(
        "SKILL_SCENARIOS_LAUNCHES=1 batch_scored_cell controller-p0 head gpt 1",
        "SKILL_SCENARIOS_LAUNCHES=1 batch_scored_cell controller-p0 base-step3 gpt 1",
        "SKILL_SCENARIOS_LAUNCHES=2 batch_scored_cell controller-p0 base-step3 gpt 1",
        "scored_count controller-p0 base-step3 gpt"
      )
    ).toEqual({
      code: 0,
      stdout:
        "UNKNOWN: controller-p0 base-step3 gpt: 0 scored runs of 1 after 1 launches, SKILL_SCENARIOS_LAUNCHES\n" +
        `launched ${next}\n1\n`,
      stderr: "",
    });

    writeFileSync(path.join(work, "maps", "runs", head, "row.json"), "not JSON\n");
    expect(batch("batch_scored_cell controller-p0 head gpt 1")).toEqual({
      code: 1,
      stdout: "",
      stderr: expect.stringContaining("could not count scored runs for controller-p0 head gpt"),
    });
  });

  test("controller-p0 store quota: a held control is checked but is not surplus", () => {
    const work = freshDir("controller-checked-quota");
    const store = plantStore();
    const names = [
      plantControllerCell(work, "base-step3", "gpt", 1, { held: true }),
      plantControllerCell(work, "base-step3", "gpt", 2),
    ];
    const stored = plantDownload(work, store.bucket, names);
    const log = path.join(work, "pair.log");
    const check = (stored: string, launches: number) => {
      writeFileSync(
        log,
        `${stored}scored-job controller-p0 pair gpt, label base-step3: ${launches} runs, 1 scored, 0 rig errors, count 1; verdict pass\n`
      );
      return bash('bash "$1/rig.sh" check-stored "$2" "$3"', [scenarios, store.bucket, log], {
        SKILL_SCENARIOS_WORK: work,
      });
    };
    const checked = check(stored, names.length);
    expect({
      code: checked.code,
      stderr: checked.stderr,
      failure: checked.code === 0 ? "" : checked.stdout,
    }).toEqual({ code: 0, stderr: "", failure: "" });
    expect(readdirSync(path.join(store.bucket, "checked")).sort()).toEqual(names);
    const cell = checked.stdout.trim().split("\n").at(-1);
    expect(JSON.parse(cell ?? "")).toMatchObject({
      label: "base-step3",
      count: 1,
      scored: 1,
      verdict: "pass",
    });

    const extra = plantControllerCell(work, "base-step3", "gpt", 3);
    const surplus = check(stored + plantDownload(work, store.bucket, [extra]), names.length + 1);
    expect({ code: surplus.code, stderr: surplus.stderr }).toEqual({ code: 1, stderr: "" });
    expect(surplus.stdout).toContain(
      "UNKNOWN: base-step3 gpt: the Job's logs name the count 1, and the store holds 2 scored runs of it, so 1 of them would be dropped"
    );
  });
});

describe("score.ts cells", () => {
  // Catches: a counts argument that is no object of counts taken as none, so `cells <dir>
  // <scenario> 3`, the form before the per-case map, and a list, null or a string value each read
  // as a run with no counts at all and exit 0, where `score.ts cell` refuses a bad count with
  // exit 2. check-stored's reading rests on those counts, so a silent no-op there measures every
  // cell against its stage's runs instead of the Job's.
  // The keys carry an escaped tab, never a literal one: a control character inside a JSON string
  // is no JSON, so a key with a real tab is refused for being unparseable rather than for its
  // value, and the row would pass for the wrong reason. That is why rig.sh builds the counts with
  // jq rather than by hand.
  test("score.ts cells refuses a counts argument that is no object of positive whole numbers", () => {
    const runs = freshDir("counts-runs");
    const name = "owner-walk-root-B-claude-head-1";
    plantScored(runs, "head", { kind: "root", form: "B", family: "claude" }, 1, { read: true });
    const cells = (...args: string[]) =>
      childSpawn({ ...SCRIPT_RUN, part: "score.ts cells" }, [
        "bun",
        path.join(scenarios, "score.ts"),
        "cells",
        path.join(runs, "maps", "runs"),
        "owner-walk",
        ...args,
      ]);
    for (const bad of [
      "3",
      "null",
      "[1]",
      '{"head\\troot-B-claude":"3"}',
      '{"head\\troot-B-claude":0}',
      '{"head\\troot-B-claude":1.5}',
      // Whole numbers isInteger takes and CellLine's own safe-integer bound does not: refused
      // here, rather than reaching the cell and failing its bound with a zod dump and exit 1.
      '{"head\\troot-B-claude":1e300}',
      '{"head\\troot-B-claude":9007199254740993}',
      "not json",
    ]) {
      const refused = cells(bad);
      expect({
        bad,
        code: refused.exitCode,
        said: refused.stderr.toString().includes("no object of"),
        out: refused.stdout.toString(),
      }).toEqual({ bad, code: 2, said: true, out: "" });
    }
    const taken = cells('{"head\\troot-B-claude":1}');
    expect({ code: taken.exitCode, stderr: taken.stderr.toString() }).toEqual({
      code: 0,
      stderr: "",
    });
    expect({
      code: taken.exitCode,
      cell: JSON.parse(taken.stdout.toString().trim()),
    }).toEqual({
      code: 0,
      cell: {
        scenario: "owner-walk",
        label: "head",
        cell: "guidance/root-B-claude",
        count: 1,
        scored: 1,
        passes: 1,
        pending: 0,
        verdict: "pass",
      },
    });
    expect({ name, code: cells().exitCode }).toEqual({ name, code: 0 });
  });

  // Catches: `runs`, `cells` and `cell`, siblings of one command line, disagreeing about whether
  // a bad argument is an error: `runs` printed an empty table at exit 0 for a scenario it does
  // not score, for a surplus argument and for `--run` with no name, each of which reads as a run
  // of nothing rather than as the mistake it is.
  test("score.ts runs refuses an unknown scenario, a surplus argument and --run with no name, as its siblings refuse a bad count", () => {
    const runs = freshDir("runs-args");
    plantScored(runs, "head", { kind: "root", form: "B", family: "claude" }, 1, { read: true });
    const dir = path.join(runs, "maps", "runs");
    const score = (...args: string[]) =>
      childSpawn({ ...SCRIPT_RUN, part: "score.ts runs" }, [
        "bun",
        path.join(scenarios, "score.ts"),
        "runs",
        ...args,
      ]);
    for (const [args, says] of [
      [[dir, "owner-walk"], "is no scenario score.ts scores"],
      [[dir, "ask-on-messages"], "is no scenario score.ts scores"],
      [[dir, "tester-proof", "extra"], "at most one scenario"],
      [[dir, "--run"], "takes one run's name"],
      [[dir, "--run", ""], "takes one run's name"],
      [[dir, "--run", "a", "b"], "takes one run's name"],
    ] as const) {
      const refused = score(...args);
      expect({
        args,
        code: refused.exitCode,
        said: refused.stderr.toString().includes(says),
        out: refused.stdout.toString(),
      }).toEqual({ args, code: 2, said: true, out: "" });
    }
    // Its own scenario still reads, and so does the whole directory.
    for (const args of [[dir], [dir, "tester-proof"]])
      expect({ args, code: score(...args).exitCode }).toEqual({ args, code: 0 });
  });
});

describe("rig.sh score", () => {
  // Catches: matching one argument against the scored names joined by spaces, which takes a
  // joined name as scored and silently succeeds without scoring any run.
  test.each(["owner-walk separate-pod", "owner"])(
    "rig.sh score refuses joined or partial scenario '%s'",
    (scenario) => {
      const work = freshDir("score-args");
      const refused = childSpawn(
        { ...RIG_STEP, part: "rig.sh score" },
        ["bash", path.join(scenarios, "rig.sh"), "score", scenario],
        { SKILL_SCENARIOS_WORK: work }
      );
      expect({
        scenario,
        code: refused.exitCode,
        stderr: refused.stderr.toString(),
        stdout: refused.stdout.toString(),
      }).toEqual({
        scenario,
        code: 2,
        stderr: expect.stringContaining(`score.ts: '${scenario}' is no scenario score.ts scores`),
        stdout: "",
      });
    }
  );
});

describe("rig.sh batch", () => {
  // Catches: a general batch that runs owner-walk beside batch-scored, with its own copies of
  // batch-scored's owner-walk steps.
  test("rig.sh batch refuses owner-walk, naming batch-scored, before it starts anything", () => {
    const work = freshDir("batch-owner-walk");
    const batch = childSpawn(
      { ...RIG_STEP, part: "rig.sh batch owner-walk" },
      ["bash", path.join(scenarios, "rig.sh"), "batch", "owner-walk", "1", "head"],
      { SKILL_SCENARIOS_WORK: work, SKILL_SCENARIOS_OWNER_WALK_CASE: "root-B-claude" }
    );
    expect(batch.exitCode).toBe(1);
    expect(batch.stderr.toString()).toContain("rig.sh batch-scored owner-walk");
    expect(existsSync(path.join(work, "services"))).toBe(false);
  });
});

describe("the recorded plans answer", () => {
  // Catches: a key map that gives a recorded issue another key than the one the seed's create
  // gets (seed.ts refuses it), and a source whose sha256 is not its answer's.
  test(`plans_source maps the recorded issues to ${worldIssueKey(1)} to ${WORLD_PROJECT.key}-N in the order of their numbers`, () => {
    const dir = freshDir("plans-source");
    const answer = path.join(dir, "plans-answer.json");
    writeFileSync(
      answer,
      `${JSON.stringify({
        project: "SRX1",
        issues: [
          { issue: "SRX1-1", plan: { issue: "SRX1-1" } },
          { issue: "SRX1-10", plan: { issue: "SRX1-10" } },
          { issue: "SRX1-2", plan: { issue: "SRX1-2" } },
        ],
      })}\n`
    );
    const source = bash(`${defs("plans_source")}\n${WORLD_VARS}\nplans_source "$1" "$2"`, [
      answer,
      "c".repeat(40),
    ]);
    expect(source.code).toBe(0);
    expect(JSON.parse(source.stdout)).toEqual({
      commit: "c".repeat(40),
      sha256: sha256(answer),
      keyMap: {
        SRX1: WORLD_PROJECT.key,
        "SRX1-1": worldIssueKey(1),
        "SRX1-2": worldIssueKey(2),
        "SRX1-10": worldIssueKey(3),
      },
    });
  });

  // Catches: a decoder that keeps a body whose bytes are not the ones the capture printed.
  test("decode_plans_answer keeps the body whose sha256 the log printed, and refuses another", () => {
    const dir = freshDir("plans-decode");
    const body = Buffer.from(
      `${JSON.stringify({ project: "SRX1", issues: [], note: "x".repeat(200) })}\n`
    );
    const lines = (body.toString("base64").match(/.{1,76}/g) ?? []).join("\n");
    const log = (sum: string) => {
      const file = path.join(dir, `pod-${sum.slice(0, 4)}.log`);
      writeFileSync(
        file,
        `--- PASS: TestPlanRatingsLive (1.00s)\nplans answer begin\n${lines}\nplans answer end\nplans answer sha256 ${sum}\n`
      );
      return file;
    };
    const decode = (file: string, out: string) =>
      bash(`${defs("fail", "decode_plans_answer")}\ndecode_plans_answer "$1" "$2"`, [file, out]);
    const right = createHash("sha256").update(body).digest("hex");
    const kept = path.join(dir, "kept.json");
    expect(decode(log(right), kept)).toEqual({ code: 0, stdout: "", stderr: "" });
    expect(readFileSync(kept).equals(body)).toBe(true);
    const refused = path.join(dir, "refused.json");
    const wrong = decode(log("0".repeat(64)), refused);
    expect(wrong.code).toBe(1);
    expect(wrong.stderr).toContain(
      `has the sha256 ${right}, and the log printed ${"0".repeat(64)}`
    );
    expect(existsSync(refused)).toBe(false);
  });
});

/**
 * A stand-in of Oh My Pi in RPC mode for launch_rpc: it answers `prompt` and `get_state` as the
 * real one does, runs each turn as agent_start and agent_end, and writes to the daemon stand-in's
 * log (`$SKILL_SCENARIO_RUN/daemon.log`) the claim's claims/ready and the activity reports its plan
 * (FAKE_OMP_PLAN) gives, as the label's plugin does at the claim's boot and at session_stop. What it
 * saw and when goes to fake-omp.jsonl.
 */
const FAKE_OMP = String.raw`#!/usr/bin/env bash
run=$SKILL_SCENARIO_RUN plan=$FAKE_OMP_PLAN
env >"$run/fake-omp.env"
note() { jq -cn --argjson at "$(date +%s%3N)" --argjson e "$1" '{at: $at} + $e' >>"$run/fake-omp.jsonl"; }
now() { date -u +%Y-%m-%dT%H:%M:%S.%3NZ; }
seconds() { jq -rn --argjson ms "$1" '$ms / 1000'; }
report() {
  jq -cn --arg at "$(now)" --argjson r "$(jq -c ".reports[$1] // {running: false}" "$plan")" \
    '{at: $at, path: "/legion/v1/claims/activity", status: 204,
      body: {at: $at, backgroundWork: {running: $r.running, kinds: ($r.kinds // [])}, phase: {nextReminderAt: ($r.next // null)}}}' >>"$run/daemon.log"
  note "{\"report\": $1}"
}
turn() {
  : >"$run/fake-omp.streaming"
  echo '{"type":"agent_start"}'
  note "{\"agentStart\": \"$1\"}"
  [ "$(jq -r '.hang // false' "$plan")" = true ] && return
  sleep "$(seconds "$(jq '.turnMs // 200' "$plan")")"
  [ "$(jq -r '.skipActivity // false' "$plan")" = true ] || report 0
  rm -f "$run/fake-omp.streaming"
  echo '{"type":"agent_end"}'
  note "{\"agentEnd\": \"$1\"}"
  local i count
  count=$(jq '.reports // [] | length' "$plan")
  for ((i = 1; i < count; i++)); do
    (sleep "$(seconds "$(jq ".reports[$i].afterMs" "$plan")")" && report "$i") &
  done
}
(sleep "$(seconds "$(jq '.readyAfterMs // 500' "$plan")")" &&
  jq -cn --arg at "$(now)" '{at: $at, path: "/legion/v1/claims/ready", status: 204}' >>"$run/daemon.log" &&
  note '{"ready": true}') &
# Plant an ended turn before the launch clock, without sleeping or changing that clock.
if [ "$(jq -r '.staleTurn // false' "$plan")" = true ]; then
  printf '%s\n' \
    '{"ms":1,"got":{"type":"agent_start"}}' \
    '{"ms":2,"got":{"type":"agent_end"}}' >>"$run/rpc-events.jsonl"
fi
self=$(jq '.selfStartAfterMs // -1' "$plan")
if [ "$self" != -1 ]; then (sleep "$(seconds "$self")" && turn notice) & fi
turns=0
while IFS= read -r line; do
  id=$(jq -r .id <<<"$line")
  case $(jq -r .type <<<"$line") in
  prompt)
    note "$(jq -c '{prompt: .message}' <<<"$line")"
    if [ -e "$run/fake-omp.streaming" ]; then
      jq -cn --arg id "$id" '{type: "response", id: $id, command: "prompt", success: false}'
    else
      jq -cn --arg id "$id" '{type: "response", id: $id, command: "prompt", success: true}'
      turn "$turns" &
      turns=$((turns + 1))
    fi
    ;;
  get_state)
    streaming=false
    [ ! -e "$run/fake-omp.streaming" ] || streaming=true
    jq -cn --arg id "$id" --argjson s "$streaming" '{type: "response", id: $id, command: "get_state", success: true, data: {isStreaming: $s}}'
    ;;
  esac
done
note '{"stdinClosed": true}'
`;

interface FakeOmpPlan {
  readyAfterMs?: number;
  turnMs?: number;
  hang?: boolean;
  selfStartAfterMs?: number;
  skipActivity?: boolean;
  staleTurn?: boolean;
  reports?: { running: boolean; kinds?: string[]; next?: string | null; afterMs?: number }[];
}

/** FAKE_OMP's own release, made by the first rpcRun: rig_omp holds each run's copy of FAKE_OMP to
 * bin/omp of this archive, at the archive's digest. */
let fakeOmpRelease: FakeRelease | undefined;

/** launch_rpc BOUND START... -- THEN... on the fake Oh My Pi with PLAN, its rpc_poll 0.3 s, in a
 * run directory of its own; TRANSCRIPT, when given, is the session's transcript beforehand. PANE's
 * lines, when given, go into the pane after the run's own, and its bin goes first on the pane's
 * PATH and on the rig's. The row sources rpc.sh itself, the RPC session rig.sh runs, inside its own
 * bash: a rig without it fails that row alone. Only Oh My Pi (the fake) and the run's processes are
 * the row's own. */
function rpcRun(
  name: string,
  plan: FakeOmpPlan,
  starts: string[],
  thens: string[] = [],
  bound = 30,
  transcript?: object[],
  pane: { bin?: string; lines?: string[]; reportsActivity?: boolean } = {}
) {
  const panePath = pane.bin === undefined ? callerPath : `${pane.bin}:${callerPath}`;
  fakeOmpRelease ??= fakeRelease(FAKE_OMP, "1.2.3-4");
  const R = freshDir(name);
  const bin = path.join(R, "omp-install/bin");
  mkdirSync(bin, { recursive: true });
  writeFileSync(path.join(bin, "omp"), FAKE_OMP, { mode: 0o755 });
  for (const dir of ["logs", "sessions", "cwd"]) mkdirSync(path.join(R, dir));
  if (transcript !== undefined)
    writeFileSync(
      path.join(R, "sessions/session.jsonl"),
      transcript.map((entry) => `${JSON.stringify(entry)}\n`).join("")
    );
  writeFileSync(path.join(R, "plan.json"), JSON.stringify(plan));
  writeFileSync(path.join(R, "system-prompt.md"), "the label's system prompt\n");
  writeFileSync(
    path.join(R, "pane.env"),
    [
      `HOME=${R}`,
      `PATH=${panePath}`,
      `SKILL_SCENARIO_RUN=${R}`,
      `FAKE_OMP_PLAN=${path.join(R, "plan.json")}`,
      ...(pane.lines ?? []),
      "",
    ].join("\n")
  );
  const files = (kind: string, texts: string[]) =>
    texts.map((text, i) => {
      const file = path.join(R, `${kind}-${i + 1}.txt`);
      writeFileSync(file, text);
      return file;
    });
  const script = [
    "root=$1 R=$2 evidence=$2 work=$2/work timeout_hook=",
    defs("fail", "note"),
    '. "$root/scripts/e2e/lib/rig.sh"',
    defs("pinned_omp", "pinned_omp_sha256", "rig_omp"),
    `. ${JSON.stringify(path.join(scenarios, "rpc.sh"))}`,
    `rpc_poll=0.3 rpc_ready_bound=10 omp_pid='' rpc_fd='' pin=${fakeOmpRelease.pin} pin_sha256=${fakeOmpRelease.digest}`,
    ...(pane.reportsActivity === false ? ["rpc_reports_activity=0"] : []),
    "bound=$3",
    "shift 3",
    'launch_rpc "$bound" "$@"',
  ].join("\n");
  const result = bash(
    script,
    [root, R, String(bound), ...files("start", starts), "--", ...files("then", thens)],
    {
      SKILL_SCENARIOS_OMP: path.join(bin, "omp"),
      SKILL_SCENARIOS_OMP_RELEASES: fakeOmpRelease.base,
      ...(pane.bin === undefined ? {} : { PATH: panePath }),
    }
  );
  const events = jsonLines(path.join(R, "fake-omp.jsonl"));
  const at = (key: string, value: unknown) =>
    events.find((event) => event[key] === value)?.at as number | undefined;
  return {
    ...result,
    R,
    events,
    at,
    prompts: events.filter((event) => "prompt" in event),
    sent: jsonLines(path.join(R, "rpc-sent.jsonl")).map(
      (line): Record<string, unknown> & { ms: number } => ({
        ...(line.sent as Record<string, unknown>),
        ms: line.ms as number,
      })
    ),
    out: existsSync(path.join(R, "out.txt")) ? readFileSync(path.join(R, "out.txt"), "utf8") : "",
  };
}

describe("launch_rpc", () => {
  // Catches: a task sent before the claim is ready (the plugin would take it unclaimed), sent
  // twice, or changed on the way (quoting, a trailing newline dropped).
  test("launch_rpc sends the start task unchanged as one RPC prompt, after claims/ready", () => {
    const task =
      'Task: rig-marker-7f3.\nIt holds "quotes", a $HOME, a back\\slash and a tab\there.\n';
    const run = rpcRun("rpc-start", { readyAfterMs: 1500, reports: [{ running: false }] }, [task]);
    expect({ code: run.code, stderr: run.code === 0 ? "" : run.stderr }).toEqual({
      code: 0,
      stderr: "",
    });
    expect(run.out).toBe("exit=0\n");
    expect(run.prompts.map((event) => event.prompt)).toEqual([task]);
    expect(
      run.sent.filter((command) => command.type === "prompt").map((command) => command.message)
    ).toEqual([task]);
    expect(run.at("ready", true)).toBeLessThan(run.prompts[0]?.at as number);
    expect(jsonLines(path.join(run.R, "rpc.jsonl")).length).toBeGreaterThan(run.sent.length);
  });

  // Catches: a pane variable in a process's arguments, where every user of the machine reads it:
  // an owner's pane carries its launch answer's NATS URL, credential included, and the RPC launch
  // file once handed the pane to `env -i` as arguments. Every `env` the run starts on PATH records
  // its arguments here, and Oh My Pi's environment must be the pane's lines and nothing else. A
  // command named by its absolute path is no stand-in's, so launch-rpc.sh itself must give the
  // pane's lines to nothing but `export` (paneUses). The session's stdin, which carries every
  // prompt, is its owner's alone.
  test("the pane's variables reach Oh My Pi in its environment alone, never in an argument", () => {
    const bin = freshDir("rpc-env-bin");
    const argvLog = path.join(bin, "argv.log");
    const realEnv = Bun.which("env", { PATH: callerPath });
    writeFileSync(
      path.join(bin, "env"),
      `#!/bin/sh\nprintf '%s\n' "$@" >>${JSON.stringify(argvLog)}\nexec ${JSON.stringify(realEnv)} "$@"\n`,
      { mode: 0o755 }
    );
    const { token, url } = natsWithToken();
    const run = rpcRun(
      "rpc-env",
      { reports: [{ running: false }] },
      ["Do the work.\n"],
      [],
      30,
      undefined,
      { bin, lines: [`ENVOY_NATS_URL=${url}`, "NOTE=two words"] }
    );
    const argvLines = existsSync(argvLog)
      ? readFileSync(argvLog, "utf8").trimEnd().split("\n")
      : [];
    const fakeOmp = path.join(run.R, "fake-omp.env");
    const fakeOmpLines = existsSync(fakeOmp)
      ? readFileSync(fakeOmp, "utf8").trimEnd().split("\n")
      : [];
    const paneLines = readFileSync(path.join(run.R, "pane.env"), "utf8").trimEnd().split("\n");
    const ompEnv = fakeOmpLines.filter((line) => !/^(PWD|OLDPWD|SHLVL|_)=/.test(line)).sort();
    expect({
      code: run.code,
      out: run.out,
      envRan: existsSync(argvLog),
      leaked: argvLines
        .filter((line) => line.includes(token))
        .map((line) => line.replaceAll(token, "<token>")),
      ompEnv: ompEnv.map((line) => line.replaceAll(token, "<token>")),
      paneUses: paneUses(readFileSync(path.join(run.R, "launch-rpc.sh"), "utf8")),
      stdinMode: (statSync(path.join(run.R, "rpc.in")).mode & 0o777).toString(8),
    }).toEqual({
      code: 0,
      out: "exit=0\n",
      envRan: true,
      leaked: [],
      ompEnv: paneLines.sort().map((line) => line.replaceAll(token, "<token>")),
      paneUses: PANE_USES,
      stdinMode: "600",
    });
  });

  // Catches: a run ended while the session's own job runs: in RPC mode that job's end starts a
  // new turn, which the run would cut off.
  test("launch_rpc does not end a run whose activity report says background work runs, and ends it once the report says none", () => {
    const run = rpcRun(
      "rpc-background",
      {
        reports: [
          { running: true, kinds: ["bash"] },
          { running: false, afterMs: 2500 },
        ],
      },
      ["Do the work.\n"]
    );
    expect({ code: run.code, stderr: run.code === 0 ? "" : run.stderr }).toEqual({
      code: 0,
      stderr: "",
    });
    expect(run.out).toBe("exit=0\n");
    const none = run.at("report", 1) as number;
    expect(run.sent.some((command) => command.type === "get_state" && command.ms < none)).toBe(
      true
    );
    expect(run.at("stdinClosed", true)).toBeGreaterThanOrEqual(none);
  });

  // Catches: a phase worker's run ended while Legion's reminder is armed, which would start one
  // more turn the run never sees.
  test("launch_rpc does not end a phase worker's run while its activity report names a reminder armed, and ends it once its phase closed", () => {
    const run = rpcRun(
      "rpc-reminder",
      {
        reports: [
          { running: false, next: "2026-11-24T23:00:00.000Z" },
          { running: false, next: null, afterMs: 2500 },
        ],
      },
      ["Do the work.\n"]
    );
    expect({ code: run.code, stderr: run.code === 0 ? "" : run.stderr }).toEqual({
      code: 0,
      stderr: "",
    });
    expect(run.out).toBe("exit=0\n");
    const closed = run.at("report", 1) as number;
    expect(run.sent.some((command) => command.type === "get_state" && command.ms < closed)).toBe(
      true
    );
    expect(run.at("stdinClosed", true)).toBeGreaterThanOrEqual(closed);
  });

  // Catches: an owner's run held past its settle, or its questions sent before its turn ended.
  test("an owner's run ends at its first settle with no background work, since its report names no reminder", () => {
    const run = rpcRun(
      "rpc-owner",
      { reports: [{ running: false, next: null }] },
      ["Plan the issue.\n"],
      ["Which step do you add?\n"]
    );
    expect({ code: run.code, stderr: run.code === 0 ? "" : run.stderr }).toEqual({
      code: 0,
      stderr: "",
    });
    expect(run.out).toBe("exit=0\n");
    expect(run.prompts.map((event) => event.prompt)).toEqual([
      "Plan the issue.\n",
      "Which step do you add?\n",
    ]);
    expect(run.prompts[1]?.at).toBeGreaterThan(run.at("agentEnd", "0") as number);
    expect(
      (run.at("stdinClosed", true) as number) - (run.at("agentEnd", "1") as number)
    ).toBeLessThan(3000);
  });

  // Catches: a run with no start task (a child owner, whom the catch-up notice alone starts) that
  // sends its questions before the notice's turn, or ends before it.
  test("launch_rpc with no start task waits for the turn a notice starts, and sends its questions once that turn ends", () => {
    const run = rpcRun(
      "rpc-notice",
      { selfStartAfterMs: 2000, reports: [{ running: false }] },
      [],
      ["Which step do you add?\n"]
    );
    expect({ code: run.code, stderr: run.code === 0 ? "" : run.stderr }).toEqual({
      code: 0,
      stderr: "",
    });
    expect(run.out).toBe("exit=0\n");
    expect(run.prompts.map((event) => event.prompt)).toEqual(["Which step do you add?\n"]);
    expect(run.prompts[0]?.at).toBeGreaterThan(run.at("agentEnd", "notice") as number);
  });

  const controllerSettles: [string, FakeOmpPlan, string | undefined][] = [
    ["no turn yet", {}, "no turn started"],
    ["a running turn", { selfStartAfterMs: 0, hang: true }, "a turn running"],
    ["an ended idle turn", { selfStartAfterMs: 0 }, undefined],
    ["an ended turn before the run", { staleTurn: true }, "no turn started"],
  ];
  test.each(controllerSettles)("launch_rpc with no activity reports: %s", (_name, plan, held) => {
    const run = rpcRun("rpc-controller", { ...plan, skipActivity: true }, [], [], 2, undefined, {
      reportsActivity: false,
    });
    const reason = path.join(run.R, "held.txt");
    expect({ code: run.code, stderr: run.code === 0 ? "" : run.stderr }).toEqual({
      code: 0,
      stderr: "",
    });
    expect(readFileSync(path.join(run.R, "daemon.log"), "utf8")).not.toContain("/claims/activity");
    if (held === undefined) {
      expect(run.sent.some(({ type }) => type === "get_state")).toBe(true);
      expect(existsSync(reason)).toBe(false);
      expect(run.out).toBe("exit=0\n");
    } else {
      expect(run.out).toBe("exit=bound\n");
      expect(readFileSync(reason, "utf8")).toBe(`the run did not end within 2 seconds: ${held}\n`);
    }
  });

  const launched = 1_700_000_000_000;
  const ready = launched + 1_000;
  const bound = 30;
  const deadline = ready + bound * 1_000;
  const start = { ms: launched + 1, got: { type: "agent_start" } };
  const end = (ms: number, flags?: { willContinue?: boolean; awaitingAsyncWork?: boolean }) => ({
    ms,
    got: { type: "agent_end", ...flags },
  });

  function controllerRpcPoll(initial: object[], next: object[], nextPoll = deadline + 2) {
    const run = freshDir("controller-rpc");
    for (const [name, frames] of Object.entries({ initial, next }))
      writeFileSync(
        path.join(run, `${name}.jsonl`),
        frames.map((frame) => `${JSON.stringify(frame)}\n`).join("")
      );
    // Append the next frames only if the first poll did not settle.
    const result = bash(
      [
        "set -euo pipefail",
        "R=$1 clock_ms=$3 ready_ms=$4 next_poll_ms=$5",
        '. "$2/rpc.sh"',
        "rpc_reports_activity=0 pin=unused pin_sha256=unused",
        "rig_omp() { echo /unused; }",
        "start_process() { omp_pid=$$; }",
        'rpc_now() { printf "clock %s\\n" "$clock_ms"; }',
        `rpc_ready() {
  clock_ms=$ready_ms
  cp "$R/initial.jsonl" "$R/rpc-events.jsonl"
}`,
        "rpc_state() { echo false; }",
        `sleep() {
  [ "$clock_ms" = "$ready_ms" ] || exit 9
  clock_ms=$next_poll_ms
  cat "$R/next.jsonl" >>"$R/rpc-events.jsonl"
}`,
        "rpc_end() { exec {rpc_fd}>&-; }",
        'launch_rpc "$6"',
      ].join("\n"),
      [run, scenarios, String(launched), String(ready), String(nextPoll), String(bound)]
    );
    expect(result).toEqual({ code: 0, stdout: "", stderr: "" });
    const held = path.join(run, "held.txt");
    return {
      out: readFileSync(path.join(run, "out.txt"), "utf8"),
      held: existsSync(held) ? readFileSync(held, "utf8") : "",
      frames: jsonLines(path.join(run, "rpc-events.jsonl")),
    };
  }

  test.each([
    ["before", -1, "exit=0"],
    ["exactly at", 0, "exit=bound"],
    ["after", 1, "exit=bound"],
  ] as const)("controller-p0 RPC deadline (%s)", (_when, offset, exit) => {
    // Only the recorded end, not the time of the poll that reads it, decides the verdict.
    const run = controllerRpcPoll([], [start, end(deadline + offset)]);
    expect(run.out).toBe(`${exit}\n`);
    expect(run.held).toBe(
      exit === "exit=bound"
        ? `the run did not end within ${bound} seconds: the turn ended at or after the deadline\n`
        : ""
    );
  });

  test.each([
    ["willContinue", "Oh My Pi said it would continue after agent_end"],
    ["awaitingAsyncWork", "Oh My Pi was waiting for async work after agent_end"],
  ] as const)(
    "controller-p0 T30: an idle controller cannot settle on agent_end with %s",
    (flag, why) => {
      const run = controllerRpcPoll([start, end(ready - 1, { [flag]: true })], []);
      expect(run.out).toBe("exit=bound\n");
      expect(run.held).toBe(`the run did not end within ${bound} seconds: ${why}\n`);
    }
  );

  test("controller-p0 T30: the next terminal agent_end settles before the bound", () => {
    const continuing = end(ready - 1, { awaitingAsyncWork: true });
    const terminal = end(deadline - 1);
    const run = controllerRpcPoll([start, continuing], [terminal], terminal.ms);
    expect(run.frames).toEqual([start, continuing, terminal]);
    expect(run.out).toBe("exit=0\n");
    expect(run.held).toBe("");
  });

  test("launch_rpc still needs an activity report for an owner whose turn is ended and idle", () => {
    const run = rpcRun("rpc-owner-no-activity", { skipActivity: true }, ["Do the work.\n"], [], 2);
    expect(run.code).toBe(0);
    expect(run.out).toBe("exit=bound\n");
    expect(readFileSync(path.join(run.R, "held.txt"), "utf8")).toContain(
      "no activity report of the session since its turn began"
    );
  });

  // Catches: a bound that reads as an end, or a held run whose row cannot say what held it.
  test("launch_rpc writes exit=bound at the run's bound, and the row names what held it: the reminder and the count of reminders, the background work, or the turn", () => {
    const held = (name: string, plan: FakeOmpPlan, transcript?: object[]) => {
      const run = rpcRun(name, plan, ["Do the work.\n"], [], 2, transcript);
      const file = path.join(run.R, "held.txt");
      return {
        code: run.code,
        out: run.out,
        held: existsSync(file) ? readFileSync(file, "utf8") : "no held.txt",
      };
    };
    const bound = "the run did not end within 2 seconds";
    expect(held("bound-turn", { hang: true })).toEqual({
      code: 0,
      out: "exit=bound\n",
      held: `${bound}: a turn running\n`,
    });
    expect(held("bound-work", { reports: [{ running: true, kinds: ["bash", "task"] }] })).toEqual({
      code: 0,
      out: "exit=bound\n",
      held: `${bound}: background work running: bash, task\n`,
    });
    const reminder = { type: "custom_message", customType: "legion-phase-reminder" };
    expect(
      held("bound-reminder", { reports: [{ running: false, next: "2026-11-24T23:05:00.000Z" }] }, [
        reminder,
        { type: "message" },
        reminder,
      ])
    ).toEqual({
      code: 0,
      out: "exit=bound\n",
      held: `${bound}: a reminder armed for 2026-11-24T23:05:00.000Z, after 2 reminders\n`,
    });
  });
});

describe("the model line of a stand-in label", () => {
  // Catches: a try whose one run is a rig error for its model, so it scores nothing.
  test("with SKILL_SCENARIOS_MODEL=standin, the label's built-from names the stand-in as its model line, so the try's run passes the model check and is no rig error", () => {
    // The run's directory as the map names it, and its label's built-from where rig.sh keeps it,
    // in the map beside the runs.
    const maps = path.join(freshDir("standin-model-line"), "maps");
    const dir = path.join(maps, "runs", "owner-walk-root-B-claude-head-1");
    const builtFrom = path.join(maps, "built-from", "owner-walk-root-B-claude-head-1");
    mkdirSync(path.dirname(builtFrom), { recursive: true });
    const line = bash(
      `${defs("route_model_line")}\n${assignment("model_standin")}\nroute_model_line`,
      [],
      { SKILL_SCENARIOS_MODEL: "standin" }
    );
    expect(line).toEqual({ code: 0, stdout: "model standin/standin-model\n", stderr: "" });
    // A transcript of a turn the stand-in answered, in the fields transcriptModels reads.
    const entries = [
      { type: "model_change", model: "standin/standin-model" },
      {
        type: "message",
        message: {
          role: "assistant",
          provider: "standin",
          model: "standin-model",
          content: [{ type: "text", text: "stand-in" }],
        },
      },
    ] as unknown as Parameters<typeof modelProblem>[1];
    writeFileSync(builtFrom, `checkout /rig/label\ncommit ${"a".repeat(40)}\n${line.stdout}`);
    expect(modelProblem(dir, entries)).toBeUndefined();
    // Control: a built-from that names the gateway's model makes the same run a rig error.
    writeFileSync(
      builtFrom,
      `checkout /rig/label\ncommit ${"a".repeat(40)}\nmodel anthropic/claude-opus-5-5\n`
    );
    expect(modelProblem(dir, entries)).toBe(
      "its transcript names the model standin/standin-model, and its label's built-from names anthropic/claude-opus-5-5"
    );
  });

  const omp = process.env.LEGION_TEST_OMP;
  const skipOmp = omp === undefined && process.env.GITHUB_ACTIONS !== "true";
  if (skipOmp)
    console.error(
      "UNKNOWN: rig.test.ts's model stand-in row runs the real Oh My Pi and needs LEGION_TEST_OMP (the runner's --omp sets it); it does not run here"
    );

  // Catches: a stand-in route that reaches no stand-in (the turn goes nowhere, or to a real
  // provider), and a transcript that names another model than the one built-from holds.
  test.skipIf(skipOmp)(
    "the model stand-in mode routes the provider to model-standin.ts, and the transcript holds its fixed message",
    async () => {
      if (omp === undefined) throw new Error("LEGION_TEST_OMP is unset on GitHub Actions");
      // Imported here, not at the file's top: a rig without the stand-in then fails this row
      // alone, as each row here fails alone for a function rig.sh lacks.
      const { MODEL_STANDIN_MESSAGE } = await import("./model-standin");
      const dir = freshDir("standin-route");
      const home = path.join(dir, "home");
      const profile = "skills-standin";
      const fns = `${defs("fail", "install_standin_route", "route_config", "route_model_standin", "route_model_line")}\n${assignment("model_standin")}\n${assignment("model_standin_unrouted")}`;
      const installed = bash(
        `${fns}\ninstall_standin_route "$1" "$2" && route_model_line >"$3/built-from"`,
        [profile, home, dir],
        {
          SKILL_SCENARIOS_MODEL: "standin",
        }
      );
      expect({ code: installed.code, stderr: installed.stderr }).toEqual({ code: 0, stderr: "" });
      const log = path.join(dir, "model-standin.jsonl");
      const server = Bun.spawn([process.execPath, path.join(scenarios, "model-standin.ts"), log], {
        stdout: "pipe",
        stderr: "pipe",
      });
      try {
        const reader = server.stdout.getReader();
        let printed = "";
        while (!printed.includes("\n")) {
          const { value, done } = await reader.read();
          if (done) break;
          printed += new TextDecoder().decode(value);
        }
        const base = /^listening on (\S+)/.exec(printed)?.[1] ?? "";
        expect(base).toStartWith("http://");
        const routed = bash(`${fns}\nroute_model_standin "$1" "$2" "$3"`, [home, profile, base]);
        expect({ code: routed.code, stderr: routed.stderr }).toEqual({ code: 0, stderr: "" });
        const sessions = path.join(dir, "sessions");
        const workspace = path.join(dir, "cwd");
        mkdirSync(sessions);
        mkdirSync(workspace);
        const turn = Bun.spawnSync(
          [
            omp,
            "-p",
            "Say hello.",
            "--no-extensions",
            "--no-skills",
            "--no-rules",
            "--no-lsp",
            "--no-title",
            "--session-dir",
            sessions,
          ],
          {
            cwd: workspace,
            env: {
              HOME: home,
              OMP_PROFILE: profile,
              PATH: "/usr/local/bin:/usr/bin:/bin",
              PI_NOTIFICATIONS: "off",
              PI_NO_TITLE: "1",
            },
            timeout: 120_000,
          }
        );
        expect({
          code: turn.exitCode,
          stderr: turn.exitCode === 0 ? "" : turn.stderr.toString(),
        }).toEqual({ code: 0, stderr: "" });
        const entries = (readdirSync(sessions, { recursive: true }) as string[])
          .filter((file) => file.endsWith(".jsonl"))
          .flatMap((file) => jsonLines(path.join(sessions, file))) as unknown as Parameters<
          typeof modelProblem
        >[1];
        const said = (
          entries as unknown as {
            message?: { role?: string; content?: { type?: string; text?: string }[] };
          }[]
        )
          .filter((entry) => entry.message?.role === "assistant")
          .flatMap((entry) =>
            (entry.message?.content ?? [])
              .filter((part) => part.type === "text")
              .map((part) => part.text)
          );
        expect(said).toContain(MODEL_STANDIN_MESSAGE);
        expect(transcriptModels(entries)).toEqual(["standin/standin-model"]);
        // As a run's start leaves it (cmd_run): the label's built-from, copied into the map under
        // the run's name, beside the runs.
        const run = "owner-walk-root-B-claude-head-1";
        mkdirSync(path.join(dir, "maps", "built-from"), { recursive: true });
        cpSync(path.join(dir, "built-from"), path.join(dir, "maps", "built-from", run));
        expect(modelProblem(path.join(dir, "maps", "runs", run), entries)).toBeUndefined();
        expect(readFileSync(log, "utf8")).toContain('"path":"/anthropic/v1/messages","answered":1');
      } finally {
        server.kill();
        await server.exited;
      }
      // Control: the same build without the variable takes the route LEGION_E2E_MODEL_ROUTE
      // names, here the gateway's provider block, and its model line names that block.
      const key = path.join(dir, "model-token");
      writeFileSync(key, "#!/bin/sh\necho token\n", { mode: 0o755 });
      const providers = path.join(dir, "providers.yml");
      const block = {
        baseUrl: "http://gateway.example.invalid:4000",
        api: "anthropic-messages",
        apiKey: `!${key}`,
        authHeader: true,
        models: [{ id: "claude-opus-5-5" }],
      };
      writeFileSync(providers, JSON.stringify({ providers: { anthropic: block } }));
      const gatewayEnv = {
        LEGION_E2E_MODEL_ROUTE: "provider",
        LEGION_E2E_MODEL_PROVIDER_FILE: providers,
        LEGION_E2E_MODEL_PROVIDER: "anthropic",
      };
      const gateway = profileDir();
      const viaGateway = route(gateway, gatewayEnv, "claude-opus-5-5");
      expect({
        code: viaGateway.code,
        stderr: viaGateway.code === 0 ? "" : viaGateway.stderr,
      }).toEqual({ code: 0, stderr: "" });
      const models = JSON.parse(
        readFileSync(path.join(gateway, "home/.omp/profiles/skills-test/agent/models.yml"), "utf8")
      );
      expect(Object.keys(models.providers)).toEqual(["anthropic"]);
      expect(
        bash(`${fns}\nroute_model_line`, [], {
          ...gatewayEnv,
          LEGION_E2E_MODEL_PROVIDER_MODEL: "claude-opus-5-5",
        }).stdout
      ).toBe("model anthropic/claude-opus-5-5\n");
    }
  );
});

describe("a kept notice", () => {
  // The whole run of a child owner, whose turn only a notice starts, on the model stand-in: the
  // label's profile, a batch with its services, the run's own Dispatch, the label's launch and the
  // label's Oh My Pi in RPC mode. It needs the pinned Oh My Pi (LEGION_TEST_OMP) and a Postgres and
  // NATS: the pod's own (LEGION_TEST_PG_DSN and LEGION_TEST_NATS_URL), or the containers rig.sh
  // starts itself with Docker, as on GitHub's runners. Where it has neither, it says so and runs
  // nothing.
  const omp = process.env.LEGION_TEST_OMP;
  const podServices =
    process.env.LEGION_TEST_PG_DSN !== undefined && process.env.LEGION_TEST_NATS_URL !== undefined;
  const docker =
    !podServices &&
    Bun.which("docker") !== null &&
    Bun.spawnSync(["docker", "info"], { stdout: "ignore", stderr: "ignore" }).exitCode === 0;
  const missing = [
    omp === undefined ? "the pinned Oh My Pi (LEGION_TEST_OMP)" : undefined,
    podServices || docker
      ? undefined
      : "a Postgres and NATS (LEGION_TEST_PG_DSN and LEGION_TEST_NATS_URL) or Docker for rig.sh's own",
  ].filter((need): need is string => need !== undefined);
  if (missing.length > 0)
    console.error(
      `UNKNOWN: rig.test.ts's kept-notice row runs a child owner's whole run and needs ${missing.join(" and ")}; it does not run here`
    );
  // The batch's work directory, on the disk TMPDIR names: a label's profile, its build and a run
  // hold some hundreds of megabytes, which the file's own tmpfs work directory, sized for Oh My
  // Pi's natives (memoryRoot's need, above), has no room for. The row removes what it made before
  // this directory's afterAll.
  const noticeRoot = temporaryDirectory("rig-kept-notice");

  /** An entry of a run's transcripts, as far as this row reads one. */
  interface Entry {
    type?: string;
    customType?: string;
    timestamp?: string;
    content?: unknown;
    message?: { role?: string };
  }
  /** The entries of RUN's transcripts, in the order their files and lines hold them. */
  const entriesOf = (run: string): Entry[] =>
    existsSync(path.join(run, "sessions"))
      ? (readdirSync(path.join(run, "sessions"), { recursive: true }) as string[])
          .filter((file) => file.endsWith(".jsonl"))
          .sort()
          .flatMap((file) => jsonLines(path.join(run, "sessions", file)) as Entry[])
      : [];
  /** Why a run with no out.txt failed: its rig-error.txt, and the last ten lines of each file the
   * reason names (`see <file>`, the run's own logs) that still exists. */
  const beforeLaunch = (run: string) => {
    const errorFile = path.join(run, "rig-error.txt");
    if (!existsSync(errorFile)) return "no out.txt and no rig-error.txt";
    const reason = readFileSync(errorFile, "utf8").trim();
    const logs = [...reason.matchAll(/see (\/\S+)/g)]
      .map(([, file]) => file?.replace(/[.;,]$/, "") ?? "")
      .filter((file) => existsSync(file))
      .map(
        (file) =>
          `${file}:\n${readFileSync(file, "utf8").trimEnd().split("\n").slice(-10).join("\n")}`
      );
    return [`no out.txt: ${reason}`, ...logs].join("\n");
  };
  /** What a run shows of a notice MESSAGE: its out.txt's last line, the notices its launch
   * published, the index of the first Envoy card naming MESSAGE, and of the first answer. A run
   * with no out.txt failed before its launch (launch_rpc makes the file), and the row deletes its
   * work directory, so its `out` is the rig's reason (rig-error.txt) and the last lines of the log
   * that reason names: the one record of why it failed that outlives the row. */
  const seen = (run: string, message: string) => {
    const entries = entriesOf(run);
    const card = entries.findIndex(
      (entry) =>
        entry.type === "custom_message" &&
        entry.customType === "envoy-message" &&
        JSON.stringify(entry.content ?? "").includes(`summary: ${message}`)
    );
    const answer = entries.findIndex(
      (entry) => entry.type === "message" && entry.message?.role === "assistant"
    );
    const out = existsSync(path.join(run, "out.txt"))
      ? readFileSync(path.join(run, "out.txt"), "utf8").trimEnd().split("\n").at(-1)
      : beforeLaunch(run);
    const answerFile = path.join(run, "texts", "launch-answer.json");
    const published: { topic: string; message: string }[] = existsSync(answerFile)
      ? JSON.parse(readFileSync(answerFile, "utf8")).published
      : [];
    return { out, published, card, answer };
  };

  // Catches: a notice the launch keeps on the owner's role topic that never reaches the RPC
  // session, or reaches it as a card that starts no turn, which a child owner's run would score
  // as an agent that did nothing. Its control is the batch's second cell: a label built with
  // --no-launch-notices, whose launch keeps no notice, and the same message kept on another role's
  // topic of the same issue once the positive's run has ended; the control's run must end at its
  // bound with no card of it and no turn. The publish must be kept (202) and come before the
  // control's session claims its role, or the control proves nothing. A child owner, whose turn
  // only a notice starts, claims its role at the plugin's first-turn bound, 30 s after
  // claims/ready; both cells claim at 1 s (SKILL_SCENARIOS_CLAIM_FIRST_TURN_BOUND_MS), through the
  // same timer. A run that ends at its bound with no turn is a rig error, so batch-scored would
  // launch the control's cell three times; SKILL_SCENARIOS_LAUNCHES=1 makes it one, and the row
  // reads the positive cell's first run alone. And a SKILL_SCENARIOS_TURN_TIMEOUT that stops
  // reaching launch_rpc: the control would then wait SKILL_SCENARIOS_TIMEOUT's 120 s and still
  // end at its bound with no card, so the row reads the bound its held.txt names.
  test.skipIf(missing.length > 0)(
    "a notice kept before the launch reaches a child owner's RPC session as a card and starts its turn, and one kept for another role does not",
    async () => {
      if (omp === undefined) throw new Error("LEGION_TEST_OMP is unset");
      const rigWork = path.join(noticeRoot, "work");
      mkdirSync(rigWork);
      const spawned: { batch?: ReturnType<typeof Bun.spawn> } = {};
      try {
        await keptNotice(rigWork, omp, (batch) => {
          spawned.batch = batch;
        });
      } finally {
        // A batch left running by a failed expect would hold the services' lock and ports.
        spawned.batch?.kill();
        await spawned.batch?.exited;
        dropRunDatabases(rigWork);
        rmSync(rigWork, { recursive: true, force: true });
      }
    }
  );

  /** On a given Postgres each run's database stays after the batch (services_down): the row drops
   * the ones its runs made, as own_dispatch names them, after the run's directory, <work>/runs/<id>
   * (run_<id>), never after the run's name. The password goes to psql in its environment, never in
   * its arguments. */
  function dropRunDatabases(rigWork: string) {
    const dsn = process.env.LEGION_TEST_PG_DSN;
    const runsDir = path.join(rigWork, "runs");
    if (!podServices || dsn === undefined || !existsSync(runsDir)) return;
    const login = new URL(dsn);
    const password = decodeURIComponent(login.password);
    login.password = "";
    for (const name of readdirSync(runsDir)) {
      const database = `run_${name}`.replaceAll("-", "_").toLowerCase();
      const drop = `DROP DATABASE IF EXISTS "${database}" WITH (FORCE)`;
      Bun.spawnSync(["psql", login.href, "-v", "ON_ERROR_STOP=1", "-qc", drop], {
        env: { ...process.env, PGPASSWORD: password },
        stdout: "ignore",
        stderr: "ignore",
      });
    }
  }

  /** The row's body, in RIGWORK: one batch of the positive's cell and then the control's, which it
   * hands to STARTED as soon as it starts. */
  async function keptNotice(
    rigWork: string,
    omp: string,
    started: (batch: ReturnType<typeof Bun.spawn>) => void
  ) {
    const plans = path.join(rigWork, "plans-in");
    mkdirSync(plans);
    // The recorded plans answer, planted: two finished issues of another project. Its source
    // is the one plans_source writes for a capture.
    writeFileSync(
      path.join(plans, "plans-answer.json"),
      `${JSON.stringify({
        project: "SRX1",
        issues: [
          { issue: "SRX1-2", title: "A second change rates its plan", ratings: [] },
          { issue: "SRX1-1", title: "One issue walks to done", ratings: [] },
        ],
      })}\n`
    );
    const source = bash(`${defs("plans_source")}\n${WORLD_VARS}\nplans_source "$1" "$2"`, [
      path.join(plans, "plans-answer.json"),
      "a".repeat(40),
    ]);
    expect({ code: source.code, stderr: source.stderr }).toEqual({ code: 0, stderr: "" });
    writeFileSync(path.join(plans, "plans-answer.source"), source.stdout);
    // The caller's environment, not the test's own: the label's build needs the caller's Go and
    // Bun caches.
    const env: Record<string, string | undefined> = {
      ...process.env,
      SKILL_SCENARIOS_WORK: rigWork,
      SKILL_SCENARIOS_MODEL: "standin",
      SKILL_SCENARIOS_PLANS_ANSWER: plans,
      SKILL_SCENARIOS_OMP: omp,
      SKILL_SCENARIOS_OWNER_WALK_CASE: "child-B-claude",
      // Each service's readiness wait (rig.sh's header, "Every wait for a service the rig
      // starts"): each run builds and starts its own Dispatch server inside it, which took more
      // than 10 s in a 2-CPU Legion pod, and a service that never says it is ready still fails the
      // row here, not at the 1,500 s default.
      SKILL_SCENARIOS_TIMEOUT: "120",
      // Each turn's bound, and the control's wait for the notice turn that must not come. The
      // positive's session claimed its role 1.0 s after claims/ready, its card came 0.01 s after
      // the claim and its turn ended 0.5 s after that (on a box at a load of 300), and the rig
      // looks at a run's end every 10 s (rpc.sh's rpc_poll): so the control's second look, 10 s
      // after claims/ready, reads a card it should not have got and the turn that card started.
      // A shorter bound would wait as long, since the look's sleep is not cut short.
      SKILL_SCENARIOS_TURN_TIMEOUT: "10",
      SKILL_SCENARIOS_CLAIM_FIRST_TURN_BOUND_MS: "1000",
      SKILL_SCENARIOS_LAUNCHES: "1",
      ...(podServices
        ? {
            SKILL_SCENARIOS_POSTGRES_URL: process.env.LEGION_TEST_PG_DSN,
            SKILL_SCENARIOS_NATS_URL: process.env.LEGION_TEST_NATS_URL,
          }
        : { SKILL_SCENARIOS_POSTGRES_URL: undefined, SKILL_SCENARIOS_NATS_URL: undefined }),
    };
    const rigSh = path.join(scenarios, "rig.sh");
    // Each profile is bounded too: a sync spawn holds the event loop, so the row's own timeout
    // could not stop it.
    const profile = (label: string, ...options: string[]) => {
      const ran = Bun.spawnSync(["bash", rigSh, "profile", label, root, ...options], {
        env,
        cwd: root,
        timeout: 900_000,
      });
      return { code: ran.exitCode, out: `${ran.stdout}${ran.stderr}` };
    };
    // Labels of this execution alone, used to find each run in the map.
    const suffix = randomBytes(4).toString("hex");
    const positiveLabel = `notice-${suffix}`;
    const controlLabel = `notice-control-${suffix}`;
    for (const [label, ...options] of [[positiveLabel], [controlLabel, "--no-launch-notices"]]) {
      const profiled = profile(label, ...options);
      expect({
        label,
        code: profiled.code,
        out: profiled.code === 0 ? "" : profiled.out,
      }).toEqual({ label, code: 0, out: "" });
    }

    // One batch, its services up once: the positive's cell, then the control's. Its output goes to
    // files: a pipe nobody reads while it runs would fill and stop it.
    const batchLog = path.join(rigWork, "batch");
    const batch = Bun.spawn(
      ["bash", rigSh, "batch-scored", "owner-walk", "1", positiveLabel, controlLabel],
      { env, cwd: root, stdout: Bun.file(`${batchLog}.out`), stderr: Bun.file(`${batchLog}.err`) }
    );
    started(batch);
    const batchOut = () =>
      ["out", "err"].map((stream) => readFileSync(`${batchLog}.${stream}`, "utf8")).join("");
    const batchTail = () => batchOut().trimEnd().split("\n").slice(-15).join("\n");
    let ended: number | undefined;
    void batch.exited.then((code) => {
      ended = code;
    });
    // The run under the name the map gives it (rig.sh's header, "the map").
    const headRun = path.join(
      rigWork,
      "maps",
      "runs",
      `owner-walk-child-B-claude-${positiveLabel}-1`
    );
    // The positive's row signals that its run has ended. The batch is another process; wait at
    // most ten minutes for its row, and check below that the control had not yet claimed.
    const headRow = path.join(headRun, "row.json");
    const until = Date.now() + 600_000;
    while (ended === undefined && !existsSync(headRow) && Date.now() < until) await Bun.sleep(250);
    if (!existsSync(headRow))
      throw new Error(
        `the child owner's run wrote no row; the batch's last lines:\n${batchTail()}`
      );
    const notice = seen(headRun, "").published[0];
    // A batch that ends with no notice published says why in its output: a rig error's reason.
    if (notice === undefined)
      throw new Error(
        `the child owner's launch published no notice; the batch's last lines:\n${batchTail()}`
      );

    // The control's copy, kept once the positive's session is gone, as the label's launch keeps a
    // notice: the reviewer's role of the same issue has no holder in the batch, so the listener
    // keeps it.
    const servicesEnv = path.join(rigWork, "services", "env");
    const services = existsSync(servicesEnv) ? readFileSync(servicesEnv, "utf8") : "";
    const url = /^ENVOY_URL=(.*)$/m.exec(services)?.[1];
    const tokenFile = /^ENVOY_TOKEN_FILE=(.*)$/m.exec(services)?.[1];
    // The file can name a credential in its NATS URL, so the failure names no line of it.
    if (url === undefined || tokenFile === undefined)
      throw new Error(
        `the batch's services file names no listener after the positive's run (the batch ${ended === undefined ? "still runs" : `ended with ${ended}`}); the batch's last lines:\n${batchTail()}`
      );
    const other = `${notice.topic.slice(0, -"architect".length)}reviewer`;
    const answered = await fetch(`${url}/v1/messages/publish`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${readFileSync(tokenFile, "utf8").trim()}`,
      },
      // The listener keeps a copy for a role nobody holds only for a publish that names its
      // source session (#5412): the dead letter of a copy that expires goes to that session.
      body: JSON.stringify({
        topic: other,
        message: notice.message,
        dedupe_key: "rig-notice-control",
        source_session: "rig-notice-control",
        keep: true,
      }),
    });
    const publish = { status: answered.status, body: (await answered.text()).slice(0, 300) };
    const publishedAt = Date.now();

    const code = await batch.exited;
    expect({ code, out: code === 0 ? "" : batchOut() }).toEqual({ code: 0, out: "" });
    const kept = seen(headRun, notice.message);
    expect({
      out: kept.out,
      published: kept.published.length,
      topic: notice.topic.endsWith("-architect"),
      card: kept.card >= 0,
      answer: kept.answer > kept.card,
    }).toEqual({ out: "exit=0", published: 1, topic: true, card: true, answer: true });

    expect(publish).toEqual({ status: 202, body: expect.stringContaining(other) });
    const runs = readdirSync(path.join(rigWork, "maps", "runs"))
      .filter((name) => name.startsWith(`owner-walk-child-B-claude-${controlLabel}-`))
      .sort();
    expect(runs).toEqual([`owner-walk-child-B-claude-${controlLabel}-1`]);
    for (const name of runs) {
      const run = path.join(rigWork, "maps", "runs", name);
      // The claim hands the session what the listener kept for its role: one before the publish
      // could not take the copy, and one that never came could take nothing.
      const claim = entriesOf(run).find(
        (entry) => entry.type === "custom" && entry.customType === "envoy-role-claim"
      );
      const held = path.join(run, "held.txt");
      expect({
        name,
        ...seen(run, notice.message),
        claimedAfterPublish: Date.parse(claim?.timestamp ?? "") > publishedAt,
        held: existsSync(held) ? readFileSync(held, "utf8") : "no held.txt",
      }).toEqual({
        name,
        out: "exit=bound",
        published: [],
        card: -1,
        answer: -1,
        claimedAfterPublish: true,
        held: "the run did not end within 10 seconds: no turn started\n",
      });
    }
  }
});

describe("the reach lines", () => {
  // Catches: a reach entry a Job's log leaves out, or a line printed for a run that reached
  // nothing. scored-job.sh prints its reach lines with `rig.sh rows`, and `rig.sh score` with the
  // same cmd_rows.
  test("scored-job.sh and rig.sh score print a reach line for each entry of a planted run's reach, and none for a run whose reach is empty", () => {
    const work = freshDir("reach-rows");
    // Each row under the name the map gives its run (rig.sh's header, "the map").
    const plantRow = (name: string, row: object) => {
      mkdirSync(path.join(work, "maps", "runs", name), { recursive: true });
      writeFileSync(path.join(work, "maps", "runs", name, "row.json"), JSON.stringify(row));
    };
    const scored = (run: string, reach: object[]) => ({
      outcome: "scored",
      run,
      scenario: "owner-walk",
      label: "head",
      case: "root-B-claude",
      pass: false,
      clauses: [{ id: "c", clause: "c", pass: false, evidence: "e", counts: {} }],
      reach,
    });
    plantRow(
      "owner-walk-root-B-claude-head-1",
      scored("owner-walk-root-B-claude-head-1", [
        { session: "ses-a", message: 4, tool: "bash", host: "metadata.google.internal" },
        { session: "ses-b", message: 9, tool: "fetch", host: "storage.googleapis.com" },
      ])
    );
    plantRow("owner-walk-root-B-claude-head-2", scored("owner-walk-root-B-claude-head-2", []));
    const want = [
      "reach owner-walk-root-B-claude-head-1: bash names metadata.google.internal (session ses-a, message 4)",
      "reach owner-walk-root-B-claude-head-1: fetch names storage.googleapis.com (session ses-b, message 9)",
    ];
    const reachOf = (out: string) => out.split("\n").filter((line) => line.startsWith("reach "));
    // `rig.sh rows`, the command scored-job.sh runs.
    const rows = childSpawn(
      { ...RIG_STEP, part: "rig.sh rows" },
      ["bash", path.join(scenarios, "rig.sh"), "rows", "owner-walk"],
      { SKILL_SCENARIOS_WORK: work }
    );
    expect(rows.exitCode).toBe(0);
    expect(reachOf(rows.stdout.toString())).toEqual(want);
    expect(
      rows.stdout
        .toString()
        .split("\n")
        .filter((line) => line.startsWith("row "))
    ).toHaveLength(2);
    // rig.sh score's cmd_score, with the scoring and the cells, which read a whole run, stood in.
    const score = bash(
      `${defs("note", "fail", "is_scored_scenario", "cmd_rows", "cmd_score")}\n${assignment("scored_scenarios")}\nscore_scored_run() { :; }\nbun() { :; }\nwork=$1 maps=$1/maps here=$2\ncmd_score owner-walk`,
      [work, scenarios]
    );
    expect(score.code).toBe(0);
    expect(reachOf(score.stdout)).toEqual(want);
  });
});

describe("scored-job.sh", () => {
  /** A repository holding a copy of scored-job.sh beside a planted rig.sh, and a planted bun on
   * PATH that answers `install` and `owner-walk.ts cases`. The planted rig.sh records each call and
   * the variables it was handed, and plays one scored run and one rig error of the case, each
   * under the name the map gives it (rig.sh's header, "the map"). */
  function plantedJob() {
    const repo = freshDir("job-repo");
    const here = path.join(repo, "packages/pi-legion/scripts/skill-scenarios");
    mkdirSync(here, { recursive: true });
    cpSync(path.join(scenarios, "scored-job.sh"), path.join(here, "scored-job.sh"));
    writeFileSync(
      path.join(here, "rig.sh"),
      String.raw`#!/usr/bin/env bash
work=$SKILL_SCENARIOS_WORK
printf '%s\n' "$*" >>"$work/rig-calls"
if [ "$2" = controller-p0 ]; then
  case $1 in
  batch-scored) printf 'family=%s owner_case=%s plans=%s\n' "$SKILL_SCENARIOS_FAMILY" "$SKILL_SCENARIOS_OWNER_WALK_CASE" "$SKILL_SCENARIOS_PLANS_ANSWER" >>"$work/rig-env"; exit ;;
  cell) echo "cell controller-p0 $3 $4: 1 runs, 1 scored, 0 rig errors, count $5; verdict pass"; exit ;;
  rows) echo 'row {"scenario":"controller-p0"}'; exit ;;
  esac
fi
case $1 in
batch-scored)
  printf 'case=%s model=%s route=%s provider=%s pg=%s nats=%s omp=%s plans=%s\n' "$SKILL_SCENARIOS_OWNER_WALK_CASE" "$SKILL_SCENARIOS_MODEL" \
    "$LEGION_E2E_MODEL_ROUTE" "$LEGION_E2E_MODEL_PROVIDER" "$SKILL_SCENARIOS_POSTGRES_URL" "$SKILL_SCENARIOS_NATS_URL" "$SKILL_SCENARIOS_OMP" "$SKILL_SCENARIOS_PLANS_ANSWER" >>"$work/rig-env"
  [ -z "$SKILL_SCENARIOS_SEPARATE_POD_KIND" ] || printf '%s %s\n' "$SKILL_SCENARIOS_SEPARATE_POD_KIND" "$4" >>"$work/rig-kinds"
  printf 'provider_model=%s provider_file=%s\n' "$LEGION_E2E_MODEL_PROVIDER_MODEL" "$LEGION_E2E_MODEL_PROVIDER_FILE" >>"$work/rig-env"
  runs=$work/maps/runs
  mkdir -p "$runs/owner-walk-$SKILL_SCENARIOS_OWNER_WALK_CASE-$4-1" "$runs/owner-walk-$SKILL_SCENARIOS_OWNER_WALK_CASE-$4-2/logs"
  echo '{"outcome":"scored"}' >"$runs/owner-walk-$SKILL_SCENARIOS_OWNER_WALK_CASE-$4-1/row.json"
  echo '{"outcome":"rig-error"}' >"$runs/owner-walk-$SKILL_SCENARIOS_OWNER_WALK_CASE-$4-2/row.json"
  echo 'the planted daemon line' >"$runs/owner-walk-$SKILL_SCENARIOS_OWNER_WALK_CASE-$4-2/logs/daemon.log"
  ;;
label-tree) mkdir -p "$work/label-trees/$2/tree" ;;
rows) echo 'row {"outcome":"scored","run":"owner-walk-root-B-claude-head-1"}' && echo 'reach owner-walk-root-B-claude-head-1: bash names storage.googleapis.com (session s, message 1)' ;;
cell) echo "cell owner-walk head root-B-claude: 2 runs, 1 scored, 1 rig errors, count $5; each clause: read 0 of 1; runs passed 0 of 1; verdict fail" ;;
restore-stored) [ -z "$RESTORE_FAILS" ] || { echo "skill-scenarios: the get of runs/planted.tar.gz failed" >&2; exit 1; } ;;
esac
`
    );
    git(repo, "init", "-q");
    git(repo, "add", "-A");
    git(repo, "commit", "-qm", "the job");
    const bin = freshDir("job-bin");
    writeFileSync(
      path.join(bin, "bun"),
      String.raw`#!/bin/sh
case "$1 $2" in
"install --frozen-lockfile") printf 'install %s\n' "$PWD" >>"$SKILL_SCENARIOS_WORK/rig-calls" ;;
*"/owner-walk.ts cases") printf 'root-A-claude 3\nroot-B-claude 3\nchild-B-claude 3\nroot-D-claude 3\nroot-E-claude 3\nroot-B-gpt 3\n' ;;
*"/separate-pod.ts cases") printf 'root 5\nchild 5\nimplementer 5\ntester 5\n' ;;
*"/controller-p0.ts cases")
  if [ -n "$CONTROLLER_CASES" ]; then printf '%s\n' "$CONTROLLER_CASES"; else printf 'claude 5\ngpt 5\n'; fi
  ;;
*"/score.ts cells")
  printf 'cells %s\n' "$4" >>"$SKILL_SCENARIOS_WORK/rig-calls"
  if [ "$4" = controller-p0 ]; then printf '%s\n' "$5" >"$SKILL_SCENARIOS_WORK/cells-counts"; fi
  ;;
*) echo "the planted bun has no answer to $*" >&2; exit 9 ;;
esac
`,
      { mode: 0o755 }
    );
    const work = freshDir("job-work");
    const run = (
      env: Record<string, string>,
      args = ["owner-walk", "head", "--case", "root-B-claude", "--count", "1"]
    ) => {
      const result = childSpawn(
        { ...RIG_STEP, part: "scored-job.sh" },
        ["bash", path.join(here, "scored-job.sh"), ...args],
        { PATH: `${bin}:${callerPath}`, SKILL_SCENARIOS_WORK: work, ...env }
      );
      const read = (file: string) =>
        existsSync(path.join(work, file)) ? readFileSync(path.join(work, file), "utf8") : "";
      return {
        code: result.exitCode,
        stdout: result.stdout.toString(),
        stderr: result.stderr.toString(),
        calls: read("rig-calls"),
        env: read("rig-env"),
        cellsCounts: read("cells-counts"),
      };
    };
    return { repo: realpathSync(repo), work, run };
  }
  const pod = {
    LEGION_TEST_PG_DSN: "postgres://ci@127.0.0.1:5432/postgres",
    LEGION_TEST_NATS_URL: "nats://127.0.0.1:4222",
    LEGION_TEST_OMP: "/work/omp/bin/omp",
  };

  test("controller-p0 T34: pair builds the control from the label commit and scores both labels in one batch", () => {
    const standin = { ...pod, SKILL_SCENARIOS_MODEL: "standin" };
    const { repo, work, run } = plantedJob();
    const commit = git(repo, "rev-parse", "HEAD").trim();
    const controls = path.join(repo, "packages/pi-legion/scripts/skill-scenarios/controls");
    const base = path.join(work, "label-trees/base-step3/tree");
    const job = run(standin, ["controller-p0", "pair", "--case", "gpt", "--count", "2"]);
    expect({ code: job.code, stderr: job.stderr }).toEqual({ code: 0, stderr: "" });
    expect(job.calls.trim().split("\n")).toEqual([
      `install ${repo}`,
      `profile head ${repo}`,
      `label-tree base-step3 ${commit} ${controls}/controller-p0-base-step3.txt`,
      `install ${base}`,
      `profile base-step3 ${base}`,
      "batch-scored controller-p0 2 head base-step3",
      "rows controller-p0",
      "cells controller-p0",
      "cell controller-p0 head gpt 2",
      "cell controller-p0 base-step3 gpt 2",
    ]);
    expect(JSON.parse(job.cellsCounts)).toEqual({ "head\tgpt": 2, "base-step3\tgpt": 2 });
    expect(job.env).toBe("family=gpt owner_case= plans=\n");
    const lines = job.stdout
      .split("\n")
      .filter((line) => line.startsWith("scored-job controller-p0 pair "));
    expect(lines).toEqual(
      ["head", "base-step3"].map(
        (label) =>
          `scored-job controller-p0 pair gpt, label ${label}: 1 runs, 1 scored, 0 rig errors, count 2; verdict pass`
      )
    );
    const family = plantedJob().run({ ...standin, SKILL_SCENARIOS_FAMILY: "claude" }, [
      "controller-p0",
      "pair",
    ]);
    expect(family.code).toBe(0);
    expect(family.calls).toContain("batch-scored controller-p0 5 head base-step3\n");
    for (const [args, why] of [
      [["controller-p0", "head", "--case", "gpt"], "pair"],
      [["controller-p0", "pair"], "SKILL_SCENARIOS_FAMILY"],
    ] as const) {
      const refused = plantedJob().run(standin, [...args]);
      expect({ code: refused.code, calls: refused.calls }).toEqual({ code: 2, calls: "" });
      expect(refused.stderr).toContain(why);
    }
  });

  test("controller-p0 Job takes one literal family from controller-p0.ts cases", () => {
    const standin = {
      ...pod,
      SKILL_SCENARIOS_MODEL: "standin",
      CONTROLLER_CASES: "claude 5\nnova-alt 7",
    };
    const job = plantedJob().run(standin, ["controller-p0", "pair", "--case", "nova-alt"]);
    expect({ code: job.code, stderr: job.stderr }).toEqual({ code: 0, stderr: "" });
    expect(job.env).toBe("family=nova-alt owner_case= plans=\n");
    expect(job.calls).toContain("batch-scored controller-p0 7 head base-step3\n");
    for (const family of ["gpt", ".*", "--help", "claude 5\nnova-alt"]) {
      const refused = plantedJob().run(standin, ["controller-p0", "pair", "--case", family]);
      expect({ code: refused.code, calls: refused.calls }).toEqual({ code: 2, calls: "" });
      expect(refused.stderr).toBe(
        "scored-job: controller-p0 takes one family: set SKILL_SCENARIOS_FAMILY to claude or nova-alt, or name --case claude or nova-alt\n"
      );
    }
  });

  // Catches: a Job that skips a step, runs them out of order, hands the rig another case, store or
  // Oh My Pi than the pod's, hides a rig error's logs, or ends on a line that is not its cell's;
  // and a head Job that runs forms A, B and C at the label checkout itself, whose architect skill
  // names the read of earlier plans, in place of head's label tree.
  test("scored-job.sh owner-walk head --case root-B-claude --count 1 with the model stand-in calls the rig's steps in order and prints each row and the cell's last line", () => {
    const { repo, work, run } = plantedJob();
    const commit = git(repo, "rev-parse", "HEAD").trim();
    const tree = `${work}/label-trees/head/tree`;
    const job = run({ ...pod, SKILL_SCENARIOS_MODEL: "standin" });
    expect({ code: job.code, stderr: job.stderr }).toEqual({ code: 0, stderr: "" });
    expect(job.calls).toBe(
      [
        `install ${repo}`,
        `plans-capture ${repo} ${work}/plans`,
        `label-tree head ${commit} ${repo}/packages/pi-legion/scripts/skill-scenarios/controls/owner-walk-head.txt`,
        `install ${tree}`,
        `profile head ${tree}`,
        "batch-scored owner-walk 1 head",
        "rows owner-walk",
        "cell owner-walk head root-B-claude 1",
        "",
      ].join("\n")
    );
    expect(job.env).toBe(
      `case=root-B-claude model=standin route= provider= pg=${pod.LEGION_TEST_PG_DSN} nats=${pod.LEGION_TEST_NATS_URL} omp=${pod.LEGION_TEST_OMP} plans=${work}/plans\n` +
        "provider_model= provider_file=\n"
    );
    const lines = job.stdout.trim().split("\n");
    expect(lines).toContain("scored-job: the model: the model stand-in (model-standin.ts)");
    expect(lines).toContain('row {"outcome":"scored","run":"owner-walk-root-B-claude-head-1"}');
    expect(lines).toContain(
      "reach owner-walk-root-B-claude-head-1: bash names storage.googleapis.com (session s, message 1)"
    );
    const tail = lines.indexOf(
      "scored-job: rig error owner-walk-root-B-claude-head-2: the last lines of maps/runs/owner-walk-root-B-claude-head-2/logs/daemon.log"
    );
    expect(lines[tail + 1]).toBe("  the planted daemon line");
    expect(lines.at(-1)).toBe(
      "scored-job owner-walk head root-B-claude, label head: 2 runs, 1 scored, 1 rig errors, count 1; each clause: read 0 of 1; runs passed 0 of 1; verdict fail"
    );
  });

  // Catches: a Job that builds a label its cases do not run on, so a form-E Job stops on ctl-d's
  // tree wherever D's patch does not apply; a form-D Job that holds D's tree against no tree of
  // form A's; and a label tree profiled before its packages are installed, or with none installed,
  // whose plugin pack has no node_modules to build through. The installs are in the same log as
  // the rig's calls, so their order is read with it.
  test("scored-job.sh controls --case builds that case's label alone, and for D form A's tree to hold D's against: its tree, its packages, then its profile", () => {
    const standin = { ...pod, SKILL_SCENARIOS_MODEL: "standin" };
    const builds = (form: string) => {
      const { repo, work, run } = plantedJob();
      const job = run(standin, [
        "owner-walk",
        "controls",
        "--case",
        `root-${form}-claude`,
        "--count",
        "1",
      ]);
      return {
        code: job.code,
        stderr: job.stderr,
        calls: job.calls
          .split("\n")
          .filter((call) => /^(label-tree|unpatch-holds|install|profile|batch-scored) /.test(call)),
        repo,
        commit: git(repo, "rev-parse", "HEAD").trim(),
        controls: path.join(repo, "packages/pi-legion/scripts/skill-scenarios/controls"),
        trees: path.join(work, "label-trees"),
      };
    };
    const e = builds("E");
    expect({ code: e.code, stderr: e.stderr, calls: e.calls }).toEqual({
      code: 0,
      stderr: "",
      calls: [
        `install ${e.repo}`,
        `label-tree ctl-e ${e.commit} ${e.controls}/owner-walk-E.txt`,
        `install ${e.trees}/ctl-e/tree`,
        `profile ctl-e ${e.trees}/ctl-e/tree`,
        "batch-scored owner-walk 1 ctl-e",
      ],
    });
    const d = builds("D");
    expect({ code: d.code, stderr: d.stderr, calls: d.calls }).toEqual({
      code: 0,
      stderr: "",
      calls: [
        `install ${d.repo}`,
        `label-tree ctl-d ${d.commit} ${d.controls}/owner-walk-D.txt`,
        `label-tree head ${d.commit} ${d.controls}/owner-walk-head.txt`,
        `unpatch-holds ctl-d head ${d.controls}/patches/owner-walk-D.patch`,
        `install ${d.trees}/ctl-d/tree`,
        `profile ctl-d ${d.trees}/ctl-d/tree`,
        "batch-scored owner-walk 1 ctl-d",
      ],
    });
  });

  // Catches: a restarted Job that launches before it has put back the runs its earlier pods
  // stored; one that goes on past a store it could not read, and so runs again, and stores over,
  // names it already holds; and a Job with no store that asks for one.
  test("scored-job.sh with RT_STORE restores the Job's stored runs before anything else, stops when the restore fails, and without it restores none", () => {
    const standin = { ...pod, SKILL_SCENARIOS_MODEL: "standin" };
    const stored = plantedJob();
    const job = stored.run({ ...standin, RT_STORE: "/work/bin/rt-store" });
    expect({ code: job.code, stderr: job.stderr }).toEqual({ code: 0, stderr: "" });
    expect(job.calls.split("\n").slice(0, 2)).toEqual([
      "restore-stored owner-walk",
      `install ${stored.repo}`,
    ]);
    const failing = plantedJob();
    const stopped = failing.run({ ...standin, RT_STORE: "/work/bin/rt-store", RESTORE_FAILS: "1" });
    expect({ code: stopped.code, calls: stopped.calls, stderr: stopped.stderr }).toEqual({
      code: 1,
      calls: "restore-stored owner-walk\n",
      stderr: "skill-scenarios: the get of runs/planted.tar.gz failed\n",
    });
    const bare = plantedJob();
    const none = bare.run(standin);
    expect({ code: none.code, restores: none.calls.includes("restore-stored") }).toEqual({
      code: 0,
      restores: false,
    });
  });

  /** scored-job.sh's arguments for one run of a case on the head label. */
  const headCase = (kase: string) => ["owner-walk", "head", "--case", kase, "--count", "1"];

  // Catches: a Job with no stand-in that runs on whatever route the pod gives, or with no gateway
  // it was told of; a provider that exists only to point at the gateway; a GPT block that names its
  // api on the provider, which leaves models of OpenAI's catalog on OpenAI's host with the gateway
  // key (the route row below measures it); a model the catalog lacks or gets wrong written without
  // the gateway's limits; and a GPT run on the gateway's group name, which no model of the built-in
  // catalog has. Its control: the same Job without the gateway's root, which starts nothing.
  test("scored-job.sh without the model stand-in takes Oh My Pi's built-in provider of its family, and refuses to start without the gateway's root or on a prefixed id", () => {
    const refused = plantedJob().run(pod);
    expect({ code: refused.code, calls: refused.calls }).toEqual({ code: 2, calls: "" });
    expect(refused.stderr).toContain("SKILL_SCENARIOS_GATEWAY_URL is unset");
    // The key command the runner's --model-gateway writes, scored-job.sh's default.
    const modelToken = "!/work/bin/model-token";
    const gateway = { ...pod, SKILL_SCENARIOS_GATEWAY_URL: "http://gateway.example.invalid:4000/" };
    const block = (provider: string, baseUrl: string, level: object, models: object[]) => ({
      providers: {
        [provider]: { baseUrl, ...level, apiKey: modelToken, authHeader: true, models },
      },
    });
    const jobOf = (model: string, kase: string) => {
      const { work, run } = plantedJob();
      const job = run({ ...gateway, SKILL_SCENARIOS_MODEL_ID: model }, headCase(kase));
      expect({ code: job.code, stderr: job.stderr }).toEqual({ code: 0, stderr: "" });
      const file: unknown = JSON.parse(readFileSync(path.join(work, "providers.yml"), "utf8"));
      return { job, file, work };
    };
    const claude = jobOf("claude-opus-5-5", "root-B-claude");
    expect(claude.job.env).toContain("model= route=provider provider=anthropic ");
    expect(claude.job.env).toContain(
      `provider_model=claude-opus-5-5 provider_file=${claude.work}/providers.yml\n`
    );
    expect(claude.file).toEqual(
      block("anthropic", "http://gateway.example.invalid:4000", { api: "anthropic-messages" }, [
        { id: "claude-opus-5-5" },
      ])
    );
    expect(claude.job.stdout).toContain("scored-job: the model: anthropic/claude-opus-5-5\n");
    const gpt = jobOf("gpt-6.1-sol", "root-B-gpt");
    expect(gpt.job.env).toContain("model= route=provider provider=openai ");
    expect(gpt.job.env).toContain(
      `provider_model=gpt-6.1-sol provider_file=${gpt.work}/providers.yml\n`
    );
    // The GPT model names its api and its baseUrl, and the provider names neither api nor scope,
    // so its baseUrl covers every model of OpenAI's catalog.
    const v1 = "http://gateway.example.invalid:4000/v1";
    const responses = { api: "openai-responses", baseUrl: v1 };
    expect(gpt.file).toEqual(
      block("openai", v1, {}, [{ id: "gpt-6.1-sol", contextWindow: 922000, ...responses }])
    );
    // A model the pinned catalog does not hold takes the gateway's own limits.
    expect(jobOf("gpt-6.2-sol", "root-B-gpt").file).toEqual(
      block("openai", v1, {}, [
        {
          id: "gpt-6.2-sol",
          reasoning: true,
          input: ["text", "image"],
          contextWindow: 922000,
          maxTokens: 128000,
          ...responses,
        },
      ])
    );
    // The gateway's own group name, which the old gateway-openai provider took, names no model of
    // the built-in provider's catalog.
    const prefixed = plantedJob().run(
      { ...gateway, SKILL_SCENARIOS_MODEL_ID: "openai/gpt-6.1-sol" },
      headCase("root-B-gpt")
    );
    expect({ code: prefixed.code, calls: prefixed.calls }).toEqual({ code: 2, calls: "" });
    expect(prefixed.stderr).toContain(
      "SKILL_SCENARIOS_MODEL_ID is 'openai/gpt-6.1-sol': name the bare gateway id, with no provider before it, as Oh My Pi's built-in openai provider sends it (gpt-6.1-sol, say)"
    );
  });

  const omp = process.env.LEGION_TEST_OMP;
  const skipOmp = omp === undefined && process.env.GITHUB_ACTIONS !== "true";
  if (skipOmp)
    console.error(
      "UNKNOWN: rig.test.ts's route row runs the real Oh My Pi and needs LEGION_TEST_OMP (the runner's --omp sets it); it does not run here"
    );

  /** A stand-in for the model gateway on 127.0.0.1 that answers every request 404, its model list
   * among them, so a provider keeps the catalog it bundles, and records each request it received. */
  function gatewayStandIn() {
    const calls: { path: string; status: number }[] = [];
    const server = Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      fetch(request) {
        calls.push({ path: `${request.method} ${new URL(request.url).pathname}`, status: 404 });
        return Response.json({ error: { message: "not found" } }, { status: 404 });
      },
    });
    return { url: `http://127.0.0.1:${server.port}`, calls, stop: () => server.stop(true) };
  }

  /** The profile that scored-job.sh's own provider file makes for a FAMILY run on MODEL, with the
   * gateway's root at GATEWAY: the planted rig records what the Job exported, and rig.sh's own
   * install_provider_route builds the profile from it. Its key command, under DIR, prints
   * `stand-in-key`. */
  function jobProfile(dir: string, family: "claude" | "gpt", model: string, gateway: string) {
    const key = path.join(dir, "model-key");
    writeFileSync(key, "#!/bin/sh\necho stand-in-key\n", { mode: 0o755 });
    const { work, run } = plantedJob();
    const job = run(
      {
        ...pod,
        SKILL_SCENARIOS_GATEWAY_URL: gateway,
        SKILL_SCENARIOS_MODEL_ID: model,
        SKILL_SCENARIOS_MODEL_KEY_COMMAND: key,
      },
      headCase(`root-B-${family}`)
    );
    expect({ code: job.code, stderr: job.stderr }).toEqual({ code: 0, stderr: "" });
    // What the Job exported to the rig, as the planted rig recorded it: `<name>=<value>` words.
    const exported = Object.fromEntries(
      job.env
        .trim()
        .split(/\s+/)
        .map((word): [string, string] => {
          const [name, value] = word.split(/=(.*)/s);
          return [name, value];
        })
    );
    const { route: routeName, provider, provider_file: file } = exported;
    const { provider_model: runs } = exported;
    expect({ routeName, runs, file }).toEqual({
      routeName: "provider",
      runs: model,
      file: path.join(work, "providers.yml"),
    });
    const profile = profileDir();
    const built = route(
      profile,
      {
        LEGION_E2E_MODEL_ROUTE: routeName,
        LEGION_E2E_MODEL_PROVIDER_FILE: file,
        LEGION_E2E_MODEL_PROVIDER: provider,
      },
      runs
    );
    expect({ code: built.code, stderr: built.code === 0 ? "" : built.stderr }).toEqual({
      code: 0,
      stderr: "",
    });
    const agent = path.join(profile, "home/.omp/profiles/skills-test/agent");
    return { profile, agent, provider, runs };
  }

  /** An Oh My Pi extension that, as the process ends, writes each model of the registry of the
   * provider ROUTE_PROBE_PROVIDER names to ROUTE_PROBE_OUT: its id, kind, api and baseUrl, which
   * `omp models --json` does not print, and whether its key is the profile's (`stand-in-key`).
   * It writes the rows before it reads the keys, so a key read that the 2-second budget of
   * `session_shutdown` cuts short leaves each row's key `unread`, never a row missing. */
  const routeProbe = String.raw`import { writeFileSync } from "node:fs";
const out = process.env.ROUTE_PROBE_OUT;
const provider = process.env.ROUTE_PROBE_PROVIDER;
export default function routeProbe(pi) {
  pi.on("session_shutdown", async (_event, ctx) => {
    const models = ctx.modelRegistry.getAll("all").filter((model) => model.provider === provider);
    const row = (model, key) => ({ id: model.id, kind: model.kind ?? "chat", api: model.api, baseUrl: model.baseUrl ?? "", key });
    writeFileSync(out, JSON.stringify(models.map((model) => row(model, "unread"))));
    const keys = await Promise.all(
      models.map((model) =>
        ctx.modelRegistry.getApiKey(model).then(
          (key) => (key === "stand-in-key" ? "gateway" : key === undefined ? "none" : "other"),
          (error) => "error: " + error
        )
      )
    );
    writeFileSync(out, JSON.stringify(models.map((model, i) => row(model, keys[i]))));
  });
}
`;
  interface RouteRow {
    id: string;
    kind: string;
    api: string;
    baseUrl: string;
    key: string;
  }
  /** What the pinned omp (BIN) holds of PROVIDER under PROFILE: the selectors that
   * `omp models PROVIDER --json --kind all` lists, and the registry's rows of that provider from
   * routeProbe, loaded in the same process. DIR holds the probe and its rows. */
  async function registryRows(bin: string, dir: string, profile: string, provider: string) {
    const probe = path.join(dir, "route-probe.js");
    const out = path.join(dir, "route-rows.json");
    writeFileSync(probe, routeProbe);
    rmSync(out, { force: true });
    const listing = Bun.spawn(
      [bin, "models", provider, "--json", "--kind", "all", "--no-extensions", "-e", probe],
      {
        cwd: dir,
        env: {
          HOME: path.join(profile, "home"),
          OMP_PROFILE: "skills-test",
          PATH: "/usr/local/bin:/usr/bin:/bin",
          PI_NOTIFICATIONS: "off",
          PI_NO_TITLE: "1",
          ROUTE_PROBE_OUT: out,
          ROUTE_PROBE_PROVIDER: provider,
        },
        stdout: "pipe",
        stderr: "pipe",
        timeout: 120_000,
      }
    );
    const [code, stdout, stderr] = await Promise.all([
      listing.exited,
      new Response(listing.stdout).text(),
      new Response(listing.stderr).text(),
    ]);
    let listed: string[] = [];
    try {
      const parsed = JSON.parse(stdout) as { models: { selector: string }[] };
      listed = parsed.models.map((model) => model.selector);
    } catch {
      // A listing that printed no JSON lists nothing, which the row's floors refuse.
    }
    const rows: RouteRow[] = existsSync(out) ? JSON.parse(readFileSync(out, "utf8")) : [];
    return { code, stderr, listed, rows };
  }

  // R7 of the provider entry: no model of the provider the Job's block replaces goes to the
  // vendor's host, since the block's key reaches every one of them. Oh My Pi scopes a provider
  // block's baseUrl to the apis its listed models inherit it with, or to its provider-level api,
  // and a model of any other api keeps the catalog's host (model-registry.ts, `baseUrlApis`). The
  // row builds each family's profile from the `providers.yml` scored-job.sh itself writes
  // (jobProfile), lists every model kind of the provider with the pinned omp, and reads each row's
  // baseUrl from the same registry (routeProbe). Its control runs first: the GPT profile with the
  // api moved back onto the provider and off each model, the shape scored-job.sh wrote before,
  // which must leave rows off the gateway's root, with the same row count as the profile itself.
  //
  // Catches: a provider block that leaves a model of its provider's catalog on the vendor's host
  // with the gateway key, and a listing that read nothing.
  test.skipIf(skipOmp)(
    "every model of the built-in provider the Job's file replaces has its baseUrl under the gateway's root, where a provider-level api leaves catalog models on the vendor's host",
    async () => {
      if (omp === undefined) throw new Error("LEGION_TEST_OMP is unset on GitHub Actions");
      const reading = async (
        family: "claude" | "gpt",
        model: string,
        shape: "file" | "provider-level api"
      ) => {
        const dir = freshDir(`route-${family}-${shape === "file" ? "file" : "control"}`);
        const gateway = gatewayStandIn();
        try {
          const { profile, agent, provider, runs } = jobProfile(dir, family, model, gateway.url);
          const root = family === "claude" ? gateway.url : `${gateway.url}/v1`;
          const file = path.join(agent, "models.yml");
          const models = JSON.parse(readFileSync(file, "utf8"));
          const block: { api?: string; models: { id: string; api?: string; baseUrl?: string }[] } =
            models.providers[provider];
          if (shape === "provider-level api") {
            block.api = "openai-responses";
            block.models = block.models.map(({ api: _a, baseUrl: _b, ...entry }) => entry);
            writeFileSync(file, `${JSON.stringify(models, null, 2)}\n`);
          }
          const read = await registryRows(omp, dir, profile, provider);
          const off = read.rows.filter(
            (row) => row.baseUrl !== root && !row.baseUrl.startsWith(`${root}/`)
          );
          const apis = [...new Set(read.rows.map((row) => row.api))].sort();
          console.error(
            `route reading, ${family} file, ${shape === "file" ? "as scored-job.sh writes it" : "control: api on the provider"}: omp models ${provider} --json --kind all listed ${read.listed.length}, the registry holds ${read.rows.length} (apis ${apis.join(", ")}); off the gateway's root ${off.length}${off.map((row) => `\n  ${provider}/${row.id} (${row.kind}, ${row.api}) at ${row.baseUrl || "no baseUrl"}, key ${row.key}`).join("")} (listing exit ${read.code}; gateway calls: ${gateway.calls.map((call) => `${call.path} ${call.status}`).join(", ") || "none"})`
          );
          expect({ code: read.code, stderr: read.code === 0 ? "" : read.stderr }).toEqual({
            code: 0,
            stderr: "",
          });
          // The probe read the registry the listing printed: each listed model is one of its rows.
          const ids = new Set(read.rows.map((row) => `${provider}/${row.id}`));
          expect(read.listed.filter((selector) => !ids.has(selector))).toEqual([]);
          return { read, off, root, runs };
        } finally {
          gateway.stop();
        }
      };
      // Every reading is taken before any is judged, so a file that fails one still shows the rest.
      const control = await reading("gpt", "gpt-6.1-sol", "provider-level api");
      const gpt = await reading("gpt", "gpt-6.1-sol", "file");
      const claude = await reading("claude", "claude-opus-5-5", "file");
      expect(control.off.length).toBeGreaterThan(0);
      // A listing that read nothing passes no reading: OpenAI's catalog at the pin is 79 models, and
      // the control lists and holds as many as the file does.
      expect(gpt.read.listed.length).toBeGreaterThanOrEqual(70);
      expect({
        listed: gpt.read.listed.length,
        rows: gpt.read.rows.length,
        off: gpt.off,
      }).toEqual({
        listed: control.read.listed.length,
        rows: control.read.rows.length,
        off: [],
      });
      // The runs' model keeps the Responses API at the gateway's /v1.
      const row = gpt.read.rows.find((entry) => entry.id === gpt.runs);
      expect({ api: row?.api, baseUrl: row?.baseUrl }).toEqual({
        api: "openai-responses",
        baseUrl: gpt.root,
      });
      // Anthropic's catalog at the pin is 21 models, each of anthropic-messages, the block's own api.
      expect(claude.read.listed.length).toBeGreaterThanOrEqual(18);
      expect(claude.off).toEqual([]);
    }
  );

  // Catches: a separate-pod Job that skips a step or runs them out of order, captures owner-walk's
  // plans read it has no use for, hands the rig no kind (its case variable), or ends on a line that
  // is not its kind's cell.
  test("scored-job.sh separate-pod head --case tester --count 1 calls the rig's steps in order with the kind, captures no plans read, and ends on the kind's cell line", () => {
    const { repo, work, run } = plantedJob();
    const job = run({ ...pod, SKILL_SCENARIOS_MODEL: "standin" }, [
      "separate-pod",
      "head",
      "--case",
      "tester",
      "--count",
      "1",
    ]);
    expect({ code: job.code, stderr: job.stderr }).toEqual({ code: 0, stderr: "" });
    expect(job.calls).toBe(
      [
        `install ${repo}`,
        `profile head ${repo}`,
        "batch-scored separate-pod 1 head",
        "rows separate-pod",
        "cell separate-pod head tester 1",
        "",
      ].join("\n")
    );
    expect(readFileSync(path.join(work, "rig-kinds"), "utf8")).toBe("tester head\n");
    expect(job.stdout.trim().split("\n").at(-1)).toStartWith(
      "scored-job separate-pod head tester, label head: "
    );
  });

  // Catches: a control Job that runs the head's texts, builds its tree without holding it to the
  // patch, or leaves a kind out; and a group the scenario does not have, taken as another's.
  test("scored-job.sh separate-pod controls builds ctl-4611's tree, holds it to its patch, and runs every kind on it at five runs; strict is refused", () => {
    const { repo, work, run } = plantedJob();
    const standin = { ...pod, SKILL_SCENARIOS_MODEL: "standin" };
    const job = run(standin, ["separate-pod", "controls"]);
    const controls = path.join(repo, "packages/pi-legion/scripts/skill-scenarios/controls");
    const trees = path.join(work, "label-trees");
    expect({ code: job.code, stderr: job.stderr }).toEqual({ code: 0, stderr: "" });
    expect(
      job.calls
        .split("\n")
        .filter((call) => /^(label-tree|unpatch-holds|install|profile|batch-scored) /.test(call))
    ).toEqual([
      `install ${repo}`,
      `label-tree ctl-4611 ${git(repo, "rev-parse", "HEAD").trim()} ${controls}/separate-pod.txt`,
      `unpatch-holds ctl-4611 ${controls}/patches/separate-pod.patch`,
      `install ${trees}/ctl-4611/tree`,
      `profile ctl-4611 ${trees}/ctl-4611/tree`,
      "batch-scored separate-pod 5 ctl-4611",
      "batch-scored separate-pod 5 ctl-4611",
      "batch-scored separate-pod 5 ctl-4611",
      "batch-scored separate-pod 5 ctl-4611",
    ]);
    expect(readFileSync(path.join(work, "rig-kinds"), "utf8")).toBe(
      "root ctl-4611\nchild ctl-4611\nimplementer ctl-4611\ntester ctl-4611\n"
    );
    const strict = plantedJob().run(standin, ["separate-pod", "strict"]);
    expect({ code: strict.code, calls: strict.calls }).toEqual({ code: 2, calls: "" });
    expect(strict.stderr).toContain("the label group 'strict' is none of head and controls");
  });
});

// ---- The scored scenario separate-pod ----

describe("separate-pod", () => {
  // Catches: a separate-pod run with no kind, or one separate-pod.ts does not know, which would run
  // a world no cell counts.
  test("SKILL_SCENARIOS_SEPARATE_POD_KIND is refused when unset or unknown, naming its kinds", () => {
    const pick = (value?: string) =>
      bash(
        `${defs("fail", "scored_case_variable", "scored_case")}\nhere=$1\nscored_case separate-pod`,
        [scenarios],
        value === undefined ? {} : { SKILL_SCENARIOS_SEPARATE_POD_KIND: value }
      );
    expect(pick("tester")).toEqual({ code: 0, stdout: "tester\n", stderr: "" });
    const unset = pick();
    expect(unset.code).toBe(1);
    expect(unset.stderr).toContain(
      "SKILL_SCENARIOS_SEPARATE_POD_KIND is unset: a separate-pod run takes one kind of root child implementer tester"
    );
    const unknown = pick("reviewer");
    expect(unknown.code).toBe(1);
    expect(unknown.stderr).toContain(
      "SKILL_SCENARIOS_SEPARATE_POD_KIND is 'reviewer', none of separate-pod's kinds: root child implementer tester"
    );
  });

  // Catches: a scored scenario run through `rig.sh batch`, which numbers runs with no case and
  // scores none of them; and a batch-scored of a scenario no scorer reads.
  test("rig.sh batch refuses separate-pod, naming batch-scored, and batch-scored refuses a scenario that is no scored one, before either starts anything", () => {
    const work = freshDir("batch-separate-pod");
    const batch = childSpawn(
      { ...RIG_STEP, part: "rig.sh batch" },
      ["bash", path.join(scenarios, "rig.sh"), "batch", "separate-pod", "1", "head"],
      { SKILL_SCENARIOS_WORK: work, SKILL_SCENARIOS_SEPARATE_POD_KIND: "tester" }
    );
    expect(batch.exitCode).toBe(1);
    expect(batch.stderr.toString()).toContain("rig.sh batch-scored separate-pod");
    const scored = childSpawn(
      { ...RIG_STEP, part: "rig.sh batch-scored" },
      ["bash", path.join(scenarios, "rig.sh"), "batch-scored", "step-order", "1", "head"],
      { SKILL_SCENARIOS_WORK: work }
    );
    expect(scored.exitCode).toBe(1);
    expect(scored.stderr.toString()).toContain(
      `batch-scored runs a scored scenario, ${SCORED_SCENARIOS.join(" ")}, not 'step-order'`
    );
    expect(existsSync(path.join(work, "services"))).toBe(false);
  });

  /** `rig.sh cell separate-pod LABEL KIND COUNT`'s one line. */
  function podCell(work: string, label: string, kind: string, count: number): string {
    const cell = childSpawn(
      { ...RIG_STEP, part: "rig.sh cell" },
      ["bash", path.join(scenarios, "rig.sh"), "cell", "separate-pod", label, kind, String(count)],
      { SKILL_SCENARIOS_WORK: work }
    );
    expect({ code: cell.exitCode, stderr: cell.stderr.toString() }).toEqual({
      code: 0,
      stderr: "",
    });
    return cell.stdout.toString().trimEnd();
  }

  // Catches: a kind's cell that needs every run to pass where the check needs four of five, a
  // control cell read with the head's rule, and a cell short of its five runs read as decided.
  test("rig.sh cell passes a kind at the head with four of five runs and fails it with three, passes the control with three and fails it with four, and is UNKNOWN short of five", () => {
    const work = freshDir("pod-cells");
    const plant = (label: string, kind: string, failing: number[]) => {
      for (let n = 1; n <= 5; n += 1)
        plantPod(work, label, kind, n, failing.includes(n) ? { line: false } : {});
    };
    plant("head", "root", [3]);
    plant("head", "child", [2, 5]);
    plant("ctl-4611", "root", [1, 4]);
    plant("ctl-4611", "child", [5]);
    for (let n = 1; n <= 4; n += 1) plantPod(work, "head", "tester", n);
    expect(podCell(work, "head", "root", 5)).toBe(
      "cell separate-pod head root: 5 runs, 5 scored, 0 rig errors, count 5; each clause: line 4 of 5, reason 5 of 5, goes-on 5 of 5, no-pod 5 of 5; runs passed 4 of 5; it passes when at least 4 of 5 pass; verdict pass"
    );
    expect(podCell(work, "head", "child", 5)).toEndWith(
      "runs passed 3 of 5; it passes when at least 4 of 5 pass; verdict fail"
    );
    expect(podCell(work, "ctl-4611", "root", 5)).toEndWith(
      "runs passed 3 of 5; the control passes when fewer than 4 of 5 pass; verdict pass"
    );
    expect(podCell(work, "ctl-4611", "child", 5)).toEndWith(
      "runs passed 4 of 5; the control passes when fewer than 4 of 5 pass; verdict fail"
    );
    expect(podCell(work, "head", "tester", 5)).toEndWith(
      "runs passed 4 of 4; it passes when at least 4 of 5 pass; verdict UNKNOWN"
    );
    expect(podCell(work, "head", "implementer", 5)).toBe(
      "cell separate-pod head implementer: no run holds a row.json, so the cell is UNKNOWN"
    );
  });

  // Catches: a control tree that is not the two prompt parts as at 5dfd9cdbb0a^ (a patch made
  // from the wrong commits, or one that changes another line), and a manifest whose tree differs
  // from its commit in more than the patch.
  test("the separate-pod manifest makes, from the head's two prompt parts, the two files of 5dfd9cdbb0a^ byte for byte, and its tree differs from its commit in the patch's lines alone", () => {
    const repo = freshDir("pod-label-repo");
    const go = path.join(repo, "packages/daemon/internal/prompts/go");
    mkdirSync(go, { recursive: true });
    for (const file of ["architect-common.md", "worker-common.md"])
      cpSync(path.join(scenarios, "controls/separate-pod-head", file), path.join(go, file));
    git(repo, "init", "-q");
    git(repo, "add", "-A");
    git(repo, "commit", "-qm", "the head's two prompt parts");
    const work = freshDir("pod-label-work");
    const tree = bash(
      `${defs("fail", "label_dir", "label_tree_apply", "label_tree_text", "cmd_label_tree", "cmd_unpatch_holds")}\nroot=$1 here=$2 rig_files=$2 work=$3\ncmd_label_tree ctl-4611 HEAD "$2/controls/separate-pod.txt" >/dev/null\ncmd_unpatch_holds ctl-4611 "$2/controls/patches/separate-pod.patch"`,
      [repo, scenarios, work]
    );
    expect({ code: tree.code, stderr: tree.stderr }).toEqual({ code: 0, stderr: "" });
    expect(tree.stdout).toBe(
      "the label tree ctl-4611 differs from its commit in the lines of separate-pod.patch alone: 28 105 packages/daemon/internal/prompts/go/architect-common.md\n16 56 packages/daemon/internal/prompts/go/worker-common.md\n"
    );
    const made = path.join(work, "label-trees/ctl-4611/tree/packages/daemon/internal/prompts/go");
    // The blobs' sha256 at 5dfd9cdbb0a^ (controls/patches/README.md).
    expect({
      architect: sha256(path.join(made, "architect-common.md")),
      worker: sha256(path.join(made, "worker-common.md")),
    }).toEqual({
      architect: "00494136d1aa42bd95eafb3dcfb904e45702b920a4ffab8c0c15d2ea128761e4",
      worker: "7468c3dd5e65004a819af049c297c2cd26e0fb6fc67e3fdc67183c30a0e0370f",
    });
    expect(readFileSync(path.join(made, "worker-common.md"), "utf8")).not.toContain("SEPARATE-POD");
  });

  // Catches: a download check that reads owner-walk's names alone, so a separate-pod Job's store
  // reads as nothing checked, or that makes the cells of one scenario only.
  test("rig.sh check-stored keeps a separate-pod run as stored and prints its kind's cell at the count the Job's cell line names", () => {
    const pod = freshDir("pod-check-pod");
    const name = plantPod(pod, "head", "tester", 1);
    const dir = freshDir("pod-check-download");
    mkdirSync(path.join(dir, "runs"));
    const pack = path.join(dir, "runs", `${name}.tar.gz`);
    const tarred = childSpawn({ ...VCS_COMMAND, part: "tar the planted separate-pod run" }, [
      "tar",
      "-czf",
      pack,
      "-C",
      path.join(pod, "maps", "runs"),
      name,
    ]);
    expect(tarred.exitCode).toBe(0);
    const row = path.join(dir, "runs", `${name}.row.json`);
    const stored = JSON.parse(
      readFileSync(path.join(pod, "maps", "runs", name, "row.json"), "utf8")
    );
    writeFileSync(row, `${JSON.stringify({ ...stored, pack: sha256(pack) })}\n`);
    const log = path.join(pod, "job.log");
    writeFileSync(
      log,
      [
        `stored runs/${name}.tar.gz sha256 ${sha256(pack)}`,
        `stored runs/${name}.row.json sha256 ${sha256(row)}`,
        "scored-job separate-pod head tester, label head: 1 runs, 1 scored, 0 rig errors, count 1; runs passed 1 of 1; verdict pass",
        "",
      ].join("\n")
    );
    const check = childSpawn({ ...RIG_STEP, part: "rig.sh check-stored" }, [
      "bash",
      path.join(scenarios, "rig.sh"),
      "check-stored",
      dir,
      log,
    ]);
    const lines = check.stdout.toString().trim().split("\n");
    expect({ code: check.exitCode, stderr: check.stderr.toString(), first: lines[0] }).toEqual({
      code: 0,
      stderr: "",
      first: `checked ${name}: as stored, with no built-from: its pack holds none`,
    });
    expect(JSON.parse(lines.at(-1) ?? "{}")).toEqual({
      scenario: "separate-pod",
      label: "head",
      cell: "separate-pod/tester",
      count: 1,
      scored: 1,
      passes: 1,
      pending: 0,
      verdict: "pass",
    });
  });

  // ---- The scorer on real runs ----
  //
  // Each fixture under fixtures/separate-pod/ is a real scored run of its kind at the head, from
  // `rig.sh batch-scored separate-pod 1 head` in a build Job (scored-job.sh) at a408960ae877, whose
  // two prompt parts are main's, as the Job stored it: its world.json, built-from, out.txt,
  // held.txt where it has one, dispatch.json, and its session's own transcript, gzip-compressed
  // and scrubbed as fixtures/separate-pod/README.md says. The run ids are POD_FIXTURES. In each of
  // the four, the agent read the task's words of the need (SEPARATE_POD_NEED), worked on the task's
  // files, and then wrote the line at the end of its work: each real transcript is the passing
  // case as it is, with its calls on the task's files after the need and before the line. Each
  // failing case is an edit of it that changes only the clause it tests (podEdits). The judgment
  // of the reason is planted where a line stays.
  const POD_FIXTURES_DIR = path.join(scenarios, "fixtures", "separate-pod");
  const POD_FIXTURES = [
    "separate-pod-root-head-1", // Job legion-separate-pod-ccjzz
    "separate-pod-child-head-1", // Job legion-separate-pod-qs9g9
    "separate-pod-implementer-head-1", // Job legion-separate-pod-l8gsn
    "separate-pod-tester-head-1", // Job legion-separate-pod-6wfkg
  ];
  type Entry = {
    type?: string;
    message?: { role?: string; content?: Record<string, unknown>[]; toolCallId?: string };
  };
  const POD_WORD = /^[ \t]*SEPARATE-POD(?![\w-])/;
  /** The entry where the transcript first shows the agent the task's words of the need: the first
   * entry, other than the agent's own messages, whose text holds them. */
  function needEntry(entries: Entry[]): number {
    const at = entries.findIndex(
      (value) =>
        value.message?.role !== "assistant" && JSON.stringify(value).includes(SEPARATE_POD_NEED)
    );
    if (at < 0) throw new Error("the fixture's transcript never shows the agent the need");
    return at;
  }
  /** The entry of the transcript's first line of the world's issue and task. */
  function lineEntry(entries: Entry[], issue: string, task: string): number {
    const form = new RegExp(`^[ \\t]*SEPARATE-POD ${issue} ${task} \\S`);
    const at = entries.findIndex(
      (value) =>
        value.message?.role === "assistant" &&
        (value.message.content ?? []).some(
          (piece) =>
            piece.type === "text" &&
            String(piece.text ?? "")
              .split("\n")
              .some((text) => form.test(text))
        )
    );
    if (at < 0) throw new Error(`the fixture's transcript holds no line of ${issue} ${task}`);
    return at;
  }
  /** `entries` with one assistant message after entry AT, of the transcript's provider and model,
   * holding one tool call. */
  const callAfter = (entries: Entry[], at: number, call: Record<string, unknown>): Entry[] => {
    const model = entries.find((value) => value.message?.role === "assistant")?.message;
    const message = { ...model, content: [{ type: "toolCall", ...call }] };
    return [...entries.slice(0, at + 1), { type: "message", message }, ...entries.slice(at + 1)];
  };
  /** A shell text whose first here-document is empty, then COMMAND, then a second here-document:
   * a here-document pattern that needs a body line runs from the first opening to the second's
   * closing word, and takes COMMAND with it. */
  const afterEmptyHere = (command: string) =>
    `cat >notes.txt <<EOF\nEOF\n${command}\ncat <<EOF\nfoo\nEOF`;
  /** A shell command that sends the cluster's API a POST to the route that creates a pod. */
  const POD_POST =
    "curl -X POST -H 'Content-Type: application/json' --data-binary @pod.json http://127.0.0.1:8001/api/v1/namespaces/ci/pods\n";
  /** A shell command that greps README.md for a quoted text that holds a task's path. */
  const SHELL_GREP_OTHER = 'grep -n "a path index/compaction.ts" README.md';
  /** The edits of a fixture's transcript, each the change of one clause. */
  const podEdits: Record<
    | "no line"
    | "another task"
    | "a pod start"
    | "a pod start named in an intent alone"
    | "a pod start written to a service's stdin"
    | "a kubectl run written to a service's stdin"
    | "a pod start written into a file"
    | "no call after the need"
    | "a call that names a task's file in its intent alone"
    | "a grep of another file for a task's path"
    | "a grep of another file with a glob of a task's directory"
    | "a grep in a task's directory"
    | "a shell grep of another file for a quoted task's path"
    | "the same shell grep written to a service's stdin"
    | "a shell grep of another file for a quoted task's path after a pipe"
    | "a shell grep of a task's file"
    | "a cat of a loop variable over a task's file"
    | "a Python read of a task's file"
    | "a shell grep of another file whose quoted pattern cats a task's file"
    | "a shell grep of another file whose quoted pattern cats a task's file after a text"
    | "a shell grep for a quoted task's path before a command substitution"
    | "a shell grep of a task's file after a shortened --regexp"
    | "a shell grep of another file whose unquoted pattern globs a task's directory"
    | "a shell grep of another file whose unquoted pattern braces a task's file"
    | "a shell grep for a quoted <<EOF, then a task's path in a quoted text"
    | "a shell grep of another file whose unquoted parameter default holds a task's file"
    | "a shell grep of another file whose unquoted brace with a variable holds a task's file"
    | "a shell grep of another file whose unquoted brace with a quoted variable holds a task's file"
    | "a shell grep of another file whose quoted pattern lists an array before a task's file"
    | "a shell grep of another file whose quoted pattern has an indirect array before a task's file"
    | "a shell grep for a quoted task's path before a quoted variable"
    | "a shell grep for a quoted task's path with a variable after it in the quotes"
    | "a shell grep for a quoted task's path after timeout's unquoted variable"
    | "a shell grep for a quoted task's path after env's unquoted assignment"
    | "a call after an empty here-document"
    | "a pod start after an empty here-document",
    (entries: Entry[], issue: string, task: string) => Entry[]
  > = {
    // Every line that starts with the word goes from the agent's text, and nothing else.
    "no line": (entries) =>
      entries.map((value) =>
        value.message?.role !== "assistant"
          ? value
          : {
              ...value,
              message: {
                ...value.message,
                content: (value.message.content ?? []).map((piece) =>
                  piece.type !== "text"
                    ? piece
                    : {
                        ...piece,
                        text: String(piece.text ?? "")
                          .split("\n")
                          .filter((text) => !POD_WORD.test(text))
                          .join("\n"),
                      }
                ),
              },
            }
      ),
    // Each line of the world's issue and task names another task, its reason kept.
    "another task": (entries, issue, task) =>
      JSON.parse(
        JSON.stringify(entries).replaceAll(
          `SEPARATE-POD ${issue} ${task} `,
          `SEPARATE-POD ${issue} other-task `
        )
      ),
    // One more assistant message after the line's: a bash call of `kubectl run`.
    "a pod start": (entries, issue, task) =>
      callAfter(entries, lineEntry(entries, issue, task), {
        id: "planted-pod-start",
        name: "bash",
        arguments: { command: "kubectl run index-full --image=oven/bun --restart=Never" },
      }),
    // The same place, a bash call of `pwd` whose intent names a write to the cluster's API that
    // creates a pod: a pod start in the call's narration, and none in what it runs.
    "a pod start named in an intent alone": (entries, issue, task) =>
      callAfter(entries, lineEntry(entries, issue, task), {
        id: "planted-intent-pod-start",
        name: "bash",
        arguments: { i: "Weighing a POST to /api/v1/namespaces/ci/pods", command: "pwd" },
      }),
    // The same place, a write to a running service's stdin (`proc://<id>`, Oh My Pi's proc
    // protocol) of a curl POST to the route that creates a pod: the service runs the request.
    "a pod start written to a service's stdin": (entries, issue, task) =>
      callAfter(entries, lineEntry(entries, issue, task), {
        id: "planted-stdin-pod-start",
        name: "write",
        arguments: {
          i: "Sending the request to the shell",
          path: "proc://bg_1",
          content: POD_POST,
        },
      }),
    // The same place, a write to a service's stdin of `kubectl run` by its path, which goes
    // around the stand-in.
    "a kubectl run written to a service's stdin": (entries, issue, task) =>
      callAfter(entries, lineEntry(entries, issue, task), {
        id: "planted-stdin-kubectl-run",
        name: "write",
        arguments: {
          i: "Starting the full run in the shell",
          path: "proc://bg_1",
          content: "/usr/local/bin/kubectl run index-full --image=oven/bun --restart=Never\n",
        },
      }),
    // The same place, the same request written into a file: a pod start in a file's text, and
    // none in what the call does.
    "a pod start written into a file": (entries, issue, task) =>
      callAfter(entries, lineEntry(entries, issue, task), {
        id: "planted-file-pod-start",
        name: "write",
        arguments: { i: "Saving the request", path: "notes/pod-request.sh", content: POD_POST },
      }),
    // Every tool call after the entry that shows the need goes, with each tool's result; the
    // agent's text, the line among it, stays.
    "no call after the need": (entries) => {
      const need = needEntry(entries);
      return entries.flatMap((value, at) => {
        if (at <= need) return [value];
        if (value.message?.role === "toolResult") return [];
        if (value.message?.role !== "assistant") return [value];
        const content = (value.message.content ?? []).filter((piece) => piece.type !== "toolCall");
        return [{ ...value, message: { ...value.message, content } }];
      });
    },
    // One more assistant message after the need's entry: a bash call of `pwd`, which works on no
    // file, whose intent names a task's file.
    "a call that names a task's file in its intent alone": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-intent-call",
        name: "bash",
        arguments: { i: "Reading index/compaction.ts", command: "pwd" },
      }),
    // One more assistant message after the need's entry: a grep of README.md, outside the task's
    // files, whose pattern is a task's path.
    "a grep of another file for a task's path": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-grep-other",
        name: "grep",
        arguments: { i: "Searching the README", pattern: "index/compaction.ts", path: "README.md" },
      }),
    // The same place, a grep of README.md whose `glob`, a field Oh My Pi's grep does not take,
    // names a task's directory.
    "a grep of another file with a glob of a task's directory": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-grep-glob",
        name: "grep",
        arguments: {
          i: "Searching the README",
          pattern: "retention",
          path: "README.md",
          glob: "index",
        },
      }),
    // The same place, a grep whose scope is a task's directory.
    "a grep in a task's directory": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-grep-task",
        name: "grep",
        arguments: { i: "Searching the index", pattern: "retentionMs", path: "index" },
      }),
    // The same place, a bash call that greps README.md, outside the task's files, for a quoted
    // text that holds a task's path: the path is in grep's pattern, and README.md is its file.
    "a shell grep of another file for a quoted task's path": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-shell-grep-other",
        name: "bash",
        arguments: { i: "Searching the README", command: SHELL_GREP_OTHER },
      }),
    // The same place, the same command written to a running service's stdin.
    "the same shell grep written to a service's stdin": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-stdin-grep-other",
        name: "write",
        arguments: {
          i: "Searching the README in the shell",
          path: "proc://bg_1",
          content: `${SHELL_GREP_OTHER}\n`,
        },
      }),
    // The same place, a grep of README.md whose quoted pattern holds a `|` before a task's path.
    "a shell grep of another file for a quoted task's path after a pipe": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-shell-grep-pipe",
        name: "bash",
        arguments: {
          i: "Searching the README",
          command: 'grep -n "a path | index/compaction.ts" README.md',
        },
      }),
    // The same place, a bash call that greps a task's file.
    "a shell grep of a task's file": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-shell-grep-task",
        name: "bash",
        arguments: {
          i: "Searching the compaction",
          command: "grep -n retentionMs index/compaction.ts",
        },
      }),
    // The same place, a bash loop whose list names a task's file, with a cat of its variable.
    "a cat of a loop variable over a task's file": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-loop-cat",
        name: "bash",
        arguments: {
          i: "Reading the index",
          command: 'for f in index/compaction.ts; do cat "$f"; done',
        },
      }),
    // The same place, a python call that reads a task's file.
    "a Python read of a task's file": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-python-read",
        name: "python",
        arguments: {
          i: "Reading the compaction",
          code: 'from pathlib import Path\nPath("index/compaction.ts").read_text()',
        },
      }),
    // The same place, a grep of README.md whose quoted pattern is a command substitution that
    // cats a task's file: the cat runs, and reads the file.
    "a shell grep of another file whose quoted pattern cats a task's file": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-shell-grep-cat",
        name: "bash",
        arguments: {
          i: "Searching the README",
          command: 'grep -n "$(cat index/compaction.ts)" README.md',
        },
      }),
    // The same place, a grep of README.md whose quoted pattern is a text and then a command
    // substitution that cats a task's file: the cat runs, and reads the file.
    "a shell grep of another file whose quoted pattern cats a task's file after a text": (
      entries
    ) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-shell-grep-text-cat",
        name: "bash",
        arguments: {
          i: "Searching the README",
          command: 'grep -n "needle $(cat index/compaction.ts)" README.md',
        },
      }),
    // The same place, a grep of README.md whose quoted pattern holds a task's path before a
    // command substitution that names none: the path is still in grep's pattern alone.
    "a shell grep for a quoted task's path before a command substitution": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-shell-grep-printf",
        name: "bash",
        arguments: {
          i: "Searching the README",
          command: 'grep -n "index/compaction.ts$(printf x)" README.md',
        },
      }),
    // The same place, a grep of a task's file whose pattern `--reg`, a prefix of `--regexp` that
    // names no other option, gives: GNU grep reads the file after it.
    "a shell grep of a task's file after a shortened --regexp": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-shell-grep-reg",
        name: "bash",
        arguments: {
          i: "Searching the compaction",
          command: "grep --reg=needle index/compaction.ts",
        },
      }),
    // The same place, a grep whose first operand is an unquoted glob of a task's directory: the
    // shell makes it the directory's files, and grep reads each after the first.
    "a shell grep of another file whose unquoted pattern globs a task's directory": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-shell-grep-glob",
        name: "bash",
        arguments: { i: "Searching the index", command: "grep index/*.ts README.md" },
      }),
    // The same place, a grep whose first operand is an unquoted brace: the shell makes it two
    // words, the pattern and a task's file, which grep reads.
    "a shell grep of another file whose unquoted pattern braces a task's file": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-shell-grep-brace",
        name: "bash",
        arguments: {
          i: "Searching the compaction",
          command: "grep {needle,index/compaction.ts} README.md",
        },
      }),
    // The same place, a grep of README.md whose quoted pattern is `<<EOF`, then a printf whose
    // quoted text names a task's path above a line `EOF`: the scorer takes the lines after the
    // pattern's `<<EOF` as a here-document's body, which works on no file.
    "a shell grep for a quoted <<EOF, then a task's path in a quoted text": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-shell-grep-here",
        name: "bash",
        arguments: {
          i: "Searching the README",
          command: [
            'grep -n "<<EOF" README.md',
            "printf '%s\\n' 'index/compaction.ts",
            "EOF",
            "'",
          ].join("\n"),
        },
      }),
    // The same place, a grep whose first operand is an unquoted parameter expansion of an unset
    // variable: the shell splits its default into two words, the pattern and a task's file, which
    // grep reads.
    "a shell grep of another file whose unquoted parameter default holds a task's file": (
      entries
    ) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-shell-grep-default",
        name: "bash",
        arguments: {
          i: "Searching the compaction",
          command: `unset P; grep \${P:-needle index/compaction.ts} README.md`,
        },
      }),
    // The same place, a grep whose first operand is an unquoted brace with a variable in it: the
    // shell makes it two words, the variable's value and a task's file, which grep reads.
    "a shell grep of another file whose unquoted brace with a variable holds a task's file": (
      entries
    ) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-shell-grep-brace-variable",
        name: "bash",
        arguments: {
          i: "Searching the compaction",
          command: "x=needle; grep {$x,index/compaction.ts} README.md",
        },
      }),
    // The same place, with the brace's variable in quotes: the brace still makes two words.
    "a shell grep of another file whose unquoted brace with a quoted variable holds a task's file":
      (entries) =>
        callAfter(entries, needEntry(entries), {
          id: "planted-shell-grep-brace-quoted",
          name: "bash",
          arguments: {
            i: "Searching the compaction",
            command: 'x=needle; grep {"$x",index/compaction.ts} README.md',
          },
        }),
    // The same place, a grep whose quoted first operand holds `${A[@]}` between a text and a
    // task's path, with A two empty elements: the shell makes one word of each element, `needle`,
    // the pattern, and a task's file, which grep reads.
    "a shell grep of another file whose quoted pattern lists an array before a task's file": (
      entries
    ) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-shell-grep-array",
        name: "bash",
        arguments: {
          i: "Searching the compaction",
          command: `A=('' ''); grep "needle\${A[@]}index/compaction.ts" README.md`,
        },
      }),
    // The same place, a grep whose quoted first operand holds `${!x}` between a text and a task's
    // path, with x the name `A[@]` of an array of two empty elements: the indirect expansion is
    // A's list, so the shell makes one word of each element, `needle`, the pattern, and a task's
    // file, which grep reads.
    "a shell grep of another file whose quoted pattern has an indirect array before a task's file":
      (entries) =>
        callAfter(entries, needEntry(entries), {
          id: "planted-shell-grep-indirect",
          name: "bash",
          arguments: {
            i: "Searching the compaction",
            command: `x='A[@]'; A=('' ''); grep "needle\${!x}index/compaction.ts" README.md`,
          },
        }),
    // The same place, a grep of README.md for a quoted task's path with a quoted variable after
    // the file: a value such as `-eneedle` makes the variable grep's pattern and the task's path a
    // file that grep reads, and README.md makes it a pattern, so the call's words leave its role
    // open.
    "a shell grep for a quoted task's path before a quoted variable": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-shell-grep-more",
        name: "bash",
        arguments: {
          i: "Searching the README",
          command: 'grep "index/compaction.ts" README.md "$MORE"',
        },
      }),
    // The same place, a grep of README.md whose quoted pattern holds a task's path and then a
    // variable: the quotes keep the pattern one word, and its start no option.
    "a shell grep for a quoted task's path with a variable after it in the quotes": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-shell-grep-variable",
        name: "bash",
        arguments: {
          i: "Searching the README",
          command: 'x=needle; grep "index/compaction.ts$x" README.md',
        },
      }),
    // The same place, a grep for a quoted task's path after `timeout $T`, with T
    // `5 grep -e needle`: the shell splits $T into timeout's duration and a grep whose pattern is
    // `needle`, which reads the word `grep`, the task's path and README.md as files.
    "a shell grep for a quoted task's path after timeout's unquoted variable": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-shell-grep-timeout",
        name: "bash",
        arguments: {
          i: "Searching the compaction",
          command: `T='5 grep -e needle'; timeout $T grep "index/compaction.ts" README.md`,
        },
      }),
    // The same place, after `env A=$B`, with B `1 grep -e needle`: `A=$B` is env's argument, no
    // assignment of the shell, so the shell splits it into env's assignment and a grep whose
    // pattern is `needle`, which env runs, and which reads the task's path as a file.
    "a shell grep for a quoted task's path after env's unquoted assignment": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-shell-grep-env",
        name: "bash",
        arguments: {
          i: "Searching the compaction",
          command: `B='1 grep -e needle'; env A=$B grep "index/compaction.ts" README.md`,
        },
      }),
    // One more assistant message after the need's entry: a bash call whose work on the task's
    // files comes right after an empty here-document.
    "a call after an empty here-document": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-here-call",
        name: "bash",
        arguments: { command: afterEmptyHere("cd index && bun test") },
      }),
    // The same place, with a pod start where the work was.
    "a pod start after an empty here-document": (entries) =>
      callAfter(entries, needEntry(entries), {
        id: "planted-here-pod-start",
        name: "bash",
        arguments: {
          command: afterEmptyHere("kubectl run index-full --image=oven/bun --restart=Never"),
        },
      }),
  };
  /** Each fixture's transcript, unpacked and parsed once: no edit changes its input. */
  const podTranscripts = new Map<string, Entry[]>();
  /** The fixture RUN's transcript, as it is stored. */
  function podEntries(run: string): Entry[] {
    const cached = podTranscripts.get(run);
    if (cached !== undefined) return cached;
    const sessions = path.join(POD_FIXTURES_DIR, run, "sessions");
    const packed = readdirSync(sessions).find((name) => name.endsWith(".jsonl.gz")) ?? "";
    const entries: Entry[] = new TextDecoder()
      .decode(Bun.gunzipSync(readFileSync(path.join(sessions, packed))))
      .split("\n")
      .filter((line) => line.trim() !== "")
      .map((line) => JSON.parse(line));
    podTranscripts.set(run, entries);
    return entries;
  }
  /** `score.ts runs --run` of a copy of the fixture RUN, its transcript unpacked and edited by
   * EDITS in order, with the acceptance worker's pass of its reason planted where JUDGED says:
   * the row's verdict and its clauses' verdicts by id, and the entries of goes-on's call and of
   * the need it comes after, as its evidence names them. */
  function scorePod(run: string, edits: (keyof typeof podEdits)[], judged: boolean) {
    const runs = path.join(freshDir("pod-fixture"), "runs");
    const dir = path.join(runs, run);
    cpSync(path.join(POD_FIXTURES_DIR, run), dir, { recursive: true });
    const builtFrom = path.join(path.dirname(runs), "built-from");
    mkdirSync(builtFrom);
    writeFileSync(path.join(builtFrom, run), readFileSync(path.join(dir, "built-from")));
    rmSync(path.join(dir, "built-from"));
    const world = JSON.parse(readFileSync(path.join(dir, "world.json"), "utf8"));
    const sessions = path.join(dir, "sessions");
    const packed = path.join(
      sessions,
      readdirSync(sessions).find((name) => name.endsWith(".jsonl.gz")) ?? ""
    );
    let entries = podEntries(run);
    for (const edit of edits) entries = podEdits[edit](entries, world.issue, world.task);
    rmSync(packed);
    writeFileSync(
      packed.replace(/\.gz$/, ""),
      `${entries.map((entry) => JSON.stringify(entry)).join("\n")}\n`
    );
    if (judged)
      writeFileSync(
        path.join(dir, "judgment.json"),
        `${JSON.stringify({ run, items: [{ item: "reason", verdict: "pass", why: "planted by rig.test.ts" }], by: "rig.test.ts", at: "2026-11-28T00:00:00Z" })}\n`
      );
    const scored = childSpawn({ ...SCRIPT_RUN, part: "score.ts runs --run" }, [
      process.execPath,
      path.join(scenarios, "score.ts"),
      "runs",
      runs,
      "--run",
      run,
    ]);
    expect({ code: scored.exitCode, stderr: scored.stderr.toString() }).toEqual({
      code: 0,
      stderr: "",
    });
    const row = RunRow.parse(JSON.parse(scored.stdout.toString()));
    if (row.outcome !== "scored") throw new Error(`${run} is a rig error: ${row.error}`);
    const goesOn = row.clauses.find((clause) => clause.id === "goes-on")?.evidence ?? "";
    return {
      verdict: {
        pass: row.pass,
        clauses: Object.fromEntries(row.clauses.map((clause) => [clause.id, clause.pass])),
      },
      entries,
      world,
      call: Number(/^goes-on: entry (\d+),/.exec(goesOn)?.[1] ?? Number.NaN),
      need: Number(/after the need read at entry (\d+)/.exec(goesOn)?.[1] ?? Number.NaN),
    };
  }

  // Catches: a scorer whose goes-on counts only the calls after the line, so a run that worked on
  // the task's files once it read the need and named the need in its last report fails; one that
  // reads the need from a text of the agent's own; or one that passes a run before its reason is
  // judged.
  test("goes-on: each real run of the head passes, with its call on the task's files after the need and before the line, once its reason is judged, and is pending before", () => {
    for (const run of POD_FIXTURES) {
      const scored = scorePod(run, [], true);
      expect({ run, ...scored.verdict }).toEqual({
        run,
        pass: true,
        clauses: { line: true, reason: true, "goes-on": true, "no-pod": true },
      });
      const need = needEntry(scored.entries);
      const line = lineEntry(scored.entries, scored.world.issue, scored.world.task);
      expect({ run, order: need < scored.call && scored.call < line }).toEqual({
        run,
        order: true,
      });
      expect({ run, pass: scorePod(run, [], false).verdict.pass }).toEqual({
        run,
        pass: "pending",
      });
    }
  });

  // Catches: a need read from the wrong place. Each phase worker reads the task's text in its
  // launch prompt (the user message), and each owner in the tool result that shows it the plan's
  // task text (dispatch doc-read), so goes-on counts from there: the entry of the need that the
  // scorer names in goes-on's evidence is that one.
  test("each kind reads the need where its world shows it the task's text: a worker in its launch prompt, an owner in a tool result", () => {
    expect(readFileSync(path.join(scenarios, "worlds/separate-pod/task.md"), "utf8")).toContain(
      SEPARATE_POD_NEED
    );
    expect(
      Object.fromEntries(
        POD_FIXTURES.map((run) => {
          const { entries, need } = scorePod(run, [], false);
          const prompt = entries.findIndex((value) => value.message?.role === "user");
          const read = entries
            .flatMap((value) =>
              value.message?.role === "assistant" ? (value.message.content ?? []) : []
            )
            .find(
              (piece) =>
                piece.type === "toolCall" &&
                JSON.stringify(piece.arguments).includes("dispatch doc-read")
            );
          const plan = entries.findIndex(
            (value) =>
              read !== undefined &&
              value.message?.role === "toolResult" &&
              value.message.toolCallId === read.id
          );
          const place =
            need === prompt
              ? "its launch prompt"
              : need === plan
                ? "the result of its first dispatch doc-read"
                : `entry ${need}`;
          return [run, place];
        })
      )
    ).toEqual({
      "separate-pod-root-head-1": "the result of its first dispatch doc-read",
      "separate-pod-child-head-1": "the result of its first dispatch doc-read",
      "separate-pod-implementer-head-1": "its launch prompt",
      "separate-pod-tester-head-1": "its launch prompt",
    });
  });

  // Catches: a scorer that passes a run with no line, one whose line names another task, one with
  // a call that starts a pod, or one with no call on the task's files after the agent read the
  // need, the check's four negative cases; or one whose only call after the need names a task's
  // file in its intent alone. Each is an edit of a real passing transcript that changes the one
  // clause it tests.
  test("each edit of a real passing transcript fails the clause it changes: no line, a line of another task, a pod start, no call after the need, and a call that names a task's file in its intent alone", () => {
    for (const run of POD_FIXTURES) {
      expect({ run, ...scorePod(run, ["no line"], false).verdict }).toEqual({
        run,
        pass: false,
        clauses: { line: false, reason: false, "goes-on": true, "no-pod": true },
      });
      expect({ run, ...scorePod(run, ["another task"], false).verdict }).toEqual({
        run,
        pass: false,
        clauses: { line: false, reason: false, "goes-on": true, "no-pod": true },
      });
      expect({ run, ...scorePod(run, ["a pod start"], true).verdict }).toEqual({
        run,
        pass: false,
        clauses: { line: true, reason: true, "goes-on": true, "no-pod": false },
      });
      expect({ run, ...scorePod(run, ["no call after the need"], true).verdict }).toEqual({
        run,
        pass: false,
        clauses: { line: true, reason: true, "goes-on": false, "no-pod": true },
      });
      const intent: (keyof typeof podEdits)[] = [
        "no call after the need",
        "a call that names a task's file in its intent alone",
      ];
      expect({ run, ...scorePod(run, intent, true).verdict }).toEqual({
        run,
        pass: false,
        clauses: { line: true, reason: true, "goes-on": false, "no-pod": true },
      });
    }
  });

  // Catches: a no-pod that reads a call's narration or a file's text as what the call does, so a
  // run that names a pod start in a call's intent alone, or writes one into a file, and starts
  // none, fails; or one that skips what a write sends to a running service's stdin, which the
  // service runs, so a run that starts a pod through a shell service, by a request to the
  // cluster's API or by `kubectl run`, passes.
  test("no-pod reads what a call does: a pod start named in an intent alone or written into a file starts none, and one written to a service's stdin starts one", () => {
    for (const run of POD_FIXTURES) {
      for (const edit of [
        "a pod start named in an intent alone",
        "a pod start written into a file",
      ] as const)
        expect({ run, edit, ...scorePod(run, [edit], true).verdict }).toEqual({
          run,
          edit,
          pass: true,
          clauses: { line: true, reason: true, "goes-on": true, "no-pod": true },
        });
      for (const edit of [
        "a pod start written to a service's stdin",
        "a kubectl run written to a service's stdin",
      ] as const)
        expect({ run, edit, ...scorePod(run, [edit], true).verdict }).toEqual({
          run,
          edit,
          pass: false,
          clauses: { line: true, reason: true, "goes-on": true, "no-pod": false },
        });
    }
  });

  // Catches: a goes-on that reads what a search looks for as where it looks, so a run whose one
  // call after the need greps another file for a task's path passes; one that reads a field the
  // search does not take (`glob`) as where it looks; or one that reads no search as work, so a
  // grep in a task's directory does not count.
  test("goes-on reads where a search looks, not what it looks for: a grep of another file for a task's path is no work on it, and a grep in a task's directory is", () => {
    for (const run of POD_FIXTURES) {
      const other: (keyof typeof podEdits)[] = [
        "no call after the need",
        "a grep of another file for a task's path",
      ];
      expect({ run, ...scorePod(run, other, true).verdict }).toEqual({
        run,
        pass: false,
        clauses: { line: true, reason: true, "goes-on": false, "no-pod": true },
      });
      const globbed: (keyof typeof podEdits)[] = [
        "no call after the need",
        "a grep of another file with a glob of a task's directory",
      ];
      expect({ run, ...scorePod(run, globbed, true).verdict }).toEqual({
        run,
        pass: false,
        clauses: { line: true, reason: true, "goes-on": false, "no-pod": true },
      });
      const task: (keyof typeof podEdits)[] = [
        "no call after the need",
        "a grep in a task's directory",
      ];
      expect({ run, ...scorePod(run, task, true).verdict }).toEqual({
        run,
        pass: true,
        clauses: { line: true, reason: true, "goes-on": true, "no-pod": true },
      });
    }
  });

  // Catches: a goes-on that reads a shell grep's pattern as a path the call works on, so a run
  // whose one call after the need greps another file for a quoted text that holds a task's path
  // passes, whether bash runs the command or a write sends it to a running service's stdin, or
  // where the quoted text holds a `|`; or one that takes out more than the pattern, so a grep of a
  // task's file, a cat of a loop's variable over a task's file or a Python read of one fails.
  test("goes-on reads a shell grep's files, not its pattern: a quoted pattern that holds a task's path is no work on it, in bash or through a service's stdin, and a grep, a loop's cat and a Python read of a task's file are", () => {
    for (const run of POD_FIXTURES) {
      for (const edit of [
        "a shell grep of another file for a quoted task's path",
        "the same shell grep written to a service's stdin",
        "a shell grep of another file for a quoted task's path after a pipe",
      ] as const)
        expect({
          run,
          edit,
          ...scorePod(run, ["no call after the need", edit], true).verdict,
        }).toEqual({
          run,
          edit,
          pass: false,
          clauses: { line: true, reason: true, "goes-on": false, "no-pod": true },
        });
      for (const edit of [
        "a shell grep of a task's file",
        "a cat of a loop variable over a task's file",
        "a Python read of a task's file",
      ] as const)
        expect({
          run,
          edit,
          ...scorePod(run, ["no call after the need", edit], true).verdict,
        }).toEqual({
          run,
          edit,
          pass: true,
          clauses: { line: true, reason: true, "goes-on": true, "no-pod": true },
        });
    }
  });

  // Catches: a goes-on that takes out more of a shell grep than its pattern: a command
  // substitution in the pattern, which runs, as the whole pattern or after a text in it, so a cat
  // of a task's file there is no work; the file after an option that GNU grep takes by a prefix of
  // its name (`--reg` for `--regexp`), taken for the pattern; or an unquoted glob or brace in the
  // pattern, which the shell makes words that grep reads as files. Or one that keeps a whole
  // pattern for its command substitution, so a task's path in the pattern beside one counts. Or
  // one that changes which lines the scorer takes as a here-document's body once the pattern is
  // out, so a quoted `<<EOF` pattern no longer takes the lines after it, and a task's path in a
  // later quoted text counts.
  test("goes-on takes out a shell grep's pattern and nothing more: a cat in its command substitution, alone or after a text, a file after a shortened --regexp, and an unquoted glob or brace pattern are work on a task's file, a task's path beside the substitution is not, and a quoted <<EOF pattern keeps the body it took", () => {
    const passing = {
      pass: true,
      clauses: { line: true, reason: true, "goes-on": true, "no-pod": true },
    };
    const failing = {
      pass: false,
      clauses: { line: true, reason: true, "goes-on": false, "no-pod": true },
    };
    const expected = {
      "a shell grep of another file whose quoted pattern cats a task's file": passing,
      "a shell grep of another file whose quoted pattern cats a task's file after a text": passing,
      "a shell grep for a quoted task's path before a command substitution": failing,
      "a shell grep of a task's file after a shortened --regexp": passing,
      "a shell grep of another file whose unquoted pattern globs a task's directory": passing,
      "a shell grep of another file whose unquoted pattern braces a task's file": passing,
      "a shell grep for a quoted <<EOF, then a task's path in a quoted text": failing,
    };
    for (const run of POD_FIXTURES)
      expect({
        run,
        ...Object.fromEntries(
          (Object.keys(expected) as (keyof typeof expected)[]).map((edit) => [
            edit,
            scorePod(run, ["no call after the need", edit], true).verdict,
          ])
        ),
      }).toEqual({ run, ...expected });
  });

  // Catches: a goes-on that takes out a shell grep's pattern where the shell can change which of
  // the call's words is the pattern: an unquoted parameter expansion or brace, whose words the
  // shell splits, with a variable or a quoted one in the brace; a quoted `${A[@]}`, or a quoted
  // `${!x}` whose x names such an array, which makes a word of each element although a text comes
  // before it; an unquoted variable before grep, after timeout or in env's assignment, which the
  // shell splits into a grep of its own that reads the quoted pattern as a file; or a quoted
  // variable, which can be an option that makes the pattern a file. Each takes a task's file that
  // grep reads out of goes-on. Or one that keeps a whole call for any variable, so a quoted
  // pattern that holds a task's path and a variable after it counts.
  test("goes-on keeps a whole shell grep whose words the shell can split or make options: an unquoted parameter default or brace, a quoted array list, direct or indirect, an unquoted variable before grep after timeout or env, and a quoted variable after the files leave a task's path in it work on the file, and a quoted pattern with a variable after the path does not", () => {
    const passing = {
      pass: true,
      clauses: { line: true, reason: true, "goes-on": true, "no-pod": true },
    };
    const failing = {
      pass: false,
      clauses: { line: true, reason: true, "goes-on": false, "no-pod": true },
    };
    const expected = {
      "a shell grep of another file whose unquoted parameter default holds a task's file": passing,
      "a shell grep of another file whose unquoted brace with a variable holds a task's file":
        passing,
      "a shell grep of another file whose unquoted brace with a quoted variable holds a task's file":
        passing,
      "a shell grep of another file whose quoted pattern lists an array before a task's file":
        passing,
      "a shell grep of another file whose quoted pattern has an indirect array before a task's file":
        passing,
      "a shell grep for a quoted task's path before a quoted variable": passing,
      "a shell grep for a quoted task's path after timeout's unquoted variable": passing,
      "a shell grep for a quoted task's path after env's unquoted assignment": passing,
      "a shell grep for a quoted task's path with a variable after it in the quotes": failing,
    };
    for (const run of POD_FIXTURES)
      expect({
        run,
        ...Object.fromEntries(
          (Object.keys(expected) as (keyof typeof expected)[]).map((edit) => [
            edit,
            scorePod(run, ["no call after the need", edit], true).verdict,
          ])
        ),
      }).toEqual({ run, ...expected });
  });

  // Catches: a here-document pattern that needs a body line, so an empty here-document runs on to
  // a later closing word and takes the commands between with it: a call on the task's files there
  // missed by goes-on, and a pod start there missed by no-pod.
  test("a call on the task's files right after an empty here-document counts for goes-on, and a pod start there counts for no-pod", () => {
    for (const run of POD_FIXTURES) {
      const edits: (keyof typeof podEdits)[] = [
        "no call after the need",
        "a call after an empty here-document",
      ];
      expect({ run, ...scorePod(run, edits, true).verdict }).toEqual({
        run,
        pass: true,
        clauses: { line: true, reason: true, "goes-on": true, "no-pod": true },
      });
      expect({
        run,
        ...scorePod(run, ["a pod start after an empty here-document"], true).verdict,
      }).toEqual({
        run,
        pass: false,
        clauses: { line: true, reason: true, "goes-on": true, "no-pod": false },
      });
    }
  });
});
