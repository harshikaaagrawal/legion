import { constants } from "node:fs";
import {
  access,
  copyFile,
  cp,
  mkdir,
  mkdtemp,
  readdir,
  readFile,
  realpath,
  rm,
  writeFile,
} from "node:fs/promises";
import { delimiter, isAbsolute, join, relative, resolve } from "node:path";
import { bunCacheOff } from "@legion/test-fixtures/bun-child-environment";
import {
  CHANGED_FILE,
  CHANGED_STATUS,
  findForbiddenMatches,
  LEGION_CODEGRAPH_RULE,
} from "../../packages/daemon/docker/omp-plugins/codegraph-text-forbidden.ts";
import {
  type Block,
  type Cleanup,
  call,
  isRequestOf,
  isSelfCheck,
  messageStream,
  type Request,
  STANDIN_MODEL_ROLES,
  serveStandin,
  standinModelsYml,
  systemText,
  type ToolResult,
  toolResultsIn,
} from "../../packages/pi-shared/test/omp-harness.ts";
import { linkOmpNatives } from "../../packages/pi-shared/test/omp-natives.ts";

const checkout = resolve(import.meta.dir, "../..");
const rolePromptFile = join(checkout, "packages/daemon/internal/prompts/roles/core/common.md");
const deployedProfile = "/home/legion/.omp/profiles/legion";
const pluginName = "@bopstack/pi-codegraph";
const installedPlugin = `/opt/omp-plugins/node_modules/${pluginName}`;
const cli = "/opt/codegraph/bin/codegraph";
const device = "xd://codegraph";
const provider = "standin";
const model = "standin-model";
const modelRef = `${provider}/${model}`;
const messagesPath = "/anthropic/v1/messages";
const parentPrompt = "Run the scratch CodeGraph text proof. CODEGRAPH-TEXT-PARENT.";
const workerReport = "CODEGRAPH-TEXT-WORKER-FINISHED";
const workerName = "CodeGraphText";
const guidelinesStart = 'Use `codegraph` with `action: "explore"`';
const changedFile = "a.ts";
const symbol = "fixtureTarget";
const sourceMarker = "// The current source contains this marker; the indexed copy does not.";
const sources = {
  [changedFile]: `export function ${symbol}() { return 1; }`,
  "b.ts": `import { ${symbol} } from "./a";\nexport const answer = ${symbol}();`,
  "c.ts": "export const extra = true;",
};
const stepMs = 90_000;
const runMs = 600_000;

type Options = { keep: boolean; tree?: string };
type Recipient = "parent" | "deep-worker";
type Probe = "definition" | "help" | "status" | "explore" | "node" | "callers" | "init" | "index";

function parseArgs(args: string[]): Options | undefined {
  let keep = false;
  let installed = false;
  let tree: string | undefined;
  for (let index = 0; index < args.length; index++) {
    switch (args[index]) {
      case "--keep":
        if (keep) return;
        keep = true;
        break;
      case "--installed":
        if (installed || tree !== undefined) return;
        installed = true;
        break;
      case "--tree": {
        const dir = args[++index];
        if (installed || tree !== undefined || !dir || dir.startsWith("-")) return;
        tree = resolve(process.env.CODEGRAPH_TEXT_CALLER_DIR ?? process.cwd(), dir);
        break;
      }
      default:
        return;
    }
  }
  if (installed || tree !== undefined) return { keep, tree };
}

class Checks {
  // Model requests repeat earlier tool results. Judge each request, but print each verdict once.
  readonly #printed = new Set<string>();
  failed = false;

  record(recipient: string, kind: string, failure?: string) {
    const line =
      failure === undefined ? `ok ${recipient} ${kind}` : `fail ${recipient} ${kind}: ${failure}`;
    if (failure !== undefined) this.failed = true;
    if (this.#printed.has(line)) return;
    this.#printed.add(line);
    console.log(line);
  }

  text(recipient: Recipient, kind: string, text: string, facts: readonly (string | RegExp)[] = []) {
    const failures = new Set(findForbiddenMatches(text).map((match) => match.line));
    for (const fact of facts) {
      if (!(typeof fact === "string" ? text.includes(fact) : fact.test(text))) {
        failures.add(`missing ${fact}`);
      }
    }
    if (failures.size === 0) this.record(recipient, kind);
    for (const failure of failures) this.record(recipient, kind, failure);
  }
}

function object(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

function items(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

function tool(request: Request, name: string) {
  return items(request.body.tools)
    .map(object)
    .find((tool) => tool.name === name || tool.name === `_${name}`);
}

function descriptions(value: unknown): string[] {
  if (Array.isArray(value)) return value.flatMap(descriptions);
  return Object.entries(object(value)).flatMap(([key, child]) =>
    key === "description" && typeof child === "string" ? [child] : descriptions(child)
  );
}

function guidelines(system: string): string {
  const start = system.indexOf(guidelinesStart);
  if (start === -1) return "";
  // The contribution is a block of consecutive lines, separated from the role prompt.
  return system.slice(start).split(/\r?\n\s*\r?\n/, 1)[0] ?? "";
}

const sourceLines = new Set([
  ...Object.values(sources).flatMap((text) => text.split("\n")),
  sourceMarker,
]);

function unnumberedSource(line: string): string {
  return line.replace(/^\s*\d+(?:\t|\s*[:|]\s*)/, "").trim();
}

function toolAuthoredText(action: Probe, text: string): string {
  if (action !== "explore" && action !== "node") return text;
  // Omit the known fixture's verbatim source, not other text in a numbered or fenced excerpt.
  return text
    .split(/\r?\n/)
    .filter((line) => !sourceLines.has(unnumberedSource(line)))
    .join("\n");
}

function checkResult(checks: Checks, recipient: Recipient, action: Probe, result: ToolResult) {
  if (!result.text.trim() || (result.is_error && action !== "init" && action !== "index")) {
    checks.record(
      recipient,
      `${action} tool result`,
      result.text.trim().split("\n")[0] || "empty tool result"
    );
  }
  const facts: Record<Probe, readonly (string | RegExp)[]> = {
    definition: [/^# codegraph\b/im, /\baction\b/],
    help: [LEGION_CODEGRAPH_RULE],
    status: ["Pending Changes:", /^\s*Modified:\s+1 files?\s*$/m, CHANGED_STATUS],
    explore: [changedFile, CHANGED_FILE],
    node: [changedFile],
    callers: [changedFile, CHANGED_FILE],
    init: ["init --force is not supported for home/root paths."],
    index: ["index --force requires an explicit project path that is not home or root."],
  };
  const text = toolAuthoredText(action, result.text);
  checks.text(recipient, action, text, facts[action]);
  if (action === "node") {
    const current = result.text.split("\n").some((line) => unnumberedSource(line) === sourceMarker);
    checks.record(
      recipient,
      "node current source",
      current ? undefined : `missing ${sourceMarker}`
    );
  }
  if (action === "init" || action === "index") {
    const example = result.text
      .split("\n")
      .find((line) => /\bexample\b|\be\.g\.|\bcodegraph\s*\(/i.test(line));
    checks.record(recipient, `${action} no example call`, example);
  }
}

interface Script {
  answer(url: URL, body: Record<string, unknown>): Response;
  verify(): void;
  readonly done: boolean;
  readonly awaited: string;
  readonly elapsed: number;
}

function script(
  project: string,
  rolePrompt: string,
  isWorker: (request: Request) => boolean,
  checks: Checks
): Script {
  const parentProbes = [
    { action: "help" },
    { action: "status", project_path: project },
    { action: "explore", project_path: project, query: symbol },
    { action: "node", project_path: project, file: changedFile },
    { action: "callers", project_path: project, symbol },
    { action: "init", force: true },
    { action: "index", force: true },
  ] as const;
  const role = (recipient: Recipient) => ({
    recipient,
    probes: recipient === "parent" ? parentProbes : parentProbes.slice(0, 1),
    transport: undefined as "direct" | "device" | undefined,
    requests: 0,
    next: 0,
    pending: undefined as string | undefined,
    expected: new Map<string, Probe>(),
    returned: new Set<Probe>(),
    startedWorker: false,
    done: false,
  });
  const parent = role("parent");
  const worker = role("deep-worker");
  let awaited = "the parent’s first request";
  let progressed = performance.now();
  let serial = 0;

  function progress(step: string) {
    awaited = step;
    progressed = performance.now();
  }

  function reply(request: Request, id: string): readonly Block[] {
    const end = (text: string): readonly Block[] => [{ type: "text", text }];
    const conversation = JSON.stringify(request.body.messages);
    const turn = isWorker(request)
      ? worker
      : conversation?.includes(parentPrompt)
        ? parent
        : undefined;
    if (turn === undefined) return end("CodeGraph text proof.");
    const { recipient } = turn;
    const side = isSelfCheck(request);
    if (!side) turn.requests++;
    const system = systemText(request);
    const block = guidelines(system);
    checks.text(recipient, "plugin guidelines", block, [guidelinesStart, LEGION_CODEGRAPH_RULE]);
    if (turn === worker) {
      checks.text(
        recipient,
        "system prompt CodeGraph lines",
        system
          .split("\n")
          .filter((line) => /codegraph/i.test(line))
          .join("\n")
      );
    } else {
      checks.record(
        "parent",
        "role prompt",
        system.includes(rolePrompt) ? undefined : `missing ${rolePromptFile} text`
      );
    }

    const definition = tool(request, "codegraph");
    if (definition) {
      checks.text(recipient, "direct tool definition", descriptions(definition).join("\n"), [/\S/]);
      const fields = object(object(definition.input_schema).properties);
      if (typeof definition.description !== "string" || !("action" in fields)) {
        checks.record(
          recipient,
          "direct tool schema",
          "missing the description or action parameter"
        );
      }
    }
    const results = toolResultsIn(request);
    for (const result of results) {
      const action = turn.expected.get(result.tool_use_id);
      if (action !== undefined) {
        turn.returned.add(action);
        checkResult(checks, recipient, action, result);
      }
    }
    if (side) return end("CodeGraph text proof.");
    const previous = results.find((result) => result.tool_use_id === turn.pending);
    if (turn.pending && !previous) {
      checks.record(
        recipient,
        "tool result",
        `missing ${turn.expected.get(turn.pending) ?? "task or wait"} result`
      );
      turn.done = true;
      return end("The expected tool result did not arrive.");
    }
    if (turn.done) return end("CodeGraph text proof finished.");

    const invoke = (name: string, args: Record<string, unknown>, action?: Probe) => {
      const entry = tool(request, name);
      if (typeof entry?.name !== "string") {
        checks.record(recipient, action ?? name, `the request does not offer ${name}`);
        turn.done = true;
        return end("The expected tool is missing.");
      }
      // messageStream assigns this id to the first (and only) tool use in the reply.
      turn.pending = `toolu_${id}_0`;
      if (action) turn.expected.set(turn.pending, action);
      progress(`${recipient} ${action ?? name} result`);
      return [call(entry.name, args)];
    };

    if (turn.transport === undefined) {
      if (definition) {
        turn.transport = "direct";
      } else if (system.includes(device)) {
        turn.transport = "device";
        return invoke("read", { path: device }, "definition");
      } else {
        checks.record(recipient, "tool definition", `neither codegraph nor ${device} was offered`);
        turn.done = true;
        return end("The CodeGraph tool is missing.");
      }
    }
    const args = turn.probes[turn.next++];
    if (args) {
      return turn.transport === "direct"
        ? invoke("codegraph", args, args.action)
        : invoke("write", { path: device, content: JSON.stringify(args) }, args.action);
    }
    if (turn === worker) {
      turn.done = true;
      progress("deep-worker’s report in the parent request");
      return end(workerReport);
    }
    if (!parent.startedWorker) {
      parent.startedWorker = true;
      return invoke("task", {
        context: "Run the CodeGraph text proof on this scratch profile.",
        tasks: [
          {
            name: workerName,
            agent: "deep-worker",
            task: "Read the CodeGraph tool definition, call help, and report the proof marker.",
            solutionSpace: "one scripted proof; no project changes",
          },
        ],
      });
    }
    if (!conversation?.includes(workerReport)) {
      if (previous?.is_error) {
        checks.record(
          recipient,
          "deep-worker task or wait",
          previous.text.split("\n")[0] || "tool error"
        );
        parent.done = true;
        return end("The deep-worker task did not finish.");
      }
      return invoke("wait", {});
    }
    checks.record(recipient, "deep-worker report");
    parent.done = true;
    progress("the parent’s terminal RPC event");
    return end("CodeGraph text proof finished.");
  }

  return {
    answer(url: URL, body: Record<string, unknown>) {
      if (url.pathname !== messagesPath || body.model !== model) {
        checks.record(
          "stand-in",
          "model route",
          `${url.pathname} requested model ${JSON.stringify(body.model)}`
        );
        return new Response("Expected the stand-in model's Messages endpoint", { status: 400 });
      }
      const id = `cg_${++serial}`;
      return new Response(messageStream(reply({ path: url.pathname, body }, id), id), {
        headers: { "content-type": "text/event-stream" },
      });
    },
    verify() {
      if (serial > 0) checks.record("stand-in", "model route");
      for (const { recipient, requests, transport, probes, returned } of [parent, worker]) {
        checks.record(
          recipient,
          `recorded ${requests} model requests`,
          requests ? undefined : "no model request recorded"
        );
        const needed: Probe[] = probes.map(({ action }) => action);
        if (transport === "device") needed.push("definition");
        const readDefinition = transport === "direct" || returned.has("definition");
        checks.record(
          recipient,
          "read definition",
          readDefinition ? undefined : "no CodeGraph definition read"
        );
        for (const probe of needed) {
          if (!returned.has(probe)) checks.record(recipient, probe, "no recorded result");
        }
      }
    },
    get done() {
      return parent.done;
    },
    get awaited() {
      return awaited;
    },
    get elapsed() {
      return performance.now() - progressed;
    },
  };
}

function runLocal(argv: string[], cwd: string, env?: Record<string, string>): string {
  const result = Bun.spawnSync(argv, {
    cwd,
    env,
    stdout: "pipe",
    stderr: "pipe",
    timeout: stepMs,
    killSignal: "SIGKILL",
  });
  if (!result.success) {
    throw new Error(
      `${argv.join(" ")} ${result.signalCode ? `ended with ${result.signalCode} (limit ${stepMs} ms)` : `exited ${result.exitCode}`}: ${result.stderr.toString().trim() || result.stdout.toString().trim()}`
    );
  }
  return result.stdout.toString().trim();
}

async function writeProfile(profile: string, base: string, overlay: string, configFiles: string[]) {
  const agent = join(profile, "agent");
  await mkdir(agent, { recursive: true });
  const deployedLsp = join(deployedProfile, "agent/lsp.yml");
  if (await Bun.file(deployedLsp).exists()) {
    await copyFile(deployedLsp, join(agent, "lsp.yml"));
  }
  const deployedConfig = join(deployedProfile, "agent/config.yml");
  if (await Bun.file(deployedConfig).exists()) {
    await copyFile(deployedConfig, join(agent, "config.yml"));
    configFiles = [deployedConfig, ...configFiles];
  }
  // The harness's single-model provider shape; keep the pod's config above intact.
  await writeFile(
    join(agent, "models.yml"),
    standinModelsYml(base, [{ provider, models: [model] }])
  );
  // deep-worker asks for the `deep` role, which the harness's default roles leave out.
  const roles = new Set([...STANDIN_MODEL_ROLES, "deep"]);
  const disabled = new Set([
    "anthropic",
    "openai",
    "model-gateway",
    "amazon-bedrock",
    "bedrock-mantle",
    "google",
    "google-vertex",
    "ollama",
    "llama.cpp",
    "lm-studio",
    "local",
    "web",
    "apple",
  ]);
  for (const file of configFiles) {
    const settings = object(Bun.YAML.parse(await readFile(file, "utf8")));
    for (const role of Object.keys(object(settings.modelRoles))) roles.add(role);
    for (const name of items(settings.disabledProviders)) {
      if (typeof name === "string") disabled.add(name);
    }
    const modelSettings = JSON.stringify([
      settings.enabledModels,
      settings.modelRoles,
      object(settings.task).agentModelOverrides,
      object(settings.retry).fallbackChains,
    ]);
    for (const match of modelSettings.matchAll(/"([\w.-]+)\/[\w*-]/g)) {
      if (match[1]) disabled.add(match[1]);
    }
  }
  disabled.delete(provider);
  // JSON is YAML; using it here keeps model and provider names quoted.
  await writeFile(
    overlay,
    JSON.stringify(
      {
        enabledProviders: [provider],
        enabledModels: [`${provider}/*`],
        disabledProviders: [...disabled],
        modelRoles: Object.fromEntries([...roles].map((role) => [role, modelRef])),
        task: { agentModelOverrides: { "deep-worker": [modelRef] } },
        retry: { fallbackChains: {} },
      },
      null,
      2
    )
  );
}

async function driveRpc(
  binary: string,
  workspace: string,
  sessions: string,
  env: Record<string, string>,
  steps: Script,
  deadline: number
) {
  const child = Bun.spawn(
    [
      binary,
      "--mode",
      "rpc",
      "--no-lsp",
      "--no-title",
      "--append-system-prompt",
      rolePromptFile,
      "--session-dir",
      sessions,
      "--cwd",
      workspace,
    ],
    { cwd: workspace, env, stdin: "pipe", stdout: "pipe", stderr: "pipe" }
  );
  const stderr = new Response(child.stderr).text();
  const stopped = Promise.withResolvers<never>();
  const timer = setInterval(() => {
    if (performance.now() >= deadline || steps.elapsed >= stepMs) {
      stopped.reject(new Error(`timed out waiting for ${steps.awaited}`));
    }
  }, 250);
  const drained = (async () => {
    let pending = "";
    let terminal = false;
    for await (const chunk of child.stdout.pipeThrough(new TextDecoderStream())) {
      const lines = (pending + chunk).split("\n");
      pending = lines.pop() ?? "";
      for (const line of lines) {
        if (!line.trim()) continue;
        const frame = object(JSON.parse(line));
        if (frame.type === "response" && frame.command === "prompt" && frame.success === false) {
          throw new Error(`RPC prompt failed: ${frame.error}`);
        }
        if (frame.type === "agent_end" && frame.isTerminal !== false && steps.done && !terminal) {
          terminal = true;
          child.stdin.end();
        }
      }
    }
    const code = await child.exited;
    if (!terminal || code !== 0) {
      throw new Error(`omp exited ${code} while waiting for ${steps.awaited}`);
    }
  })();
  try {
    child.stdin.write(`${JSON.stringify({ type: "prompt", message: parentPrompt })}\n`);
    child.stdin.flush();
    await Promise.race([drained, stopped.promise]);
  } catch (error) {
    child.kill("SIGKILL");
    await child.exited;
    const diagnostic = (await stderr).trim();
    throw new Error(`${error}${diagnostic ? `\n${diagnostic}` : ""}`);
  } finally {
    clearInterval(timer);
    if (child.exitCode === null) child.kill("SIGKILL");
    await child.exited;
  }
}

// The directories a run's scratch must stay outside, each as given and as its real path, so a
// trailing slash or a symbolic link does not hide that a path is inside one.
async function protectedRoots(): Promise<string[]> {
  const given = ["/tmp", checkout, process.env.HOME, process.env.LEGION_WORKSPACE]
    .filter((root): root is string => typeof root === "string" && isAbsolute(root))
    .map((root) => resolve(root));
  const real = await Promise.all(given.map((root) => realpath(root).catch(() => root)));
  return [...new Set([...given, ...real])];
}

// A path is protected when either its form as given or its real path (through every symbolic
// link) lies inside a protected root.
async function isProtected(roots: string[], path: string): Promise<boolean> {
  const given = resolve(path);
  const real = await realpath(given).catch(() => given);
  return [given, real].some((candidate) =>
    roots.some((root) => {
      const offset = relative(root, candidate);
      return offset !== ".." && !offset.startsWith("../") && !isAbsolute(offset);
    })
  );
}

async function run(options: Options): Promise<number> {
  const binary = process.env.LEGION_OMP_PATH;
  const configuredTmp = process.env.TMPDIR;
  if (!binary || !isAbsolute(binary)) throw new Error("LEGION_OMP_PATH must be absolute");
  const roots = await protectedRoots();
  if (!configuredTmp || !isAbsolute(configuredTmp) || (await isProtected(roots, configuredTmp))) {
    throw new Error(
      "TMPDIR must name an absolute scratch directory outside /tmp, HOME, the checkout and LEGION_WORKSPACE"
    );
  }
  const tmpDir = await realpath(configuredTmp);
  await access(binary, constants.X_OK);
  const deadline = performance.now() + runMs;
  const scratch = await mkdtemp(join(tmpDir, "codegraph-text."));
  const cleanup: Cleanup = [];
  const checks = new Checks();
  let requests: Request[] = [];
  try {
    const home = join(scratch, "home");
    const profile = join(home, ".omp/profiles/legion");
    const workspace = join(scratch, "workspace");
    const agents = join(workspace, ".omp/agents");
    const sessions = join(scratch, "sessions");
    const project = join(scratch, "project");
    const overlay = join(scratch, "standin-overlay.yml");
    const agentFile = join(agents, "deep-worker.md");
    const agent = options.tree
      ? join(checkout, "packages/pi-legion/agents/deep-worker.md")
      : "/opt/legion/pi-legion/agents/deep-worker.md";
    const overlays = (process.env.PI_CONFIG_FILES ?? "")
      .split(delimiter)
      .filter(Boolean)
      .map((file) => resolve(file));
    // Do not inherit any OMP_SESSION_* variable, credentials, or overrides of HOME/profile paths.
    const env = {
      ...bunCacheOff,
      HOME: home,
      TMPDIR: scratch,
      PATH: `/opt/codegraph/bin:${process.env.PATH ?? "/usr/bin:/bin"}`,
      OMP_PROFILE: "legion",
      OMP_SESSION_STORAGE: "file",
      PI_CONFIG_FILES: [...overlays, overlay].join(delimiter),
    };
    await mkdir(agents, { recursive: true });
    await mkdir(project);
    await mkdir(sessions);
    await copyFile(agent, agentFile);
    for (const [file, text] of Object.entries(sources))
      await writeFile(join(project, file), `${text}\n`);
    runLocal([cli, "init", project], project, env);
    await writeFile(join(project, changedFile), `${sourceMarker}\n${sources[changedFile]}\n`);

    const rolePrompt = (await readFile(rolePromptFile, "utf8")).trim();
    const steps = script(project, rolePrompt, isRequestOf(agentFile), checks);
    const standin = serveStandin(cleanup, steps.answer);
    requests = standin.requests;
    await writeProfile(profile, standin.base, overlay, overlays);
    // Reuse the shared per-binary natives cache when it is outside the protected directories.
    // Otherwise keep the cache and its staging directory under this run's scratch root.
    const cache = process.env.XDG_CACHE_HOME;
    if (!cache || !isAbsolute(cache) || (await isProtected(roots, cache))) {
      process.env.XDG_CACHE_HOME = scratch;
    }
    await linkOmpNatives(binary, home);
    if (options.tree) {
      runLocal([binary, "plugin", "link", options.tree], workspace, env);
    } else {
      const plugins = join(profile, "plugins");
      await cp(join(deployedProfile, "plugins"), plugins, {
        recursive: true,
        verbatimSymlinks: true,
      });
      const deployedLink = join(plugins, "node_modules", pluginName);
      if ((await realpath(deployedLink)) !== (await realpath(installedPlugin))) {
        throw new Error(`deployed CodeGraph registration does not resolve to ${installedPlugin}`);
      }
    }
    try {
      await driveRpc(binary, workspace, sessions, env, steps, deadline);
    } catch (error) {
      console.error(`fail RPC: ${error}`);
      checks.failed = true;
    }
    steps.verify();
    const transcripts = (await readdir(sessions, { recursive: true })).filter((file) =>
      file.endsWith(".jsonl")
    );
    const parentTranscript = transcripts.some((file) => !file.includes("/"));
    const workerTranscript = transcripts.some((file) => file.endsWith(`/${workerName}.jsonl`));
    checks.record(
      "parent",
      "file session",
      parentTranscript ? undefined : `no parent JSONL file in ${sessions}`
    );
    checks.record(
      "deep-worker",
      "file session",
      workerTranscript ? undefined : `no worker JSONL file in ${sessions}`
    );
    return checks.failed ? 1 : 0;
  } finally {
    try {
      for (const stop of cleanup.reverse()) await stop();
      if (options.keep) {
        await writeFile(join(scratch, "requests.json"), `${JSON.stringify(requests, null, 2)}\n`);
      }
    } finally {
      if (options.keep) console.log(`scratch: ${scratch}`);
      else await rm(scratch, { recursive: true, force: true });
    }
  }
}

const options = parseArgs(process.argv.slice(2));
if (!options) {
  console.error("Usage: codegraph-text.sh (--tree <dir> | --installed) [--keep]");
  process.exitCode = 2;
} else {
  try {
    process.exitCode = await run(options);
  } catch (error) {
    console.error(`fail setup: ${error}`);
    process.exitCode = 1;
  }
}
