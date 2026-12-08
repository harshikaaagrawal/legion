import { createHash } from "node:crypto";
import { mkdirSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { parseArgs } from "node:util";
import { fixtureSecret } from "@legion/test-fixtures/fixture-secret";
import { ownDatabase } from "@legion/test-fixtures/postgres";
import { settled, timeLeft, until } from "@legion/test-fixtures/wait";
import { SQL } from "bun";
import { dispatchServerEnvironment } from "../dispatch-child-environment";
import { awaitReady, startOnHeldPort } from "../envoy-stack";
import { recordHttp } from "./http";
import { lifetime, stopChild } from "./lifetime";
import { fileHash, runBundle } from "./reader";
import {
  BASE_COMMIT,
  bytesOf,
  type Capture,
  type Exchange,
  jsonBody,
  type ReaderCase,
  SCENARIO_NAMES,
  type Scenario,
  type ScenarioName,
} from "./recordings";

const { values } = parseArgs({
  options: {
    server: { type: "string" },
    out: { type: "string" },
    work: { type: "string" },
  },
});
if (!values.server || !values.out || !values.work)
  throw new Error("Use capture.sh --server <stamped-build-dir> --out <dir>");
const server = resolve(values.server);
const out = resolve(values.out);
const work = resolve(values.work);
const { KIND_AT_CUT_BASE_BUILD, KIND_AT_CUT_REPLAY_BUNDLE, PATH = "" } = process.env;
const commit = readFileSync(join(server, "COMMIT"), "utf8").trim();
if (!/^[0-9a-f]{40}$/.test(commit))
  throw new Error(`COMMIT must hold a full serving commit, not ${commit}`);
const base = resolve(KIND_AT_CUT_BASE_BUILD ?? server);
if (readFileSync(join(base, "COMMIT"), "utf8").trim() !== BASE_COMMIT) {
  throw new Error(`KIND_AT_CUT_BASE_BUILD must name a stamped build of ${BASE_COMMIT}`);
}
// Refuse before starting any process or database if the caller supplied no proof deadline.
timeLeft();
mkdirSync(out, { recursive: true });
if (readdirSync(out).length !== 0) throw new Error(`Capture output ${out} must be empty`);
const exchanges: Exchange[] = [];
const reads: Record<string, number> = {};
const seeds: Capture["seeds"][number][] = [];
// A signal stops the capture at any await: the database, client, server and readers it holds or is
// making are released, and nothing more starts (lifetime.ts). The handlers stay installed until
// that stop ends, so a repeated signal joins it and keeps the first signal's exit status.
const owner = lifetime("the kind-at-cut capture");
let stoppedBy: "SIGINT" | "SIGTERM" | undefined;
const onSignal = (signal: "SIGINT" | "SIGTERM") => {
  if (stoppedBy !== undefined) return;
  stoppedBy = signal;
  void owner.stop().then(
    () => process.exit(signal === "SIGINT" ? 130 : 143),
    (error) => {
      console.error(error);
      process.exit(1);
    }
  );
};
const interrupted = () => onSignal("SIGINT");
const terminated = () => onSignal("SIGTERM");
process.on("SIGINT", interrupted);
process.on("SIGTERM", terminated);

try {
  const database = await owner.acquire(
    "making the capture's database",
    () => ownDatabase("kind_at_cut", "DISPATCH_TEST_DATABASE_URL"),
    (made) => made.drop()
  );
  const sql = new SQL(database.url);
  owner.hold("opening the capture database", () => sql.close());
  const home = join(work, "server-home");
  mkdirSync(home);
  const token = fixtureSecret("dsp");
  const log = join(out, "server.log");
  const started = await owner.acquire(
    "starting the stamped Dispatch build",
    () =>
      startOnHeldPort("dispatch", "DISPATCH_LISTEN_FD", undefined, (port) => {
        owner.refuseOnceStopping("starting the stamped Dispatch build");
        return {
          command: [join(server, "envoy-dispatch")],
          cwd: server,
          log,
          env: dispatchServerEnvironment({
            path: PATH,
            home,
            databaseUrl: database.url,
            token,
            port,
            webDist: join(server, "web"),
          }),
        };
      }),
    ({ child }) => stopChild(child)
  );
  const origin = `http://127.0.0.1:${started.port}`;
  await awaitReady(
    "the stamped Dispatch build",
    started.child,
    log,
    { timeoutMs: timeLeft(), tailLines: 20 },
    async (signal) => {
      const response = await fetch(`${origin}/api/v1`, { signal });
      return response.ok;
    }
  );

  const person = { "X-Dispatch-User": "alice" };
  const agent = { Authorization: `Bearer ${token}` };
  async function request(
    label: string,
    method: string,
    route: string,
    body?: unknown,
    machine = false
  ): Promise<Exchange> {
    const data = body === undefined ? Buffer.alloc(0) : Buffer.from(JSON.stringify(body));
    const exchange = await recordHttp(
      origin,
      commit,
      label,
      method,
      route,
      {
        ...(machine ? agent : person),
        ...(body === undefined
          ? {}
          : { "content-type": "application/json", "content-length": String(data.length) }),
      },
      data
    );
    reads[label] = exchanges.length;
    exchanges.push(exchange);
    return exchange;
  }
  async function write<T>(
    label: string,
    method: string,
    route: string,
    body: unknown,
    machine = false
  ): Promise<T> {
    const response = await request(label, method, route, body, machine);
    if (response.status < 200 || response.status >= 300) {
      throw new Error(
        `${method} ${route}: ${response.status} ${bytesOf(response).toString("utf8")}`
      );
    }
    return jsonBody<T>(response);
  }
  const health = await request("health", "GET", "/healthz");
  if (health.status !== 200 || jsonBody<{ commit: string }>(health).commit !== commit) {
    throw new Error("The running binary's /healthz commit differs from its COMMIT file");
  }
  await request("route-index", "GET", "/api/v1");

  const scenarios = {} as Record<ScenarioName, Scenario>;
  const projects: Readonly<Record<ScenarioName, string>> = {
    bytes: "KACB",
    picture: "KACP",
    typeless: "KACV",
  };
  for (const name of SCENARIO_NAMES) {
    const project = projects[name];
    await write(`create-${name}-project`, "POST", "/api/v1/projects", {
      key: project,
      name: `${project} capture fixtures`,
    });
    await write(`assignee-${name}`, "PUT", `/api/v1/projects/${project}/default-assignee`, {
      assignee: "alice",
    });
    if (name === "typeless") {
      await write(
        "gate-criteria-and-spec",
        "PUT",
        `/api/v1/projects/${project}/gated-steps`,
        {
          steps: ["criteria", "spec"],
          actor: { kind: "session", id: "ses-kind-at-cut" },
        },
        true
      );
    }
    const issue = await write<{ key: string; primary_artifact_id: string }>(
      `create-${name}-issue`,
      "POST",
      "/api/v1/issues",
      {
        project,
        title: `A converted ${name} document at a cut`,
        spec:
          name === "typeless"
            ? "# Spec\n\nApprove this.\n"
            : ":::requirement{#r1}\nA plan is always a document.\n:::\n",
        force: true,
      }
    );
    scenarios[name] = {
      project,
      issue: issue.key,
      primary: issue.primary_artifact_id,
      artifact: "",
      slug: name === "typeless" ? "verification-md" : "plan-md",
      name: name === "typeless" ? "verification.md" : "plan.md",
      data: "",
    };
  }

  // These are the only application-state SQL writes. Each seed is in the capture-owned database.
  // Keep the statements and parameter meanings of the helpers at seedSource unchanged.
  const seedSource = "d6685b59c3512fdbdcf36df84750414fb8fc7d28";
  const roleFile = "packages/envoy/internal/dispatch/api/apitest/role_file.go:26";
  const emptyVersion = "packages/envoy/internal/dispatch/api/as_of_converted_document_test.go:375";
  const artifactSQL = `insert into artifacts (issue_key, project_key, slug, name, kind, created_by)
      select key, project_key, $2, $3, $4, '{"kind":"user","id":"alice"}' from issues where key = $1
      returning id::text`;
  const versionSQL = `insert into artifact_versions (artifact_id, number, content, mime, size, sha256, authors)
      values ($1, 1, $2, $3, $4, $5, '[{"kind":"user","id":"alice"}]')`;
  const nothingSQL = `insert into artifact_versions (artifact_id, number, authors) values ($1, 2, '[{"kind":"user","id":"alice"}]')`;
  // A seed's parameters as `seeds` records them: the values its statement took, each Buffer as
  // its base64.
  const recorded = (parameters: readonly unknown[]): unknown[] =>
    parameters.map((value) =>
      Buffer.isBuffer(value) ? { base64: value.toString("base64") } : value
    );
  for (const name of SCENARIO_NAMES) {
    const scenario = scenarios[name];
    const content =
      name === "picture"
        ? Buffer.concat([
            Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
            Buffer.from("the plan, drawn"),
          ])
        : Buffer.from(
            name === "typeless"
              ? "The checks, typed in an editor.\n"
              : "The plan, typed in an editor.\n"
          );
    const kind = name === "picture" ? "image" : "file";
    const mime = name === "picture" ? "image/png" : "text/plain; charset=utf-8";
    const sha256 = createHash("sha256").update(content).digest("hex");
    const artifactParameters = [scenario.issue, scenario.slug, scenario.name, kind];
    let id = "";
    let versionParameters: unknown[] = [];
    let nothingParameters: unknown[] = [];
    await settled(
      `the ${name} legacy seed to commit`,
      sql.begin(async (tx) => {
        const [row] = await tx.unsafe(artifactSQL, artifactParameters);
        id = row.id as string;
        versionParameters = [id, content, mime, content.length, sha256];
        await tx.unsafe(versionSQL, versionParameters);
        if (name === "typeless") {
          nothingParameters = [id];
          await tx.unsafe(nothingSQL, nothingParameters);
        }
      })
    );
    scenarios[name] = { ...scenario, artifact: id };
    seeds.push({
      helper: `${seedSource}:${roleFile} SeedRoleDocumentAsFile`,
      statement: artifactSQL,
      rows: [
        `artifacts id=${id} issue=${scenario.issue} name=${scenario.name} (no artifact.created event)`,
      ],
      parameters: recorded(artifactParameters),
    });
    seeds.push({
      helper: `${seedSource}:${roleFile} SeedRoleDocumentAsFile`,
      statement: versionSQL,
      rows: [`artifact_versions artifact_id=${id} number=1 (inline bytes)`],
      parameters: recorded(versionParameters),
    });
    if (name === "typeless") {
      seeds.push({
        helper: `${seedSource}:${emptyVersion} seedEmptyVersion`,
        statement: nothingSQL,
        rows: [
          `artifact_versions artifact_id=${id} number=2 (no markdown, content, sha256 or creation event)`,
        ],
        parameters: recorded(nothingParameters),
      });
    }
  }

  // From this point every application-state write uses the stamped server's real routes.
  for (const name of SCENARIO_NAMES) {
    const scenario = scenarios[name];
    const form = new FormData();
    form.set("name", "data.txt");
    form.set("file", new Blob(["Never a document.\n"], { type: "text/plain" }), "data.txt");
    const upload = new Response(form);
    const exchange = await recordHttp(
      origin,
      commit,
      `upload-${name}-data`,
      "POST",
      `/api/v1/issues/${scenario.issue}/artifacts`,
      {
        ...person,
        "content-type": upload.headers.get("content-type") ?? "",
      },
      Buffer.from(await upload.arrayBuffer())
    );
    exchanges.push(exchange);
    if (exchange.status !== 201)
      throw new Error(`data.txt upload: ${exchange.status} ${bytesOf(exchange)}`);
    scenarios[name] = {
      ...scenario,
      data: jsonBody<{ artifact: { id: string } }>(exchange).artifact.id,
    };
    await write(
      `ask-${name}`,
      "POST",
      `/api/v1/issues/${scenario.issue}/asks`,
      {
        question: `Read these pictures: ![${scenario.name}](dispatch://${scenario.issue}/artifact/${scenario.slug}@v1) ![data.txt](dispatch://${scenario.issue}/artifact/data-txt@v1)`,
        options: [{ label: "Yes" }, { label: "No" }],
        actor: { kind: "session", id: "ses-kind-at-cut" },
      },
      true
    );
    await request(`${name}-before-conversion`, "GET", `/api/v1/artifacts/${scenario.artifact}`);
  }
  // A document of the bytes project that no issue holds. `read --project` lists only such
  // documents, so the project-list command reads this one at the cut. Its upload answer, under
  // `reads`, is the document's identity.
  await write(
    "create-bytes-project-document",
    "POST",
    `/api/v1/projects/${scenarios.bytes.project}/artifacts`,
    { name: "handbook.md", content: "# Handbook\n\nThe project's own document.\n" }
  );
  const [clock] =
    await sql`select to_char(clock_timestamp() at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') as cut`;
  const cut = clock.cut as string;
  await until("the database clock to pass the capture cut", async () => {
    const [row] = await sql`select clock_timestamp() > ${cut}::timestamptz as past`;
    return row.past === true;
  });
  for (const name of SCENARIO_NAMES) {
    const scenario = scenarios[name];
    await write(
      `convert-${name}-with-markdown`,
      "POST",
      `/api/v1/issues/${scenario.issue}/artifacts`,
      {
        name: scenario.name,
        content:
          name === "typeless"
            ? "# Verification\n\nThe checks as Markdown.\n"
            : "# Plan\n\nThe plan as Markdown.\n",
      }
    );
    await until(`${scenario.name}'s Markdown conversion to be visible`, async () => {
      const response = await request(
        `${name}-conversion-visible`,
        "GET",
        `/api/v1/artifacts/${scenario.artifact}`
      );
      if (response.status !== 200)
        throw new Error(`Reading the conversion answered ${response.status}`);
      return jsonBody<{ kind: string }>(response).kind === "doc";
    });
  }
  for (const [name, scenario] of Object.entries(scenarios)) {
    const routes: Record<string, string> = {
      metadata: `/api/v1/artifacts/${scenario.artifact}`,
      text: `/api/v1/artifacts/${scenario.artifact}/text`,
      version: `/api/v1/artifacts/${scenario.artifact}/versions/1`,
      slug: `/api/v1/issues/${scenario.issue}/artifacts/${scenario.slug}`,
      list: `/api/v1/issues/${scenario.issue}/artifacts`,
      issue: `/api/v1/issues/${scenario.issue}`,
      "project-list": `/api/v1/projects/${scenario.project}/artifacts`,
      "data-slug": `/api/v1/issues/${scenario.issue}/artifacts/data-txt`,
    };
    if (name === "typeless") {
      routes["empty-version"] = `/api/v1/artifacts/${scenario.artifact}/versions/2`;
      routes.inbox = `/api/v1/inbox?project=${scenario.project}`;
    }
    for (const [shape, route] of Object.entries(routes)) {
      await request(`${name}-${shape}-now`, "GET", route, undefined, shape !== "inbox");
      const url = new URL(route, origin);
      url.searchParams.set("as_of", cut);
      await request(
        `${name}-${shape}`,
        "GET",
        `${url.pathname}${url.search}`,
        undefined,
        shape !== "inbox"
      );
    }
  }
  const bytes = scenarios.bytes;
  const typeless = scenarios.typeless;
  const commands: Record<ReaderCase, readonly string[]> = {
    "bytes-latest": ["doc-read", "--issue", bytes.issue, "--artifact", bytes.slug, "--as-of", cut],
    "bytes-version": [
      "doc-read",
      "--ref",
      `dispatch://${bytes.issue}/artifact/${bytes.slug}@v1`,
      "--as-of",
      cut,
    ],
    "typeless-latest": [
      "doc-read",
      "--issue",
      typeless.issue,
      "--artifact",
      typeless.slug,
      "--as-of",
      cut,
    ],
    "bytes-issue": ["read", "--issue", bytes.issue, "--as-of", cut],
    "picture-issue": ["read", "--issue", scenarios.picture.issue, "--as-of", cut],
    "typeless-issue": ["read", "--issue", typeless.issue, "--as-of", cut],
    "project-list": ["read", "--project", bytes.project, "--as-of", cut],
    inbox: ["inbox", "--as-of", cut],
  };
  const baseline = await runBundle(
    join(base, "dispatch.js"),
    commands,
    join(work, "base-reader"),
    token,
    (source, method, route, headers, body) =>
      recordHttp(origin, commit, `base-reader:${source}`, method, route, headers, body),
    owner
  );
  const offset = exchanges.length;
  exchanges.push(...baseline.exchanges);
  const runs = Object.fromEntries(
    Object.entries(baseline.runs).map(([name, run]) => [
      name,
      {
        ...run,
        exchanges: run.exchanges.map((index) => index + offset),
      },
    ])
  );
  const capture: Capture = {
    format: 1,
    database: database.name,
    server: {
      commit,
      binary_sha256: fileHash(join(server, "envoy-dispatch")),
      web_index_sha256: fileHash(join(server, "web", "index.html")),
      health: reads.health ?? -1,
    },
    base_reader: { commit: BASE_COMMIT, bundle_sha256: baseline.bundle_sha256 },
    cut,
    scenarios,
    seeds,
    exchanges,
    reads,
    runs,
  };
  writeFileSync(join(out, "capture.json"), `${JSON.stringify(capture, null, 2)}\n`);
  if (KIND_AT_CUT_REPLAY_BUNDLE) {
    const retained = await runBundle(
      resolve(KIND_AT_CUT_REPLAY_BUNDLE),
      commands,
      join(work, "retained-reader"),
      token,
      (source, method, route, headers, body) =>
        recordHttp(origin, commit, `retained-reader:${source}`, method, route, headers, body),
      owner
    );
    writeFileSync(
      join(out, "retained-reader.json"),
      `${JSON.stringify({ server_commit: commit, ...retained }, null, 2)}\n`
    );
    if (retained.failures.length !== 0) throw new Error(retained.failures.join("\n"));
  }
  if (baseline.failures.length !== 0) throw new Error(baseline.failures.join("\n"));
  if ((baseline.runs["picture-issue"]?.picture_lines.length ?? 0) < 3) {
    throw new Error(
      "The base CLI did not print the picture-result lines. Its actual output is in capture.json"
    );
  }
  console.log(`Captured ${commit}: ${join(out, "capture.json")}`);
} finally {
  await owner.stop();
  process.off("SIGINT", interrupted);
  process.off("SIGTERM", terminated);
}
