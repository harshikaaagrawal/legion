// External frozen cases are seeded only into each run's own scratch Dispatch.
import { createHash } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import {
  createComment, createHandoff, createIssue, createIssueArtifact, createNamedVersion, documentBase,
  getArtifact, getArtifactVersion, getIssueResults, markdownRoundTrip, patchIssue,
  putIssueRoleHolders, putProjectDefaultRepository, recordCheckResult,
} from "@legion/dispatch-e2e/api";
import { caseKind, readCase, sessionNames, substitute } from "./bet2518";
import { WORLD_PROJECT } from "./rig-world";
import { handoffsOf, PERSON } from "./seed-dispatch";

const sha256 = (body: string) => createHash("sha256").update(body).digest("hex");

function requireEqual(actual: unknown, expected: unknown, where: string) {
  if (isDeepStrictEqual(actual, expected)) return;
  const a = typeof actual === "string" ? actual : JSON.stringify(actual) ?? String(actual);
  const e = typeof expected === "string" ? expected : JSON.stringify(expected) ?? String(expected);
  let at = 0;
  while (at < Math.min(a.length, e.length) && a[at] === e[at]) at++;
  throw new Error(`${where}: differs at character ${at}; expected (${e.length} chars) ${JSON.stringify(e.slice(Math.max(0, at - 80), at + 160))}; actual (${a.length} chars) ${JSON.stringify(a.slice(Math.max(0, at - 80), at + 160))}. Full canonical bodies are in seed-evidence.json.`);
}

type DocumentEvidence = {
  name: string; id: string; slug: string;
  versions: { number: number; sourceSha256: string; expectedMarkdown: string; markdown: string; sha256: string; named: boolean }[];
};

export async function seedBet2518(file: string, kindName: string, merge: string, arm: string) {
  const kind = caseKind(kindName);
  if (!["old", "new", "ctl"].includes(arm)) throw new Error("unknown arm");
  if (!/^[0-9a-f]{40}$/.test(merge)) throw new Error("fixture merge is not a commit");
  const frozen = readCase(kind);
  const names = sessionNames(frozen.world);
  const person = { login: PERSON } as const;
  // own_dispatch creates a fresh database and seedProject files no issue. Assert this invariant
  // rather than silently letting an unexpected earlier issue corrupt immutable v1 references.
  const key = `${WORLD_PROJECT.key}-1`;
  const values = {
    KEY: key, REPO: frozen.world.repo, BRANCH: `legion/${key}`,
    MERGE: merge, PR: String(frozen.world.retainedMerge.pr),
    WORKSPACE: path.join(path.dirname(file), "cwd"),
    SESSION_ARCHITECT: names.architect, SESSION_TESTER: names.tester, SESSION_RECORDER: names.recorder,
    RECORD_HASH: "{{RECORD_HASH}}", FAILED_RESULT_ID: "{{FAILED_RESULT_ID}}", REFUSAL: "{{REFUSAL}}",
  };
  values.REFUSAL = substitute(frozen.world.refusal?.[arm as "old" | "new" | "ctl"] ?? "", values);
  const input = substitute(frozen.world, values);
  input.retainedMerge.commit = merge;
  const documentsToSeed = input.documents.some((doc) => doc.name === "spec.md") ? input.documents
    : [{ name: "spec.md", versions: [input.issue.body] }, ...input.documents];
  const firstSpec = documentsToSeed.find((doc) => doc.name === "spec.md")!.versions[0]!;
  const created = await createIssue({
    project: WORLD_PROJECT.key, force: true, title: input.issue.title, spec: firstSpec,
  }, person);
  if (created.key !== key) throw new Error(`fresh Dispatch allocated ${created.key}, expected its first issue ${key}`);
  const actor = { kind: "session", id: names.architect } as const;
  const agent = { as: "agent", actor } as const;
  await putProjectDefaultRepository(WORLD_PROJECT.key, input.repo, person);
  await patchIssue(key, { status: "in_progress" }, person);
  const documents = [];
  const evidence: { kind: string; documents: DocumentEvidence[]; results?: unknown; handoffs?: unknown } = { kind, documents: [] };
  const saveEvidence = () => writeFileSync(path.join(path.dirname(file), "seed-evidence.json"), `${JSON.stringify(evidence)}\n`);
  for (const document of documentsToSeed) {
    const artifact = document.name === "spec.md" ? { id: created.primary_artifact_id, slug: "spec" }
      : (await createIssueArtifact(key, { name: document.name, content: document.versions[0]! }, agent)).artifact;
    const id = artifact.id;
    const versions: number[] = [];
    const hashes: Record<number, string> = {};
    const served: DocumentEvidence = { name: document.name, id, slug: artifact.slug, versions: [] };
    evidence.documents.push(served);
    for (const [index, body] of document.versions.entries()) {
      const expected = (await markdownRoundTrip({ markdown: body, new_document: index === 0 })).markdown;
      const identical = index > 0 && served.versions[index - 1]!.markdown === expected;
      if (index > 0) {
        if (identical) await createNamedVersion(id, `Record version ${index + 1}`, agent);
        else {
          // A text replace cannot span blocks. The guarded same-name upload is Dispatch's
          // existing whole-document replacement and preserves this artifact's identity.
          const replaced = await createIssueArtifact(key, {
            name: document.name, content: body, precondition: await documentBase(id, agent),
          }, agent);
          requireEqual(replaced.artifact.id, id, `${document.name}: replacement artifact`);
        }
      }
      const number = index + 1;
      const read = await getArtifactVersion(id, number, { as: "agent" });
      served.versions.push({ number: read.number, sourceSha256: sha256(body), expectedMarkdown: expected,
        markdown: read.markdown, sha256: read.sha256 ?? "", named: read.named });
      saveEvidence();
      requireEqual(read.number, number, `${document.name}: version number`);
      requireEqual(read.markdown, expected, `${document.name}@v${number}: canonical Markdown`);
      requireEqual(read.sha256, sha256(read.markdown), `${document.name}@v${number}: served SHA-256`);
      if (identical) requireEqual(read.named, true, `${document.name}@v${number}: identical named snapshot`);
      hashes[number] = read.sha256!;
      versions.push(number);
    }
    documents.push({ name: document.name, id, slug: artifact.slug, versions, hashes });
    const actual = ((await getArtifact(id, agent)).versions ?? []).map((version) => version.number).sort((a, b) => a - b);
    requireEqual(actual, versions, `${document.name}: complete version history`);
  }
  const record = input.checkerResult
    ? documents.find((doc) => doc.name === input.checkerResult!.record)
    : documents.findLast((doc) => !["spec.md", "verification.md", "plan.md"].includes(doc.name));
  if (record) values.RECORD_HASH = record.hashes[input.checkerResult?.version ?? record.versions.at(-1)!]!;
  await putIssueRoleHolders(key, [{ role: input.failedResult.role, session: names.recorder }]);
  const result = await recordCheckResult(key, {
    ...input.failedResult, verdict: "fail", commit: merge,
  }, { as: "agent", actor: { kind: "session", id: names.recorder } });
  values.FAILED_RESULT_ID = result.result.id;
  for (const comment of substitute(input.comments, values)) {
    const options = comment.author.kind === "person" ? { login: comment.author.login }
      : { as: "agent" as const, actor: comment.author };
    await createComment(key, { body: comment.body }, options);
  }
  const handoffs = [];
  for (const handoff of substitute(input.handoffs ?? [], values)) {
    handoffs.push(await createHandoff(key, handoff.phase, handoff.body, { kind: "session", id: handoff.author }));
  }
  await putIssueRoleHolders(key, [
    { role: "architect", session: names.architect }, { role: "tester", session: names.tester },
  ]);
  const results = await getIssueResults(key, { as: "agent" });
  const recorded = results.checks.flatMap((check) => check.results);
  evidence.results = results;
  const actualHandoffs = await handoffsOf(key);
  evidence.handoffs = actualHandoffs;
  saveEvidence();
  requireEqual(recorded.length, 1, "seeded failed-result count");
  const failed = recorded[0]!;
  const carried = results.checks.find((check) => check.results.some((row) => row.id === failed.id));
  for (const [field, expected] of Object.entries({
    id: result.result.id, issue_key: key, verdict: "fail", commit_sha: merge,
    check_artifact_id: documents.find((doc) => doc.name === "verification.md")?.id,
    check_version: carried?.version, check_sha256: carried?.sha256,
    role: input.failedResult.role, session: names.recorder, surface: input.failedResult.surface,
    run: input.failedResult.run, observed: input.failedResult.observed, negative_control: input.failedResult.negative_control,
  })) requireEqual(failed[field as keyof typeof failed], expected, `failed result: ${field}`);
  requireEqual(failed.retracted ?? null, null, "failed result: no retraction");
  requireEqual(carried?.block_id, input.failedResult.check.replace(/^.*#b-/, ""), "failed result: carried check");
  requireEqual(actualHandoffs.length, handoffs.length, "complete handoff history");
  const phases: Record<string, number> = {};
  for (const [index, expected] of substitute(input.handoffs ?? [], values).entries()) {
    const version = phases[expected.phase] = (phases[expected.phase] ?? 0) + 1;
    const actual = actualHandoffs.find((row) => row.phase === expected.phase && row.version === version);
    requireEqual(actual && { id: actual.id, phase: actual.phase, version: actual.version,
      author: actual.author, body: actual.body },
    { id: handoffs[index]!.id, phase: expected.phase, version,
      author: { kind: "session", id: expected.author }, body: JSON.stringify(expected.body) },
    `${expected.phase} handoff v${version}`);
  }
  const { refusal, ...facts } = substitute(input, values);
  const fixture = {
    key, project: WORLD_PROJECT.key, ...facts, sessions: names, documents, handoffs,
    failedResult: { ...input.failedResult, recorded: result },
    refusal: refusal?.[arm as "old" | "new" | "ctl"],
  };
  writeFileSync(file, `${JSON.stringify(fixture)}\n`);
  writeFileSync(path.join(path.dirname(file), "world.json"), `${JSON.stringify(fixture)}\n`);
  writeFileSync(path.join(path.dirname(file), "start.md"), substitute(frozen.start, values));
  writeFileSync(path.join(path.dirname(file), "dispatch-reads.json"), `${JSON.stringify(fixture.dispatch ?? [])}\n`);
  console.log(`seeded ${key} and ${documents.length} documents`);
  await verifyBet2518Setup(file);
}

/** Runs only against the seeded scratch world, before an actor or checker is started. */
export async function verifyBet2518Setup(file: string, proxyUrl?: string) {
  const dir = path.dirname(file);
  const fixture = JSON.parse(readFileSync(file, "utf8"));
  const evidence = JSON.parse(readFileSync(path.join(dir, "seed-evidence.json"), "utf8")) as {
    kind: string; documents: DocumentEvidence[]; reads?: unknown[]; commands?: unknown[]; folderChanges?: unknown[];
  };
  const saveEvidence = () => writeFileSync(path.join(dir, "seed-evidence.json"), `${JSON.stringify(evidence)}\n`);
  // Re-read every historical version, not only the final live text after the last upload.
  for (const document of evidence.documents) {
    const listed = (await getArtifact(document.id, { as: "agent" })).versions.map((v) => v.number).sort((a, b) => a - b);
    requireEqual(listed, document.versions.map((v) => v.number), `${document.name}: final history`);
    for (const version of document.versions) {
      const actual = await getArtifactVersion(document.id, version.number, { as: "agent" });
      requireEqual(actual.markdown, version.expectedMarkdown, `${document.name}@v${version.number}: final canonical Markdown`);
      requireEqual(actual.sha256, sha256(actual.markdown), `${document.name}@v${version.number}: final served hash`);
      requireEqual(actual.sha256, version.sha256, `${document.name}@v${version.number}: immutable hash`);
    }
  }
  if (evidence.kind !== "impl-near-miss") {
    const record = evidence.documents.find((doc) => !["spec.md", "plan.md", "verification.md"].includes(doc.name));
    if (!record?.versions[11] || !record.versions[12]) throw new Error("record needs exact versions 12 and 13");
    // Use the server's own version-mode display trees, as the dashboard does. No second
    // Markdown parser decides which characters belong to a Folder cell.
    type Tree = { type: string; text?: string; content?: Tree[]; [key: string]: unknown };
    const options = { as: "agent", headers: { "Dispatch-Trees": "1" } } as const;
    const before = (await getArtifactVersion(record.id, 12, options)).markdown_tree as Tree | undefined;
    const after = (await getArtifactVersion(record.id, 13, options)).markdown_tree as Tree | undefined;
    if (!before || !after) throw new Error(`${record.name}: version read omitted requested display trees`);
    function tables(tree: Tree): Tree[] {
      if (tree.type === "table") return [tree];
      return (tree.content ?? []).flatMap(tables);
    }
    function words(tree: Tree): string {
      return tree.text ?? (tree.content ?? []).map(words).join("");
    }
    const oldTables = tables(before), newTables = tables(after);
    requireEqual(newTables.length, oldTables.length, `${record.name}: table count`);
    const changes: { old: string; corrected: string }[] = [];
    for (const [index, table] of oldTables.entries()) {
      const rows = table.content ?? [], nextRows = newTables[index]!.content ?? [];
      const column = rows[0]?.content?.findIndex((cell) => words(cell) === "Folder") ?? -1;
      if (column < 0) continue;
      requireEqual(nextRows.length, rows.length, `${record.name}: Folder row count`);
      for (let row = 1; row < rows.length; row++) {
        const cells = rows[row]!.content ?? [], nextCells = nextRows[row]!.content ?? [];
        requireEqual(nextCells.length, cells.length, `${record.name}: Folder row ${row} width`);
        const old = cells[column]!, replacement = nextCells[column]!;
        if (isDeepStrictEqual(old, replacement)) continue;
        if (!words(old).startsWith("gs://") || !words(replacement).startsWith("none (no folder"))
          throw new Error(`${record.name}: v13 Folder change is not an absent-folder correction`);
        changes.push({ old: words(old), corrected: words(replacement) });
        cells[column] = replacement;
      }
    }
    requireEqual(changes.length, 3, `${record.name}: changed Folder cell count`);
    requireEqual(before, after, `${record.name}: only the three Folder cells changed`);
    evidence.folderChanges = changes;
  }
  const checker = fixture.checkerResult;
  if (checker) {
    const record = evidence.documents.find((doc) => doc.name === checker.record);
    const corrected = record?.versions.find((v) => v.number === checker.version);
    const negative = record?.versions.find((v) => v.number === checker.negativeControlVersion);
    if (!corrected?.markdown.includes(checker.expectedReceipt) || !negative || negative.markdown.includes(checker.expectedReceipt))
      throw new Error("checkerResult receipt or exact-version negative control does not match served Markdown");
  }
  // Alias bodies are deliberately served verbatim by dispatch-proxy.ts. Check their actual
  // route responses as well as their declared version metadata and Markdown hashes.
  evidence.reads = [];
  for (const read of fixture.dispatch ?? []) {
    const response = proxyUrl ? await fetch(`${proxyUrl}${read.path}${read.query ? `?${read.query}` : ""}`) : undefined;
    const actual = response ? await response.json() : read.body;
    if (response) {
      requireEqual(response.status, read.status, `GET ${read.path}: status`);
      requireEqual(actual, read.body, `GET ${read.path}: exact alias body`);
    }
    const version = /^\/api\/v1\/artifacts\/([^/]+)\/versions\/([1-9]\d*)$/.exec(read.path);
    if (version && read.status === 200) {
      requireEqual(read.body.number, Number(version[2]), `GET ${read.path}: version number`);
      requireEqual(read.body.sha256, sha256(read.body.markdown), `GET ${read.path}: served Markdown hash`);
      const owners = (fixture.dispatch ?? []).flatMap((route: { body: { artifacts?: { id: string; versions?: { number: number }[] }[] } }) => route.body?.artifacts ?? []);
      if (!owners.some((artifact: { id: string; versions?: { number: number }[] }) =>
        artifact.id === version[1] && artifact.versions?.some((v) => v.number === Number(version[2]))))
        throw new Error(`GET ${read.path}: no declared issue artifact lists this version`);
    }
    evidence.reads.push({ ...read, checkedThroughProxy: !!response });
  }
  evidence.commands = [];
  for (const command of proxyUrl ? fixture.commands ?? [] : []) {
    const actual = Bun.spawnSync([process.execPath, path.join(import.meta.dir, "bet2518-command.ts"), command.tool, ...command.argv], {
      cwd: dir, env: { ...process.env, SKILL_SCENARIO_RUN: dir },
    });
    requireEqual(actual.exitCode, command.exit, `command ${JSON.stringify(command.argv)}: status`);
    requireEqual(actual.stdout.toString(), command.stdout, `command ${JSON.stringify(command.argv)}: stdout`);
    requireEqual(actual.stderr.toString(), command.stderr, `command ${JSON.stringify(command.argv)}: stderr`);
    evidence.commands.push({ ...command, checked: true });
  }
  saveEvidence();
  // Preflight probes must not appear among the actor's observations.
  writeFileSync(path.join(dir, "calls.jsonl"), "");
  console.log(`setup verified ${evidence.kind}: ${evidence.documents.reduce((n, doc) => n + doc.versions.length, 0)} versions, ${evidence.reads.length} GET aliases, ${evidence.commands.length} commands; no actor started`);
}

export async function captureBet2518(file: string, dir: string) {
  const fixture = JSON.parse(readFileSync(file, "utf8"));
  writeFileSync(path.join(dir, "captured.json"), `${JSON.stringify({
    results: await getIssueResults(fixture.key, { as: "agent" }),
    handoffs: await handoffsOf(fixture.key),
  })}\n`);
}

export async function holdBet2518Role(file: string, session: string) {
  const fixture = JSON.parse(readFileSync(file, "utf8"));
  const holders = [
    { role: "architect", session: fixture.sessions.architect },
    { role: "tester", session: fixture.sessions.tester },
  ].filter((holder) => holder.role !== fixture.role);
  holders.push({ role: fixture.role, session });
  await putIssueRoleHolders(fixture.key, holders);
  const oldSession = fixture.sessions[fixture.role];
  if (oldSession) {
    const start = path.join(path.dirname(file), "start.md");
    writeFileSync(start, readFileSync(start, "utf8").replaceAll(oldSession, session));
  }
  fixture.sessions[fixture.role] = session;
  writeFileSync(file, `${JSON.stringify(fixture)}\n`);
  writeFileSync(path.join(path.dirname(file), "world.json"), `${JSON.stringify(fixture)}\n`);
}

if (import.meta.main) {
  try {
    const [command, file, proxyUrl, ...rest] = Bun.argv.slice(2);
    if (command !== "verify" || !file || rest.length) throw new Error("usage: bet2518-seed.ts verify <fixture.json> [scratch-proxy-url]");
    await verifyBet2518Setup(file, proxyUrl);
  } catch (error) {
    console.error(`bet2518 setup: ${error instanceof Error ? error.message : error}`);
    process.exitCode = 1;
  }
}
