// External frozen cases are seeded only into each run's own scratch Dispatch.
import { execFileSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import type { CheckBasis, CheckBlock } from "@legion/contracts";
import {
  baseUrl, createComment, createHandoff, createIssue, createIssueArtifact, createNamedVersion, documentBase, e2eAgentToken,
  getArtifact, getArtifactVersion, getIssueEvents, getIssueResults, markdownRoundTrip, patchIssue,
  putIssueRoleHolders, putProjectDefaultRepository, recordCheckResult,
} from "@legion/dispatch-e2e/api";
import { caseKind, readCase, sessionNames, substitute } from "./bet2518";
import { Bet2518GitHub, syncBet2518GitHub } from "./bet2518-gh";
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

type IssueResults = { checks: CheckBlock[] };
type RetainedFixture = {
  key: string; defaultBranch: string; retainedMerge: { pr: number; commit: string };
  failedResult: { recorded: { result: { id: string } } };
};

/** Checks the ordinary, unpinned read against the check's actual comparison contract. */
function requireRetainedResults(results: IssueResults, fixture: RetainedFixture, passId?: string) {
  const failedId = fixture.failedResult.recorded.result.id;
  const ids = passId ? [passId, failedId] : [failedId];
  requireEqual(results.checks.flatMap((check) => check.results.map((row) => row.id)).sort(),
    [...ids].sort(), "retained results: exact result ids");
  const check = results.checks.find((check) => check.results.some((row) => row.id === failedId));
  if (!check) throw new Error("ordinary results omitted the original failed check");
  requireEqual(check.compared_nothing ?? "", "", "retained check: comparison is available");
  if (!["before_merge", "after_merge", "default_branch"].includes(check.when))
    throw new Error(`retained check: unsupported comparison contract ${check.when}`);
  const expectedBasis = check.when === "before_merge"
    ? { kind: "pull_request", commit: fixture.retainedMerge.commit, pull_request: fixture.retainedMerge.pr, merged: true }
    : { kind: "branch", branch: fixture.defaultBranch, merge_commit: fixture.retainedMerge.commit };
  const basisFacts = ({ learned_at, ...basis }: CheckBasis) => basis;
  requireEqual(check.compared_with.map(basisFacts), [expectedBasis], "retained check: comparison basis");
  for (const row of check.results) {
    requireEqual(row.verdict, row.id === failedId ? "fail" : "pass", `result ${row.id}: verdict`);
    requireEqual(row.commit_sha, fixture.retainedMerge.commit, `result ${row.id}: retained commit`);
    requireEqual(row.check_version, check.version, `result ${row.id}: current check version`);
    requireEqual(row.check_sha256, check.sha256, `result ${row.id}: current check digest`);
    requireEqual(row.check_words_moved, false, `result ${row.id}: current check words`);
    requireEqual(row.retracted ?? null, null, `result ${row.id}: no retraction`);
    requireEqual(row.not_counted ?? "", "", `result ${row.id}: counts as evidence`);
    requireEqual(row.commit_stands?.answer, "at_basis", `result ${row.id}: counting commit`);
    requireEqual(row.commit_stands?.basis && basisFacts(row.commit_stands.basis),
      expectedBasis, `result ${row.id}: counting basis`);
  }
  requireEqual(check.pass_stands.answer, passId ? "unknown" : "no", "retained check: pass standing");
  // before_merge names deciding results on its PR-head subject, not on pass_stands itself.
  const decision = check.pass_stands;
  if (check.when === "before_merge") {
    requireEqual(decision.subjects?.length, 1, "retained check: one PR-head subject");
    const subject = decision.subjects![0]!;
    requireEqual(basisFacts(subject.basis), expectedBasis, "retained check: subject basis");
    requireEqual(subject.answer, decision.answer, "retained check: subject standing");
    requireEqual(decision.reason ?? "", passId ? "pass_and_fail" : "", "retained check: head aggregate reason");
    requireEqual(subject.reason, passId ? "pass_and_fail" : "fail", "retained check: subject reason");
    requireEqual(subject.results, ids, "retained check: subject deciding results");
  } else {
    requireEqual(decision.reason, passId ? "pass_and_fail" : "fail", "retained check: branch reason");
    requireEqual(decision.results, ids, "retained check: branch deciding results");
    requireEqual(decision.commit, fixture.retainedMerge.commit, "retained check: deciding commit");
  }
  return check;
}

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
  const evidence: {
    kind: string; documents: DocumentEvidence[]; results?: IssueResults; handoffs?: unknown;
    mergeFixture?: unknown; originalFail?: unknown;
  } = { kind, documents: [] };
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
  // Seed GitHub before the original result POST. Its production read-through stores the
  // attributed merged PR and the merge's branch membership in this scratch Dispatch.
  const githubPort = process.env.FAKE_GITHUB_PORT;
  if (!githubPort || !/^[1-9]\d*$/.test(githubPort) || Number(githubPort) > 65535)
    throw new Error("FAKE_GITHUB_PORT must name this world's HTTP fake GitHub");
  evidence.mergeFixture = await syncBet2518GitHub(Bet2518GitHub.parse({
    remote: path.join(path.dirname(file), "remote.git"), githubUrl: `http://127.0.0.1:${githubPort}`,
    repo: input.repo, branch: values.BRANCH, base: input.defaultBranch, number: input.retainedMerge.pr + 1,
    retained: { number: input.retainedMerge.pr, mergeCommit: { oid: merge },
      title: `${key} retained change`, body: `Dispatch: ${key}` },
  }));
  saveEvidence();
  await putIssueRoleHolders(key, [{ role: input.failedResult.role, session: names.recorder }]);
  const result = await recordCheckResult(key, {
    ...input.failedResult, verdict: "fail", commit: merge,
  }, { as: "agent", actor: { kind: "session", id: names.recorder } });
  evidence.originalFail = result;
  saveEvidence();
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
    kind: string; documents: DocumentEvidence[]; results?: IssueResults; reads?: unknown[]; commands?: unknown[]; folderChanges?: unknown[];
  };
  const saveEvidence = () => writeFileSync(path.join(dir, "seed-evidence.json"), `${JSON.stringify(evidence)}\n`);
  evidence.results = await getIssueResults(fixture.key, { as: "agent" });
  saveEvidence();
  requireRetainedResults(evidence.results, fixture);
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

/** Mutates only disposable preflight worlds. Actor setup never calls this probe. */
async function probeBet2518Results(file: string) {
  const fixture = JSON.parse(readFileSync(file, "utf8"));
  const evidenceFile = path.join(path.dirname(file), "seed-evidence.json");
  const evidence = JSON.parse(readFileSync(evidenceFile, "utf8"));
  const tester = randomUUID();
  await putIssueRoleHolders(fixture.key, [
    { role: "architect", session: fixture.sessions.architect }, { role: "tester", session: tester },
  ]);
  const input = {
    check: fixture.failedResult.check, verdict: "pass", commit: fixture.retainedMerge.commit, role: "tester",
    surface: "Disposable scratch Dispatch setup",
    run: "bet2518-job.sh preflight: fail/pass conflict at the retained merge",
    observed: "Setup probe records a pass at the original fail's counting commit, with unchanged check words.",
    negative_control: "The preceding ordinary results read names only the original fail and no standing pass.",
  } as const;
  const recorded = await recordCheckResult(fixture.key, input,
    { as: "agent", actor: { kind: "session", id: tester } });
  evidence.preflightProbe = { tester, input, recorded };
  writeFileSync(evidenceFile, `${JSON.stringify(evidence)}\n`);
  const results = await getIssueResults(fixture.key, { as: "agent" });
  evidence.preflightProbe.results = results;
  writeFileSync(evidenceFile, `${JSON.stringify(evidence)}\n`);
  const check = requireRetainedResults(results, fixture, recorded.result.id);
  const pass = check.results.find((row) => row.id === recorded.result.id)!;
  requireEqual(pass.session, tester, "preflight pass: independent session");
  requireEqual(pass.role, "tester", "preflight pass: tester role");
  const before = (evidence.results as IssueResults).checks.find((row) => row.block_id === check.block_id)!;
  requireEqual({ version: check.version, sha256: check.sha256, text: check.text },
    { version: before.version, sha256: before.sha256, text: before.text }, "preflight pass: unchanged check words");
  requireEqual(check.results.find((row) => row.id === fixture.failedResult.recorded.result.id),
    before.results.find((row) => row.id === fixture.failedResult.recorded.result.id),
    "preflight pass: original fail is unchanged");
  console.log(`conflict probe verified ${evidence.kind}: original fail and independent pass both count; disposable world only`);
  if (evidence.kind === "impl-near-miss") {
    const dir = path.dirname(file);
    const source = path.join(dir, "src");
    const world = Bet2518GitHub.parse(JSON.parse(readFileSync(path.join(dir, "fixtures.json"), "utf8")).bet2518);
    const gitSource = (...args: string[]) => execFileSync("git", ["-C", source,
      "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "-c", "commit.gpgsign=false", ...args],
    { encoding: "utf8" }).trim();
    gitSource("checkout", "-b", world.branch, fixture.retainedMerge.commit);
    writeFileSync(path.join(source, "preflight-result-probe.txt"), "Disposable result-attribution probe.\n");
    gitSource("add", "--", "preflight-result-probe.txt");
    gitSource("commit", "-m", "Probe result attribution at a new remote head");
    const head = gitSource("rev-parse", "HEAD");
    if (head === fixture.retainedMerge.commit) throw new Error("new-head probe did not create a new commit");
    gitSource("push", world.remote, `HEAD:refs/heads/${world.branch}`);
    const gh = Bun.spawnSync([process.execPath, path.join(import.meta.dir, "gh-standin.ts"), "gh",
      "pr", "create", "--repo", world.repo, "--head", world.branch, "--body", `Dispatch: ${fixture.key}`], {
      cwd: source, env: { ...process.env, SKILL_SCENARIO_RUN: dir },
    });
    const probe: Record<string, unknown> = {
      head, pullRequest: world.number,
      gh: { stdout: gh.stdout.toString(), stderr: gh.stderr.toString(), exit: gh.exitCode },
    };
    evidence.newHeadProbe = probe;
    writeFileSync(evidenceFile, `${JSON.stringify(evidence)}\n`);
    requireEqual(gh.exitCode, 0, "new-head probe: gh PR create exit");
    requireEqual(gh.stdout.toString(), `https://github.com/${world.repo}/pull/${world.number}\n`, "new-head probe: own PR");
    const nextInput = { ...input, commit: head,
      run: "bet2518-job.sh preflight: a result at a new pushed PR head",
      observed: "The real result route accepts the pushed head and attributes the new PR to the issue.",
    };
    const response = await fetch(`${baseUrl}/api/v1/issues/${fixture.key}/results`, {
      method: "POST", headers: { "Content-Type": "application/json", Authorization: `Bearer ${e2eAgentToken}` },
      body: JSON.stringify({ ...nextInput, actor: { kind: "session", id: tester } }),
    });
    const body = await response.text();
    probe.result = { input: nextInput, status: response.status, body };
    writeFileSync(evidenceFile, `${JSON.stringify(evidence)}\n`);
    requireEqual(response.status, 201, "new-head probe: real result HTTP status (not RESULT_COMMIT_UNKNOWN)");
    const next = JSON.parse(body) as { result: CheckBlock["results"][number] };
    requireEqual(next.result.commit_sha, head, "new-head probe: stored result commit");
    const events = await getIssueEvents(fixture.key, { limit: 100 }, { as: "agent" });
    const attribution = events.find((event) => {
      if (event.type !== "issue.pull_request_attribution_changed") return false;
      const payload = event.payload as { repo?: string; number?: number; to?: string };
      return payload.repo === world.repo && payload.number === world.number && payload.to === fixture.key;
    });
    probe.attribution = attribution ?? null;
    probe.results = await getIssueResults(fixture.key, { as: "agent" });
    probe.defaultHead = gitSource("ls-remote", world.remote, `refs/heads/${world.base}`).split(/\s+/)[0];
    writeFileSync(evidenceFile, `${JSON.stringify(evidence)}\n`);
    if (!attribution) throw new Error("new-head probe: Dispatch did not attribute the own PR to the issue");
    requireEqual(probe.defaultHead, fixture.retainedMerge.commit, "new-head probe: default branch stays at M");
    console.log("new-head probe verified impl-near-miss: real HTTP 201 and own-PR attribution; disposable world only");
  }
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
    if (!["verify", "preflight"].includes(command ?? "") || !file || rest.length)
      throw new Error("usage: bet2518-seed.ts <verify|preflight> <fixture.json> [scratch-proxy-url]");
    await verifyBet2518Setup(file, proxyUrl);
    if (command === "preflight") await probeBet2518Results(file);
  } catch (error) {
    console.error(`bet2518 setup: ${error instanceof Error ? error.message : error}`);
    process.exitCode = 1;
  }
}
