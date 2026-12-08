// External frozen cases are seeded only into each run's own scratch Dispatch.
import { readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import {
  createComment, createHandoff, createIssue, createIssueArtifact, createNamedVersion, editArtifact,
  getArtifactVersion, getIssueResults, patchIssue, putIssueRoleHolders, putProjectDefaultRepository, recordCheckResult,
} from "@legion/dispatch-e2e/api";
import { caseKind, readCase, sessionNames, substitute } from "./bet2518";
import { WORLD_PROJECT } from "./rig-world";
import { handoffsOf, PERSON } from "./seed-dispatch";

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
  for (const document of documentsToSeed) {
    const artifact = document.name === "spec.md" ? { id: created.primary_artifact_id, slug: "spec" }
      : (await createIssueArtifact(key, { name: document.name, content: document.versions[0]! }, agent)).artifact;
    const id = artifact.id;
    const versions: number[] = [];
    const hashes: Record<number, string> = {};
    for (const [index, body] of document.versions.entries()) {
      if (index > 0) {
        const previous = document.versions[index - 1]!;
        if (previous === body) await createNamedVersion(id, `Record version ${index + 1}`, agent);
        else await editArtifact(id, {
          ops: [{ op: "replace", find: previous, with: body }], summary: `Record version ${index + 1}`,
        }, agent);
      }
      const number = index + 1;
      const read = await getArtifactVersion(id, number, { as: "agent" });
      if (read.markdown.trimEnd() !== body.trimEnd()) throw new Error(`${document.name}: seeded version differs from frozen body`);
      if (!read.sha256) throw new Error(`${document.name}: version read carries no stored hash`);
      hashes[number] = read.sha256;
      versions.push(number);
    }
    documents.push({ name: document.name, id, slug: artifact.slug, versions, hashes });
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
