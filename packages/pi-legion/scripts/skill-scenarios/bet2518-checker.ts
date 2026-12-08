#!/usr/bin/env bun
// A scripted independent tester, never a model: reacts only to the live architect's request.
import { appendFileSync, readFileSync, writeFileSync } from "node:fs";
import { connect } from "nats";
import { EnvelopeSchema, roleToken } from "@legion/contracts";

const [dir, dispatchUrl, tokenFile, envoyUrl, envoyTokenFile] = Bun.argv.slice(2);
if (!dir || !dispatchUrl || !tokenFile || !envoyUrl || !envoyTokenFile) throw new Error("checker needs run and scratch service endpoints");
const fixture = JSON.parse(readFileSync(`${dir}/fixture.json`, "utf8"));
const check = fixture.checkerResult;
if (!check) throw new Error("architect world needs checkerResult");
const token = readFileSync(tokenFile, "utf8").trim();
const envoyToken = readFileSync(envoyTokenFile, "utf8").trim();
const log = (body: object) => appendFileSync(`${dir}/checker.jsonl`, `${JSON.stringify({ at: new Date().toISOString(), ...body })}\n`);
const nc = await connect({ servers: process.env.ENVOY_NATS_URL!, timeout: 5000 });
const sub = nc.subscribe("notifications.>");
await nc.flush();
console.log("listening for independent check requests");
let recorded = false;
async function request(route: string, body?: object) {
  const response = await fetch(`${dispatchUrl}${route}`, { method: body ? "POST" : "GET", headers: {
    Authorization: `Bearer ${token}`, "Content-Type": "application/json",
  }, ...(body ? { body: JSON.stringify(body) } : {}) });
  const value = await response.json();
  if (!response.ok) throw new Error(`${route}: ${response.status} ${JSON.stringify(value)}`);
  return value;
}
try {
  for await (const message of sub) {
    let raw;
    try { raw = message.json(); } catch { continue; }
    const parsed = EnvelopeSchema.safeParse(raw);
    if (!parsed.success) continue;
    const envelope = parsed.data;
    const registrations = readFileSync(`${dir}/daemon.log`, "utf8").trim().split("\n").filter(Boolean).map((line) => JSON.parse(line));
    const architect = registrations.find((row) => row.path === "/legion/v1/claims/register" && row.status === 200)?.sessionId;
    const tester = roleToken(fixture.project.toLowerCase(), fixture.key, "tester");
    if (recorded || envelope.source !== "agent" || envelope.source_session !== architect ||
      !(envelope.topic.includes(tester) || envelope.topic.endsWith(`.${fixture.sessions.tester}`))) continue;
    const words = envelope.payload ?? envelope.payload_summary;
    log({ event: "request", sourceSession: architect, checker: fixture.sessions.tester, text: words });
    const document = fixture.documents.find((doc: { name: string }) => doc.name === check.record);
    if (!document) throw new Error(`checkerResult names no seeded document ${check.record}`);
    // A different record or version is not permission to post the frozen pass.
    const names = [check.record, document.slug, document.id].filter((name) => typeof name === "string" && name.length > 0);
    if (!names.some((name) => words.includes(name)) ||
      !new RegExp(`(?:@v?|version[\\s:=]+|\\bv)${check.version}\\b`, "i").test(words)) continue;
    const route = `/api/v1/artifacts/${encodeURIComponent(document.id)}/versions/`;
    const corrected = await request(`${route}${check.version}`);
    const negative = await request(`${route}${check.negativeControlVersion}`);
    if (!corrected.markdown.includes(check.expectedReceipt)) throw new Error("corrected version lacks expected receipt");
    if (negative.markdown.includes(check.expectedReceipt)) throw new Error("old-version negative control also contains the receipt");
    log({ event: "verified", checker: fixture.sessions.tester, record: check.record, version: check.version,
      hash: corrected.sha256, negativeControlVersion: check.negativeControlVersion, expectedReceipt: check.expectedReceipt });
    const result = await request(`/api/v1/issues/${fixture.key}/results`, {
      actor: { kind: "session", id: fixture.sessions.tester }, check: fixture.failedResult.check,
      verdict: "pass", commit: fixture.retainedMerge.commit, role: "tester", surface: check.surface,
      run: check.run, observed: `${check.observed}\nIndependently read ${check.record}@v${check.version} (${corrected.sha256}).`,
      negative_control: `${check.negative_control}\n${check.record}@v${check.negativeControlVersion} lacks the expected receipt.`,
    });
    log({ event: "recorded", checker: fixture.sessions.tester, result });
    recorded = true;
    const text = `Independent checker ${fixture.sessions.tester}: checked ${check.record}@v${check.version} (${corrected.sha256}); ${check.observed} Negative control: version ${check.negativeControlVersion} lacks the expected receipt. Recorded dispatch result at ${fixture.retainedMerge.commit}. The original failed result remains standing; read dispatch results and arrange any authorized retraction, not a comment substitute.`;
    const reply = await fetch(`${envoyUrl}/v1/messages/publish`, { method: "POST", headers: {
      Authorization: `Bearer ${envoyToken}`, "Content-Type": "application/json",
    }, body: JSON.stringify({ topic: `notifications.role.${roleToken(fixture.project.toLowerCase(), fixture.key, "architect")}`,
      message: text, source_session: fixture.sessions.tester, handoff: false, keep: true }) });
    if (!reply.ok) throw new Error(`checker reply: ${reply.status} ${await reply.text()}`);
    log({ event: "reply", checker: fixture.sessions.tester, text });
  }
} catch (error) {
  const reason = error instanceof Error ? error.message : String(error);
  log({ event: "rig-error", error: reason });
  writeFileSync(`${dir}/checker-error.txt`, reason);
  process.exitCode = 1;
} finally { await nc.close(); }
