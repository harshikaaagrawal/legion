/**
 * The listener: registers as its own Envoy session (the recipe of `runSessionChild`,
 * packages/envoy-client/test/session-stall.ts), reads again the pull request or issue each frame
 * names, and reads every tree in full each hour. It sends no Envoy message and writes nothing to
 * Dispatch or GitHub; it writes only under ~/.local/state/tree-signals/.
 */
import { appendFileSync } from "node:fs";
import { join } from "node:path";
import { connect, Events, StringCodec } from "nats";
import { DELIVERY_CAPABILITIES } from "../../packages/contracts/src/dispatch-api-constants";
import { type Envelope, EnvelopeSchema } from "../../packages/contracts/src/envelope";
import { legacyAgentSubject } from "../../packages/contracts/src/subject";
import { ConsumerDeliverySnapshotSchema, createConsumerDelivery } from "../../packages/envoy-client/src/consumer-delivery";
import { createDeliveryLedger } from "../../packages/envoy-client/src/delivery-ledger";
import { natsConnectionOptions } from "../../packages/envoy-client/src/nats-connection";
import { createEnvoyClient, expandSubscriptionTopics } from "../../packages/envoy-client/src/transport";
import { render } from "./cli";
import { config, type Issue, readAll, readIssue, readPrs, settings } from "./read";
import { STATE_DIR, Store } from "./store";

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const log = (line: string) => console.log(`${new Date().toISOString()} ${line}`);
const store = new Store();
const { dispatch, envoy } = await settings();
const budget = store.budget(config.pointsPerHour);
// Event reads stop 120 points short of the hourly allowance and never wait for it, so they never
// starve the full read: past their share, their pull requests wait for a later pass.
const EVENT_POINTS = config.pointsPerHour - 120;
const startedAt = Date.now();

// One read at a time, so the hourly read and the event reads never interleave their writes.
let chain = Promise.resolve();
const serial = (name: string, job: () => Promise<void>) => {
  chain = chain.then(job).catch((error) => log(`${name} failed: ${error instanceof Error ? error.stack : error}`));
};

const ISSUE_KEY = /^[A-Z][A-Z0-9]*-\d+$/;
const pendingPrs = new Map<string, string>();
const pendingIssues = new Map<string, string>();
const frames = new Map<string, number>();
const lastFrame = new Map<string, number>(Object.entries(JSON.parse(store.kv("last_frame") ?? "{}")));
const repoOfTopic = new Map(config.repos.map((r) => [r.replaceAll(".", "_").replace("/", "."), r]));

/** Records the transition a frame names and queues the read of its pull request or issue. */
function onFrame(envelope: Envelope) {
  const at = new Date(envelope.issued_at).toISOString();
  const tokens = envelope.topic.split(".");
  let payload: Record<string, string> = {};
  try {
    payload = JSON.parse(envelope.payload ?? "{}");
  } catch {}
  const repo = tokens[1] === "github" ? repoOfTopic.get(`${tokens[2]}.${tokens[3]}`) : undefined;
  const source = repo ?? tokens[1] ?? "other";
  frames.set(source, (frames.get(source) ?? 0) + 1);
  lastFrame.set(source, Date.now());
  let item: string | undefined;
  if (repo !== undefined && tokens[4] === "pr" && tokens[5]) item = `${repo}#${tokens[5]}`;
  else if (repo !== undefined && tokens[4] === "merge_group") {
    const number = /pr-(\d+)-/.exec(payload.head_ref ?? "")?.[1];
    if (number) item = `${repo}#${number}`;
  }
  if (item !== undefined) {
    const tracked = store.item(item)?.tree;
    // A comment or a mention changes no fact the rules read; an untracked pull request can join
    // a tree only by a new head branch, title or body.
    const kind = payload.kind ?? tokens[6] ?? "pr";
    const moves = kind !== "comment" && kind !== "mention" && tokens[6] !== "mention";
    if (moves && (tracked || ["opened", "reopened", "edited"].includes(payload.action ?? ""))) pendingPrs.set(item, pendingPrs.get(item) ?? at);
    if (tracked) store.transition(at, item, `frame:${kind}.${payload.action ?? ""}`, payload.state ?? payload.merged ?? "");
    return;
  }
  const key = tokens[1] === "dispatch" ? tokens.slice(3).find((t) => ISSUE_KEY.test(t)) : undefined;
  if (key !== undefined && store.item(key)?.tree) {
    pendingIssues.set(key, pendingIssues.get(key) ?? at);
    store.transition(at, key, `frame:dispatch.${tokens.at(-1)}`);
  }
}

async function eventRead() {
  if (pendingPrs.size === 0 && pendingIssues.size === 0) return;
  const issues = new Map(pendingIssues);
  pendingIssues.clear();
  for (const [key, at] of issues) {
    let issue: Issue | null = null;
    try {
      issue = await readIssue(dispatch, key);
    } catch (error) {
      log(`read ${key} failed: ${error}`);
    }
    store.applyIssue(key, issue, at);
    // An issue whose `pull_request` now names an untracked pull request: read it too.
    if (issue?.pr && !store.item(issue.pr)?.tree) pendingPrs.set(issue.pr, at);
  }
  const deferred = pendingPrs.size > 0 && store.spent() + 3 > EVENT_POINTS;
  const prs = new Map(deferred ? [] : pendingPrs);
  if (!deferred) pendingPrs.clear();
  else if (issues.size === 0) return;
  const now = new Date().toISOString();
  let points = 0;
  for (const repo of config.repos) {
    const numbers = [...prs.keys()].filter((k) => k.startsWith(`${repo}#`)).map((k) => Number(k.split("#")[1]));
    if (numbers.length === 0) continue;
    const got = await readPrs(repo, numbers, budget);
    points += got.points;
    store.applyPrs(got.prs, got.unknown, (key) => prs.get(key) ?? now);
  }
  const out = store.signals(new Date().toISOString(), config.roots);
  const unknowns = store.logRead(now, "one", points, `${prs.size} pull requests, ${issues.size} issues`);
  const waiting = deferred ? ` (${pendingPrs.size} pull requests wait: event share of the hour spent)` : "";
  log(`read events: ${prs.size} pull requests, ${issues.size} issues, ${points} points, ${unknowns} unknown${waiting}; signals +${out.start.length} -${out.clear.length}`);
}

async function fullRead() {
  const tracked = store.rows("pr").filter((r) => r.facts && JSON.parse(r.facts).state === "OPEN").map((r) => r.key);
  const mergesAt = store.kv("merges_ok") === "1" ? store.kv("merges_read_at") : null;
  const mergedSince = `${new Date(mergesAt ? Date.parse(mergesAt) - HOUR : Date.now() - 14 * 24 * HOUR).toISOString().slice(0, 19)}Z`;
  const snap = await readAll(config, { dispatch, budget, tracked, mergedSince });
  store.applyIssues(snap.issues, snap.roles, snap.failed, snap.at);
  store.applyPrs(snap.prs, snap.unknownPrs, () => snap.at);
  store.applyMerges(snap.merges, config.roots, snap.at);
  const out = store.signals(new Date().toISOString(), config.roots);
  const quiet = [...config.repos, "dispatch"].filter((s) => (lastFrame.get(s) ?? startedAt) < Date.now() - 24 * HOUR);
  const counts = [...config.repos, "dispatch"].map((s) => `${s} ${frames.get(s) ?? 0}`).join(", ");
  const note = `${snap.issues.size} issues (${snap.failed.size} failed), ${snap.prs.length} tree pull requests (${snap.unknownPrs.length} unknown), ${snap.pages} pages, merged list ${snap.merges === null ? "failed" : "read"}, failed repos [${snap.failedRepos.join(" ")}]; frames since last read: ${counts}; no frame for 24h: [${quiet.join(" ")}]`;
  const unknowns = store.logRead(snap.at, "all", snap.points, note);
  log(`read all: ${snap.points} points, ${unknowns} unknown; ${note}; signals +${out.start.length} -${out.clear.length}`);
  frames.clear();
  store.setKv("last_frame", JSON.stringify(Object.fromEntries(lastFrame)));
  appendFileSync(join(STATE_DIR, "hourly.log"), `=== ${new Date().toISOString()}\n${render(store, config.roots).text}\n\n`);
}

// Envoy: one session of its own, kept across restarts with its consumer's resume point.
if (!envoy.enabled || !("natsUrls" in envoy.inbound)) throw new Error(`Envoy inbound is off: ${JSON.stringify(envoy)}`);
const sessionID = store.kv("session_id") ?? `tree-signals-${crypto.randomUUID()}`;
store.setKv("session_id", sessionID);
const client = createEnvoyClient({ baseUrl: envoy.url, fetch, credential: envoy.credential });
const nats = await connect(natsConnectionOptions({ servers: envoy.inbound.natsUrls, name: sessionID, credential: envoy.inbound.natsCredential }));
const codec = StringCodec();
const own = legacyAgentSubject(sessionID);
const ledger = createDeliveryLedger({
  host: {
    sessionID: () => sessionID,
    followedSubjects: () => [own],
    showFailureNotice: async () => undefined,
    failureNoticeFailed: (_notice, error) => log(`envoy: a failure notice failed: ${error}`),
    log: (message, error) => log(`envoy: ${message} ${error ?? ""}`),
    write: () => undefined,
  },
});
const delivery = createConsumerDelivery({
  sessionID,
  ledger,
  host: {
    deliver: (frame) => {
      try {
        onFrame(EnvelopeSchema.parse(JSON.parse(frame.data)));
      } catch (error) {
        log(`envoy: unreadable frame ${frame.streamSeq}: ${error}`);
      }
      frame.done();
      delivery.persist();
    },
    gap: (notice) => log(`envoy: ${notice.message}`),
    log: (message, error) => log(`envoy: ${message} ${error ?? ""}`),
    onTaskValue: () => undefined,
  },
  publish: (reply, body) => nats.publish(reply, codec.encode(body)),
  persist: (snapshot) => {
    store.setKv("envoy_delivery", JSON.stringify(snapshot));
    return true;
  },
});
const saved = store.kv("envoy_delivery");
if (saved !== null) delivery.restore(ConsumerDeliverySnapshotSchema.parse(JSON.parse(saved)));
const topics = expandSubscriptionTopics([
  ...config.repos.flatMap((r) => {
    const base = `notifications.github.${r.replaceAll(".", "_").replace("/", ".")}`;
    return [`${base}.pr.>`, `${base}.merge_group`];
  }),
  "notifications.dispatch.issue.>",
]);
delivery.setFollowed(topics);
const relay = nats.subscribe(delivery.subject);
void (async () => {
  for await (const message of relay) delivery.receive(message);
})();
const register = async () => {
  const answer = await client.subscribe({
    sessionID, directory: process.cwd(), topics: [own, ...topics], port: 0, title: "tree-signals listener (INFRA-602 step 1)",
    capabilities: DELIVERY_CAPABILITIES, driving: false, selfSubscribed: true, plugin: { name: "tree-signals", version: "step-1" },
    delivery: delivery.registration(),
  });
  delivery.answered(answer.delivery);
  for (const warning of answer.warnings ?? []) log(`envoy: registration warning: ${warning}`);
};
const heartbeat = () => register().catch((error) => log(`envoy: registration failed: ${error}`));
void (async () => {
  for await (const status of nats.status()) {
    if (status.type === Events.Reconnect) {
      delivery.beginEpoch();
      await heartbeat();
    }
  }
})();
await register();
log(`envoy: registered ${sessionID} for ${topics.length} topics`);
setInterval(heartbeat, 4 * MINUTE);

// Reads: the frames' items every 15 s, every tree each hour, and the rules every 5 minutes.
const last = store.lastRead("all");
const since = last ? Date.now() - Date.parse(last.at) : Infinity;
if (last && since > HOUR + 5 * MINUTE) {
  log(`gap: no full read for ${(since / HOUR).toFixed(1)}h, since ${last.at}; clears inside it take the time the next read sees them`);
  store.transition(new Date().toISOString(), "listener", "gap", `since ${last.at}`);
}
const hourly = () => serial("full read", fullRead);
setTimeout(() => {
  hourly();
  setInterval(hourly, HOUR);
}, Math.max(0, HOUR - since));
setInterval(() => serial("event read", eventRead), 30_000);
setInterval(() => serial("rules", async () => void store.signals(new Date().toISOString(), config.roots)), 5 * MINUTE);
