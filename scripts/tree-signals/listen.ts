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
import { handleFrame, Inbox, passFits } from "./frames";
import { config, readAll, readIssue, readPrs, settings } from "./read";
import { STATE_DIR, Store } from "./store";

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
const log = (line: string) => console.log(`${new Date().toISOString()} ${line}`);
const store = new Store();
const { dispatch, envoy } = await settings();
const budget = store.budget(config.pointsPerHour);
const startedAt = Date.now();

// One read at a time, so the hourly read and the event reads never interleave their writes.
let chain = Promise.resolve();
const serial = (name: string, job: () => Promise<void>) => {
  chain = chain.then(job).catch((error) => log(`${name} failed: ${error instanceof Error ? error.stack : error}`));
};

const inbox = new Inbox(config.repos, (key) => Boolean(store.item(key)?.tree), config.defaultBranches);
inbox.restore(JSON.parse(store.kv("pending") ?? "[]"));
const keepPending = () => store.setKv("pending", JSON.stringify(inbox.snapshot()));
const frames = new Map<string, number>();
const lastFrame = new Map<string, number>(Object.entries(JSON.parse(store.kv("last_frame") ?? "{}")));

/** Counts a frame, records the transition it names and keeps the read it asks for, all before
 *  the frame is acknowledged. */
function onFrame(envelope: Envelope) {
  const { source, transition } = inbox.take(envelope);
  frames.set(source, (frames.get(source) ?? 0) + 1);
  lastFrame.set(source, Date.now());
  if (transition) store.event(transition.at, transition.item, transition.kind, transition.detail);
  keepPending();
}

const readOrNull = (key: string) =>
  readIssue(dispatch, key).catch((error) => {
    log(`read ${key} failed: ${error}`);
    return null;
  });

/** What an event pass reserves for `prs`: each batch's estimate, or the most a batch has cost. */
function passCost(prs: Iterable<string>) {
  const counts = new Map<string, number>();
  for (const k of prs) counts.set(k.split("#")[0] ?? "", (counts.get(k.split("#")[0] ?? "") ?? 0) + 1);
  let cost = 0;
  for (const n of counts.values()) for (let i = 0; i < n; i += 25) cost += Math.max(2 + Math.ceil(Math.min(25, n - i) / 4), Number(store.kv("cost:batch") ?? 0));
  return cost;
}

async function eventRead() {
  if (inbox.prs.size + inbox.issues.size + inbox.pushes.size + inbox.based.size === 0) return;
  const { prs, issues, pushes, based } = inbox.begin();
  let joined = 0;
  for (const [key, at] of issues) {
    // New children and blockers of a tree issue join its tree once read, at every level, and the
    // pull requests they name are read too.
    const out = await store.applyIssue(key, await readOrNull(key), at, readOrNull);
    joined += out.joined.length;
    for (const pr of out.prs) prs.set(pr, prs.get(pr) ?? at);
  }
  // A push to a default branch can make an approved pull request conflict: read each for `mergeable`.
  for (const [repo, at] of pushes) for (const key of store.basePrs(repo)) based.set(key, based.get(key) ?? at);
  for (const [key, at] of based) prs.set(key, prs.get(key) ?? at);
  // A pass runs whenever the hour holds its cost; the next full read's cost is kept back only
  // when that read is due within the pass.
  const last = store.lastRead("all");
  const fullCost = Number(store.kv("cost:full") ?? 110);
  const deferred = prs.size > 0 && !passFits(store.spent(), passCost(prs.keys()), config.pointsPerHour, fullCost, (last ? Date.parse(last.at) + HOUR : 0) - Date.now());
  if (deferred) {
    for (const [key, at] of prs) inbox.queue(key, at);
    for (const [key, at] of based) inbox.queue(`base:${key}`, at);
  }
  const now = new Date().toISOString();
  const oldest = Math.round((Date.now() - Math.min(Date.now(), ...[...prs.values()].map((t) => Date.parse(t)))) / 1000);
  let points = 0;
  for (const repo of deferred ? [] : config.repos) {
    const numbers = [...prs.keys()].filter((k) => k.startsWith(`${repo}#`)).map((k) => Number(k.split("#")[1]));
    if (numbers.length === 0) continue;
    const got = await readPrs(repo, numbers, budget);
    points += got.points;
    const read = got.prs.map((pr) => (based.has(pr.key) ? { ...pr, basePushAt: based.get(pr.key) } : pr));
    store.applyPrs(read, got.unknown, new Date().toISOString());
    // GitHub computes `mergeable` after it is asked: an UNKNOWN is asked again for ten minutes.
    for (const pr of read) if (pr.basePushAt && pr.mergeable === "UNKNOWN" && Date.now() - Date.parse(pr.basePushAt) < 10 * MINUTE) inbox.queue(`base:${pr.key}`, pr.basePushAt);
  }
  inbox.end();
  keepPending();
  if (deferred && issues.size === 0) return;
  const out = store.signals(new Date().toISOString(), config.roots);
  const read = deferred ? 0 : prs.size;
  const unknowns = store.logRead(now, "one", points, `${read} pull requests, ${issues.size} issues, ${joined} joined`);
  const waits = deferred ? ` (${inbox.prs.size} pull requests wait: the hour holds too few points; oldest frame ${oldest} s)` : ` (oldest frame ${oldest} s)`;
  const base = pushes.size > 0 ? `, ${based.size} read for a push to ${[...pushes.keys()].join(" ")}` : "";
  log(`read events: ${read} pull requests${base}, ${issues.size} issues, ${joined} issues joined a tree, ${points} points, ${unknowns} unknown${waits}; signals +${out.start.length} -${out.clear.length}`);
}

async function fullRead() {
  const tracked = store.reconcilePrs();
  const mergesAt = store.kv("merges_ok") === "1" ? store.kv("merges_read_at") : null;
  const mergedSince = `${new Date(mergesAt ? Date.parse(mergesAt) - HOUR : Date.now() - 14 * 24 * HOUR).toISOString().slice(0, 19)}Z`;
  // Frames that arrive during the read are held, and read once its snapshot is stored.
  inbox.hold();
  try {
    const snap = await readAll(config, { dispatch, budget, tracked, mergedSince });
    store.setKv("cost:full", String(Math.max(snap.points, Number(store.kv("cost:full") ?? 0))));
    store.applyIssues(snap.issues, snap.roles, snap.failed, snap.at);
    store.applyPrs(snap.prs, snap.unknownPrs, snap.at, snap.failed.size > 0);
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
  } finally {
    inbox.release();
  }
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
    // A frame is acknowledged only once its read and transition are stored; a failed write throws,
    // and the consumer offers the frame again.
    deliver: (frame) => {
      handleFrame(frame, (data) => EnvelopeSchema.parse(JSON.parse(data)), onFrame, log);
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
    const main = (config.defaultBranches as Record<string, string>)[r] ?? "main";
    return [`${base}.pr.>`, `${base}.merge_group`, `${base}.push.branch.${main.replaceAll(".", "_")}`];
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

// Reads: the frames' items each minute, every tree each hour, and the rules every 5 minutes.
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
// Event passes run each minute beside the full read, one at a time: the newest read of an item
// wins in the store, so a full read that started earlier cannot overwrite what a pass read.
let passing = false;
setInterval(() => {
  if (passing) return;
  passing = true;
  eventRead()
    .catch((error) => log(`event read failed: ${error instanceof Error ? error.stack : error}`))
    .finally(() => {
      passing = false;
    });
}, MINUTE);
setInterval(() => serial("rules", async () => void store.signals(new Date().toISOString(), config.roots)), 5 * MINUTE);
