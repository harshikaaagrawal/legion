/** Routes Envoy frames to the reads they ask for. Frames that arrive during a full read are held,
 *  and queued once its snapshot is stored, so a change made during the read is not lost. */
import type { Envelope } from "../../packages/contracts/src/envelope";

const ISSUE_KEY = /^[A-Z][A-Z0-9]*-\d+$/;

/** Points a pass may spend: the hour's rest, less the next full read's cost when it is due soon. */
export function room(spent: number, limit: number, fullCost: number, msToFull: number) {
  return limit - spent - (msToFull < 120_000 ? fullCost : 0);
}
/** The oldest pending pull requests whose batches (2 + n/4 points, at least `floor`) fit `points`. */
export function fitting(pending: [string, string][], points: number, floor: number) {
  const cost = (n: number) => (n === 0 ? 0 : Math.floor((n - 1) / 25) * Math.max(9, floor) + Math.max(2 + Math.ceil((((n - 1) % 25) + 1) / 4), floor));
  const counts = new Map<string, number>();
  let spent = 0;
  const chosen: string[] = [];
  for (const [key] of [...pending].sort((a, b) => Date.parse(a[1]) - Date.parse(b[1]))) {
    const repo = key.split("#")[0] ?? "", n = counts.get(repo) ?? 0, delta = cost(n + 1) - cost(n);
    if (spent + delta > points) continue;
    spent += delta;
    counts.set(repo, n + 1);
    chosen.push(key);
  }
  return chosen;
}

/** Takes one relay frame: an unreadable one is acknowledged and dropped; a readable one is taken,
 *  and a `take` that throws (a store write that failed) leaves it unacknowledged, so it comes again. */
export function handleFrame<T>(frame: { data: string; done(): void }, parse: (data: string) => T, take: (envelope: T) => void, log: (line: string) => void) {
  let envelope: T;
  try {
    envelope = parse(frame.data);
  } catch (error) {
    log(`envoy: unreadable frame: ${error}`);
    return frame.done();
  }
  take(envelope);
  frame.done();
}

export class Inbox {
  /** Items to read, each with the time of its first frame. */
  readonly prs = new Map<string, string>();
  readonly issues = new Map<string, string>();
  /** Pushes to a repository's default branch, and the pull requests they make read for `mergeable`. */
  readonly pushes = new Map<string, string>();
  readonly based = new Map<string, string>();
  private held: Map<string, string> | null = null;
  private inflight: [string, string][] = [];
  private readonly repoOfTopic: Map<string, string>;

  constructor(repos: string[], private readonly tracked: (key: string) => boolean, private readonly defaults: Record<string, string> = {}) {
    this.repoOfTopic = new Map(repos.map((r) => [r.replaceAll(".", "_").replace("/", "."), r]));
  }

  /** Queues the read a frame asks for. Answers the frame's source (a repository or `dispatch`)
   *  and, for a tracked item, the transition it names. */
  take(envelope: Pick<Envelope, "topic" | "issued_at" | "payload">) {
    const at = new Date(envelope.issued_at).toISOString();
    const tokens = envelope.topic.split(".");
    let payload: Record<string, string> = {};
    try {
      payload = JSON.parse(envelope.payload ?? "{}");
    } catch {}
    const repo = tokens[1] === "github" ? this.repoOfTopic.get(`${tokens[2]}.${tokens[3]}`) : undefined;
    const source = repo ?? tokens[1] ?? "other";
    let item: string | undefined;
    let kind = payload.kind ?? tokens[6] ?? "pr";
    // An untracked item can join a tree only by a new head branch, title or body, or by its creation.
    let joins = ["opened", "reopened", "edited"].includes(payload.action ?? "");
    if (repo !== undefined && tokens[4] === "push") {
      if (tokens[5] === "branch" && tokens.slice(6).join(".") === this.defaults[repo]?.replaceAll(".", "_")) this.queue(`push:${repo}`, at);
      return { source };
    }
    if (repo !== undefined && tokens[4] === "pr" && tokens[5]) item = `${repo}#${tokens[5]}`;
    else if (repo !== undefined && tokens[4] === "merge_group") {
      const number = /pr-(\d+)-/.exec(payload.head_ref ?? "")?.[1];
      if (number) item = `${repo}#${number}`;
    } else if (tokens[1] === "dispatch") {
      const index = tokens.findIndex((t, n) => n > 2 && ISSUE_KEY.test(t));
      item = index < 0 ? undefined : tokens[index];
      kind = `dispatch.${tokens.slice(index + 1).join(".")}`;
      joins = kind === "dispatch.created";
    }
    // A comment or a mention changes no fact the rules read.
    const talk = kind === "comment" || kind === "mention" || tokens[6] === "mention" || kind.startsWith("dispatch.comment.");
    if (item === undefined || talk) return { source };
    const tracked = this.tracked(item);
    if (this.held !== null) this.held.set(item, this.held.get(item) ?? at);
    if (tracked || joins) this.queue(item, at);
    return { source, transition: tracked ? { at, item, kind: `frame:${kind}.${payload.action ?? ""}`, detail: payload.state ?? payload.merged ?? "" } : undefined };
  }

  /** A full read begins: every frame's item is held until its snapshot is stored. */
  hold() {
    this.held = new Map();
  }
  /** The snapshot is stored: each held item it tracks is queued for a read. */
  release() {
    for (const [key, at] of this.held ?? []) if (this.tracked(key)) this.queue(key, at);
    this.held = null;
  }
  /** An event read takes the pending items; they stay in flight, and in the snapshot, until it
   *  ends, so a restart in the middle reads them again. */
  begin() {
    this.inflight = this.pending();
    const taken = { prs: new Map(this.prs), issues: new Map(this.issues), pushes: new Map(this.pushes), based: new Map(this.based) };
    for (const m of [this.prs, this.issues, this.pushes, this.based]) m.clear();
    return taken;
  }
  end(failed = false) {
    if (failed) this.restore(this.inflight);
    this.inflight = [];
  }
  private pending(): [string, string][] {
    const prefixed = (prefix: string, m: Map<string, string>) => [...m].map(([k, at]): [string, string] => [`${prefix}${k}`, at]);
    return [...this.prs, ...this.issues, ...prefixed("push:", this.pushes), ...prefixed("base:", this.based)];
  }
  /** What a restart must read: pending, in flight and held items. */
  snapshot(): [string, string][] {
    return [...this.pending(), ...this.inflight, ...(this.held ?? [])];
  }
  restore(items: [string, string][]) {
    for (const [key, at] of items) this.queue(key, at);
  }
  queue(key: string, at: string) {
    const [pending, k] = key.startsWith("push:") ? [this.pushes, key.slice(5)] : key.startsWith("base:") ? [this.based, key.slice(5)] : [key.includes("#") ? this.prs : this.issues, key];
    pending.set(k, pending.get(k) ?? at);
  }
}
