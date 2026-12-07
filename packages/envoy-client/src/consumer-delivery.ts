import { legacyAgentSubject, topicForms } from "@legion/contracts";
import { z } from "zod";
import {
  type DedupeIdentity,
  DedupeIdentitySchema,
  type InboundEnvelope,
  renderInbound,
} from "./delivery";
import { type DeliveryLedger, envoyNoticeText } from "./delivery-ledger";
import {
  decodeRelayFrame,
  decodeTaskFrame,
  type RelayFrame,
  RelayHeader,
  type RelayMessage,
  type RelayTaskValue,
  TaskHeader,
} from "./relay-frame";
import { subjectsOverlap } from "./stream-topics";
import {
  type DeliveryAnswer,
  type DeliveryRequest,
  expandSubscriptionTopics,
  type ResumePoint,
} from "./transport";

/**
 * The core subject the owning listener relays a session's durable consumer on: this prefix and the
 * session id. The stream does not store it. The listener's `DeliverSubjectPrefix` is the same.
 */
export const DELIVER_SUBJECT_PREFIX = "notifications.envoy.deliver.";

/** The subject a session's relay frames arrive on. */
export function deliverSubject(sessionID: string): string {
  return `${DELIVER_SUBJECT_PREFIX}${sessionID}`;
}

/**
 * A session's answers on a frame's reply subject, each exactly one ASCII word. `received`: the
 * frame decoded, before any host work. `progress`: still held unwritten (the listener extends the
 * ack wait). `done`: written, or skipped, suppressed, rejected or a duplicate (the listener acks
 * it); it also counts as `received`. `nak`: the session cannot take it (the listener redelivers).
 */
export type RelayReply = "received" | "progress" | "done" | "nak";

/** How often a held frame's `progress` goes out; the listener's ack wait is 60 s. */
export const RELAY_PROGRESS_INTERVAL_MS = 20_000;

/**
 * How much earlier than a topic's follow time a frame stored on it may be and still be shown. The
 * follow time is the plugin's clock and the stored time the NATS server's: a frame stored just
 * after the follow must not be dropped for a clock a little ahead, which would lose it, while one
 * stored this little before the follow is shown, which costs nothing.
 */
export const FOLLOW_CLOCK_ALLOWANCE_MS = 2_000;

/**
 * How many times the host may fail one frame (its `deliver` threw) before the session is told of
 * the frame it was never shown (`DeliveryLedger.liveFailed`) instead of the frame coming again: a
 * frame the host can never show must not come back every second forever. The frame is then
 * answered `done` only when that telling reached somebody, and `nak` when it did not, so a
 * give-up nobody heard of leaves the message on the stream (`failed`).
 *
 * The count is of this host's own failures of that frame, kept here per frame across its
 * deliveries (`troubled`), and deliberately not the frame's `delivered`, which is JetStream's
 * cumulative count and rises for reasons that are no failure at all: a claim the session
 * released, a frame that arrived while the host was switching or shutting down, every restart of
 * the relay at the ack floor, and each nak this give-up itself answers. Counting those would give
 * a returning session one attempt rather than three, and would make each give-up raise the number
 * that decides the next one.
 */
const RELAY_ATTEMPTS_BEFORE_FAILED = 3;

/** A random string per plugin NATS connection: the registration's `delivery.epoch`. */
function newEpoch(): string {
  return crypto.randomUUID();
}

/** One NATS connection's epoch: its id, and when it began on the host's clock. */
export interface ConsumerEpoch {
  readonly id: string;
  readonly startedAt: number;
}

/**
 * A notice the session is told once: messages may be missing. The relay is the one place that
 * learns of a gap, from the registration answer or a frame's `Envoy-Gap` header, so this is the
 * one place a gap notice is worded; the host renders it as it renders a failure notice
 * (`envoyNoticeText`, `gapNoticeFields`).
 */
export interface ConsumerGapNotice {
  readonly kind: "retention_gap" | "stream_recreated";
  readonly message: string;
}

const GAP_MESSAGES: Record<ConsumerGapNotice["kind"], string> = {
  retention_gap:
    "The notification stream no longer holds some messages published to this session while it was away: messages older than 72 hours may be missing.",
  stream_recreated:
    "Envoy's notification stream was recreated, so messages published to this session before that may be lost.",
};

/**
 * A frame handed to the host. The host answers it once: `done` when the frame is written to the
 * session's record (or skipped, suppressed, rejected), `nak` when the session cannot take it.
 * Until then `progress` goes out every 20 s. `release` says the frame no longer blocks the next
 * one (a side question whose model call runs off the queue); `done` and `nak` release it too, and
 * so does `deliver` returning. Each is idempotent; nothing is answered after `done` or `nak`.
 */
export interface ConsumerFrame extends RelayFrame {
  /** The first arrival of this held frame on the host's monotonic clock, before the queue. */
  readonly receivedAtMonotonicMs: number;
  /**
   * Delivered before (`delivered` > 1) or stored before the current epoch began: a late side
   * question never starts a side turn, it is shown as a card.
   */
  readonly late: boolean;
  done(): void;
  nak(): void;
  release(): void;
}

export interface ConsumerDeliveryHost {
  /**
   * Hands a frame to the session. Frames come in stream order, one at a time: the next waits until
   * this returns or the frame is released or settled. A throw on an unsettled frame answers `nak`,
   * or, from its third delivery on, shows the frame's failure notice (`ledger.liveFailed`) and
   * answers `done` when that notice reached somebody and `nak` when it did not.
   */
  deliver(frame: ConsumerFrame): void | Promise<void>;
  /** Tells the session once that messages may be missing. */
  gap(notice: ConsumerGapNotice): void;
  log(message: string, error?: unknown): void;
  /**
   * Takes a claim's task value a task frame relayed (`decodeTaskFrame`). A task frame is no
   * message of the session's consumer: it is never answered, never counted in the ledger, never
   * ordered with the frames `deliver` takes, and it moves neither the stream nor the resume point,
   * so it comes here at once, ahead of any frame still held. A host that serves no Legion claim
   * drops it here.
   */
  onTaskValue(value: RelayTaskValue): void;
}

export interface ConsumerDeliveryOptions {
  readonly sessionID: string;
  readonly host: ConsumerDeliveryHost;
  /** Publishes a reply body on a frame's reply subject (core NATS, no reply expected). */
  readonly publish: (reply: string, body: RelayReply) => void;
  /**
   * The persisted ledger of frames written (`DeliveryLedger.delivered`), which also shows the
   * failure notice of a frame given up on (`DeliveryLedger.liveFailed`).
   */
  readonly ledger: Pick<DeliveryLedger, "delivered" | "liveFailed">;
  /**
   * Stores the snapshot the host persists, called only when it changed since the last write; the
   * host keeps it where it keeps the session's state, and answers whether it stored it. A `false`
   * leaves the snapshot unstored, so the next change offers it again.
   */
  readonly persist: (snapshot: ConsumerDeliverySnapshot) => boolean;
  readonly now?: () => number;
  /** Runs `callback` every `ms` until the returned stop runs; `setInterval` by default. */
  readonly every?: (ms: number, callback: () => void) => () => void;
  /**
   * How a give-up reads the frame it is about to report (`renderInbound` by default). No host
   * sets it: `renderInbound` answers unreadable bytes with no envelope rather than a throw, so a
   * test gives a render that throws to drive what a defect inside the renderer is answered.
   */
  readonly render?: typeof renderInbound;
}

/**
 * What a host persists and restores: the resume point, and when each followed topic was first
 * followed, so frames stored before a follow are dropped across a restart too.
 */
export const ConsumerDeliverySnapshotSchema = z.object({
  resume: z
    .object({ stream_id: z.string().min(1), seq: z.number().int().nonnegative() })
    .optional(),
  follows: z.record(z.string(), z.number()).default({}),
});

export type ConsumerDeliverySnapshot = z.infer<typeof ConsumerDeliverySnapshotSchema>;

/** One session's relay delivery: decode, reply, filter, order, and track the resume point. */
export interface ConsumerDelivery {
  /** The relay subject; the host subscribes to it before it registers. */
  readonly subject: string;
  /** Takes one message from the relay subscription: a relay frame, or a task frame, which goes
   *  to the host's `onTaskValue` and nowhere else. */
  receive(message: RelayMessage): void;
  /** The current epoch; one begins when the delivery is created. */
  epoch(): ConsumerEpoch;
  /** Begins a new epoch: call it for every new NATS connection, then register again. */
  beginEpoch(): ConsumerEpoch;
  /**
   * The registration's `delivery` field: the epoch, and the resume point. That is where this
   * session is up to; with none — a session that has never taken a frame from a consumer — the
   * listener starts the consumer at the first message the stream holds on this session's own
   * agent subject, and at the stream's end only when it holds none.
   */
  registration(): DeliveryRequest;
  /**
   * Takes the registration's answer. An answer that reports a gap, or names another stream than
   * the resume the registration sent, tells the session once. Persists the snapshot when it
   * changed. Says whether this is the first answer taken in the current epoch: from then on the
   * listener relays to this session's subject again, and a task frame it relayed while the
   * session was not subscribed is lost, so a host reads its claim's task value again then.
   */
  answered(answer: DeliveryAnswer): boolean;
  /**
   * Whether the session followed `topic` before a frame stored at `storedAtMs`: a frame the
   * stream kept while the session was away acts on a topic only when it predates nothing
   * (`closeReplayedRemoval`). The same clock allowance the follow filter uses applies.
   */
  followedBefore(topic: string, storedAtMs: number): boolean;
  /**
   * Takes the topics the session follows now (its agent subject is always taken, and never kept
   * among them). A new one is stamped now, so frames stored before it are dropped; a dropped one
   * is forgotten. Call it before the registration that adds a topic. Persists the snapshot when
   * it changed.
   */
  setFollowed(topics: Iterable<string>): void;
  /**
   * Forgets only `topics`, keeping every other follow and its stamp: what a registration the
   * listener refused for some topics does, since another registration may have added a topic
   * since this one took the follows (`setFollowed`), and that one's frames must still be handed
   * over. Persists the snapshot when it changed.
   */
  unfollow(topics: Iterable<string>): void;
  /** Offers the snapshot to the host's `persist`, when it changed: call it after a frame is
   *  written. */
  persist(): void;
  /**
   * Below this point the session holds nothing unwritten: the lowest stream sequence received and
   * not yet written, minus one, or, with none held, the highest sequence the session wrote or the
   * floor a registration answer left (`consumer_start - 1`, `answered`). Undefined only before
   * either of those.
   */
  resumePoint(): ResumePoint | undefined;
  snapshot(): ConsumerDeliverySnapshot;
  /** Restores what a host persisted; call it before `setFollowed`. */
  restore(snapshot: ConsumerDeliverySnapshot): void;
  /** The session is replaced: every unsettled frame is answered `nak`, and so is any later one. */
  close(): void;
}

function parseIdentity(data: string) {
  let parsed: unknown;
  try {
    parsed = JSON.parse(data);
  } catch {
    return undefined;
  }
  const identity = DedupeIdentitySchema.safeParse(parsed);
  if (!identity.success) return undefined;
  const { event_id, dedupe_key } = identity.data;
  return event_id === undefined && dedupe_key === undefined ? undefined : identity.data;
}

/**
 * Whether a followed topic, expanded as the subscription it stands for, reaches a frame whose
 * subject reads as `forms`: the one "does this topic reach this frame" check the follow filter
 * asks. The caller passes the frame's forms, which it reads once per frame rather than once per
 * followed topic.
 *
 * Both sides are read in every form of their name while the rename that put a project into an
 * issue's, an agent's and a role's name is under way (`topicForms`, dispatch://INFRA-3862): the
 * listener's consumer filters carry both forms, so a frame arrives in a form the session did not
 * follow in, and this client is the last reader of it. Comparing the spellings as they stand
 * would drop every such frame, and drop it in silence (`receive` answers `done` and the resume
 * point passes it). Until the old form is refused only.
 */
function reaches(topic: string, forms: readonly string[]): boolean {
  const patterns = topicForms(topic).flatMap((form) => expandSubscriptionTopics([form]));
  return forms.some((form) => patterns.some((pattern) => subjectsOverlap(pattern, form)));
}

function every(ms: number, callback: () => void): () => void {
  const timer = setInterval(callback, ms);
  return () => clearInterval(timer);
}

interface Entry {
  readonly frame: RelayFrame;
  readonly receivedAtMonotonicMs: number;
  /** The frame's event identity, parsed once as it arrived. */
  readonly identity: DedupeIdentity | undefined;
  readonly late: boolean;
  readonly replies: string[];
  readonly key: string;
  stopProgress: () => void;
  settled: boolean;
}

export function createConsumerDelivery(options: ConsumerDeliveryOptions): ConsumerDelivery {
  const { host, ledger, sessionID } = options;
  const render = options.render ?? renderInbound;
  const now = options.now ?? Date.now;
  const repeat = options.every ?? every;
  // The session's own inbox, in the old form and under any project: every form of such a subject
  // holds the old form (`topicForms`), which no other session's does, so a frame on any of them
  // is its own, whenever the stream stored it. Named because the follow filter and the persisted
  // follow times must read it the same way.
  const ownSubject = legacyAgentSubject(sessionID);
  const ownsSubject = (subject: string): boolean => topicForms(subject).includes(ownSubject);

  let currentEpoch: ConsumerEpoch = { id: newEpoch(), startedAt: now() };
  // The epoch of the last registration answer taken (`answered`).
  let answeredEpoch: string | undefined;
  // When each followed topic was first followed, on the host's clock.
  let follows = new Map<string, number>();
  // The resume point's stream, the frames of it received and not yet written, and the highest
  // sequence the session wrote or the floor a registration answer's `consumer_start` left
  // (`answered`), undefined only before either. One field holds both because `restore` puts a
  // persisted resume point straight back here, so a floor kept beside it would not survive a
  // restart and the two would mean the same thing from the first resume on. A `nak` leaves its
  // frame held: it comes again and is not written yet.
  let streamID: string | undefined;
  let held = new Set<number>();
  let written: number | undefined;
  // The resume the last `registration()` sent: what the answer's stream is compared with
  // (`answered`).
  let registeredResume: ResumePoint | undefined;
  // A retention gap the registration answer told: the next frame's `Envoy-Gap` is the same one.
  let gapTold = false;
  let closed = false;
  // The snapshot the host last wrote (`persist`): an unchanged one is not offered again. A new
  // delivery holds nothing, which is what a host with no snapshot of its own stored.
  let persisted = JSON.stringify({ follows: {} } satisfies ConsumerDeliverySnapshot);
  // Frames received and unsettled, by stream and sequence: a redelivery joins its first copy.
  const entries = new Map<string, Entry>();
  // What this host has made of one frame, kept by the frame's key across its deliveries, since
  // an entry lives only as long as one delivery: how many times this host failed it
  // (`RELAY_ATTEMPTS_BEFORE_FAILED`), and whether its give-up has already been reported, after
  // which every further delivery of it goes back in silence rather than rendering it again,
  // attempting a second notice and raising a second warning to the person. A frame settled
  // `done` and a stream replaced drop what is kept for it.
  const troubled = new Map<string, { failures: number; givenUp: boolean }>();
  const queue: Entry[] = [];
  let blocking: Entry | undefined;
  let pumping = false;

  const safely = (what: string, call: () => void) => {
    try {
      call();
    } catch (error) {
      try {
        host.log(`consumer delivery: ${what} failed`, error);
      } catch {
        // A host whose log throws has nowhere left to report to.
      }
    }
  };
  const log = (message: string, error?: unknown) =>
    safely("log", () => host.log(`consumer delivery: ${message}`, error));
  const send = (reply: string, body: RelayReply) =>
    safely(`reply ${body}`, () => options.publish(reply, body));
  const tellGap = (kind: ConsumerGapNotice["kind"]) =>
    safely("gap notice", () => host.gap({ kind, message: GAP_MESSAGES[kind] }));

  const switchStream = (id: string) => {
    if (streamID === id) return;
    streamID = id;
    held = new Set();
    written = undefined;
    // The frames those keys named are gone with the stream.
    troubled.clear();
  };

  // Tells `stream_recreated` once when the stream the last registration asked to resume on is not
  // `id`, the stream the listener now relays: that stream was replaced and what it held is gone.
  // It runs on whichever of the registration's answer and the relay's first frame arrives first,
  // since the listener starts the relay before it writes the answer.
  const tellReplacedResume = (id: string) => {
    const asked = resumePoint() ?? registeredResume;
    if (asked === undefined || asked.stream_id === id) return;
    registeredResume = undefined;
    tellGap("stream_recreated");
  };

  const followedAt = (subject: string): number | undefined => {
    if (ownsSubject(subject)) return Number.NEGATIVE_INFINITY;
    const forms = topicForms(subject);
    let earliest: number | undefined;
    for (const [topic, at] of follows) {
      if (!reaches(topic, forms)) continue;
      if (earliest === undefined || at < earliest) earliest = at;
    }
    return earliest;
  };

  const settle = (entry: Entry, body: "done" | "nak") => {
    if (entry.settled) return;
    entry.settled = true;
    entry.stopProgress();
    entries.delete(entry.key);
    for (const reply of entry.replies) send(reply, body);
    if (body === "done") troubled.delete(entry.key);
    if (body === "done" && entry.frame.streamID === streamID) {
      held.delete(entry.frame.streamSeq);
      written = Math.max(written ?? 0, entry.frame.streamSeq);
    }
    release(entry);
  };

  // The next frame goes at once: inside a hand-off the running pump takes it, else this call does.
  const release = (entry: Entry) => {
    if (blocking !== entry) return;
    blocking = undefined;
    pump();
  };

  const alreadyWritten = (identity: DedupeIdentity | undefined): boolean =>
    identity !== undefined && ledger.delivered(identity);

  // The host failed this frame. Below the attempt limit it comes again; at it, the session is
  // told what it was never shown, and the frame is settled on whether that telling reached
  // anybody. `done` takes the frame off the consumer, so it is answered only once the notice is
  // written or the host has taken it on: with the notice shown, the session holds a record of the
  // message and can read it again. When nobody was told - the host moved to another session while
  // this one's frame was failing, or it refused the notice - the frame goes back instead, and the
  // stream holds it for whoever takes this session next. Acking it there would lose the message
  // with nothing anywhere that names it, which is the one thing a session's own consumer exists
  // to prevent.
  //
  // A frame whose give-up was reported to nobody comes back, and the whole of that work is done
  // once: the laps after it go back in silence, since rendering the frame again, attempting a
  // second notice and raising a second warning to the person tells nobody anything the first did
  // not. What bounds those laps is the listener's nak ladder (`relayNakDelayFor`), not this
  // client: the session consumer has no delivery limit.
  const failed = (entry: Entry, error: unknown) => {
    if (entry.settled) return;
    const trouble = troubled.get(entry.key) ?? { failures: 0, givenUp: false };
    troubled.set(entry.key, trouble);
    if (trouble.givenUp) {
      settle(entry, "nak");
      return;
    }
    trouble.failures += 1;
    if (trouble.failures < RELAY_ATTEMPTS_BEFORE_FAILED) {
      log(`frame ${entry.frame.streamSeq} failed; it comes again`, error);
      settle(entry, "nak");
      return;
    }
    log(
      `frame ${entry.frame.streamSeq} failed and does not come again; its session gets the notice`,
      error
    );
    // The frame goes back whenever nobody could be told of it, and `givenUp` is what makes that
    // one episode rather than one per delivery.
    const goesBack = (why: string, thrown?: unknown) => {
      trouble.givenUp = true;
      log(`frame ${entry.frame.streamSeq} ${why}; it goes back to the stream`, thrown);
      settle(entry, "nak");
    };
    // The render is read in its own try: a throw here is no deliberate drop. `renderInbound`
    // catches bytes it cannot read and answers no envelope (the branch below), so only a defect
    // inside the renderer throws here; no host sets `render`, which a test replaces to drive this
    // branch. Such a throw would come again on every delivery, and acking it would lose the
    // message with nothing that names it, so the frame goes back to the stream instead.
    let envelope: InboundEnvelope | undefined;
    try {
      envelope = render(entry.frame.data, sessionID, entry.frame.subject).envelope;
    } catch (thrown) {
      goesBack("could not be read to report it", thrown);
      return;
    }
    // The render answered no envelope, which is bytes that are no JSON object: no notice can
    // name such a frame, and a copy of it would fail the same way for ever, so this one give-up
    // is acked deliberately.
    if (envelope === undefined) {
      log(`frame ${entry.frame.streamSeq} carries no envelope to report; it is dropped`);
      settle(entry, "done");
      return;
    }
    let telling: Promise<boolean>;
    try {
      telling = ledger.liveFailed(sessionID, envelope, error);
    } catch (thrown) {
      goesBack("could not be reported", thrown);
      return;
    }
    // The reply waits on the notice, which the progress heartbeat holds the frame open for.
    void telling.then(
      (told) => {
        if (told) {
          settle(entry, "done");
          return;
        }
        goesBack("was reported to nobody");
      },
      (thrown: unknown) => {
        // A ledger of this repository never rejects; a host that passes its own keeps the frame.
        goesBack("could not be reported", thrown);
      }
    );
  };

  const handOff = (entry: Entry) => {
    const handle: ConsumerFrame = {
      ...entry.frame,
      receivedAtMonotonicMs: entry.receivedAtMonotonicMs,
      late: entry.late,
      done: () => settle(entry, "done"),
      nak: () => settle(entry, "nak"),
      release: () => release(entry),
    };
    blocking = entry;
    let result: void | Promise<void>;
    try {
      result = host.deliver(handle);
    } catch (error) {
      failed(entry, error);
      release(entry);
      return;
    }
    if (!(result instanceof Promise)) {
      release(entry);
      return;
    }
    result.then(
      () => release(entry),
      (error: unknown) => {
        failed(entry, error);
        release(entry);
      }
    );
  };

  function pump() {
    if (pumping) return;
    pumping = true;
    try {
      while (blocking === undefined && !closed) {
        const entry = queue.shift();
        if (entry === undefined) return;
        if (entry.settled) continue;
        // Written while it waited (another copy of the event on another subject).
        if (alreadyWritten(entry.identity)) {
          settle(entry, "done");
          continue;
        }
        handOff(entry);
      }
    } finally {
      pumping = false;
    }
  }

  // A task frame is the claim's task value and nothing of the consumer (`onTaskValue`): it is
  // handed over and nothing else, not even answered. The listener sends it with no reply subject,
  // since it asks nothing of the session.
  const receiveTaskValue = (message: RelayMessage) => {
    if (closed) return;
    const decoded = decodeTaskFrame(message);
    if ("error" in decoded) {
      log(`dropping an undecodable task frame: ${decoded.error}`);
      return;
    }
    safely("task value", () => host.onTaskValue(decoded.value));
  };

  const receive = (message: RelayMessage) => {
    // A frame carrying a claim header is a task frame, whatever else it carries.
    if ((message.headers?.get(TaskHeader.claim) ?? "") !== "") {
      receiveTaskValue(message);
      return;
    }
    // The listener's connection probe asks only whether this subscription is here, and the
    // answer says so. It reaches no host, ledger, dedupe cache or resume point, and is logged by
    // nobody: a session that is sent to often would otherwise log every send to it.
    if (message.headers?.get(RelayHeader.probe) === "1") {
      if (message.reply !== undefined && message.reply !== "") send(message.reply, "done");
      return;
    }
    const receivedAtMonotonicMs = performance.now();
    const decoded = decodeRelayFrame(message);
    if ("error" in decoded) {
      // Redelivery cannot fix a frame that does not decode, so it is acked away.
      log(`dropping an undecodable relay frame: ${decoded.error}`);
      if (message.reply !== undefined && message.reply !== "") send(message.reply, "done");
      return;
    }
    const { frame } = decoded;
    if (closed) {
      send(frame.reply, "nak");
      return;
    }
    send(frame.reply, "received");

    if (frame.gap && !gapTold) tellGap("retention_gap");
    gapTold = false;
    if (frame.streamID !== streamID) {
      // `written` is the floor a registration answer left as well as what the session wrote
      // (`answered`), so this fires for a session that received nothing too: the stream behind
      // that floor was replaced, so what it asked to resume from is gone.
      if (streamID !== undefined && (written !== undefined || held.size > 0)) {
        tellGap("stream_recreated");
      } else if (streamID === undefined) {
        tellReplacedResume(frame.streamID);
      }
      switchStream(frame.streamID);
    }

    const key = `${frame.streamID}:${frame.streamSeq}`;
    const first = entries.get(key);
    if (first !== undefined) {
      // A redelivery of a frame still held (the relay restarted at its ack floor): its answers go
      // to every inbox it came with.
      first.replies.push(frame.reply);
      return;
    }

    // Not followed (the agent subject always is), stored before its topic was followed, or
    // already written: answered done, and the resume point passes it.
    const since = followedAt(frame.subject);
    const unfollowed = since === undefined || frame.storedAtMs < since - FOLLOW_CLOCK_ALLOWANCE_MS;
    const identity = unfollowed ? undefined : parseIdentity(frame.data);
    if (unfollowed || alreadyWritten(identity)) {
      send(frame.reply, "done");
      written = Math.max(written ?? 0, frame.streamSeq);
      return;
    }

    held.add(frame.streamSeq);
    const entry: Entry = {
      frame,
      receivedAtMonotonicMs,
      identity,
      late: frame.delivered > 1 || frame.storedAtMs < currentEpoch.startedAt,
      replies: [frame.reply],
      key,
      stopProgress: () => undefined,
      settled: false,
    };
    entry.stopProgress = repeat(RELAY_PROGRESS_INTERVAL_MS, () => {
      if (entry.settled) return;
      for (const reply of entry.replies) send(reply, "progress");
    });
    entries.set(key, entry);
    queue.push(entry);
    pump();
  };

  // The point the next registration asks to resume at: below the lowest frame still held, else
  // the highest sequence written. `written` is also the floor a registration answer leaves here
  // (`answered`): the start of the session's own consumer, less one. A consumer never delivers
  // below the sequence it starts at, so "this session holds nothing below its consumer's start"
  // is true by construction, and resuming at `start - 1` asks for exactly what that consumer
  // would have delivered. Without it a session that received nothing would come back with no
  // point at all, and its next consumer would start at the stream's end.
  const resumePoint = (): ResumePoint | undefined => {
    if (streamID === undefined) return undefined;
    if (held.size > 0) return { stream_id: streamID, seq: Math.min(...held) - 1 };
    return written === undefined ? undefined : { stream_id: streamID, seq: written };
  };

  const snapshot = (): ConsumerDeliverySnapshot => {
    const resume = resumePoint();
    return {
      ...(resume === undefined ? {} : { resume }),
      follows: Object.fromEntries(follows),
    };
  };

  const persist = (): void => {
    const current = snapshot();
    const serialized = JSON.stringify(current);
    if (serialized === persisted) return;
    if (!options.persist(current)) return;
    persisted = serialized;
  };

  return {
    subject: deliverSubject(sessionID),
    receive,
    epoch: () => currentEpoch,
    beginEpoch() {
      currentEpoch = { id: newEpoch(), startedAt: now() };
      return currentEpoch;
    },
    registration() {
      const resume = resumePoint();
      registeredResume = resume;
      return {
        consumer: true,
        epoch: currentEpoch.id,
        ...(resume === undefined ? {} : { resume }),
      };
    },
    answered(answer) {
      if (answer.stream_id !== "" && answer.stream_id !== streamID) {
        // The stream the registration asked to resume on is not the one the listener answered:
        // that stream was replaced, so the resume point names no position in it — the consumer
        // starts at the first message the new stream holds for this session, and at its end only
        // when it holds none — and what the old one held is gone. Told once: the switch below
        // makes the answer's stream the current one, so a later answer naming it tells nothing,
        // and a relay frame that came first already told it (`tellReplacedResume` in `receive`).
        tellReplacedResume(answer.stream_id);
        switchStream(answer.stream_id);
      }
      // The floor of the resume point: the start the listener created this session's consumer
      // at, less one (`resumePoint`). It only ever rises — a point the session already holds
      // is at or above the start of the consumer that delivered it — and `held` keeps its own
      // frames. An answer of an earlier listener carries no start and moves nothing, and one
      // naming a stream this is not (`answer.stream_id` empty) says nothing about this one's
      // sequences; the switch above has already made a replaced stream the current one, so a
      // replacement's floor is its new consumer's own.
      const floor = (answer.consumer_start ?? 0) - 1;
      if (answer.stream_id === streamID && floor > (written ?? -1)) written = floor;
      if (answer.gap) {
        tellGap("retention_gap");
        gapTold = true;
      }
      persist();
      const first = answeredEpoch !== currentEpoch.id;
      answeredEpoch = currentEpoch.id;
      return first;
    },
    followedBefore(topic, storedAtMs) {
      const at = follows.get(topic);
      return at !== undefined && storedAtMs >= at - FOLLOW_CLOCK_ALLOWANCE_MS;
    },
    setFollowed(topics) {
      const at = now();
      const next = new Map<string, number>();
      for (const topic of topics) {
        // The session's own agent subject is always followed (`followedAt`), so it is never one of
        // the follow times a host persists.
        if (ownsSubject(topic)) continue;
        next.set(topic, follows.get(topic) ?? at);
      }
      follows = next;
      persist();
    },
    unfollow(topics) {
      for (const topic of topics) follows.delete(topic);
      persist();
    },
    persist,
    resumePoint,
    snapshot,
    restore(restored) {
      const merged = new Map(Object.entries(restored.follows));
      for (const [topic, at] of follows) if (!merged.has(topic)) merged.set(topic, at);
      follows = merged;
      streamID = restored.resume?.stream_id;
      held = new Set();
      written = restored.resume?.seq;
      // What a host restored is already stored: only a change after it is written.
      persisted = JSON.stringify(snapshot());
    },
    close() {
      closed = true;
      queue.length = 0;
      for (const entry of [...entries.values()]) settle(entry, "nak");
      blocking = undefined;
    },
  };
}

/** The `notice:` value of a gap notice whose kind has a name of its own. */
const GAP_NOTICE_NAMES: Record<ConsumerGapNotice["kind"], string> = {
  retention_gap: "messages may be missing",
  stream_recreated: "stream recreated",
};

/** What a gap notice says, field by field. */
function gapNoticeFields(notice: ConsumerGapNotice): Readonly<Record<string, string>> {
  return { notice: GAP_NOTICE_NAMES[notice.kind], detail: notice.message };
}

/**
 * A gap notice as every host shows it: a card, rendered as every notice is (`envoyNoticeText`).
 * It is a card and not a warning because it is about the messages the session was shown, which
 * the session itself must know of, not about how this process is set up.
 */
export function gapNoticeText(notice: ConsumerGapNotice): string {
  return envoyNoticeText(gapNoticeFields(notice));
}
