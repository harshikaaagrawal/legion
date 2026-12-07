import { describe, expect, test } from "bun:test";
import {
  createDeliveryDedupe,
  type DedupeIdentity,
  type DeliveryClaim,
  type DeliveryDedupe,
} from "@legion/envoy-client/delivery";
import { type CardDelivery, UnwrittenFrames, unwrittenCardKeys } from "./unwritten-frames";

/** A Dispatch frame: its dedupe key names its event, so the ledger knows it by both. */
const dispatchFrame = (n: number): DedupeIdentity => ({
  event_id: `event-${n}`,
  dedupe_key: `dispatch-${n}`,
  source: "dispatch",
});

/** The message the host writes for a card that names `details`. */
const writtenCard = (details: Record<string, string>) => ({
  customType: "envoy-message",
  content: "card",
  details,
});

interface Handed {
  readonly content: unknown;
  readonly deliverAs: CardDelivery;
  readonly identity: DedupeIdentity | undefined;
  readonly dispatchMessageId?: string;
}

/**
 * A claim that notes what became of it: a frame the dedupe keeps nothing of (no event id, a key
 * that does not name its event) has no record a real claim's state could be read from.
 */
function notingClaim() {
  const became: ("settled" | "released")[] = [];
  const claim: DeliveryClaim = {
    settle: () => {
      became.push("settled");
    },
    release: () => {
      became.push("released");
    },
  };
  return { claim, became };
}

/** The module beside a fake host, with real claims from a delivery dedupe. */
function harness() {
  const dedupe: DeliveryDedupe = createDeliveryDedupe();
  const state = {
    session: "s1",
    // The host's live id while the host has moved and no session event has told the instance of
    // it: `session`, the id the instance serves, lags behind until that event. Undefined while
    // the two are the same.
    hostSession: undefined as string | undefined,
    settled: true,
    refuseHand: false,
    refuseRecord: false,
    matched: undefined as string | undefined,
  };
  // Each frame the host was asked to record, with the session whose ledger it names. The real
  // host binds the write to that session (`DeliveryLedger.recordDeliveredFor`) and records nothing
  // once it is not the one this process writes its transcript to.
  const recorded: { session: string; identity: DedupeIdentity }[] = [];
  // The cards handed to nobody, each with the session it was for.
  const notShown: { session: string; identity: DedupeIdentity | undefined }[] = [];
  const handed: Handed[] = [];
  const withdrawn: [string, string][] = [];
  const handBackFailures: string[] = [];
  const notices: string[] = [];
  const noticeFailures: string[] = [];
  // The notice records the transcript of the session they were made on got, in order.
  const noticeRecords: { session: string; id: string; content?: string; handed?: true }[] = [];
  const recordFailures: string[] = [];
  const frames = new UnwrittenFrames({
    sessionID: () => state.session,
    hostIsOn: (id) => id === (state.hostSession ?? state.session),
    settled: () => state.settled,
    recordDelivered: async (session, identity) => {
      recorded.push({ session, identity });
    },
    handCard: (content, deliverAs, identity, dispatchMessageId) => {
      if (state.refuseHand) throw new Error("the host refused the card");
      handed.push({
        content,
        deliverAs,
        identity,
        ...(dispatchMessageId === undefined ? {} : { dispatchMessageId }),
      });
    },
    cardNotShown: (session, identity) => notShown.push({ session, identity }),
    handNotice: (content) => {
      if (state.refuseHand) throw new Error("the host refused the notice");
      notices.push(content);
    },
    matchTurn: () => state.matched,
    turnWithdrawn: (sessionID, messageID) => withdrawn.push([sessionID, messageID]),
    handBackFailed: (identity, error) =>
      handBackFailures.push(`${identity.event_id}: ${(error as Error).message}`),
    handNoticeFailed: (error) => noticeFailures.push((error as Error).message),
    recordNotice: (id, content) => {
      if (state.refuseRecord) throw new Error("the session file refused the record");
      noticeRecords.push({ session: state.session, id, content });
    },
    noticeHanded: (id) => {
      if (state.refuseRecord) throw new Error("the session file refused the record");
      noticeRecords.push({ session: state.session, id, handed: true });
    },
    recordNoticeFailed: (error) => recordFailures.push((error as Error).message),
  });
  /** A claim of `identity`, as the live path takes one before it hands a frame on. */
  const claim = (identity: DedupeIdentity) => {
    const taken = dedupe.claim(identity);
    if (taken === undefined) throw new Error("the frame was claimed already");
    return taken;
  };
  /** `settled`: done with, so a copy is a repeat. `released`: claimable again. */
  const claimState = (identity: DedupeIdentity): "pending" | "settled" | "released" => {
    if (dedupe.pending(identity)) return "pending";
    const again = dedupe.claim(identity);
    if (again === undefined) return "settled";
    again.release();
    return "released";
  };
  return {
    frames,
    state,
    recorded,
    notShown,
    handed,
    notices,
    withdrawn,
    handBackFailures,
    noticeFailures,
    noticeRecords,
    recordFailures,
    claim,
    claimState,
  };
}

describe("a card handed to the host", () => {
  test("waits under its event id and its dedupe key, and is recorded once written under either", async () => {
    const { frames, recorded, handed, claim, claimState } = harness();
    const frame = dispatchFrame(1);

    expect(frames.sendCard("s1", "card", "aside", frame, claim(frame))).toBe("queued");
    expect(handed).toEqual([{ content: "card", deliverAs: "aside", identity: frame }]);
    expect(frames.waitsOnCard({ dedupe_key: "dispatch-1", source: "dispatch" })).toBe(true);
    expect(claimState(frame)).toBe("pending");

    await frames.written(writtenCard({ dedupe_key: "dispatch-1" }));

    expect(recorded).toEqual([{ session: "s1", identity: frame }]);
    expect(claimState(frame)).toBe("settled");
    expect(frames.waitsOnCard(frame)).toBe(false);
    // A second write of the same card finds nothing waiting.
    await frames.written(writtenCard({ event_id: "event-1" }));
    expect(recorded).toEqual([{ session: "s1", identity: frame }]);
  });

  test("does not wait when the ledger keeps nothing of its frame, and settles its claim at once", () => {
    const { frames, recorded, handed } = harness();
    // No event id, and a key that does not name its event.
    const frame: DedupeIdentity = { dedupe_key: "content-hash", source: "mcp" };
    const { claim, became } = notingClaim();

    expect(unwrittenCardKeys({})).toEqual([]);
    expect(frames.sendCard("s1", "card", "card", frame, claim)).toBe("shown");
    expect(frames.sendCard("s1", "notice", "card", undefined, undefined)).toBe("shown");
    expect(handed).toHaveLength(2);
    expect(frames.waitsOnCard(frame)).toBe(false);
    expect(became).toEqual(["settled"]);
    expect(recorded).toEqual([]);
  });

  test("leaves nothing waiting and releases its claim when the host refuses it", () => {
    const { frames, state, claim, claimState } = harness();
    const frame = dispatchFrame(1);
    const unkept = notingClaim();
    state.refuseHand = true;

    expect(() => frames.sendCard("s1", "card", "card", frame, claim(frame))).toThrow(
      "the host refused the card"
    );
    expect(() =>
      frames.sendCard("s1", "card", "card", { dedupe_key: "content-hash" }, unkept.claim)
    ).toThrow("the host refused the card");
    expect(frames.waitsOnCard(frame)).toBe(false);
    // Claimable again: a re-send, or a sweep, shows the frame.
    expect(claimState(frame)).toBe("released");
    expect(unkept.became).toEqual(["released"]);
  });

  test("written once the host is on another session is recorded for the session it was shown in", async () => {
    const { frames, state, recorded, claim, claimState } = harness();
    const frame = dispatchFrame(1);
    frames.sendCard("s1", "card", "card", frame, claim(frame));

    state.session = "s2";
    await frames.written(writtenCard({ event_id: "event-1" }));

    // The card was shown in s1, so s1 is the session its record names. The write binds to that
    // session (`DeliveryLedger.recordDeliveredFor`) and records nothing once the process writes
    // another session's transcript, which is not read here.
    expect(recorded).toEqual([{ session: "s1", identity: frame }]);
    expect(claimState(frame)).toBe("settled");
  });

  test("for a session that is not the one open here is handed to nobody, its claim released", () => {
    const { frames, state, handed, notShown, claim, claimState } = harness();
    const frame = dispatchFrame(1);

    expect(frames.sendCard("s2", "card", "card", frame, claim(frame))).toBe("closed");

    // The host writes what it is handed in the conversation it has open, so nothing is handed
    // and nothing waits: the claim goes back, and a sweep of s2 shows the frame there.
    expect(handed).toEqual([]);
    expect(notShown).toEqual([{ session: "s2", identity: frame }]);
    expect(frames.waitsOnCard(frame)).toBe(false);
    expect(claimState(frame)).toBe("released");

    // Nothing is held for s2 either: the settled moment after the host moves hands nothing.
    state.session = "s2";
    frames.handBackWithdrawn();
    expect(handed).toEqual([]);
  });

  // The window `hostIsOn` admits a card in: the host moved to s2 and the switch event has not
  // reached this instance, whose own id still reads s1. A frame that is no Dispatch delivery
  // names no session, so its card goes to the conversation the host has (`cardSession` in
  // `../extensions/envoy.ts`) - s2, the session it was shown in. What this module decides is the
  // session it asks the record under, which is that one. The engine refuses that record until
  // the switch event: `recordDeliveredFor` binds to `transcriptSessionID`, which answers
  // undefined while the host and this instance disagree, and the card the host wrote is what the
  // moved-to conversation's restore reads.
  test("carded into the session the host moved to asks for its record under that session", async () => {
    const { frames, state, recorded, handed, claim, claimState } = harness();
    const frame: DedupeIdentity = { event_id: "event-1", dedupe_key: "relay-1", source: "github" };
    state.hostSession = "s2";

    expect(frames.sendCard("s2", "card", "card", frame, claim(frame))).toBe("queued");
    expect(handed).toEqual([{ content: "card", deliverAs: "card", identity: frame }]);

    await frames.written(writtenCard({ event_id: "event-1" }));

    expect(recorded).toEqual([{ session: "s2", identity: frame }]);
    expect(claimState(frame)).toBe("settled");
  });
});

describe("a card the host withdrew unwritten", () => {
  test("is handed again, as it was and under its claim, only once a host moment passed", () => {
    const { frames, state, handed, claim, claimState } = harness();
    const frame = dispatchFrame(1);
    frames.sendCard("s1", "card", "aside", frame, claim(frame));

    // Handed since the last moment: it may still be on its way into the host's queue.
    frames.handBackWithdrawn();
    expect(handed).toHaveLength(1);
    // The host is busy, or on another session: nothing is handed back, but the moment counts.
    state.settled = false;
    frames.handBackWithdrawn();
    expect(handed).toHaveLength(1);
    state.settled = true;
    frames.handBackWithdrawn();

    expect(handed).toEqual([
      { content: "card", deliverAs: "aside", identity: frame },
      { content: "card", deliverAs: "aside", identity: frame },
    ]);
    expect(claimState(frame)).toBe("pending");
    expect(frames.waitsOnCard(frame)).toBe(true);
    // Just handed again, so the next settled moment leaves it alone.
    frames.handBackWithdrawn();
    expect(handed).toHaveLength(2);
  });

  test("is handed again after a run that ended aborted", () => {
    const { frames, handed, claim } = harness();
    const frame = dispatchFrame(1);
    frames.sendCard("s1", "card", "card", frame, claim(frame));

    frames.runAborted();
    frames.handBackWithdrawn();

    expect(handed).toHaveLength(2);
  });

  test("of another session is not handed back", () => {
    const { frames, state, handed, claim } = harness();
    const frame = dispatchFrame(1);
    frames.sendCard("s1", "card", "card", frame, claim(frame));

    state.session = "s2";
    frames.runAborted();
    frames.handBackWithdrawn();

    expect(handed).toHaveLength(1);
  });

  test("that cannot be handed again is reported and still waits, to be handed at the next moment", () => {
    const { frames, state, handed, handBackFailures, claim, claimState } = harness();
    const frame = dispatchFrame(1);
    frames.sendCard("s1", "card", "card", frame, claim(frame));
    frames.runAborted();

    state.refuseHand = true;
    frames.handBackWithdrawn();
    expect(handBackFailures).toEqual(["event-1: the host refused the card"]);
    expect(frames.waitsOnCard(frame)).toBe(true);
    expect(claimState(frame)).toBe("pending");

    state.refuseHand = false;
    frames.handBackWithdrawn();
    expect(handed).toHaveLength(2);
  });
});

describe("an inert card", () => {
  test("sent while the host is not settled is held, and handed once at the first settled moment", () => {
    const { frames, state, handed, claim, claimState } = harness();
    const frame = dispatchFrame(1);
    state.settled = false;

    expect(frames.sendCard("s1", "card", "inert", frame, claim(frame))).toBe("queued");
    expect(handed).toEqual([]);
    expect(frames.waitsOnCard(frame)).toBe(true);
    expect(claimState(frame)).toBe("pending");

    frames.handBackWithdrawn();
    expect(handed).toEqual([]);

    state.settled = true;
    frames.handBackWithdrawn();
    expect(handed).toEqual([{ content: "card", deliverAs: "inert", identity: frame }]);
    expect(claimState(frame)).toBe("pending");

    // Just handed, so the next settled moment leaves it alone.
    frames.handBackWithdrawn();
    expect(handed).toHaveLength(1);
  });

  test("sent while the host is settled is handed at once", () => {
    const { frames, handed, claim } = harness();
    const frame = dispatchFrame(1);

    expect(frames.sendCard("s1", "card", "inert", frame, claim(frame))).toBe("queued");

    expect(handed).toEqual([{ content: "card", deliverAs: "inert", identity: frame }]);
  });

  test("held, that cannot be handed at a settled moment, is reported and handed at the next", () => {
    const { frames, state, handed, handBackFailures, claim, claimState } = harness();
    const frame = dispatchFrame(1);
    state.settled = false;
    frames.sendCard("s1", "card", "inert", frame, claim(frame));

    state.settled = true;
    state.refuseHand = true;
    frames.handBackWithdrawn();
    expect(handBackFailures).toEqual(["event-1: the host refused the card"]);
    expect(handed).toEqual([]);
    expect(frames.waitsOnCard(frame)).toBe(true);
    expect(claimState(frame)).toBe("pending");

    state.refuseHand = false;
    frames.handBackWithdrawn();
    expect(handed).toEqual([{ content: "card", deliverAs: "inert", identity: frame }]);
  });

  test("held when the host moves to another session is dropped, its claim released", () => {
    const { frames, state, handed, claim, claimState } = harness();
    const frame = dispatchFrame(1);
    state.settled = false;
    frames.sendCard("s1", "card", "inert", frame, claim(frame));

    state.session = "s2";
    frames.releaseOtherSessions("s2");
    expect(frames.waitsOnCard(frame)).toBe(false);
    expect(claimState(frame)).toBe("released");

    state.settled = true;
    frames.handBackWithdrawn();
    state.session = "s1";
    frames.handBackWithdrawn();
    expect(handed).toEqual([]);
  });

  test("whose frame the ledger keeps nothing of, sent while the host is busy, is not handed and its claim is released", () => {
    const { frames, state, handed } = harness();
    // No event id, and a key that does not name its event.
    const frame: DedupeIdentity = { dedupe_key: "content-hash", source: "mcp" };
    const { claim, became } = notingClaim();
    state.settled = false;

    frames.sendCard("s1", "card", "inert", frame, claim);

    expect(handed).toEqual([]);
    expect(frames.waitsOnCard(frame)).toBe(false);
    expect(became).toEqual(["released"]);
  });

  // The live view draws a Dispatch message from Dispatch's store, so the agent stream leaves out
  // the card that delivers it, which its `details` name (dispatch://INFRA-5271): a card held for a
  // settled host still names it when it is handed.
  test("held, is handed naming the Dispatch message it delivers, as one handed at once is", () => {
    const { frames, state, handed, claim } = harness();
    const held = dispatchFrame(1);
    const atOnce = dispatchFrame(2);
    state.settled = false;
    frames.sendCard("s1", "late BTW", "inert", held, claim(held), "message-1");
    expect(handed).toEqual([]);

    state.settled = true;
    frames.handBackWithdrawn();
    frames.sendCard("s1", "card", "card", atOnce, claim(atOnce), "message-2");

    expect(handed).toEqual([
      { content: "late BTW", deliverAs: "inert", identity: held, dispatchMessageId: "message-1" },
      { content: "card", deliverAs: "card", identity: atOnce, dispatchMessageId: "message-2" },
    ]);
  });
});

describe("a replay notice", () => {
  test("sent while the host is not settled is held, and handed once at the first settled moment", () => {
    const { frames, state, notices, handed } = harness();
    state.settled = false;

    frames.sendNotice("stream recreated");
    frames.sendNotice("retention gap");
    expect(notices).toEqual([]);
    frames.handBackWithdrawn();
    expect(notices).toEqual([]);

    state.settled = true;
    frames.handBackWithdrawn();
    expect(notices).toEqual(["stream recreated", "retention gap"]);

    frames.handBackWithdrawn();
    expect(notices).toEqual(["stream recreated", "retention gap"]);
    // A notice is no card: nothing of it is handed as one, or waited on.
    expect(handed).toEqual([]);
  });

  test("sent while the host is settled is handed at once", () => {
    const { frames, notices } = harness();

    frames.sendNotice("retention gap");

    expect(notices).toEqual(["retention gap"]);
    frames.handBackWithdrawn();
    expect(notices).toEqual(["retention gap"]);
  });

  test("that cannot be handed is reported and held, in order, for the next settled moment", () => {
    const { frames, state, notices, noticeFailures } = harness();
    state.refuseHand = true;

    frames.sendNotice("stream recreated");
    expect(noticeFailures).toEqual(["the host refused the notice"]);
    state.settled = false;
    frames.sendNotice("retention gap");
    expect(notices).toEqual([]);

    state.settled = true;
    state.refuseHand = false;
    frames.handBackWithdrawn();
    expect(notices).toEqual(["stream recreated", "retention gap"]);
    expect(noticeFailures).toHaveLength(1);
  });

  test("held when the host moves to another session is dropped", () => {
    const { frames, state, notices } = harness();
    state.settled = false;
    frames.sendNotice("retention gap");

    state.session = "s2";
    frames.releaseOtherSessions("s2");
    state.settled = true;
    frames.handBackWithdrawn();
    state.session = "s1";
    frames.handBackWithdrawn();

    expect(notices).toEqual([]);
  });

  test("held while the host is not settled is recorded in the transcript of its session", () => {
    const { frames, state, notices, noticeRecords } = harness();
    state.settled = false;

    frames.sendNotice("stream recreated");
    frames.sendNotice("retention gap");

    expect(notices).toEqual([]);
    expect(noticeRecords).toEqual([
      { session: "s1", id: expect.any(String), content: "stream recreated" },
      { session: "s1", id: expect.any(String), content: "retention gap" },
    ]);
    expect(noticeRecords[0]?.id).not.toBe(noticeRecords[1]?.id);
  });

  test("held, then handed at a settled moment, is recorded handed under the id it was held by", () => {
    const { frames, state, notices, noticeRecords } = harness();
    state.settled = false;
    frames.sendNotice("retention gap");
    const id = noticeRecords[0]?.id;

    state.settled = true;
    frames.handBackWithdrawn();
    frames.handBackWithdrawn();

    expect(notices).toEqual(["retention gap"]);
    expect(noticeRecords).toEqual([
      { session: "s1", id: expect.any(String), content: "retention gap" },
      { session: "s1", id, handed: true },
    ]);
  });

  test("handed at once records nothing", () => {
    const { frames, notices, noticeRecords } = harness();

    frames.sendNotice("retention gap");
    frames.handBackWithdrawn();

    expect(notices).toEqual(["retention gap"]);
    expect(noticeRecords).toEqual([]);
  });

  test("the host refused at once is held and recorded", () => {
    const { frames, state, notices, noticeRecords } = harness();
    state.refuseHand = true;
    frames.sendNotice("retention gap");
    expect(noticeRecords).toEqual([
      { session: "s1", id: expect.any(String), content: "retention gap" },
    ]);

    state.refuseHand = false;
    frames.handBackWithdrawn();

    expect(notices).toEqual(["retention gap"]);
    expect(noticeRecords[1]).toEqual({ session: "s1", id: noticeRecords[0]?.id, handed: true });
  });

  test("whose record the session file refuses is reported and still held in this process", () => {
    const { frames, state, notices, noticeRecords, recordFailures } = harness();
    state.settled = false;
    state.refuseRecord = true;
    frames.sendNotice("retention gap");
    expect(recordFailures).toEqual(["the session file refused the record"]);

    state.settled = true;
    frames.handBackWithdrawn();

    expect(notices).toEqual(["retention gap"]);
    // Recorded nowhere as held, so nothing is marked handed.
    expect(noticeRecords).toEqual([]);
    expect(recordFailures).toHaveLength(1);
  });

  test("requeued from the transcript by its id is handed once, however often it is requeued", () => {
    const { frames, state, notices, noticeRecords } = harness();
    state.settled = false;
    frames.sendNotice("stream recreated");
    const recordedHeld = noticeRecords.length;
    const held = [{ id: "notice-1", content: "retention gap" }];

    frames.requeueNotices(held);
    frames.requeueNotices(held);
    // Recorded held already: requeuing records nothing.
    expect(noticeRecords).toHaveLength(recordedHeld);
    state.settled = true;
    frames.handBackWithdrawn();
    // A restore that reads the transcript again, its handed mark unread, holds nothing again.
    frames.requeueNotices(held);
    frames.handBackWithdrawn();

    expect(notices).toEqual(["stream recreated", "retention gap"]);
    expect(noticeRecords.slice(recordedHeld)).toEqual([
      { session: "s1", id: noticeRecords[0]?.id, handed: true },
      { session: "s1", id: "notice-1", handed: true },
    ]);
  });

  test("held for a session, then requeued from a fork's copy of its entry, is handed once in the fork", () => {
    const { frames, state, notices, noticeRecords } = harness();
    state.settled = false;
    frames.sendNotice("retention gap");
    const id = noticeRecords[0]?.id ?? "";
    // The fork's transcript copies the entry, id included.
    const held = [{ id, content: "retention gap" }];

    state.session = "s2";
    frames.requeueNotices(held);
    frames.requeueNotices(held);
    frames.releaseOtherSessions("s2");
    state.settled = true;
    frames.handBackWithdrawn();
    expect(notices).toEqual(["retention gap"]);
    // A restore that reads the fork's transcript again, its handed mark unread, holds nothing.
    frames.requeueNotices(held);
    frames.handBackWithdrawn();

    expect(notices).toEqual(["retention gap"]);
    expect(noticeRecords).toEqual([
      { session: "s1", id, content: "retention gap" },
      { session: "s2", id, handed: true },
    ]);
  });
});

describe("a person's turn handed to the host", () => {
  test("is recorded once the host writes the message it is found as", async () => {
    const { frames, state, recorded, claim, claimState } = harness();
    const frame = dispatchFrame(1);
    frames.awaitTurn("m-1", {
      sessionID: "s1",
      identity: frame,
      claim: claim(frame),
      via: "typed",
    });

    await frames.written({ role: "user", content: "other" });
    expect(recorded).toEqual([]);

    state.matched = "m-1";
    await frames.written({ role: "user", content: "hello" });

    expect(recorded).toEqual([{ session: "s1", identity: frame }]);
    expect(claimState(frame)).toBe("settled");
  });

  test("answered as submitting no message is done with at once", async () => {
    const { frames, recorded, claim, claimState } = harness();
    const frame = dispatchFrame(1);
    frames.awaitTurn("m-1", {
      sessionID: "s1",
      identity: frame,
      claim: claim(frame),
      via: "typed",
    });

    await frames.turnHandled("m-1");
    await frames.turnHandled("m-unknown");

    expect(recorded).toEqual([{ session: "s1", identity: frame }]);
    expect(claimState(frame)).toBe("settled");
  });

  test("sent as text is done with at the run's end, found or not; a typed one waits on", async () => {
    const { frames, recorded, claim, claimState } = harness();
    const text = dispatchFrame(1);
    const typed = dispatchFrame(2);
    const elsewhere = dispatchFrame(3);
    frames.awaitTurn("m-1", { sessionID: "s1", identity: text, claim: claim(text), via: "text" });
    frames.awaitTurn("m-2", {
      sessionID: "s1",
      identity: typed,
      claim: claim(typed),
      via: "typed",
    });
    frames.awaitTurn("m-3", {
      sessionID: "s0",
      identity: elsewhere,
      claim: claim(elsewhere),
      via: "text",
    });

    await frames.textTurnsEnded();

    expect(recorded).toEqual([{ session: "s1", identity: text }]);
    expect(claimState(text)).toBe("settled");
    expect(claimState(typed)).toBe("pending");
    expect(claimState(elsewhere)).toBe("pending");
  });

  // In order as production runs it: the aborted run's `agent_end` calls `runAborted`, then
  // `textTurnsEnded` (extensions/envoy.ts), before any heartbeat's `handBackWithdrawn`. So only a
  // typed input is released; a `pi.sendUserMessage` turn the interrupt withdrew is recorded as
  // shown at the run's end, as the host keeps no mark that tells it from one it wrote.
  test("an interrupt withdrew is released, not handed again, once it was in the host's queue, unless sent as text", async () => {
    const { frames, recorded, withdrawn, handed, claim, claimState } = harness();
    const typed = dispatchFrame(1);
    const text = dispatchFrame(2);
    frames.awaitTurn("m-1", {
      sessionID: "s1",
      identity: typed,
      claim: claim(typed),
      via: "typed",
    });
    frames.awaitTurn("m-2", { sessionID: "s1", identity: text, claim: claim(text), via: "text" });
    frames.runAborted();
    await frames.textTurnsEnded();
    expect(recorded).toEqual([{ session: "s1", identity: text }]);
    expect(claimState(text)).toBe("settled");

    // The typed input is not in the host's queue until the host answers that it submitted one.
    frames.handBackWithdrawn();
    expect(withdrawn).toEqual([]);
    expect(claimState(typed)).toBe("pending");

    frames.turnSubmitted("m-1");
    frames.handBackWithdrawn();
    expect(withdrawn).toEqual([]);
    frames.handBackWithdrawn();

    expect(withdrawn).toEqual([["s1", "m-1"]]);
    expect(claimState(typed)).toBe("released");
    expect(recorded).toEqual([{ session: "s1", identity: text }]);
    expect(handed).toEqual([]);
  });

  test("of a frame with no identity settles its claim at once and waits on nothing", async () => {
    const { frames, state, recorded, withdrawn } = harness();
    const text = notingClaim();
    const typed = notingClaim();

    frames.awaitTurn("m-1", {
      sessionID: "s1",
      identity: undefined,
      claim: text.claim,
      via: "text",
    });
    frames.awaitTurn("m-2", {
      sessionID: "s1",
      identity: undefined,
      claim: typed.claim,
      via: "typed",
    });
    expect(text.became).toEqual(["settled"]);
    expect(typed.became).toEqual(["settled"]);

    // Nothing waits: no write, run end, interrupt or session change finds either turn.
    state.matched = "m-1";
    await frames.written({ role: "user", content: "hello" });
    await frames.textTurnsEnded();
    frames.turnSubmitted("m-2");
    frames.runAborted();
    frames.handBackWithdrawn();
    frames.handBackWithdrawn();
    frames.releaseOtherSessions("s2");
    expect(recorded).toEqual([]);
    expect(withdrawn).toEqual([]);
    expect(text.became).toEqual(["settled"]);
    expect(typed.became).toEqual(["settled"]);
  });
});

describe("a person's turn withdrawn by Stop", () => {
  test("an accepted turn never handed to the host is recorded and settled without awaiting a turn", async () => {
    const { frames, state, recorded, withdrawn } = harness();
    const frame = dispatchFrame(1);
    const { claim, became } = notingClaim();
    await frames.withdrawUnhanded("m-1", { sessionID: "s1", identity: frame, claim });

    expect(frames.typedTurns("s1")).toEqual([]);
    expect(recorded).toEqual([{ session: "s1", identity: frame }]);
    expect(withdrawn).toEqual([["s1", "m-1"]]);
    expect(became).toEqual(["settled"]);
    state.matched = "m-1";
    await frames.written({ role: "user", tag: "m-1" });
    frames.handBackWithdrawn();
    frames.releaseOtherSessions("s2");
    expect(recorded).toEqual([{ session: "s1", identity: frame }]);
    expect(became).toEqual(["settled"]);
  });

  test("an unhanded withdrawal with no frame identity settles without a ledger write", async () => {
    const { frames, recorded, withdrawn } = harness();
    const { claim, became } = notingClaim();
    await frames.withdrawUnhanded("m-1", { sessionID: "s1", identity: undefined, claim });
    expect(frames.typedTurns("s1")).toEqual([]);
    expect(recorded).toEqual([]);
    expect(withdrawn).toEqual([["s1", "m-1"]]);
    expect(became).toEqual(["settled"]);
  });

  test("a turn removed before a throwing abort releases once without recording it", async () => {
    const { frames, recorded, withdrawn } = harness();
    const frame = dispatchFrame(1);
    const { claim, became } = notingClaim();
    frames.awaitTurn("m-1", { sessionID: "s1", identity: frame, claim, via: "typed" });
    frames.releaseTurn("m-1");
    frames.releaseTurn("m-1");
    await frames.turnWithdrawn("m-1");
    frames.turnSubmitted("m-1");
    frames.runAborted();
    frames.handBackWithdrawn();
    expect(frames.typedTurns("s1")).toEqual([]);
    expect(recorded).toEqual([]);
    expect(withdrawn).toEqual([["s1", "m-1"]]);
    expect(became).toEqual(["released"]);
  });

  test("a withdrawn turn leaves the turns it waits on, its claim settles and is never released, and the ledger records its frame", async () => {
    const { frames, recorded } = harness();
    const frame = dispatchFrame(1);
    const { claim, became } = notingClaim();
    frames.awaitTurn("m-1", { sessionID: "s1", identity: frame, claim, via: "typed" });
    frames.turnSubmitted("m-1");

    await frames.turnWithdrawn("m-1");

    expect(frames.typedTurns("s1")).toEqual([]);
    expect(recorded).toEqual([{ session: "s1", identity: frame }]);
    expect(became).toEqual(["settled"]);
    frames.runAborted();
    frames.handBackWithdrawn();
    frames.handBackWithdrawn();
    frames.releaseOtherSessions("s2");
    expect(became).toEqual(["settled"]);
  });

  test("a later submit, write or handled completion of a withdrawn turn changes nothing", async () => {
    const { frames, state, recorded, claim, claimState } = harness();
    const frame = dispatchFrame(1);
    frames.awaitTurn("m-1", {
      sessionID: "s1",
      identity: frame,
      claim: claim(frame),
      via: "typed",
    });

    // Stop also covers a host call that has not answered `prompt` yet.
    await frames.turnWithdrawn("m-1");
    frames.turnSubmitted("m-1");
    state.matched = "m-1";
    await frames.written({ role: "user", tag: "m-1", content: "late host completion" });
    await frames.turnHandled("m-1");
    await frames.turnWithdrawn("m-1");
    await frames.turnWithdrawn("unknown");
    frames.runAborted();
    frames.handBackWithdrawn();
    frames.handBackWithdrawn();

    expect(frames.typedTurns("s1")).toEqual([]);
    expect(recorded).toEqual([{ session: "s1", identity: frame }]);
    expect(claimState(frame)).toBe("settled");
  });

  test("the typed turns still waiting for a session are listed, answered or not, and only that session's", async () => {
    const { frames, claim } = harness();
    for (const [n, sessionID, via] of [
      [1, "s1", "typed"],
      [2, "s2", "typed"],
      [3, "s1", "text"],
      [4, "s1", "typed"],
      [5, "s1", "typed"],
      [6, "s1", "typed"],
    ] as const) {
      const identity = dispatchFrame(n);
      frames.awaitTurn(`m-${n}`, { sessionID, via, identity, claim: claim(identity) });
    }
    frames.turnSubmitted("m-1");
    frames.turnSubmitted("m-2");
    frames.turnSubmitted("m-5");
    await frames.turnHandled("m-5");
    await frames.turnWithdrawn("m-6");
    const card = dispatchFrame(7);
    frames.sendCard("s1", "card", "card", card, claim(card), "m-7");

    expect(frames.typedTurns("s1")).toEqual(["m-1", "m-4"]);
    expect(frames.typedTurns("s2")).toEqual(["m-2"]);
    expect(frames.typedTurns("unknown")).toEqual([]);
    // Reading the list neither consumes it nor includes a text fallback or a queued card.
    expect(frames.typedTurns("s1")).toEqual(["m-1", "m-4"]);
    expect(frames.waitsOnCard(card)).toBe(true);
  });
});

describe("a session change", () => {
  test("releases what the session left was handed and has not written, and keeps the rest", async () => {
    const { frames, state, recorded, claim, claimState } = harness();
    const leftCard = dispatchFrame(1);
    const leftTurn = dispatchFrame(2);
    const keptCard = dispatchFrame(3);
    frames.sendCard("s1", "card", "card", leftCard, claim(leftCard));
    frames.awaitTurn("m-2", {
      sessionID: "s1",
      identity: leftTurn,
      claim: claim(leftTurn),
      via: "typed",
    });
    state.session = "s2";
    frames.sendCard("s2", "card", "card", keptCard, claim(keptCard));

    frames.releaseOtherSessions("s2");

    expect(claimState(leftCard)).toBe("released");
    expect(claimState(leftTurn)).toBe("released");
    expect(claimState(keptCard)).toBe("pending");
    expect(frames.waitsOnCard(leftCard)).toBe(false);
    // The released card's write, should the host still make it, records nothing.
    await frames.written(writtenCard({ event_id: "event-1" }));
    await frames.written(writtenCard({ event_id: "event-3" }));
    expect(recorded).toEqual([{ session: "s2", identity: keptCard }]);
  });
});
