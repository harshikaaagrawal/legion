// The rules by which `withSessionAnswers` keeps every list sent and appends a change, on reads
// through the real `readSessionAnswers`, as the extension reads: each from a Dispatch stand-in of
// its own and on a clock of its own (`now`), handed on by `carriedAnswers`, the mapping the
// extension's `sessionAnswersText` calls.
import { expect, test } from "bun:test";
import {
  DISPATCH_AS_OF_ABSENT_HEADER,
  DISPATCH_AS_OF_HEADER,
  type SessionAnswer,
} from "@legion/contracts";
import { bearerCredential } from "@legion/envoy-client/bearer";
import {
  readSessionAnswers,
  renderSessionAnswerItem,
  renderSessionAnswers,
  SESSION_ANSWERS_MARKER,
  SESSION_ANSWERS_MAX_CHARS,
  sessionAnswersFailureLine,
  sessionAnswersWords,
} from "@legion/envoy-client/session-answers";
import { fakeDispatchFetch } from "@legion/envoy-client/test/fake-dispatch";
import { temporaryDirectories } from "@legion/test-fixtures/temporary-directories";
import { settled } from "@legion/test-fixtures/wait";
import {
  answersSentEntry,
  ask,
  branchOf,
  grepCall,
  grepResult,
  ITEM,
  noBranch,
  readCall,
  readResult,
  recordedFor,
  requestOf,
  skill,
} from "../test/session-answers-requests";
import {
  carriedAnswers,
  SESSION_ANSWERS_NO_ITEM,
  SESSION_ANSWERS_REPLACES,
  withSessionAnswers,
} from "./session-answers-context";
import { STOP_WITHDRAWN_ENTRY } from "./stop-withdrawn";

/** A state directory of the case's own, for the read's `answers.json`. */
const stateDir = temporaryDirectories("session-answers-read");

const NOW = Date.parse("2026-10-27T12:00:00.000Z");

/** A person's answer to the session's ask. */
const ANSWER: SessionAnswer = {
  ...ITEM,
  kind: "answer",
  relation: "answered_your_ask",
  selected: ["The second way"],
  ask: { id: "ask-1", question: "Which way should the fix go?" },
};

/** A person's comment in a thread the session is in. */
const COMMENT: SessionAnswer = {
  ...ITEM,
  kind: "comment",
  relation: "replied_in_a_comment_thread",
};

/** `item` with `id`, written `hours` hours before `NOW`, saying `text`. */
function writtenBefore(hours: number, id: string, text: string, item = ITEM): SessionAnswer {
  return { ...item, id, at: new Date(NOW - hours * 3_600_000).toISOString(), text };
}

/** The message a request carries the list `text` in, as `userTextMessage` adds it: the list, then
 *  the sentence saying it replaces every earlier list. */
function listMessage(text: string | undefined): unknown {
  return {
    role: "user",
    content: [
      { type: "text", text },
      { type: "text", text: SESSION_ANSWERS_REPLACES },
    ],
    timestamp: 0,
  };
}

let dispatchCount = 0;
/** A read through `readSessionAnswers` at `now()`, with its snapshot, from a Dispatch of its own
 *  that gives `respond(session)` to every read, handed on by `carriedAnswers`. */
function dispatchReading(respond: (session: string) => Response, now: () => number) {
  dispatchCount += 1;
  const session = `ses_answers_dispatch_${dispatchCount}`;
  const url = `http://answers-dispatch-${dispatchCount}.test`;
  const env = { DISPATCH_STATE_DIR: stateDir() };
  const { fetchImpl } = fakeDispatchFetch({ handler: () => respond(session) });
  return async () =>
    carriedAnswers(
      await readSessionAnswers({
        session,
        dispatch: { enabled: true, url, credential: bearerCredential("token") },
        env,
        fetchImpl,
        now,
        includeSnapshot: true,
      })
    );
}

/** A read through `readSessionAnswers` at `now()`, from a Dispatch of its own that answers
 *  `items()` whole, handed on by `carriedAnswers`. */
function readingDispatch(items: () => readonly SessionAnswer[], now: () => number) {
  return dispatchReading((session) => {
    const answered = items();
    return Response.json({
      session_id: session,
      since: new Date(now() - 72 * 3_600_000).toISOString(),
      total: answered.length,
      items: answered,
    });
  }, now);
}

// The character cap leaves out the first item that does not fit, and every item older than it.
// What a person wrote there still counts: a list goes after the last message, and the model reads
// it with its line counting what was left out, rather than the list sent before as current. The
// list sent before stays where it went, with its bytes.
test("a new item longer than the character cap appends a list after the last message", async () => {
  const older = writtenBefore(2, "m-older", "Ship it.");
  let items = [older];
  const read = readingDispatch(
    () => items,
    () => NOW
  );
  const session = {};
  const placed = listMessage(renderSessionAnswers(items, { now: NOW }).text);
  expect(await withSessionAnswers([skill, ask], requestOf(read, noBranch, session))).toEqual([
    skill,
    ask,
    placed,
  ]);
  items = [writtenBefore(1, "m-longest", "w".repeat(9_000)), older];
  const turn = [skill, ask, readCall, readResult];
  expect(await withSessionAnswers([...turn], requestOf(read, noBranch, session))).toEqual([
    skill,
    ask,
    placed,
    readCall,
    readResult,
    listMessage(renderSessionAnswers(items, { now: NOW }).text),
  ]);
});

test("an edit that makes a shown comment too long for the character cap appends a list after the last message", async () => {
  const newer = writtenBefore(1, "m-newer", "x".repeat(3_000));
  const shipIt = writtenBefore(2, "c-1", "Ship it.", COMMENT);
  let items = [newer, shipIt];
  const read = readingDispatch(
    () => items,
    () => NOW
  );
  const session = {};
  const placed = listMessage(renderSessionAnswers(items, { now: NOW }).text);
  expect(await withSessionAnswers([skill, ask], requestOf(read, noBranch, session))).toEqual([
    skill,
    ask,
    placed,
  ]);
  expect(JSON.stringify(placed)).toContain("Ship it.");
  const edited = {
    ...shipIt,
    edited_at: new Date(NOW - 1_800_000).toISOString(),
    text: `Do not ship. ${"y".repeat(5_500)}`,
  };
  items = [newer, edited];
  const appended = listMessage(renderSessionAnswers(items, { now: NOW }).text);
  expect(JSON.stringify(appended)).not.toContain("Do not ship.");
  const turn = [skill, ask, readCall, readResult];
  expect(await withSessionAnswers([...turn], requestOf(read, noBranch, session))).toEqual([
    skill,
    ask,
    placed,
    readCall,
    readResult,
    appended,
  ]);
});

// A list the cap left with no item, only its header and its left-out line, shows nobody's words.
// Each case below changes an item that list leaves out and retracts nothing, so only the words of
// every item Dispatch sent, the left-out ones included, tell the two reads apart.
test("a second item over the character cap appends a list after one the cap had already emptied", async () => {
  const first = writtenBefore(2, "m-first", "w".repeat(9_000));
  let items = [first];
  const read = readingDispatch(
    () => items,
    () => NOW
  );
  const session = {};
  const placed = listMessage(renderSessionAnswers(items, { now: NOW }).text);
  expect(await withSessionAnswers([skill, ask], requestOf(read, noBranch, session))).toEqual([
    skill,
    ask,
    placed,
  ]);
  expect(JSON.stringify(placed)).not.toContain(first.text);
  items = [writtenBefore(1, "m-second", "v".repeat(9_000)), first];
  const turn = [skill, ask, readCall, readResult];
  expect(await withSessionAnswers([...turn], requestOf(read, noBranch, session))).toEqual([
    skill,
    ask,
    placed,
    readCall,
    readResult,
    listMessage(renderSessionAnswers(items, { now: NOW }).text),
  ]);
});

test("an edit to the comment a list left out whole appends a list, though its text is the same", async () => {
  const first = writtenBefore(2, "c-1", "w".repeat(9_000), COMMENT);
  let items = [first];
  const read = readingDispatch(
    () => items,
    () => NOW
  );
  const session = {};
  const placed = listMessage(renderSessionAnswers(items, { now: NOW }).text);
  await withSessionAnswers([skill, ask], requestOf(read, noBranch, session));
  const edited = {
    ...first,
    edited_at: new Date(NOW - 1_800_000).toISOString(),
    text: "v".repeat(9_000),
  };
  items = [edited];
  expect(listMessage(renderSessionAnswers(items, { now: NOW }).text)).toEqual(placed);
  const turn = [skill, ask, readCall, readResult];
  expect(await withSessionAnswers([...turn], requestOf(read, noBranch, session))).toEqual([
    skill,
    ask,
    placed,
    readCall,
    readResult,
    placed,
  ]);
});

// An answer a person retracts (sets back to none) leaves the read while its time is still inside
// the 72 hours, so the list sent would go on showing it as current: a list without it goes after
// the last message, and the list sent stays where it went. An item the window leaves behind is no
// change, and appends nothing.
test("a retracted answer appends a list after the last message", async () => {
  const message = writtenBefore(2, "m-1", "Also check the docs.");
  let items = [writtenBefore(1, "ask-1", "The second way, please.", ANSWER), message];
  let clock = NOW;
  const read = readingDispatch(
    () => items,
    () => clock
  );
  const session = {};
  const placed = listMessage(renderSessionAnswers(items, { now: NOW }).text);
  await withSessionAnswers([skill, ask], requestOf(read, noBranch, session));
  clock = NOW + 60_000;
  items = [message];
  const turn = [skill, ask, readCall, readResult];
  expect(await withSessionAnswers([...turn], requestOf(read, noBranch, session))).toEqual([
    skill,
    ask,
    placed,
    readCall,
    readResult,
    listMessage(renderSessionAnswers(items, { now: clock }).text),
  ]);
});

// With the only answer in the window retracted, the read has no list to give, and no text; its
// words still show that answer gone while its time is inside the window. Taking the list sent out
// would change the request from its place on, so the "no item" list goes after the last message,
// rather than leave the withdrawn words the newest list; its words are the read's, so the next
// request appends nothing.
test('retracting the only answer in the window appends the "no item" list, and the next request appends nothing', async () => {
  let items = [writtenBefore(1, "ask-1", "The second way, please.", ANSWER)];
  let clock = NOW;
  const read = readingDispatch(
    () => items,
    () => clock
  );
  const session = {};
  const placed = listMessage(renderSessionAnswers(items, { now: NOW }).text);
  expect(await withSessionAnswers([skill, ask], requestOf(read, noBranch, session))).toEqual([
    skill,
    ask,
    placed,
  ]);
  clock = NOW + 60_000;
  items = [];
  const turn = [skill, ask, readCall, readResult];
  const emptied = [skill, ask, placed, readCall, readResult, listMessage(SESSION_ANSWERS_NO_ITEM)];
  expect(await withSessionAnswers([...turn], requestOf(read, noBranch, session))).toEqual(emptied);
  const tools = [...turn, grepCall, grepResult];
  expect(await withSessionAnswers([...tools], requestOf(read, noBranch, session))).toEqual([
    ...emptied,
    grepCall,
    grepResult,
  ]);
});

test("an item the 72-hour window left behind keeps the list's place and bytes", async () => {
  const newest = writtenBefore(1, "m-new", "Use the second way.");
  let items = [newest, writtenBefore(71, "m-old", "Ship it.")];
  let clock = NOW;
  const read = readingDispatch(
    () => items,
    () => clock
  );
  const session = {};
  const placed = listMessage(renderSessionAnswers(items, { now: NOW }).text);
  await withSessionAnswers([skill, ask], requestOf(read, noBranch, session));
  // Two hours on, the window starts after the older item, and Dispatch no longer sends it.
  clock = NOW + 2 * 3_600_000;
  items = [newest];
  const turn = [skill, ask, readCall, readResult];
  expect(await withSessionAnswers([...turn], requestOf(read, noBranch, session))).toEqual([
    skill,
    ask,
    placed,
    readCall,
    readResult,
  ]);
});

// The window can leave a list's every item behind: the read then gives no text, and its words
// show only items the window left. Nothing a person wrote changed, so the list stays.
test("a window the clock emptied keeps the list's place and bytes", async () => {
  let items = [writtenBefore(71, "m-old", "Ship it.")];
  let clock = NOW;
  const read = readingDispatch(
    () => items,
    () => clock
  );
  const session = {};
  const placed = listMessage(renderSessionAnswers(items, { now: NOW }).text);
  await withSessionAnswers([skill, ask], requestOf(read, noBranch, session));
  clock = NOW + 2 * 3_600_000;
  items = [];
  const turn = [skill, ask, readCall, readResult];
  expect(await withSessionAnswers([...turn], requestOf(read, noBranch, session))).toEqual([
    skill,
    ask,
    placed,
    readCall,
    readResult,
  ]);
});

/** The cut Dispatch leaves the list out at in the cases below, and the notice a read of that
 *  omission gives. */
const CUT = "2026-10-27T11:30:00.000000Z";
const OMITTED_AT_CUT = `${SESSION_ANSWERS_MARKER}\n\nThe list was left out at ${CUT}. Do not use an earlier list as the answer at this cut.`;

/** Dispatch's answer to a read of `session`'s answers that leaves the list out at `CUT`: no
 *  `items` or `total`, and the headers that name the cut and the fields it left out. */
function omissionAtCut(session: string): Response {
  return Response.json(
    { session_id: session, since: "2026-10-24T11:30:00Z" },
    {
      headers: {
        [DISPATCH_AS_OF_HEADER]: CUT,
        [DISPATCH_AS_OF_ABSENT_HEADER]: "/items,/total",
      },
    }
  );
}

// Dispatch's explicit omission of the list at a cut is its answer to the read, as a list is: it
// ends the session's failure episode, so the next failed read is told again.
test("an explicit omission at a cut ends the failure episode, so the next failed read is told again", async () => {
  dispatchCount += 1;
  const session = `ses_answers_dispatch_${dispatchCount}`;
  const url = `http://answers-dispatch-${dispatchCount}.test`;
  const env = { DISPATCH_STATE_DIR: stateDir() };
  let omitting = false;
  const { fetchImpl } = fakeDispatchFetch({
    handler: () => {
      if (omitting) return omissionAtCut(session);
      return Response.json({ code: "INTERNAL", error: "database is down" }, { status: 500 });
    },
  });
  const read = async () =>
    carriedAnswers(
      await readSessionAnswers({
        session,
        dispatch: { enabled: true, url, credential: bearerCredential("token") },
        env,
        fetchImpl,
        now: () => NOW,
      })
    );
  const told: [string, boolean][] = [];
  const request = {
    ...requestOf(read, noBranch),
    readFailed: (reason: string, shown: boolean) => {
      told.push([reason, shown]);
    },
  };
  const down = "INTERNAL: database is down";
  const turn = [skill, ask, readCall, readResult];

  await withSessionAnswers([skill, ask], request);
  expect(told).toStrictEqual([[down, true]]);
  omitting = true;
  expect((await withSessionAnswers([...turn], request))?.at(-1)).toEqual(
    listMessage(OMITTED_AT_CUT)
  );
  omitting = false;
  await withSessionAnswers([...turn, grepCall, grepResult], request);
  expect(told).toStrictEqual([
    [down, true],
    [down, true],
  ]);
});

const WITHDRAWN = writtenBefore(1, "withdrawn-send", "Do not execute this queued input.");
const RETAINED = [
  writtenBefore(2, "other-send", "Keep this unrelated message."),
  writtenBefore(3, WITHDRAWN.id, "Keep this answer.", ANSWER),
  writtenBefore(4, WITHDRAWN.id, "Keep this comment.", COMMENT),
];

/** The private Stop fact, as the host appends it, not a message in the conversation. */
function withdrawal(...messageIds: string[]) {
  return {
    type: "custom",
    customType: STOP_WITHDRAWN_ENTRY,
    data: { turnId: "stopped-turn", messageIds, at: NOW },
  };
}

test("an actual omitted read records an empty snapshot and keeps its bytes after Stop without replacing unrelated lists", async () => {
  dispatchCount += 1;
  const id = `ses_answers_dispatch_${dispatchCount}`;
  const url = `http://answers-dispatch-${dispatchCount}.test`;
  let omitting = true;
  const { fetchImpl } = fakeDispatchFetch({
    handler: () =>
      omitting
        ? omissionAtCut(id)
        : Response.json({ session_id: id, total: RETAINED.length, items: RETAINED }),
  });
  const options = {
    session: id,
    dispatch: { enabled: true as const, url, credential: bearerCredential("token") },
    env: { DISPATCH_STATE_DIR: stateDir() },
    fetchImpl,
    now: () => NOW,
    includeSnapshot: true,
  };
  const session = {};
  const entries: unknown[] = [];
  const failures: [string, boolean][] = [];
  let notices = 0;
  const request = {
    ...requestOf(
      async () => carriedAnswers(await readSessionAnswers(options)),
      () => branchOf(ask, ...entries)(),
      session
    ),
    legacyOmitted: () => {
      notices += 1;
    },
    readFailed: (reason: string, shown: boolean) => failures.push([reason, shown]),
  };
  expect(await withSessionAnswers([skill, ask], request)).toEqual([
    skill,
    ask,
    listMessage(OMITTED_AT_CUT),
  ]);
  expect(recordedFor(session)).toMatchObject([
    {
      snapshot: {
        items: [],
        options: { now: Date.parse(CUT), asOf: CUT },
        shown: [],
      },
    },
  ]);

  // Record an unrelated list too, then append the Stop fact as the real host does.
  omitting = false;
  entries.push(readCall, readResult);
  const turn = [skill, ask, readCall, readResult];
  const beforeStop = await withSessionAnswers([...turn], request);
  const unrelated = beforeStop?.at(-1);
  const saved = JSON.stringify(recordedFor(session));
  entries.push(withdrawal(WITHDRAWN.id));
  const messages = await withSessionAnswers([...turn, grepCall, grepResult], request);
  expect(messages).toEqual([
    skill,
    ask,
    listMessage(OMITTED_AT_CUT),
    readCall,
    readResult,
    unrelated,
    grepCall,
    grepResult,
  ]);
  expect(JSON.stringify(messages?.[2])).toBe(JSON.stringify(listMessage(OMITTED_AT_CUT)));
  expect(JSON.stringify(recordedFor(session))).toBe(saved);
  expect(notices).toBe(0);
  expect(failures).toEqual([]);
});

/** A read through `readSessionAnswers`, with its snapshot, from a Dispatch of its own that leaves
 *  the list out at `CUT` on every read, handed on by `carriedAnswers`. */
function omittingDispatch() {
  return dispatchReading(omissionAtCut, () => NOW);
}

// An omission at a cut carries an empty snapshot, but Dispatch left the list out rather than
// answering that it holds no item, so it is no structured source for a legacy list a Stop
// affected: that list is left out of the request, with one warning per session, and the request
// still ends with the omission notice, once.
test("an explicit omission at a cut is no structured source for a legacy list after Stop", async () => {
  const legacyText = renderSessionAnswers([WITHDRAWN], { now: NOW }).text;
  const legacy = {
    after: "user@1",
    blocks: [legacyText, SESSION_ANSWERS_REPLACES],
    words: sessionAnswersWords([WITHDRAWN]),
  };
  let notices = 0;
  const request = {
    ...requestOf(
      omittingDispatch(),
      branchOf(
        ask,
        answersSentEntry(legacy, "unsafe-legacy"),
        withdrawal(WITHDRAWN.id),
        readCall,
        readResult
      )
    ),
    legacyOmitted: () => {
      notices += 1;
    },
  };
  const notice = JSON.stringify(listMessage(OMITTED_AT_CUT));

  const messages = await withSessionAnswers([skill, ask, readCall, readResult], request);
  expect(JSON.stringify(messages)).not.toContain(WITHDRAWN.text);
  expect(messages?.filter((message) => JSON.stringify(message) === notice)).toHaveLength(1);
  expect(messages).toEqual([skill, ask, readCall, readResult, listMessage(OMITTED_AT_CUT)]);
  expect(notices).toBe(1);

  const next = await withSessionAnswers(
    [skill, ask, readCall, readResult, grepCall, grepResult],
    request
  );
  expect(JSON.stringify(next)).not.toContain(WITHDRAWN.text);
  expect(next?.filter((message) => JSON.stringify(message) === notice)).toHaveLength(1);
  expect(next).toEqual([...(messages ?? []), grepCall, grepResult]);
  expect(notices).toBe(1);
  expect(JSON.stringify(legacy)).toContain(WITHDRAWN.text);
});

// After Stop, an older copy's rendered list is read through this copy instead, since it has no
// structured source. An omission at a cut is no such source either: the older copy's list is left
// out, with one warning per session, and the request ends with the omission notice, once.
test("an explicit omission at a cut is no structured source for an older copy's list after Stop", async () => {
  let notices = 0;
  const request = {
    ...requestOf(omittingDispatch(), branchOf(ask, withdrawal(WITHDRAWN.id), readCall, readResult)),
    legacyOmitted: () => {
      notices += 1;
    },
  };
  const older = {
    role: "user",
    content: [{ type: "text", text: renderSessionAnswers([WITHDRAWN], { now: NOW }).text }],
    timestamp: 0,
  };
  const notice = JSON.stringify(listMessage(OMITTED_AT_CUT));

  const messages = await withSessionAnswers([skill, ask, readCall, readResult, older], request);
  expect(JSON.stringify(messages)).not.toContain(WITHDRAWN.text);
  expect(messages?.filter((message) => JSON.stringify(message) === notice)).toHaveLength(1);
  expect(messages).toEqual([skill, ask, readCall, readResult, listMessage(OMITTED_AT_CUT)]);
  expect(notices).toBe(1);

  const next = await withSessionAnswers(
    [skill, ask, readCall, readResult, grepCall, grepResult, older],
    request
  );
  expect(JSON.stringify(next)).not.toContain(WITHDRAWN.text);
  expect(next?.filter((message) => JSON.stringify(message) === notice)).toHaveLength(1);
  expect(next).toEqual([...(messages ?? []), grepCall, grepResult]);
  expect(notices).toBe(1);
});

test.each([false, true])(
  "Stop excludes a fresh queued message and preserves other messages, answers and comments (compacting: %s)",
  async (compacting) => {
    const session = {};
    const read = readingDispatch(
      () => [WITHDRAWN, ...RETAINED],
      () => NOW
    );
    const messages = await withSessionAnswers(
      [skill, ask],
      requestOf(read, branchOf(ask, withdrawal(WITHDRAWN.id)), session, compacting)
    );
    expect(JSON.stringify(messages)).not.toContain(WITHDRAWN.text);
    expect(messages).toEqual([
      skill,
      ask,
      listMessage(renderSessionAnswers(RETAINED, { now: NOW }).text),
    ]);
    expect(JSON.stringify(messages)).not.toContain(STOP_WITHDRAWN_ENTRY);
    if (compacting) expect(recordedFor(session)).toEqual([]);
  }
);

test("Stop filters a failed read's cached items without changing the shared history cache", async () => {
  dispatchCount += 1;
  const session = `ses_answers_dispatch_${dispatchCount}`;
  const url = `http://answers-dispatch-${dispatchCount}.test`;
  const items = [WITHDRAWN, ...RETAINED];
  let failing = false;
  const { fetchImpl } = fakeDispatchFetch({
    handler: () =>
      Response.json(failing ? {} : { session_id: session, total: items.length, items }),
  });
  const options = {
    session,
    dispatch: { enabled: true as const, url, credential: bearerCredential("token") },
    env: { DISPATCH_STATE_DIR: stateDir() },
    now: () => NOW,
    includeSnapshot: true,
    fetchImpl,
  };
  await readSessionAnswers(options);
  failing = true;
  const cached = await readSessionAnswers(options);
  expect(cached.source).toBe("cache");
  expect(cached.text).toContain(WITHDRAWN.text);
  const messages = await withSessionAnswers(
    [skill, ask],
    requestOf(async () => carriedAnswers(cached), branchOf(ask, withdrawal(WITHDRAWN.id)))
  );
  expect(JSON.stringify(messages)).not.toContain(WITHDRAWN.text);
  expect(messages).toEqual([
    skill,
    ask,
    listMessage(
      renderSessionAnswers(RETAINED, {
        now: NOW,
        cached: {
          readAt: new Date(NOW).toISOString(),
          reason: "Dispatch answered with something that is not an answers list",
        },
      }).text
    ),
  ]);
  expect(JSON.stringify(messages)).not.toContain(WITHDRAWN.text);
  const ordinaryRead = await readSessionAnswers({ ...options, includeSnapshot: false });
  expect(ordinaryRead.text).toContain(WITHDRAWN.text);
  expect(ordinaryRead.snapshot).toBeUndefined();
});

test.each(["fresh", "failed", "off"] as const)(
  "a resumed session filters recorded snapshots before a %s read can restore withdrawn input",
  async (mode) => {
    const session = {};
    const read = readingDispatch(
      () => [WITHDRAWN, ...RETAINED],
      () => NOW
    );
    await withSessionAnswers([skill, ask], requestOf(read, branchOf(ask), session));
    const saved: unknown[] = JSON.parse(JSON.stringify(recordedFor(session)));
    const branch = branchOf(
      ask,
      ...saved.map((data, index) => answersSentEntry(data, `saved-${index}`)),
      withdrawal(WITHDRAWN.id),
      readCall,
      readResult
    );
    const failure = sessionAnswersFailureLine("no cache in this process");
    const resumedRead =
      mode === "fresh"
        ? read
        : async () =>
            mode === "off" ? undefined : { text: failure, reason: "no cache in this process" };
    const resumed = {};
    const request = requestOf(resumedRead, branch, resumed);
    const messages = await withSessionAnswers([skill, ask, readCall, readResult], request);
    expect(JSON.stringify(messages)).not.toContain(WITHDRAWN.text);
    expect(messages).toEqual([
      skill,
      ask,
      listMessage(renderSessionAnswers(RETAINED, { now: NOW }).text),
      readCall,
      readResult,
      ...(mode === "fresh"
        ? [listMessage(renderSessionAnswers(RETAINED, { now: NOW }).text)]
        : mode === "failed"
          ? [{ role: "user", content: [{ type: "text", text: failure }], timestamp: 0 }]
          : []),
    ]);
    expect(
      await withSessionAnswers([skill, ask, readCall, readResult, grepCall, grepResult], request)
    ).toEqual([...(messages ?? []), grepCall, grepResult]);
    expect(JSON.stringify(saved)).toContain(WITHDRAWN.text);
  }
);

test("a Stop recorded while the answers read waits filters the stale result before recording or sending it", async () => {
  const session = {};
  const read = readingDispatch(
    () => [WITHDRAWN, ...RETAINED],
    () => NOW
  );
  const started = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const entries: unknown[] = [...branchOf(ask)()];
  const pending = withSessionAnswers(
    [skill, ask],
    requestOf(
      async () => {
        const result = await read();
        started.resolve();
        await release.promise;
        return result;
      },
      () => entries,
      session
    )
  );
  try {
    await settled("the structured answers read", started.promise);
    entries.push(withdrawal(WITHDRAWN.id));
  } finally {
    release.resolve();
  }
  const messages = await pending;
  expect(JSON.stringify(messages)).not.toContain(WITHDRAWN.text);
  expect(messages).toEqual([
    skill,
    ask,
    listMessage(renderSessionAnswers(RETAINED, { now: NOW }).text),
  ]);
  expect(JSON.stringify(recordedFor(session))).not.toContain(WITHDRAWN.text);
});

test("a later tagged delivery of the same message is not banned by an earlier Stop", async () => {
  const read = readingDispatch(
    () => [WITHDRAWN, ...RETAINED],
    () => NOW
  );
  const delivered = {
    role: "user",
    content: [{ type: "text", text: WITHDRAWN.text }],
    tag: WITHDRAWN.id,
    timestamp: NOW,
  };
  const messages = await withSessionAnswers(
    [skill, ask, delivered],
    requestOf(read, branchOf(ask, withdrawal(WITHDRAWN.id), delivered))
  );
  expect(messages).toEqual([
    skill,
    ask,
    delivered,
    listMessage(renderSessionAnswers([WITHDRAWN, ...RETAINED], { now: NOW }).text),
  ]);
});

test("Stop does not remove identical words from a different message item", async () => {
  const other = { ...WITHDRAWN, id: "a-different-message" };
  const read = readingDispatch(
    () => [WITHDRAWN, other, ...RETAINED],
    () => NOW
  );
  expect(
    await withSessionAnswers([skill, ask], requestOf(read, branchOf(ask, withdrawal(WITHDRAWN.id))))
  ).toEqual([
    skill,
    ask,
    listMessage(renderSessionAnswers([other, ...RETAINED], { now: NOW }).text),
  ]);
});

test("Stop leaves no reference message when the fresh list contains only the withdrawn Send", async () => {
  const read = readingDispatch(
    () => [WITHDRAWN],
    () => NOW
  );
  const messages = await withSessionAnswers(
    [skill, ask],
    requestOf(read, branchOf(ask, withdrawal(WITHDRAWN.id)))
  );
  expect(JSON.stringify(messages) ?? "").not.toContain(WITHDRAWN.text);
  expect(messages).toBeUndefined();
});

test("one session's Stop does not suppress the same Dispatch id in another session", async () => {
  const read = readingDispatch(
    () => [WITHDRAWN, ...RETAINED],
    () => NOW
  );
  await withSessionAnswers([skill, ask], requestOf(read, branchOf(ask, withdrawal(WITHDRAWN.id))));
  expect(await withSessionAnswers([skill, ask], requestOf(read, branchOf(ask)))).toEqual([
    skill,
    ask,
    listMessage(renderSessionAnswers([WITHDRAWN, ...RETAINED], { now: NOW }).text),
  ]);
});

test.each([false, true])(
  "another extension copy's rendered list cannot restore a withdrawn Send (unrelated items: %s)",
  async (hasOtherItems) => {
    const kept = hasOtherItems ? RETAINED : [];
    const items = [WITHDRAWN, ...kept];
    const read = readingDispatch(
      () => items,
      () => NOW
    );
    const messages = await withSessionAnswers(
      [skill, ask, listMessage(renderSessionAnswers(items, { now: NOW }).text)],
      requestOf(read, branchOf(ask, withdrawal(WITHDRAWN.id)))
    );
    expect(JSON.stringify(messages)).not.toContain(WITHDRAWN.text);
    expect(messages).toEqual([
      skill,
      ask,
      ...(hasOtherItems ? [listMessage(renderSessionAnswers(kept, { now: NOW }).text)] : []),
    ]);
  }
);

test("a Stop that empties a historical snapshot appends one current no-item list and never replays its body", async () => {
  const session = {};
  const read = readingDispatch(
    () => [WITHDRAWN],
    () => NOW
  );
  await withSessionAnswers([skill, ask], requestOf(read, branchOf(ask), session));
  const saved: unknown[] = JSON.parse(JSON.stringify(recordedFor(session)));
  const request = requestOf(
    read,
    branchOf(
      ask,
      ...saved.map((data, index) => answersSentEntry(data, `saved-${index}`)),
      withdrawal(WITHDRAWN.id),
      readCall,
      readResult
    )
  );
  const messages = await withSessionAnswers([skill, ask, readCall, readResult], request);
  expect(JSON.stringify(messages)).not.toContain(WITHDRAWN.text);
  expect(messages).toEqual([
    skill,
    ask,
    listMessage(SESSION_ANSWERS_NO_ITEM),
    readCall,
    readResult,
    listMessage(SESSION_ANSWERS_NO_ITEM),
  ]);
  expect(
    await withSessionAnswers([skill, ask, readCall, readResult, grepCall, grepResult], request)
  ).toEqual([...(messages ?? []), grepCall, grepResult]);
  expect(JSON.stringify(saved)).toContain(WITHDRAWN.text);
});

test.each(["fresh", "failed", "off"] as const)(
  "legacy fallback replaces only the unsafe list, preserves a clean list and continues the request (%s)",
  async (mode) => {
    const clean = writtenBefore(5, "clean-legacy-message", "Keep this older unrelated message.");
    const keptText = renderSessionAnswers([clean], { now: NOW }).text;
    const unsafeText = renderSessionAnswers([WITHDRAWN, ...RETAINED], { now: NOW }).text;
    const legacy = [
      {
        after: "user@1",
        blocks: [keptText, SESSION_ANSWERS_REPLACES],
        words: sessionAnswersWords([clean]),
      },
      {
        after: "toolResult@3#call-1",
        blocks: [unsafeText, SESSION_ANSWERS_REPLACES],
        words: sessionAnswersWords([WITHDRAWN, ...RETAINED]),
      },
    ];
    const branch = branchOf(
      ask,
      answersSentEntry(legacy[0], "clean-legacy"),
      readCall,
      readResult,
      answersSentEntry(legacy[1], "unsafe-legacy"),
      withdrawal(WITHDRAWN.id)
    );
    const failure = sessionAnswersFailureLine("no cache in this process");
    const read =
      mode === "fresh"
        ? readingDispatch(
            () => [WITHDRAWN, ...RETAINED],
            () => NOW
          )
        : async () =>
            mode === "off" ? undefined : { text: failure, reason: "no cache in this process" };
    let notices = 0;
    const request = {
      ...requestOf(read, branch),
      legacyOmitted: () => {
        notices += 1;
      },
    };
    const messages = await withSessionAnswers([skill, ask, readCall, readResult], request);
    expect(JSON.stringify(messages)).not.toContain(WITHDRAWN.text);
    expect(messages?.slice(0, 5)).toEqual([
      skill,
      ask,
      listMessage(keptText),
      readCall,
      readResult,
    ]);
    if (mode === "fresh") {
      expect(messages?.slice(5)).toEqual([
        listMessage(renderSessionAnswers(RETAINED, { now: NOW }).text),
        listMessage(renderSessionAnswers(RETAINED, { now: NOW }).text),
      ]);
      expect(notices).toBe(0);
    } else {
      expect(JSON.stringify(messages?.at(-1))).toContain("could not be read");
      expect(notices).toBe(1);
    }
    const next = await withSessionAnswers(
      [skill, ask, readCall, readResult, grepCall, grepResult],
      request
    );
    expect(JSON.stringify(next)).not.toContain(WITHDRAWN.text);
    expect(next).toEqual([...(messages ?? []), grepCall, grepResult]);
    expect(notices).toBe(mode === "fresh" ? 0 : 1);
    expect(JSON.stringify(legacy)).toContain(WITHDRAWN.text);
  }
);

test("a Stop leaves an unaffected capped historical list byte-for-byte and appends the filtered current list", async () => {
  const session = {};
  const queued = { ...WITHDRAWN, text: `Queued text over the cap: ${"q".repeat(9_000)}` };
  const items = [queued, ...RETAINED];
  const read = readingDispatch(
    () => items,
    () => NOW
  );
  const original = renderSessionAnswers(items, { now: NOW }).text;
  expect(original).not.toContain(queued.text);
  await withSessionAnswers([skill, ask], requestOf(read, branchOf(ask), session));
  const saved: unknown[] = JSON.parse(JSON.stringify(recordedFor(session)));
  const messages = await withSessionAnswers(
    [skill, ask, readCall, readResult],
    requestOf(
      read,
      branchOf(
        ask,
        ...saved.map((data, index) => answersSentEntry(data, `capped-${index}`)),
        withdrawal(queued.id),
        readCall,
        readResult
      )
    )
  );
  expect(JSON.stringify(messages)).not.toContain(queued.text);
  expect(messages).toEqual([
    skill,
    ask,
    listMessage(original),
    readCall,
    readResult,
    listMessage(renderSessionAnswers(RETAINED, { now: NOW }).text),
  ]);
});

test.each([false, true])(
  "historical Stop filtering follows shown kind/id identities, not source positions (message shown: %s)",
  async (messageShown) => {
    const retained = writtenBefore(2, WITHDRAWN.id, "Keep this retained answer.", ANSWER);
    const items = messageShown ? [retained, WITHDRAWN] : [WITHDRAWN, retained];
    const options = { now: NOW };
    // Source order alone cannot say what a renderer printed. Keep the explicit render result
    // even when the stored source's first item is not the one that list showed.
    const rendered = renderSessionAnswers([messageShown ? WITHDRAWN : retained], options);
    const saved = {
      after: "user@1",
      blocks: [rendered.text, SESSION_ANSWERS_REPLACES],
      words: sessionAnswersWords(items),
      snapshot: { items, options, shown: rendered.shown },
    };
    const before = JSON.stringify(saved);
    let notices = 0;
    const messages = await withSessionAnswers([skill, ask, readCall, readResult], {
      ...requestOf(
        async () => undefined,
        branchOf(
          ask,
          answersSentEntry(saved, "shown-identities"),
          withdrawal(WITHDRAWN.id),
          readCall,
          readResult
        )
      ),
      legacyOmitted: () => {
        notices += 1;
      },
    });
    const expected = messageShown ? renderSessionAnswers([retained], options).text : rendered.text;
    expect(messages).toEqual([skill, ask, listMessage(expected), readCall, readResult]);
    expect(JSON.stringify(messages)).not.toContain(WITHDRAWN.text);
    expect(JSON.stringify(saved)).toBe(before);
    expect(notices).toBe(0);
  }
);

test("a snapshot-only expired cache rebuilds legacy context without an omission warning", async () => {
  for (const items of [
    [],
    [writtenBefore(73, "expired-unrelated", "This cached message has aged out.")],
  ]) {
    dispatchCount += 1;
    const session = `ses_answers_dispatch_${dispatchCount}`;
    const url = `http://answers-dispatch-${dispatchCount}.test`;
    let now = NOW - 2 * 3_600_000;
    let noRoute = false;
    const { fetchImpl } = fakeDispatchFetch({
      handler: (call) =>
        noRoute
          ? Response.json(
              { code: "NOT_FOUND", error: `no route for GET ${call.url.pathname}` },
              { status: 404 }
            )
          : Response.json({ session_id: session, total: items.length, items }),
    });
    const options = {
      session,
      dispatch: { enabled: true as const, url, credential: bearerCredential("token") },
      env: { DISPATCH_STATE_DIR: stateDir() },
      fetchImpl,
      now: () => now,
      includeSnapshot: true,
    };
    await readSessionAnswers(options);
    now = NOW;
    noRoute = true;
    const cached = await readSessionAnswers(options);
    expect(cached.source).toBe("unavailable");
    expect(cached.text).toBeUndefined();
    expect(cached.words).toBeUndefined();
    const legacy = {
      after: "user@1",
      blocks: [renderSessionAnswers([WITHDRAWN], { now: NOW }).text, SESSION_ANSWERS_REPLACES],
      words: sessionAnswersWords([WITHDRAWN]),
    };
    expect(
      await withSessionAnswers(
        [skill, ask, readCall, readResult],
        requestOf(
          async () => carriedAnswers(cached),
          branchOf(ask, answersSentEntry(legacy, "before-stop"), readCall, readResult)
        )
      )
    ).toEqual([skill, ask, listMessage(legacy.blocks[0]), readCall, readResult]);
    let notices = 0;
    const failures: [string, boolean][] = [];
    const request = {
      ...requestOf(
        async () => carriedAnswers(cached),
        branchOf(
          ask,
          answersSentEntry(legacy, "unsafe-legacy"),
          withdrawal(WITHDRAWN.id),
          readCall,
          readResult
        )
      ),
      legacyOmitted: () => {
        notices += 1;
      },
      readFailed: (reason: string, shown: boolean) => failures.push([reason, shown]),
    };
    const messages = await withSessionAnswers([skill, ask, readCall, readResult], request);
    expect(messages).toEqual([
      skill,
      ask,
      listMessage(SESSION_ANSWERS_NO_ITEM),
      readCall,
      readResult,
      listMessage(SESSION_ANSWERS_NO_ITEM),
    ]);
    expect(notices).toBe(0);
    expect(failures).toEqual([]);
    expect(
      await withSessionAnswers([skill, ask, readCall, readResult, grepCall, grepResult], request)
    ).toEqual([...(messages ?? []), grepCall, grepResult]);
    expect(notices).toBe(0);
    expect(JSON.stringify(legacy)).toContain(WITHDRAWN.text);
  }
});

test.each(["near-cap retained answer", "all expired"] as const)(
  "Stop preserves expired server-tail accounting and the retained near-cap answer (%s)",
  async (mode) => {
    for (const withoutCommand of [false, true]) {
      dispatchCount += 1;
      const session = `ses_answers_dispatch_${dispatchCount}`;
      const url = `http://answers-dispatch-${dispatchCount}.test`;
      const readAt = NOW - 2 * 3_600_000;
      const reason = withoutCommand
        ? "this Dispatch build has no answers route"
        : "Dispatch answered with something that is not an answers list";
      const renderOptions = {
        now: NOW,
        cached: { readAt: new Date(readAt).toISOString(), reason },
        withoutCommand,
      };
      const bare = writtenBefore(3, "near-cap-answer", "a", ANSWER);
      const headerLength = renderSessionAnswers([bare], renderOptions).text?.length ?? 0;
      const answer = {
        ...bare,
        text: "a".repeat(SESSION_ANSWERS_MAX_CHARS - headerLength),
      };
      const kept = mode === "near-cap retained answer" ? [answer] : [];
      const expired = writtenBefore(73, WITHDRAWN.id, WITHDRAWN.text);
      const items = [...kept, expired];
      let now = readAt;
      let failing = false;
      const { fetchImpl } = fakeDispatchFetch({
        handler: (call) =>
          !failing
            ? Response.json({ session_id: session, total: items.length + 1, items })
            : withoutCommand
              ? Response.json(
                  { code: "NOT_FOUND", error: `no route for GET ${call.url.pathname}` },
                  { status: 404 }
                )
              : Response.json({}),
      });
      const options = {
        session,
        dispatch: { enabled: true as const, url, credential: bearerCredential("token") },
        env: { DISPATCH_STATE_DIR: stateDir() },
        fetchImpl,
        now: () => now,
        includeSnapshot: true,
      };
      await readSessionAnswers(options);
      now = NOW;
      failing = true;
      const cached = await readSessionAnswers(options);
      const expected = renderSessionAnswers(kept, renderOptions).text;
      if (mode === "near-cap retained answer") {
        expect(expected?.length).toBe(SESSION_ANSWERS_MAX_CHARS - 1);
        expect(expected).toContain(renderSessionAnswerItem(answer));
        expect(cached.text).toBe(expected);
      }
      const failures: [string, boolean][] = [];
      const messages = await withSessionAnswers([skill, ask], {
        ...requestOf(async () => carriedAnswers(cached), branchOf(ask, withdrawal(WITHDRAWN.id))),
        readFailed: (why, shown) => failures.push([why, shown]),
      });
      expect(messages).toEqual(
        expected !== undefined
          ? [skill, ask, listMessage(expected)]
          : withoutCommand
            ? undefined
            : [
                skill,
                ask,
                {
                  role: "user",
                  content: [{ type: "text", text: sessionAnswersFailureLine(reason) }],
                  timestamp: 0,
                },
              ]
      );
      expect(JSON.stringify(messages) ?? "").not.toContain("older item left out");
      expect(failures).toEqual(mode === "all expired" && withoutCommand ? [] : [[reason, true]]);
    }
  }
);

test.each(["failed", "off"] as const)(
  "an older copy's unsafe list keeps the legacy notice and failure fallback without structured data (%s)",
  async (mode) => {
    dispatchCount += 1;
    const session = `ses_answers_dispatch_${dispatchCount}`;
    const url = `http://answers-dispatch-${dispatchCount}.test`;
    const { fetchImpl, calls } = fakeDispatchFetch({ handler: () => Response.json({}) });
    let reads = 0;
    const read = async () => {
      reads += 1;
      return carriedAnswers(
        await readSessionAnswers({
          session,
          dispatch:
            mode === "off"
              ? { enabled: false, error: null, notice: "Dispatch is off" }
              : { enabled: true, url, credential: bearerCredential("token") },
          env: { DISPATCH_STATE_DIR: stateDir() },
          fetchImpl,
          now: () => NOW,
          includeSnapshot: true,
        })
      );
    };
    let notices = 0;
    const failures: [string, boolean][] = [];
    const request = {
      ...requestOf(read, branchOf(ask, withdrawal(WITHDRAWN.id), readCall, readResult)),
      legacyOmitted: () => {
        notices += 1;
      },
      readFailed: (reason: string, shown: boolean) => failures.push([reason, shown]),
    };
    const older = {
      role: "user",
      content: [
        {
          type: "text",
          text: renderSessionAnswers([WITHDRAWN, ...RETAINED], { now: NOW }).text,
        },
      ],
      timestamp: 0,
    };
    const input = [skill, ask, readCall, readResult, older];
    const reason = "Dispatch answered with something that is not an answers list";
    const failure = sessionAnswersFailureLine(
      mode === "failed"
        ? reason
        : "an older reference list could not be rebuilt after Stop withdrew a message"
    );
    const messages = await withSessionAnswers(input, request);
    expect(messages).toEqual([
      skill,
      ask,
      readCall,
      readResult,
      { role: "user", content: [{ type: "text", text: failure }], timestamp: 0 },
    ]);
    expect(notices).toBe(1);
    expect(reads).toBe(1);
    expect(calls).toHaveLength(mode === "failed" ? 1 : 0);
    expect(failures).toEqual(mode === "failed" ? [[reason, true]] : []);
    expect(await withSessionAnswers(input, request)).toBeUndefined();
    expect(await withSessionAnswers(messages ?? [], request)).toBeUndefined();
    expect(reads).toBe(1);
    const next = await withSessionAnswers(
      [skill, ask, readCall, readResult, grepCall, grepResult, older],
      request
    );
    expect(next).toEqual([...(messages ?? []), grepCall, grepResult]);
    expect(notices).toBe(1);
    expect(reads).toBe(2);
    expect(calls).toHaveLength(mode === "failed" ? 2 : 0);
    expect(failures).toEqual(mode === "failed" ? [[reason, true]] : []);
  }
);
