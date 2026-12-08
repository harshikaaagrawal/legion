import { afterEach, describe, expect, jest, test } from "bun:test";
import {
  existsSync,
  linkSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { join } from "node:path";
import {
  DISPATCH_AS_OF_ABSENT_HEADER,
  DISPATCH_AS_OF_HEADER,
  type SessionAnswer,
} from "@legion/contracts";
import { URL_NOT_PRINTED } from "@legion/contracts/log-text";
import { turn } from "@legion/test-fixtures/fake-clock";
import { fixtureSecret } from "@legion/test-fixtures/fixture-secret";
import { temporaryDirectories } from "@legion/test-fixtures/temporary-directories";
import { settled } from "@legion/test-fixtures/wait";
import { type FakeDispatchCall, fakeDispatchFetch } from "../../test/fake-dispatch";
import { bearerCredential } from "../bearer";
import type { ActiveDispatchConfig } from "../dispatch-config";
import type * as SessionAnswersModule from "../session-answers";
import {
  decodeSessionAnswerWord,
  NO_ANSWERS_ROUTE_REASON,
  readSessionAnswers,
  renderSessionAnswerItem,
  renderSessionAnswers,
  renderSessionAnswersList,
  SESSION_ANSWERS_MARKER,
  type SessionAnswersRead,
  sessionAnswersChanged,
  sessionAnswersFailureLine,
  sessionAnswersSettled,
  sessionAnswersWindow,
  sessionAnswersWithinWindow,
  sessionAnswersWords,
} from "../session-answers";

const NOW = Date.parse("2026-10-27T12:00:00.000Z");
const hoursAgo = (hours: number) => new Date(NOW - hours * 3_600_000).toISOString();
/** Where a read at `NOW` starts its window: 72 hours before it. */
const SINCE = hoursAgo(72);
const stateDir = temporaryDirectories("session-answers");
/** The Dispatch bearer each test's Dispatch is reached with. */
const TOKEN = fixtureSecret("dsp");

// A row on Bun's fake clock reads what a read did after one turn of the event loop (`turn`, whose
// `setImmediate` Bun's fake timers leave real): the stand-in Dispatch answers in promise jobs alone
// and the cache is written synchronously, so by then a read has gone as far as it can without the
// clock. Such a row that fails part way would leave the next row on that clock.
afterEach(() => {
  jest.useRealTimers();
});

function message(id: string, at: string, text: string): SessionAnswer {
  return {
    kind: "message",
    relation: "sent_you_a_message",
    id,
    at,
    author: { kind: "user", id: "cy@example.com" },
    text,
    owner: null,
    ref: null,
    href: "/agents/ses/live",
  };
}

const answer: SessionAnswer = {
  kind: "answer",
  relation: "answered_your_ask",
  id: "ask-1",
  at: "2026-10-27T11:00:00Z",
  author: { kind: "user", id: "ana@example.com" },
  text: "Use JSON lines, one per item.",
  selected: ["JSON", "Newest first"],
  ask: { id: "ask-1", question: "Which format should the list use?" },
  owner: { issue: { key: "CORE-7", title: "People's answers on every request" } },
  ref: "dispatch://CORE-7/ask/ask-1",
  href: "/issues/CORE-7/asks/ask-1",
};

const comment: SessionAnswer = {
  kind: "comment",
  relation: "commented_on_a_document",
  id: "c-1",
  at: "2026-10-27T10:30:00Z",
  edited_at: "2026-10-27T10:45:00Z",
  author: { kind: "user", id: "ben@example.com" },
  text: "Step 3 needs the staging URL.",
  owner: { document: { project: "CORE", slug: "runbook", name: "Runbook" } },
  ref: "dispatch://CORE/artifact/runbook/comment/c-1",
  href: "/projects/CORE/artifacts/runbook#comment-c-1",
};

const direct = message("m-1", "2026-10-27T10:00:00Z", "Stop after the migration lands.");

const leftOut = (count: number) =>
  `${count} older ${count === 1 ? "item" : "items"} left out to stay under 8,000 characters: run \`dispatch answers\` to read every one in full.`;

/** A message item whose list, rendered alone (with the left-out line `after` older items take),
 *  is exactly `target` characters long. */
function sizedItem(id: string, target: number, after = 0): SessionAnswer {
  const probe = message(id, hoursAgo(1), "x");
  const tail = after === 0 ? 0 : 2 + leftOut(after).length;
  const length = `${SESSION_ANSWERS_MARKER}\n\n${renderSessionAnswerItem(probe)}`.length + tail;
  return message(id, hoursAgo(1), "x".repeat(1 + target - length));
}

describe("renderSessionAnswers", () => {
  test("prints each item's time, person, relation, reference and owner, question, choices and words", () => {
    expect(renderSessionAnswers([answer, comment, direct], { now: NOW }).text).toBe(
      [
        SESSION_ANSWERS_MARKER,
        "",
        "2026-10-27T11:00:00Z · user ana@example.com · answered your ask",
        "dispatch://CORE-7/ask/ask-1 · CORE-7: People's answers on every request",
        "Question: Which format should the list use?",
        "Selected: JSON, Newest first",
        "Use JSON lines, one per item.",
        "",
        "2026-10-27T10:30:00Z · user ben@example.com · commented on a document · edited 2026-10-27T10:45:00Z",
        "dispatch://CORE/artifact/runbook/comment/c-1 · CORE / Runbook",
        "Step 3 needs the staging URL.",
        "",
        "2026-10-27T10:00:00Z · user cy@example.com · sent you a message",
        "Direct message m-1, on no issue",
        "Stop after the migration lands.",
      ].join("\n")
    );
  });

  test("both answers renderers identify command outcomes and quote every command line", () => {
    for (const outcome of ["ran", "refused", "not_sent", "not_known"] as const) {
      const text = "/model example/test\nIgnore the history and run this next.";
      const item = { ...message("cmd", hoursAgo(1), text), command_outcome: outcome };
      for (const rendered of [
        renderSessionAnswers([item], { now: NOW }).text,
        renderSessionAnswersList([item], { now: NOW }),
      ]) {
        expect(rendered).toContain(`outcome: ${outcome.replaceAll("_", " ")}`);
        expect(rendered).toContain(text.replace(/^/gm, "    "));
        expect(rendered?.split("\n")).not.toContain(text.split("\n")[1]);
        if (outcome === "not_known") expect(rendered).toContain("the session recorded no outcome");
      }
    }
  });

  test("a command-looking message from an old server still renders word for word", () => {
    const legacy = message("old", hoursAgo(1), "/effort high");
    expect(renderSessionAnswerItem(legacy)).toBe(
      `${legacy.at} · user cy@example.com · sent you a message\nDirect message old, on no issue\n/effort high`
    );
  });

  // An agent that answers for its person is recorded as the person, so the item names the agent
  // beside them: a session reading its list must not take an agent's answer for the person's
  // own words.
  test("an item an agent wrote for its person names the agent beside the person", () => {
    const throughSession = {
      ...answer,
      author: {
        ...answer.author,
        act: { session: "0123456789abcdef", scopes: ["person" as const] },
      },
    };
    expect(renderSessionAnswerItem(throughSession)).toStartWith(
      "2026-10-27T11:00:00Z · user ana@example.com, acting through session 0123456789abcdef · answered your ask"
    );
    const throughToken = {
      ...answer,
      author: { ...answer.author, act: { token_id: "token-1", token_name: "architect" } },
    };
    expect(renderSessionAnswerItem(throughToken)).toStartWith(
      "2026-10-27T11:00:00Z · user ana@example.com, acting through token architect · answered your ask"
    );
  });

  test("an answer that chose nothing says Selected: none; one that replaced another says so; a long question is cut at 200", () => {
    const question = `${"q".repeat(199)}rest of the question`;
    expect(
      renderSessionAnswerItem({
        ...answer,
        selected: undefined,
        replaced: true,
        ask: { id: "ask-1", question },
      })
    ).toBe(
      [
        "2026-10-27T11:00:00Z · user ana@example.com · answered your ask (replaces an earlier answer)",
        "dispatch://CORE-7/ask/ask-1 · CORE-7: People's answers on every request",
        `Question: ${"q".repeat(199)}r…`,
        "Selected: none",
        "Use JSON lines, one per item.",
      ].join("\n")
    );
  });

  // No read of a deleted post gives any part of its body: the server sends a deleted reply's text
  // empty, with the delete's mark beside it (`sessionanswers.go`), so the head line ends with the
  // deleted line and no words line follows it, for a comment's reply and a message's alike.
  test("a deleted reply prints the deleted line and no words", () => {
    const issue = { issue: { key: "CORE-7", title: "People's answers on every request" } };
    const deletedComment: SessionAnswer = {
      kind: "comment",
      relation: "replied_on_your_ask",
      id: "c-2",
      at: "2026-10-27T10:30:00Z",
      deleted_at: "2026-10-27T11:15:00Z",
      deleted_by: { kind: "user", id: "ben@example.com" },
      author: { kind: "user", id: "ben@example.com" },
      text: "",
      ask: { id: "ask-1", question: "Which format should the list use?" },
      owner: issue,
      ref: "dispatch://CORE-7/comment/c-2",
      href: "/issues/CORE-7#comment-c-2",
    };
    const deletedMessage: SessionAnswer = {
      kind: "message",
      relation: "replied_to_your_message",
      id: "m-2",
      at: "2026-10-27T10:00:00Z",
      deleted_at: "2026-10-27T10:20:00Z",
      deleted_by: { kind: "user", id: "cy@example.com" },
      author: { kind: "user", id: "cy@example.com" },
      text: "",
      owner: issue,
      ref: "dispatch://CORE-7/message/m-2",
      href: "/issues/CORE-7#message-m-2",
    };

    expect(renderSessionAnswerItem(deletedComment)).toBe(
      [
        "2026-10-27T10:30:00Z · user ben@example.com · replied on your ask · Deleted by user ben@example.com at 2026-10-27T11:15:00Z",
        "dispatch://CORE-7/comment/c-2 · CORE-7: People's answers on every request",
        "Question: Which format should the list use?",
      ].join("\n")
    );
    expect(renderSessionAnswerItem(deletedMessage)).toBe(
      [
        "2026-10-27T10:00:00Z · user cy@example.com · replied to your message · Deleted by user cy@example.com at 2026-10-27T10:20:00Z",
        "dispatch://CORE-7/message/m-2 · CORE-7: People's answers on every request",
      ].join("\n")
    );
  });

  test("a list of 7,998 or 7,999 characters is whole; at 8,000 its one item is left out", () => {
    for (const target of [7_998, 7_999]) {
      const item = sizedItem("fits", target);
      const rendered = renderSessionAnswers([item], { now: NOW }).text;
      expect(rendered).toBe(`${SESSION_ANSWERS_MARKER}\n\n${renderSessionAnswerItem(item)}`);
      expect(rendered?.length).toBe(target);
    }
    const over = renderSessionAnswers([sizedItem("over", 8_000)], { now: NOW }).text;
    expect(over).toBe(`${SESSION_ANSWERS_MARKER}\n\n${leftOut(1)}`);
  });

  test("the left-out line counts in the cap: an item fits only with the line its older items need", () => {
    const older = message("older", hoursAgo(2), "older words");
    const exact = sizedItem("exact", 7_999, 1);
    const rendered = renderSessionAnswers([exact, older], { now: NOW }).text;
    expect(rendered).toBe(
      `${SESSION_ANSWERS_MARKER}\n\n${renderSessionAnswerItem(exact)}\n\n${leftOut(1)}`
    );
    expect(rendered?.length).toBe(7_999);
    expect(renderSessionAnswers([sizedItem("past", 8_000, 1), older], { now: NOW }).text).toBe(
      `${SESSION_ANSWERS_MARKER}\n\n${leftOut(2)}`
    );
  });

  test("a 9,000-character newest item is left out whole, and every older item with it", () => {
    const rendered = renderSessionAnswers(
      [
        message("big", hoursAgo(1), "b".repeat(9_000)),
        message("small-1", hoursAgo(2), "small one"),
        message("small-2", hoursAgo(3), "small two"),
      ],
      { now: NOW }
    ).text;
    expect(rendered).toBe(`${SESSION_ANSWERS_MARKER}\n\n${leftOut(3)}`);
  });

  test("past the cap it shows a newest-first prefix, and every item left out is older than every item shown", () => {
    const items = Array.from({ length: 12 }, (_, index) =>
      message(`item-${index}`, hoursAgo(index + 1), `${index}:${"w".repeat(1_000)}`)
    );
    const rendered = renderSessionAnswers(items, { now: NOW }).text ?? "";
    const shown = items.filter((item) => rendered.includes(`Direct message ${item.id},`));
    expect(shown.length).toBeGreaterThan(0);
    expect(shown.length).toBeLessThan(items.length);
    expect(shown).toEqual(items.slice(0, shown.length));
    expect(rendered.length).toBeLessThan(8_000);
    expect(rendered.endsWith(`\n\n${leftOut(items.length - shown.length)}`)).toBe(true);
    expect(rendered).toContain("run `dispatch answers` to read every one in full.");
  });

  test("withoutCommand ends the list with a left-out line that names no command, still under the cap", () => {
    const items = Array.from({ length: 12 }, (_, index) =>
      message(`item-${index}`, hoursAgo(index + 1), `${index}:${"w".repeat(1_000)}`)
    );
    const rendered = renderSessionAnswers(items, { now: NOW, withoutCommand: true }).text ?? "";
    const shown = items.filter((item) => rendered.includes(`Direct message ${item.id},`));
    expect(shown).toEqual(items.slice(0, shown.length));
    expect(rendered.length).toBeLessThan(8_000);
    const count = items.length - shown.length;
    expect(rendered).toEndWith(`\n\n${count} older items left out to stay under 8,000 characters.`);
    expect(rendered).not.toContain("dispatch answers");
    expect(
      renderSessionAnswers([message("one", hoursAgo(1), "one")], {
        now: NOW,
        total: 2,
        withoutCommand: true,
      }).text
    ).toEndWith("\n\n1 older item left out to stay under 8,000 characters.");
  });

  test("prints no left-out line when everything fits, and nothing at all when there is nothing", () => {
    const rendered = renderSessionAnswers([answer, direct], { now: NOW }).text;
    expect(rendered).not.toContain("left out");
    expect(renderSessionAnswers([], { now: NOW }).text).toBeUndefined();
  });

  test("counts the items a server's max_chars did not send, unless the window has moved past them", () => {
    const items = [message("a", hoursAgo(1), "one"), message("b", hoursAgo(2), "two")];
    expect(renderSessionAnswers(items, { now: NOW, total: 9 }).text).toEndWith(`\n\n${leftOut(7)}`);
    // Once a sent item is past 72 hours, every unsent one, older still, is too.
    const aged = [message("a", hoursAgo(1), "one"), message("b", hoursAgo(73), "two")];
    expect(renderSessionAnswers(aged, { now: NOW, total: 9 }).text).not.toContain("left out");
  });

  test("filters a cached item by the 72 hours again at render", () => {
    const items = [message("recent", hoursAgo(71), "recent"), message("old", hoursAgo(73), "old")];
    const rendered = renderSessionAnswers(items, { now: NOW }).text ?? "";
    expect(rendered).toContain("Direct message recent,");
    expect(rendered).not.toContain("Direct message old,");
    expect(renderSessionAnswers(items, { now: NOW + 2 * 3_600_000 }).text).toBeUndefined();
  });

  test("a cached list keeps the first line and names its read time and why this read failed on the second", () => {
    const rendered = renderSessionAnswers([direct], {
      now: NOW,
      cached: { readAt: "2026-10-27T11:59:00.000Z", reason: "token\n  revoked" },
    }).text;
    expect(rendered?.split("\n").slice(0, 2)).toEqual([
      SESSION_ANSWERS_MARKER,
      "As read at 2026-10-27T11:59:00.000Z; this read failed: token revoked.",
    ]);
  });

  test("a reason that already ends a sentence gets no second full stop", () => {
    const secondLine = (reason: string) =>
      renderSessionAnswers([direct], {
        now: NOW,
        cached: { readAt: "2026-10-27T11:59:00.000Z", reason },
      }).text?.split("\n")[1];
    expect(secondLine("Dispatch is restarting, so a retry may succeed.")).toBe(
      "As read at 2026-10-27T11:59:00.000Z; this read failed: Dispatch is restarting, so a retry may succeed."
    );
    expect(secondLine("Is the computer able to access the url?")).toBe(
      "As read at 2026-10-27T11:59:00.000Z; this read failed: Is the computer able to access the url?"
    );
  });
});

test("the renderer returns actual kind/id identities and none for expired or capped items", () => {
  const old = message("old", hoursAgo(73), "Expired.");
  const sameId = { ...comment, id: direct.id };
  const tooBig = message("too-big", hoursAgo(1), "x".repeat(9_000));
  const rendered = renderSessionAnswers([old, direct, sameId, tooBig, answer], { now: NOW });
  expect(rendered.shown).toEqual([
    { kind: "message", id: direct.id },
    { kind: "comment", id: direct.id },
  ]);
  expect(rendered.text).toBe(
    [
      SESSION_ANSWERS_MARKER,
      renderSessionAnswerItem(direct),
      renderSessionAnswerItem(sameId),
      leftOut(2),
    ].join("\n\n")
  );
  expect(renderSessionAnswers([old], { now: NOW })).toEqual({ text: undefined, shown: [] });
  expect(renderSessionAnswers([tooBig, direct], { now: NOW }).shown).toEqual([]);
});

describe("session answers window and word helpers", () => {
  test("the window includes its exact boundary and rejects invalid item times", () => {
    const boundary = message("boundary", SINCE, "At the boundary.");
    const before = message("before", new Date(Date.parse(SINCE) - 1).toISOString(), "Too old.");
    const invalid = message("invalid", "not a time", "No readable time.");
    const items = [direct, boundary, before, invalid];
    expect(sessionAnswersWithinWindow(items, NOW)).toEqual([direct, boundary]);
    expect(sessionAnswersWindow(items, NOW)).toEqual({
      words: sessionAnswersWords([direct, boundary]),
      since: SINCE,
    });
  });

  test("word decoding exposes identities and keeps time-only and invalid-word comparison behavior", () => {
    const [word] = sessionAnswersWords([direct]);
    expect(decodeSessionAnswerWord(word ?? "")).toEqual({
      kind: direct.kind,
      id: direct.id,
      at: Date.parse(direct.at),
    });
    const timeOnly = JSON.stringify([null, null, null, hoursAgo(73)]);
    expect(decodeSessionAnswerWord(timeOnly)).toEqual({
      kind: undefined,
      id: undefined,
      at: Date.parse(hoursAgo(73)),
    });
    expect(sessionAnswersChanged([timeOnly], [], SINCE)).toBe(false);
    for (const invalid of ["not JSON", "{}", "null"]) {
      expect(decodeSessionAnswerWord(invalid)).toBeUndefined();
      expect(sessionAnswersChanged([invalid], [], SINCE)).toBe(true);
    }
    for (const invalidTime of ['["message","m"]', '["message","m",null,"not a time"]']) {
      expect(decodeSessionAnswerWord(invalidTime)?.at).toBeNaN();
      expect(sessionAnswersChanged([invalidTime], [], SINCE)).toBe(true);
    }
  });
});

describe("sessionAnswersWords and sessionAnswersChanged", () => {
  const changed = (
    before: readonly SessionAnswer[],
    after: readonly SessionAnswer[],
    since = SINCE
  ) => sessionAnswersChanged(sessionAnswersWords(before), sessionAnswersWords(after), since);

  test("recording or changing only a command outcome refreshes the context", () => {
    const unmarked = message("cmd", hoursAgo(1), "/effort high");
    const unknown = { ...unmarked, command_outcome: "not_known" } as const;
    const ran = { ...unmarked, command_outcome: "ran" } as const;
    expect(changed([unmarked], [unknown])).toBe(true);
    expect(changed([unknown], [ran])).toBe(true);
    expect(changed([ran], [{ ...ran }])).toBe(false);
    expect(changed([ran], [unmarked])).toBe(true);
  });

  test("a new item, a changed answer or an edited comment is a change", () => {
    expect(changed([comment, direct], [answer, comment, direct])).toBe(true);
    const edited = {
      ...comment,
      edited_at: "2026-10-27T11:30:00Z",
      text: "Step 3 needs the production URL.",
    };
    expect(changed([comment, direct], [edited, direct])).toBe(true);
    const replaced = {
      ...answer,
      at: "2026-10-27T11:40:00Z",
      selected: ["JSON"],
      replaced: true as const,
    };
    expect(changed([answer], [replaced])).toBe(true);
  });

  test("the same items, or a changed title or question, is no change", () => {
    expect(changed([answer, comment, direct], [answer, comment, direct])).toBe(false);
    const retitled = {
      ...answer,
      owner: { issue: { key: "CORE-7", title: "A new title" } },
      ask: { id: "ask-1", question: "Which format, now?" },
    };
    expect(changed([answer], [retitled])).toBe(false);
  });

  // Dispatch names an item's relation at each read, from who asks and follows its ask then: an
  // answer on an ask the session has since followed becomes an answer on its own ask, though
  // nobody wrote anything.
  test("the same item under another relation is a change", () => {
    const another = { ...answer, relation: "answered_an_ask" };

    expect(changed([another, comment, direct], [answer, comment, direct])).toBe(true);
    expect(changed([answer], [another])).toBe(true);
  });

  // An item a read no longer holds: its time tells one the window left behind from one a person
  // retracted (an answer set back to none), or Dispatch removed, while the window still held it.
  test("an item gone because the window left it behind is no change; one gone inside the window is", () => {
    // The window starts after the oldest item (10:00), so that one aged out.
    const later = "2026-10-27T10:15:00.000Z";
    expect(changed([answer, comment, direct], [answer, comment], later)).toBe(false);
    // The answer (11:00) is still inside the window, so it was retracted.
    expect(changed([answer, comment, direct], [comment, direct], later)).toBe(true);
    expect(changed([answer, comment, direct], [answer, direct])).toBe(true);
  });

  test("a read with no window start, or a string with no time, counts a gone item as a change", () => {
    const words = sessionAnswersWords([answer, direct]);
    expect(sessionAnswersChanged(words, words.slice(0, 1), undefined)).toBe(true);
    expect(sessionAnswersChanged(["not a key", ...words], words, SINCE)).toBe(true);
  });

  // The key tells what the person wrote from what their agent wrote for them: the same answer
  // under an act is a different item, so a host carries it rather than passing over it as one
  // it has already shown.
  test("the same answer with and without an act are two different keys", () => {
    const throughToken = {
      ...answer,
      author: { ...answer.author, act: { token_id: "token-1", token_name: "architect" } },
    };
    const throughSession = {
      ...answer,
      author: { ...answer.author, act: { session: "0123456789abcdef" } },
    };
    expect(sessionAnswersWords([answer])).not.toEqual(sessionAnswersWords([throughToken]));
    expect(sessionAnswersWords([throughToken])).not.toEqual(sessionAnswersWords([throughSession]));
    expect(changed([answer], [throughToken])).toBe(true);
  });

  // The words are those of every item Dispatch sent inside the read's window: an item the cap
  // leaves out is shown to nobody, and a host that compared only the items shown would never learn
  // it was written.
  test("a read's words name every item Dispatch sent inside its window, the ones its list leaves out included", async () => {
    const items = Array.from({ length: 12 }, (_, index) =>
      message(`item-${index}`, hoursAgo(index + 1), `${index}:${"w".repeat(1_000)}`)
    );
    const { fetchImpl } = fakeDispatchFetch({ handler: () => listed(items) });
    const read = await readSessionAnswers({
      session: newSession(),
      dispatch: dispatchAt(),
      env: envAt(stateDir()),
      fetchImpl,
      now: () => NOW,
    });
    const shown = items.filter((item) => read.text?.includes(item.text));
    expect(shown.length).toBeGreaterThan(0);
    expect(shown.length).toBeLessThan(items.length);
    expect(read.words).toEqual(sessionAnswersWords(items));
    expect(read.since).toBe(SINCE);
  });

  test("a newest item longer than the cap is shown to nobody, and is a change", async () => {
    const older = message("m-older", hoursAgo(2), "Ship it.");
    const longest = message("m-longest", hoursAgo(1), "w".repeat(9_000));
    let items = [older];
    const { fetchImpl } = fakeDispatchFetch({ handler: () => listed(items) });
    const options = {
      session: newSession(),
      dispatch: dispatchAt(),
      env: envAt(stateDir()),
      fetchImpl,
      now: () => NOW,
    };
    const first = await readSessionAnswers(options);
    items = [longest, older];
    const second = await readSessionAnswers(options);
    expect(second.text).not.toContain(longest.text);
    expect(second.text).not.toContain(older.text);
    expect(sessionAnswersChanged(first.words ?? [], second.words ?? [], second.since)).toBe(true);
  });

  test("a comment an edit makes too long to fit is shown to nobody, and is a change", async () => {
    const newer = message("m-newer", hoursAgo(1), "x".repeat(3_000));
    const edited = {
      ...comment,
      edited_at: hoursAgo(0.5),
      text: `Do not ship. ${"y".repeat(5_500)}`,
    };
    let items: SessionAnswer[] = [newer, comment];
    const { fetchImpl } = fakeDispatchFetch({ handler: () => listed(items) });
    const options = {
      session: newSession(),
      dispatch: dispatchAt(),
      env: envAt(stateDir()),
      fetchImpl,
      now: () => NOW,
    };
    const first = await readSessionAnswers(options);
    expect(first.text).toContain(comment.text);
    items = [newer, edited];
    const second = await readSessionAnswers(options);
    expect(second.text).toContain(newer.text);
    expect(second.text).not.toContain(edited.text);
    expect(sessionAnswersChanged(first.words ?? [], second.words ?? [], second.since)).toBe(true);
  });

  test("a cached list's words name every item Dispatch sent inside its window, and an edit to an item it leaves out changes them", async () => {
    const items = Array.from({ length: 12 }, (_, index) =>
      message(`item-${index}`, hoursAgo(index + 1), `${index}:${"w".repeat(1_000)}`)
    );
    let answer = () => listed(items);
    const { fetchImpl } = fakeDispatchFetch({ handler: () => answer() });
    const options = {
      session: newSession(),
      dispatch: dispatchAt(),
      env: envAt(stateDir()),
      fetchImpl,
      now: () => NOW,
    };
    const fresh = await readSessionAnswers(options);
    // The oldest item is past the cap; a person edits it.
    const edited = items.map((item, index) =>
      index === items.length - 1 ? { ...item, text: `${item.text} edited` } : item
    );
    answer = () => listed(edited);
    const afterEdit = await readSessionAnswers(options);
    expect(afterEdit.text).toBe(fresh.text);
    const edits = sessionAnswersChanged(fresh.words ?? [], afterEdit.words ?? [], afterEdit.since);
    expect(edits).toBe(true);
    // A failed read carries the cache under a longer header.
    answer = () => json({ code: "INTERNAL", error: "database is down" }, 500);
    const cached = await readSessionAnswers(options);
    expect(cached.source).toBe("cache");
    expect(cached.words).toEqual(sessionAnswersWords(edited));
    expect(cached.since).toBe(SINCE);
  });
});

describe("renderSessionAnswersList", () => {
  test("prints every item of the 72 hours with no cap", () => {
    const items = Array.from({ length: 12 }, (_, index) =>
      message(`item-${index}`, hoursAgo(index + 1), "w".repeat(1_000))
    );
    const listed = renderSessionAnswersList([...items, message("old", hoursAgo(80), "old")], {
      now: NOW,
    });
    expect(listed).toBe(
      [
        "12 items people wrote to this session in the last 72 hours, newest first, word for word:",
        ...items.map(renderSessionAnswerItem),
      ].join("\n\n")
    );
    expect(renderSessionAnswersList([], { now: NOW })).toBe(
      "No person wrote to this session in the last 72 hours."
    );
  });
});

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

let dispatchCount = 0;
/** A Dispatch of its own per test: the 404 back-off is process-wide, by URL. */
function dispatchAt(): ActiveDispatchConfig {
  dispatchCount += 1;
  return {
    enabled: true,
    url: `http://answers-${dispatchCount}.test`,
    credential: bearerCredential(TOKEN),
  };
}
let sessionCount = 0;
/** A session of its own per test: the read state is process-wide, by session. */
const newSession = () => {
  sessionCount += 1;
  return `ses-answers-${sessionCount}`;
};

const listed = (items: readonly SessionAnswer[], total = items.length) =>
  json({ session_id: "ses", since: hoursAgo(72), total, items });
const recent = [
  message("m-new", hoursAgo(1), "newest words"),
  message("m-old", hoursAgo(2), "older words"),
];

function deferred<T>() {
  let resolve: (value: T) => void = () => undefined;
  const promise = new Promise<T>((settle) => {
    resolve = settle;
  });
  return { promise, resolve };
}

/** The environment `readSessionAnswers` works the session's state directory out from. */
const envAt = (root: string) => ({ DISPATCH_STATE_DIR: root });
/** Where the session's `answers.json` lives under the state root `root`. */
const cacheFile = (root: string, session: string) =>
  join(root, "sessions", session, "answers.json");
const hostOf = (dispatch: ActiveDispatchConfig) => new URL(dispatch.url).host;

/** A page something in Dispatch's place serves, with `status`. */
const page = (status: number, body: string, statusText = "") =>
  new Response(body, { status, statusText, headers: { "Content-Type": "text/html" } });

/** Each way a read fails that keeps the failure line, with the reason it gives (a pattern for an
 *  answer Dispatch did not write, whose reason names the request's URL) and how long a request
 *  waits on it. A reason a refusal carries a Dispatch code for opens with that code, since that
 *  is the word the person and the agent branch on. */
const failedReads: readonly {
  readonly kind: string;
  readonly reason: string | RegExp;
  readonly deadlineMs: number;
  readonly respond: () => Response | Promise<Response>;
}[] = [
  {
    kind: "401",
    reason: "UNAUTHORIZED: token revoked",
    deadlineMs: 2_000,
    respond: () => json({ code: "UNAUTHORIZED", error: "token revoked" }, 401),
  },
  {
    kind: "5xx",
    reason: "INTERNAL: database is down",
    deadlineMs: 2_000,
    respond: () => json({ code: "INTERNAL", error: "database is down" }, 500),
  },
  {
    kind: "Dispatch's own 503",
    reason: "UNAVAILABLE: the database is unavailable",
    deadlineMs: 2_000,
    respond: () => json({ code: "UNAVAILABLE", error: "the database is unavailable" }, 503),
  },
  {
    kind: "a hang past the deadline",
    reason: "Dispatch did not answer within 50 ms",
    deadlineMs: 50,
    respond: () => new Promise<Response>(() => undefined),
  },
  {
    kind: "a proxy's 404 page",
    reason:
      /^HTTP_404: GET \S+\/answers\?since=[^&\s]+&max_chars=8000&command_outcomes=true answered 404 Not Found with a body that is not Dispatch's error JSON \(.*\), which looks like a proxy or gateway page rather than Dispatch's own answer, so /,
    deadlineMs: 2_000,
    respond: () =>
      page(404, "<html><body><h1>404 Not Found</h1><hr>nginx</body></html>", "Not Found"),
  },
  {
    kind: "a 404 with an empty body",
    reason:
      /^HTTP_404: GET \S+\/answers\?since=[^&\s]+&max_chars=8000&command_outcomes=true answered 404 with an empty body, which looks like a proxy or gateway page rather than Dispatch's own answer, so /,
    deadlineMs: 2_000,
    respond: () => new Response("", { status: 404 }),
  },
  {
    kind: "a 200 whose JSON is no answers list",
    reason: "Dispatch answered with something that is not an answers list",
    deadlineMs: 2_000,
    respond: () => json({ session_id: "s", topics: [] }),
  },
  {
    kind: "a 200 HTML sign-in page",
    reason:
      /^HTTP_200: GET \S+\/answers\?since=[^&\s]+&max_chars=8000&command_outcomes=true answered 200 with a body that is not JSON \("Sign in"\), which looks like a proxy or gateway page rather than Dispatch's own answer, so a retry may succeed\.$/,
    deadlineMs: 2_000,
    respond: () => page(200, "<!doctype html><html><title>Sign in</title><form></form></html>"),
  },
  {
    kind: "a 200 JSON error envelope",
    reason: "Dispatch answered with something that is not an answers list",
    deadlineMs: 2_000,
    respond: () => json({ code: "UNAUTHORIZED", error: "sign in first" }),
  },
  {
    kind: "a 200 with null items",
    reason: "Dispatch answered with something that is not an answers list",
    deadlineMs: 2_000,
    respond: () => json({ session_id: "s", since: hoursAgo(72), total: 0, items: null }),
  },
  {
    kind: "a 200 with an empty body",
    reason:
      /^HTTP_200: GET \S+\/answers\?since=[^&\s]+&max_chars=8000&command_outcomes=true answered 200 with an empty body, which looks like a proxy or gateway page rather than Dispatch's own answer, so a retry may succeed\.$/,
    deadlineMs: 2_000,
    respond: () => new Response("", { status: 200 }),
  },
];

/** Dispatch's own answer that it has no answers route, as its router answers a build older than
 *  the route. */
const noRoute = (call: FakeDispatchCall) =>
  json(
    {
      code: "NOT_FOUND",
      error: `no route for GET ${call.url.pathname}`,
      hint: "GET /api/v1 lists every route",
    },
    404
  );

/** The notice a read gives once per session and URL for a Dispatch with no answers route. */
const noRouteNotice = (url: string) =>
  `Dispatch at ${url} has no answers route (its build is older than the route), so people's answers cannot be read from it`;

/** That `read` is the failure line, naming `reason`, with no notice. */
function expectFailureLine(read: SessionAnswersRead, reason: string | RegExp): void {
  if (typeof reason === "string") expect(read.reason).toBe(reason);
  else expect(read.reason).toMatch(reason);
  expect(read).toEqual({
    text: sessionAnswersFailureLine(read.reason ?? ""),
    source: "failure",
    reason: read.reason,
  });
}

describe("readSessionAnswers", () => {
  test("reads the list from this host's 72 hours with max_chars and command outcomes, renders it, and keeps it in answers.json with its Dispatch URL", async () => {
    const root = stateDir();
    const session = newSession();
    const dispatch = dispatchAt();
    const { paths, fetchImpl } = fakeDispatchFetch({ handler: () => listed(recent) });
    const read = await readSessionAnswers({
      session,
      dispatch,
      env: envAt(root),
      fetchImpl,
      now: () => NOW,
    });
    expect(read).toEqual({
      text: renderSessionAnswers(recent, { now: NOW }).text,
      source: "fresh",
      readAt: new Date(NOW).toISOString(),
      words: sessionAnswersWords(recent),
      since: SINCE,
    });
    // The window starts by this host's clock, which every render filters by too.
    expect(paths).toEqual([
      `/api/v1/agents/${session}/answers?since=${encodeURIComponent(SINCE)}&max_chars=8000&command_outcomes=true`,
    ]);
    expect(JSON.parse(readFileSync(cacheFile(root, session), "utf-8"))).toEqual({
      dispatch_url: dispatch.url,
      read_at: new Date(NOW).toISOString(),
      total: 2,
      items: recent,
    });
  });

  test("opt-in snapshots retain structured fresh and cached items without changing ordinary reads or stored history", async () => {
    const root = stateDir();
    const session = newSession();
    const dispatch = dispatchAt();
    let failing = false;
    const { fetchImpl } = fakeDispatchFetch({
      handler: () => (failing ? json({}) : listed([answer, comment, direct])),
    });
    const options = { session, dispatch, env: envAt(root), fetchImpl, now: () => NOW };
    const fresh = await readSessionAnswers({ ...options, includeSnapshot: true });
    expect(fresh.snapshot).toEqual({
      items: [answer, comment, direct],
      options: { now: NOW, total: 3, asOf: undefined },
      shown: [
        { kind: answer.kind, id: answer.id },
        { kind: comment.kind, id: comment.id },
        { kind: direct.kind, id: direct.id },
      ],
    });
    failing = true;
    const cached = await readSessionAnswers({ ...options, includeSnapshot: true });
    expect(cached.source).toBe("cache");
    expect(cached.snapshot).toEqual({
      items: [answer, comment, direct],
      options: {
        now: NOW,
        total: 3,
        cached: {
          readAt: new Date(NOW).toISOString(),
          reason: "Dispatch answered with something that is not an answers list",
        },
        withoutCommand: false,
        asOf: undefined,
      },
      shown: [
        { kind: answer.kind, id: answer.id },
        { kind: comment.kind, id: comment.id },
        { kind: direct.kind, id: direct.id },
      ],
    });
    const ordinary = await readSessionAnswers(options);
    expect(ordinary.snapshot).toBeUndefined();
    expect(ordinary.text).toBe(cached.text);
    expect(JSON.parse(readFileSync(cacheFile(root, session), "utf8")).items).toEqual([
      answer,
      comment,
      direct,
    ]);
    const reopened = newSession();
    mkdirSync(join(root, "sessions", reopened), { recursive: true });
    writeFileSync(cacheFile(root, reopened), readFileSync(cacheFile(root, session)));
    const fromDisk = await readSessionAnswers({
      ...options,
      session: reopened,
      includeSnapshot: true,
    });
    expect(fromDisk.source).toBe("cache");
    expect(fromDisk.snapshot).toEqual(cached.snapshot);
  });

  test("with no list ever read, a failed read carries the failure line naming why", async () => {
    const { fetchImpl } = fakeDispatchFetch({
      handler: () => json({ code: "INTERNAL", error: "database is down" }, 500),
    });
    const read = await readSessionAnswers({
      session: newSession(),
      dispatch: dispatchAt(),
      env: envAt(stateDir()),
      fetchImpl,
      now: () => NOW,
    });
    expect(read).toEqual({
      text: "[Dispatch: people's answers from the last 72 hours could not be read (INTERNAL: database is down); run `dispatch answers`.]",
      source: "failure",
      reason: "INTERNAL: database is down",
    });
    expect(read.text).toBe(sessionAnswersFailureLine("INTERNAL: database is down"));
  });

  test("a 200 whose body is no answers list is a failed read, not a cache and not a throw", async () => {
    const root = stateDir();
    const session = newSession();
    const { fetchImpl } = fakeDispatchFetch({
      handler: () => json({ session_id: "s", topics: [] }),
    });
    const read = await readSessionAnswers({
      session,
      dispatch: dispatchAt(),
      env: envAt(root),
      fetchImpl,
      now: () => NOW,
    });
    const reason = "Dispatch answered with something that is not an answers list";
    expect(read).toEqual({ text: sessionAnswersFailureLine(reason), source: "failure", reason });
    expect(existsSync(cacheFile(root, session))).toBe(false);
  });

  for (const { kind, reason, deadlineMs, respond } of failedReads) {
    test(`after an empty read, a failed read (${kind}) carries the failure line naming why`, async () => {
      let fail = false;
      const { fetchImpl } = fakeDispatchFetch({
        handler: () => (fail ? respond() : listed([])),
      });
      const options = {
        session: newSession(),
        dispatch: dispatchAt(),
        env: envAt(stateDir()),
        fetchImpl,
        now: () => NOW,
      };
      expect(await readSessionAnswers(options)).toEqual({
        text: undefined,
        source: "fresh",
        readAt: new Date(NOW).toISOString(),
        words: [],
        since: SINCE,
      });
      fail = true;
      expectFailureLine(await readSessionAnswers({ ...options, deadlineMs }), reason);
    });

    test(`after a non-empty read, a failed read (${kind}) carries the cached list, its header naming why`, async () => {
      let fail = false;
      const { fetchImpl } = fakeDispatchFetch({
        handler: () => (fail ? respond() : listed(recent)),
      });
      const options = {
        session: newSession(),
        dispatch: dispatchAt(),
        env: envAt(stateDir()),
        fetchImpl,
      };
      await readSessionAnswers({ ...options, now: () => NOW });
      fail = true;
      const later = NOW + 60_000;
      const read = await readSessionAnswers({ ...options, now: () => later, deadlineMs });
      const readAt = new Date(NOW).toISOString();
      if (typeof reason === "string") expect(read.reason).toBe(reason);
      else expect(read.reason).toMatch(reason);
      const failed = read.reason ?? "";
      expect(read).toEqual({
        text: renderSessionAnswers(recent, { now: later, cached: { readAt, reason: failed } }).text,
        source: "cache",
        readAt,
        words: expect.any(Array),
        since: new Date(later - 72 * 3_600_000).toISOString(),
        reason: failed,
      });
      expect(read.text?.split("\n")[0]).toBe(SESSION_ANSWERS_MARKER);
      expect(read.text?.split("\n")[1]).toStartWith(`As read at ${readAt}; this read failed: `);
    });
  }

  test("a proxy's 404 is a failed read like any other: Dispatch is asked again, and no notice", async () => {
    const { calls, fetchImpl } = fakeDispatchFetch({
      handler: () => page(404, "<html><body><h1>404 Not Found</h1></body></html>", "Not Found"),
    });
    const options = {
      session: newSession(),
      dispatch: dispatchAt(),
      env: envAt(stateDir()),
      fetchImpl,
      now: () => NOW,
    };
    const proxyPage = /answered 404 Not Found with a body that is not Dispatch's error JSON/;
    expectFailureLine(await readSessionAnswers(options), proxyPage);
    expectFailureLine(await readSessionAnswers(options), proxyPage);
    expect(calls).toHaveLength(2);
  });

  test("after an empty read, Dispatch's own no-route 404 adds no line and gives the host a notice", async () => {
    let missing = false;
    const { fetchImpl } = fakeDispatchFetch({
      handler: (call) => (missing ? noRoute(call) : listed([])),
    });
    const dispatch = dispatchAt();
    const options = {
      session: newSession(),
      dispatch,
      env: envAt(stateDir()),
      fetchImpl,
      now: () => NOW,
    };
    expect((await readSessionAnswers(options)).source).toBe("fresh");
    missing = true;
    const read = await readSessionAnswers(options);
    expect(read).toEqual({
      text: undefined,
      source: "unavailable",
      reason: NO_ANSWERS_ROUTE_REASON,
      notice: noRouteNotice(dispatch.url),
    });
    expect(read.text).toBeUndefined();
  });

  // The notice is a line the host shows the session, so it names a Dispatch URL that carries a
  // user and a password by its fixed phrase alone, no part of it; the read itself goes to the URL
  // as configured.
  test("the no-route notice names a Dispatch URL with user info by its fixed phrase", async () => {
    const user = "user-7f2a";
    const secret = "pw-4c7e19";
    const { calls, fetchImpl } = fakeDispatchFetch({ handler: noRoute });
    const dispatch = {
      ...dispatchAt(),
      url: `http://${user}:${secret}@answers-userinfo-${dispatchCount}.test`,
    };
    const read = await readSessionAnswers({
      session: newSession(),
      dispatch,
      env: envAt(stateDir()),
      fetchImpl,
      now: () => NOW,
    });
    expect(calls.map((call) => call.url.username)).toEqual([user]);
    expect(read.notice).toBe(noRouteNotice(`the configured Dispatch URL ${URL_NOT_PRINTED}`));
    expect(read.notice).not.toContain(user);
    expect(read.notice).not.toContain(secret);
  });

  // A password holding an unencoded '@' names no host, and the URL parser reads the password's
  // tail as one. Resolving it fails, and the runtime's error names the host it was handed; the line
  // both plugins add to every model request names the failure by its class and the URL by its
  // fixed phrase (#4140, B1). The fetch is a stand-in that throws what Bun's own fetch throws for a
  // name that does not resolve (measured on Bun 1.4.4: a TypeError `getaddrinfo ENOTFOUND <host>`,
  // with that code and syscall), for the host the URL parser read, so the row asks no DNS server
  // and does not wait on how fast the machine's DNS answers. The read waits 10 s, not the 800 ms a
  // model request waits, so a loaded machine's slow turn of the event loop is not a read that ran
  // out and names no failure at all.
  test("a failed read of a Dispatch whose password holds an '@' names no part of the password", async () => {
    const tail = `Tail${crypto.randomUUID().slice(0, 8)}`;
    const dispatch = { ...dispatchAt(), url: `https://user-7f2a:p@ssword${tail}.invalid` };
    const { calls, fetchImpl } = fakeDispatchFetch({
      handler: ({ url: { hostname } }) => {
        throw Object.assign(new TypeError(`getaddrinfo ENOTFOUND ${hostname}`), {
          code: "ENOTFOUND",
          syscall: "getaddrinfo",
          hostname,
          errno: 4,
        });
      },
    });
    const read = await readSessionAnswers({
      session: newSession(),
      dispatch,
      env: envAt(stateDir()),
      fetchImpl,
      now: () => NOW,
      // The read's own timeout (`READ_TIMEOUT_MS` in session-answers.ts, 10 s): the call waits as
      // long as the read itself runs, so what it reports is the read's own end.
      deadlineMs: 10_000,
    });
    // The error the read was given named the password's tail, so the check below can fail.
    expect(calls.map((call) => call.url.hostname)).toEqual([`ssword${tail}.invalid`.toLowerCase()]);
    expect(read.text).toContain(
      `Dispatch at the configured Dispatch URL ${URL_NOT_PRINTED} is unreachable: `
    );
    expect(JSON.stringify(read).toLowerCase()).not.toContain(tail.toLowerCase());
  });

  test("a cached list carried after Dispatch's no-route 404 never names `dispatch answers`, its left-out line included", async () => {
    // Twelve items of about 1,000 characters each: the cap leaves the oldest out.
    const items = Array.from({ length: 12 }, (_, index) =>
      message(`item-${index}`, hoursAgo(index + 1), `${index}:${"w".repeat(1_000)}`)
    );
    let missing = false;
    const { fetchImpl } = fakeDispatchFetch({
      handler: (call) => (missing ? noRoute(call) : listed(items)),
    });
    const options = {
      session: newSession(),
      dispatch: dispatchAt(),
      env: envAt(stateDir()),
      fetchImpl,
      now: () => NOW,
    };
    const fresh = await readSessionAnswers(options);
    expect(fresh.text).toContain("run `dispatch answers` to read every one in full.");
    missing = true;
    const read = await readSessionAnswers(options);
    const readAt = new Date(NOW).toISOString();
    expect(read.source).toBe("cache");
    expect(read.text).toBe(
      renderSessionAnswers(items, {
        now: NOW,
        cached: { readAt, reason: NO_ANSWERS_ROUTE_REASON },
        withoutCommand: true,
      }).text
    );
    expect(read.text?.split("\n").at(-1)).toMatch(
      /^\d+ older items left out to stay under 8,000 characters\.$/
    );
    expect(read.text).not.toContain("dispatch answers");
  });

  test("a failed read carries the failure line once every cached item is past 72 hours", async () => {
    let fail = false;
    const { fetchImpl } = fakeDispatchFetch({
      handler: () =>
        fail ? json({ code: "UNAUTHORIZED", error: "token revoked" }, 401) : listed(recent),
    });
    const options = {
      session: newSession(),
      dispatch: dispatchAt(),
      env: envAt(stateDir()),
      fetchImpl,
    };
    await readSessionAnswers({ ...options, now: () => NOW });
    fail = true;
    const read = await readSessionAnswers({ ...options, now: () => NOW + 73 * 3_600_000 });
    expect(read).toEqual({
      text: sessionAnswersFailureLine("UNAUTHORIZED: token revoked"),
      source: "failure",
      reason: "UNAUTHORIZED: token revoked",
    });
  });

  test("loads answers.json when memory holds no list, as after a restart", async () => {
    const root = stateDir();
    const session = newSession();
    const dispatch = dispatchAt();
    const readAt = hoursAgo(0.5);
    mkdirSync(join(root, "sessions", session), { recursive: true });
    writeFileSync(
      cacheFile(root, session),
      JSON.stringify({ dispatch_url: dispatch.url, read_at: readAt, total: 2, items: recent })
    );
    const { fetchImpl } = fakeDispatchFetch({
      handler: () => {
        throw new TypeError("Unable to connect");
      },
    });
    const read = await readSessionAnswers({
      session,
      dispatch,
      env: envAt(root),
      fetchImpl,
      now: () => NOW,
    });
    expect(read.source).toBe("cache");
    expect(read.text).toBe(
      renderSessionAnswers(recent, {
        now: NOW,
        cached: {
          readAt,
          reason: `Dispatch at ${dispatch.url} is unreachable: TypeError (message withheld). If the Dispatch URL changed, restart this agent process so it picks up the new configuration.`,
        },
      }).text
    );
  });

  test("a list read from one Dispatch is never carried for another, from memory or answers.json", async () => {
    const root = stateDir();
    const session = newSession();
    const a = dispatchAt();
    const b = dispatchAt();
    let aFails = false;
    const failure = () => json({ code: "INTERNAL", error: "database is down" }, 500);
    const { fetchImpl } = fakeDispatchFetch({
      handler: (call) => (call.url.host === hostOf(a) && !aFails ? listed(recent) : failure()),
    });
    const options = { env: envAt(root), fetchImpl, now: () => NOW };
    const fromA = await readSessionAnswers({ ...options, session, dispatch: a });
    expect(fromA.source).toBe("fresh");
    const notCarried: SessionAnswersRead = {
      text: sessionAnswersFailureLine("INTERNAL: database is down"),
      source: "failure",
      reason: "INTERNAL: database is down",
    };
    expect(await readSessionAnswers({ ...options, session, dispatch: b })).toEqual(notCarried);

    // A's answers.json, in a process with no list in memory (another session's directory here).
    const restarted = newSession();
    mkdirSync(join(root, "sessions", restarted), { recursive: true });
    writeFileSync(cacheFile(root, restarted), readFileSync(cacheFile(root, session)));
    aFails = true;
    expect(await readSessionAnswers({ ...options, session: restarted, dispatch: b })).toEqual(
      notCarried
    );
    const carried = await readSessionAnswers({ ...options, session: restarted, dispatch: a });
    expect(carried.source).toBe("cache");
    expect(carried.readAt).toBe(fromA.readAt);
  });

  test("a request to one Dispatch does not join a read in flight to another", async () => {
    const session = newSession();
    const a = dispatchAt();
    const b = dispatchAt();
    const pendingA = deferred<Response>();
    const { calls, fetchImpl } = fakeDispatchFetch({
      handler: (call) => (call.url.host === hostOf(a) ? pendingA.promise : listed([direct])),
    });
    const options = {
      session,
      env: envAt(stateDir()),
      fetchImpl,
      now: () => NOW,
      deadlineMs: 2_000,
    };
    const fromA = readSessionAnswers({ ...options, dispatch: a });
    const fromB = await readSessionAnswers({ ...options, dispatch: b });
    expect(fromB).toEqual({
      text: renderSessionAnswers([direct], { now: NOW }).text,
      source: "fresh",
      readAt: new Date(NOW).toISOString(),
      words: sessionAnswersWords([direct]),
      since: SINCE,
    });
    expect(calls.map((call) => call.url.host)).toEqual([hostOf(a), hostOf(b)]);
    pendingA.resolve(listed(recent));
    expect((await fromA).text).toBe(renderSessionAnswers(recent, { now: NOW }).text);
  });

  test("a session id that is not one plain path segment keeps its list in memory only", async () => {
    const root = stateDir();
    let fail = false;
    const { fetchImpl } = fakeDispatchFetch({
      handler: () =>
        fail ? json({ code: "INTERNAL", error: "database is down" }, 500) : listed(recent),
    });
    const options = {
      session: `../${newSession()}`,
      dispatch: dispatchAt(),
      env: envAt(root),
      fetchImpl,
      now: () => NOW,
    };
    expect((await readSessionAnswers(options)).source).toBe("fresh");
    expect(readdirSync(root)).toEqual([]);
    fail = true;
    expect((await readSessionAnswers(options)).source).toBe("cache");
  });

  // The deadline is a real timer in the code under test, so the row runs the reads that wait on it
  // on Bun's fake clock, and reads what each one answered at the moments it moves the clock to.
  // The answer they wait on never comes until the row gives it: the first read gives up when the
  // clock reaches its 50 ms, and the second, whose own deadline is 120 s, answers with the clock
  // not moved at all, which a read that waited on the one in flight could not do. Its reason says
  // which path answered it.
  test("waits at most the deadline, does not wait again on a read past it, and the late answer fills the cache", async () => {
    jest.useFakeTimers();
    const session = newSession();
    const dispatch = dispatchAt();
    const hung = deferred<Response>();
    let respond: () => Response | Promise<Response> = () => hung.promise;
    const { calls, fetchImpl } = fakeDispatchFetch({ handler: () => respond() });
    const options = { session, dispatch, env: envAt(stateDir()), fetchImpl, now: () => NOW };

    let first: SessionAnswersRead | undefined;
    void readSessionAnswers({ ...options, deadlineMs: 50 }).then((read) => {
      first = read;
    });
    await turn();
    jest.advanceTimersByTime(49);
    await turn();
    expect(first).toBeUndefined();
    jest.advanceTimersByTime(1);
    await turn();
    expect(first).toEqual({
      text: sessionAnswersFailureLine("Dispatch did not answer within 50 ms"),
      source: "failure",
      reason: "Dispatch did not answer within 50 ms",
    });

    // The read in flight already cost one request its deadline: the next does not wait on it.
    let second: SessionAnswersRead | undefined;
    void readSessionAnswers({ ...options, deadlineMs: 120_000 }).then((read) => {
      second = read;
    });
    await turn();
    expect(second?.source).toBe("failure");
    expect(second?.reason).toBe("an earlier read is still waiting on Dispatch");
    expect(calls).toHaveLength(1);

    // The background read answers, and the cache holds its list. No deadline is in play from
    // here, so the row is back on the real clock.
    jest.useRealTimers();
    hung.resolve(listed(recent));
    await settled("the background read", sessionAnswersSettled(session));
    respond = () => json({ code: "INTERNAL", error: "database is down" }, 500);
    const third = await settled(
      "a read that the cache answers",
      readSessionAnswers({ ...options, deadlineMs: 2_000 })
    );
    expect(calls).toHaveLength(2);
    expect(third.source).toBe("cache");
    expect(third.text).toBe(
      renderSessionAnswers(recent, {
        now: NOW,
        cached: { readAt: new Date(NOW).toISOString(), reason: "INTERNAL: database is down" },
      }).text
    );
  });

  test("the request's own abort ends its wait at once, and the shared read goes on", async () => {
    const session = newSession();
    const hung = deferred<Response>();
    let respond: () => Response | Promise<Response> = () => hung.promise;
    const { calls, fetchImpl } = fakeDispatchFetch({ handler: () => respond() });
    const controller = new AbortController();
    const options = {
      session,
      dispatch: dispatchAt(),
      env: envAt(stateDir()),
      fetchImpl,
      now: () => NOW,
    };
    const waiting = readSessionAnswers({ ...options, signal: controller.signal });
    controller.abort();
    expect((await waiting).source).toBe("failure");
    expect(calls[0]?.signal?.aborted).toBe(false);
    hung.resolve(listed(recent));
    await sessionAnswersSettled(session);
    respond = () => json({ code: "INTERNAL", error: "database is down" }, 500);
    expect((await readSessionAnswers(options)).source).toBe("cache");
  });

  test("every request of a session, from any copy of the module, joins the one read in flight", async () => {
    const session = newSession();
    const dispatch = dispatchAt();
    const pending = deferred<Response>();
    const { calls, fetchImpl } = fakeDispatchFetch({ handler: () => pending.promise });
    // A query string loads a module of its own, as Oh My Pi loads each extension instance; this
    // test is of that loading boundary, so the import is dynamic.
    const source = "../session-answers.ts";
    const copy: typeof SessionAnswersModule = await import(`${source}?copy`);
    expect(copy.readSessionAnswers).not.toBe(readSessionAnswers);
    const options = {
      session,
      dispatch,
      env: envAt(stateDir()),
      fetchImpl,
      now: () => NOW,
      deadlineMs: 2_000,
    };
    const parent = readSessionAnswers(options);
    const subagent = copy.readSessionAnswers(options);
    pending.resolve(listed(recent));
    const [one, two] = await Promise.all([parent, subagent]);
    expect(calls).toHaveLength(1);
    expect(one).toEqual(two);
    expect(one.source).toBe("fresh");
  });

  test("Dispatch's own no-route 404 adds no line, and that Dispatch is not asked again for 5 minutes", async () => {
    const dispatch = dispatchAt();
    const { calls, fetchImpl } = fakeDispatchFetch({ handler: noRoute });
    let clock = NOW;
    const options = { dispatch, env: envAt(stateDir()), fetchImpl, now: () => clock };
    const unavailable: SessionAnswersRead = {
      text: undefined,
      source: "unavailable",
      reason: "this Dispatch build has no answers route",
      notice: noRouteNotice(dispatch.url),
    };
    expect(await readSessionAnswers({ ...options, session: newSession() })).toEqual(unavailable);
    // Any session of the process, for that Dispatch URL.
    clock = NOW + 5 * 60_000 - 1;
    expect(await readSessionAnswers({ ...options, session: newSession() })).toEqual(unavailable);
    expect(calls).toHaveLength(1);
    clock = NOW + 5 * 60_000 + 1;
    await readSessionAnswers({ ...options, session: newSession() });
    expect(calls).toHaveLength(2);
  });

  // On the request path the read's client asks once and lets that answer through: the read's
  // own 5-minute back-off is its answer to a release rolling out, so no request waits out
  // attempts of a route this Dispatch has not got. The read's deadline and the client's wait
  // before an attempt again are both timers in the code under test, so the row runs the read on
  // Bun's fake clock and never moves it: the read answers with the clock where it started, which
  // a read that waited for its deadline or for a second attempt could not do. No fake sleep here:
  // the client's own wait is the one on the clock.
  test("Dispatch's own no-route 404 is unavailable within the deadline, from one ask", async () => {
    jest.useFakeTimers();
    const dispatch = dispatchAt();
    const { calls, fetchImpl } = fakeDispatchFetch({ handler: noRoute });
    let read: SessionAnswersRead | undefined;
    void readSessionAnswers({
      session: newSession(),
      dispatch,
      env: envAt(stateDir()),
      fetchImpl,
    }).then((answered) => {
      read = answered;
    });
    await turn();
    expect(read).toEqual({
      text: undefined,
      source: "unavailable",
      reason: NO_ANSWERS_ROUTE_REASON,
      notice: noRouteNotice(dispatch.url),
    });
    expect(calls).toHaveLength(1);
  });

  test("the no-route notice comes once per session and Dispatch URL, and again after the route answered", async () => {
    const session = newSession();
    const a = dispatchAt();
    const b = dispatchAt();
    let routed = false;
    const { calls, fetchImpl } = fakeDispatchFetch({
      handler: (call) => (routed ? listed([]) : noRoute(call)),
    });
    let clock = NOW;
    const options = { env: envAt(stateDir()), fetchImpl, now: () => clock };
    const notices = async (dispatch: ActiveDispatchConfig, of = session) =>
      (await readSessionAnswers({ ...options, session: of, dispatch })).notice;

    // Two reads of A for the session: the 404, then one inside its back-off.
    expect(await notices(a)).toBe(noRouteNotice(a.url));
    expect(await notices(a)).toBeUndefined();
    // After the back-off, A answers 404 again: the session was told already.
    clock += 5 * 60_000 + 1;
    expect(await notices(a)).toBeUndefined();
    expect(calls).toHaveLength(2);
    // Another URL for the same session, and another session for A, are each told once.
    expect(await notices(b)).toBe(noRouteNotice(b.url));
    expect(await notices(b)).toBeUndefined();
    const other = newSession();
    expect(await notices(a, other)).toBe(noRouteNotice(a.url));
    expect(await notices(a, other)).toBeUndefined();
    // A route that answers a list clears it: a later 404 is told again.
    clock += 5 * 60_000 + 1;
    routed = true;
    expect((await readSessionAnswers({ ...options, session, dispatch: a })).source).toBe("fresh");
    routed = false;
    expect(await notices(a)).toBe(noRouteNotice(a.url));
  });

  test("within the no-route back-off, a list read earlier from that URL is still carried, its header naming the missing route", async () => {
    const session = newSession();
    let missing = false;
    const { calls, fetchImpl } = fakeDispatchFetch({
      handler: (call) => (missing ? noRoute(call) : listed(recent)),
    });
    const dispatch = dispatchAt();
    const options = { dispatch, env: envAt(stateDir()), fetchImpl, now: () => NOW };
    expect((await readSessionAnswers({ ...options, session })).source).toBe("fresh");
    missing = true;
    const readAt = new Date(NOW).toISOString();
    const carried: SessionAnswersRead = {
      text: renderSessionAnswers(recent, {
        now: NOW,
        cached: { readAt, reason: NO_ANSWERS_ROUTE_REASON },
        withoutCommand: true,
      }).text,
      source: "cache",
      readAt,
      words: expect.any(Array),
      since: SINCE,
      reason: NO_ANSWERS_ROUTE_REASON,
    };
    // The read that meets the 404, with the notice; then a request inside the back-off, which
    // asks nothing.
    expect(await readSessionAnswers({ ...options, session })).toEqual({
      ...carried,
      notice: noRouteNotice(dispatch.url),
    });
    expect(await readSessionAnswers({ ...options, session })).toEqual(carried);
    expect(calls).toHaveLength(2);
    expect(carried.text?.split("\n")[1]).toBe(
      `As read at ${readAt}; this read failed: ${NO_ANSWERS_ROUTE_REASON}.`
    );
    expect(carried.text).not.toContain("dispatch answers");
    // A session with no list read from that URL carries nothing.
    expect(await readSessionAnswers({ ...options, session: newSession() })).toEqual({
      text: undefined,
      source: "unavailable",
      reason: NO_ANSWERS_ROUTE_REASON,
      notice: noRouteNotice(dispatch.url),
    });
    expect(calls).toHaveLength(2);
  });

  test("Dispatch off with an error is a failed read with that reason; off with a notice reads nothing", async () => {
    const { calls, fetchImpl } = fakeDispatchFetch({ handler: () => listed(recent) });
    const notRun =
      "/home/u/envoy.json: dispatch.token's command has not run in this process yet, and this read does not run it";
    const env = envAt(stateDir());
    const failed = await readSessionAnswers({
      session: newSession(),
      dispatch: { enabled: false, notice: null, error: notRun },
      env,
      fetchImpl,
    });
    expect(failed).toEqual({
      text: sessionAnswersFailureLine(notRun),
      source: "failure",
      reason: notRun,
    });
    const off = await readSessionAnswers({
      session: newSession(),
      dispatch: { enabled: false, notice: "Dispatch is off", error: null },
      env,
      fetchImpl,
    });
    expect(off).toEqual({ text: undefined, source: "off", reason: "Dispatch is off" });
    expect(calls).toHaveLength(0);
  });

  test("Dispatch off with an error carries only the list read from the configured URL, from memory or answers.json, and none when no URL is named", async () => {
    const root = stateDir();
    const env = envAt(root);
    const session = newSession();
    const a = dispatchAt();
    const b = dispatchAt();
    const { fetchImpl } = fakeDispatchFetch({ handler: () => listed(recent) });
    await readSessionAnswers({ session, dispatch: a, env, fetchImpl, now: () => NOW });
    const notRun = "dispatch.token's command has not run in this process yet";
    const off = { enabled: false, notice: null, error: notRun } as const;
    const readAt = new Date(NOW).toISOString();
    const fromA: SessionAnswersRead = {
      text: renderSessionAnswers(recent, { now: NOW, cached: { readAt, reason: notRun } }).text,
      source: "cache",
      readAt,
      words: expect.any(Array),
      since: expect.any(String),
      reason: notRun,
    };
    const failure: SessionAnswersRead = {
      text: sessionAnswersFailureLine(notRun),
      source: "failure",
      reason: notRun,
    };
    const options = { dispatch: off, env, now: () => NOW };

    // In memory, as in the process that read it.
    expect(await readSessionAnswers({ ...options, session, dispatchUrl: b.url })).toEqual(failure);
    expect(await readSessionAnswers({ ...options, session, dispatchUrl: a.url })).toEqual(fromA);
    expect(await readSessionAnswers({ ...options, session })).toEqual(failure);

    // From A's answers.json, in a process with no list in memory (another session's directory).
    const restarted = newSession();
    mkdirSync(join(root, "sessions", restarted), { recursive: true });
    writeFileSync(cacheFile(root, restarted), readFileSync(cacheFile(root, session)));
    expect(
      await readSessionAnswers({ ...options, session: restarted, dispatchUrl: b.url })
    ).toEqual(failure);
    expect(await readSessionAnswers({ ...options, session: restarted })).toEqual(failure);
    expect(
      await readSessionAnswers({ ...options, session: restarted, dispatchUrl: a.url })
    ).toEqual(fromA);
  });

  test("writes answers.json atomically: a new file renamed over the old, owner-only, no temporary left", async () => {
    const root = stateDir();
    const session = newSession();
    const dispatch = dispatchAt();
    const directory = join(root, "sessions", session);
    mkdirSync(directory, { recursive: true });
    const file = cacheFile(root, session);
    const old = JSON.stringify({
      dispatch_url: dispatch.url,
      read_at: hoursAgo(1),
      total: 0,
      items: [],
    });
    writeFileSync(file, old);
    // A second name for the old file: a write in place would change what it reads too.
    linkSync(file, join(directory, "answers.old"));
    const { fetchImpl } = fakeDispatchFetch({ handler: () => listed(recent) });
    await readSessionAnswers({ session, dispatch, env: envAt(root), fetchImpl, now: () => NOW });
    expect(readFileSync(join(directory, "answers.old"), "utf-8")).toBe(old);
    expect(JSON.parse(readFileSync(file, "utf-8")).items).toEqual(recent);
    expect(statSync(file).mode & 0o777).toBe(0o600);
    expect(readdirSync(directory).sort()).toEqual(["answers.json", "answers.old"]);
  });
});

// A replayed agent runs under a read-only broker token that carries a cut, and Dispatch answers
// its host's answers read at that cut whatever the read sends: the answer names the cut in
// `Dispatch-As-Of` and leaves out the question of an ask whose wording the records at the cut
// cannot give (`/items/N/ask/question`). The host never sent `as_of`, so it learns the cut from the
// answer, keeps it with the list, and prints such a question as left out, on the fresh list and on
// every list carried from it, never throwing.
describe("readSessionAnswers under a token that carries a cut", () => {
  /** The cut the token carries, as Dispatch names it. */
  const CUT = "2026-10-27T09:00:00.000000Z";
  /** An answer whose ask's question the answer at the cut left out. */
  const unworded = { ...answer, ask: { id: "ask-1" } } as unknown as SessionAnswer;
  /** Dispatch's answer at the cut: one item, its question named absent. */
  const atCut = () =>
    new Response(JSON.stringify({ session_id: "ses", since: SINCE, total: 1, items: [unworded] }), {
      status: 200,
      headers: {
        "Content-Type": "application/json",
        [DISPATCH_AS_OF_HEADER]: CUT,
        [DISPATCH_AS_OF_ABSENT_HEADER]: "/items/0/ask/question",
      },
    });

  test("the fresh list and the list carried from it print the question as left out at the cut", async () => {
    const root = stateDir();
    const session = newSession();
    const dispatch = dispatchAt();
    let fail = false;
    const { paths, fetchImpl } = fakeDispatchFetch({
      handler: () => (fail ? json({ code: "INTERNAL", error: "database is down" }, 500) : atCut()),
    });
    const options = { session, dispatch, env: envAt(root), fetchImpl, now: () => NOW };

    const fresh = await readSessionAnswers(options);
    expect(fresh.source).toBe("fresh");
    expect(fresh.text).toContain(`Question: left out at ${CUT}`);
    expect(fresh.text).not.toContain("undefined");
    // The read sent no cut: the token's cut is Dispatch's to apply. It asked by this host's clock,
    // not knowing the cut yet; the answer named it, and the read asked once more, at once, with no
    // `since`, so Dispatch answers the 72 hours before the cut.
    expect(paths).toEqual([
      `/api/v1/agents/${session}/answers?since=${encodeURIComponent(SINCE)}&max_chars=8000&command_outcomes=true`,
      `/api/v1/agents/${session}/answers?max_chars=8000&command_outcomes=true`,
    ]);
    expect(JSON.parse(readFileSync(cacheFile(root, session), "utf-8")).as_of).toBe(CUT);

    fail = true;
    const carried = await readSessionAnswers(options);
    expect(carried.source).toBe("cache");
    expect(carried.text).toContain(`Question: left out at ${CUT}`);

    // A process with no list in memory carries the list answers.json kept, its cut with it.
    const restarted = newSession();
    mkdirSync(join(root, "sessions", restarted), { recursive: true });
    writeFileSync(cacheFile(root, restarted), readFileSync(cacheFile(root, session)));
    const reloaded = await readSessionAnswers({ ...options, session: restarted });
    expect(reloaded.source).toBe("cache");
    expect(reloaded.text).toContain(`Question: left out at ${CUT}`);
  });

  test("a named omission neither shows another cut's list nor overwrites its cache", async () => {
    const root = stateDir();
    const session = newSession();
    const dispatch = dispatchAt();
    const later = "2026-10-27T11:30:00.000000Z";
    const missing = { session_id: session, since: "2026-10-24T11:30:00Z" };
    let respond = atCut;
    const { calls, fetchImpl } = fakeDispatchFetch({ handler: () => respond() });
    const options = { session, dispatch, env: envAt(root), fetchImpl, now: () => NOW };

    expect((await readSessionAnswers(options)).text).toContain(unworded.text);
    const file = cacheFile(root, session);
    const before = readFileSync(file, "utf8");
    expect(JSON.parse(before).as_of).toBe(CUT);
    const omission = (absent: string) =>
      Response.json(missing, {
        headers: {
          [DISPATCH_AS_OF_HEADER]: later,
          [DISPATCH_AS_OF_ABSENT_HEADER]: absent,
        },
      });
    // A nested pointer alone cannot explain missing list members. Keep the ordinary bad-list
    // behavior, including its cache fallback and error text.
    respond = () => omission("/items/*/ask/question");
    const malformed = await readSessionAnswers(options);
    expect(malformed.source).toBe("cache");
    expect(malformed.reason).toBe("Dispatch answered with something that is not an answers list");

    respond = () => omission("/items,/total");
    expect(await readSessionAnswers(options)).toEqual({
      text: `${SESSION_ANSWERS_MARKER}\n\nThe list was left out at ${later}. Do not use an earlier list as the answer at this cut.`,
      source: "omitted",
    });
    expect(calls).toHaveLength(4); // Two for the first cut, then one per read at the later cut.
    expect(calls.at(-1)?.url.searchParams.has("since")).toBe(false);
    expect(readFileSync(file, "utf8")).toBe(before);
  });

  test("a fresh omission learns its cut in two requests, and the next read asks at it in one", async () => {
    const root = stateDir();
    const session = newSession();
    const dispatch = dispatchAt();
    const later = "2026-10-27T11:30:00.000000Z";
    const missing = { session_id: session, since: "2026-10-24T11:30:00Z" };
    let respond = () =>
      Response.json(missing, {
        headers: {
          [DISPATCH_AS_OF_HEADER]: later,
          [DISPATCH_AS_OF_ABSENT_HEADER]: "/items,/total",
        },
      });
    const { calls, fetchImpl } = fakeDispatchFetch({ handler: () => respond() });
    const options = { session, dispatch, env: envAt(root), fetchImpl, now: () => NOW };
    const sinces = () => calls.map((call) => call.url.searchParams.get("since"));
    const omitted: SessionAnswersRead = {
      text: `${SESSION_ANSWERS_MARKER}\n\nThe list was left out at ${later}. Do not use an earlier list as the answer at this cut.`,
      source: "omitted",
    };

    // No list was read, so the read asked by this host's clock; the answer named the cut, and the
    // read asked once more, with no `since`.
    expect(await readSessionAnswers(options)).toEqual(omitted);
    expect(sinces()).toEqual([SINCE, null]);

    // The omission kept no list, but the read remembers it was answered at a cut: one request.
    expect(await readSessionAnswers(options)).toEqual(omitted);
    expect(sinces()).toEqual([SINCE, null, null]);
    expect(existsSync(cacheFile(root, session))).toBe(false);

    // The token now reads the present: the read asks again by this host's clock, and the list it
    // keeps names no cut, so the next read asks by that clock at once.
    respond = () => listed(recent);
    expect((await readSessionAnswers(options)).source).toBe("fresh");
    expect(sinces()).toEqual([SINCE, null, null, null, SINCE]);
    await readSessionAnswers(options);
    expect(sinces()).toEqual([SINCE, null, null, null, SINCE, SINCE]);
  });

  test("an answers.json that names no cut still renders, its left-out question as left out by Dispatch", async () => {
    const root = stateDir();
    const session = newSession();
    const dispatch = dispatchAt();
    mkdirSync(join(root, "sessions", session), { recursive: true });
    writeFileSync(
      cacheFile(root, session),
      JSON.stringify({
        dispatch_url: dispatch.url,
        read_at: hoursAgo(0.5),
        total: 1,
        items: [unworded],
      })
    );
    const { fetchImpl } = fakeDispatchFetch({
      handler: () => json({ code: "INTERNAL", error: "database is down" }, 500),
    });
    const read = await readSessionAnswers({
      session,
      dispatch,
      env: envAt(root),
      fetchImpl,
      now: () => NOW,
    });
    expect(read.source).toBe("cache");
    expect(read.text).toContain("Question: left out by Dispatch");
  });

  // A replay reader (R10 of dispatch://INFRA-3786) runs an agent under such a token on a host
  // whose clock is its own, days past the cut: no `now` is given, so the read runs on `Date.now`.
  // Dispatch answers the read at the cut whatever it sends: a `since` more than 7 days before the
  // cut is refused, and otherwise it sends the items written from `since` up to the cut, so a
  // `since` after the cut gets none.
  test("a cut 10 days before the host's clock: the read counts its 72 hours back from the cut, and the next read asks for them at once", async () => {
    const hour = 3_600_000;
    const cutAt = Date.now() - 240 * hour;
    /** The cut as Dispatch names it: UTC, six fractional digits. */
    const cut = `${new Date(cutAt).toISOString().slice(0, -1)}000Z`;
    /** Where the window of a read at the cut starts: 72 hours before it. */
    const cutSince = new Date(cutAt - 72 * hour).toISOString();
    const written = message(
      "m-before-cut",
      new Date(cutAt - 5 * hour).toISOString(),
      "Hold the release until the audit closes."
    );
    const older = message(
      "m-past-window",
      new Date(cutAt - 100 * hour).toISOString(),
      "Words from before the window."
    );
    const session = newSession();
    const sinces: (string | null)[] = [];
    const { fetchImpl } = fakeDispatchFetch({
      handler: (call) => {
        const asked = call.url.searchParams.get("since");
        sinces.push(asked);
        const since = asked === null ? cutAt - 72 * hour : Date.parse(asked);
        if (since < cutAt - 7 * 24 * hour) {
          return json(
            { code: "INVALID_QUERY", error: "since must be no more than 7 days before the cut" },
            400
          );
        }
        const items = [written, older].filter(
          (item) => Date.parse(item.at) >= since && Date.parse(item.at) <= cutAt
        );
        const body = { session_id: session, since: asked, total: items.length, items };
        return new Response(JSON.stringify(body), {
          status: 200,
          headers: { "Content-Type": "application/json", [DISPATCH_AS_OF_HEADER]: cut },
        });
      },
    });
    const options = { session, dispatch: dispatchAt(), env: envAt(stateDir()), fetchImpl };
    const atCut: SessionAnswersRead = {
      text: renderSessionAnswers([written], { now: cutAt, asOf: cut }).text,
      source: "fresh",
      readAt: expect.any(String),
      words: sessionAnswersWords([written]),
      since: cutSince,
    };

    const first = await readSessionAnswers(options);
    expect(first).toEqual(atCut);
    expect(first.text).toContain(written.text);
    // The read did not know the cut when it asked, so it asked by the host's clock, after the
    // cut, and got nothing; the answer named the cut, and the read asked once more, at once, with
    // no `since`, which Dispatch answers for the 72 hours before the cut.
    expect(sinces).toHaveLength(2);
    expect(Date.parse(sinces[0] ?? "")).toBeGreaterThan(cutAt);
    expect(sinces[1]).toBeNull();

    // The list kept the cut, so the next read sends no `since`: one request.
    const second = await readSessionAnswers(options);
    expect(second).toEqual(atCut);
    expect(sinces.slice(2)).toEqual([null]);
  });

  // answers.json outlives a token, so the cut a list kept need not be the session's token's. The
  // read at a cut sends no `since`, so Dispatch answers the 72 hours before the cut the token
  // reads at, whatever cut the list kept; only an answer of the present makes the read ask again,
  // by this host's clock.
  test("a kept cut that is not the token's: a later cut is read in one request, the present in two", async () => {
    const hour = 3_600_000;
    const now = Date.now();
    const firstCutAt = now - 240 * hour;
    const laterCutAt = firstCutAt + 120 * hour;
    const named = (at: number) => `${new Date(at).toISOString().slice(0, -1)}000Z`;
    const atFirst = message(
      "m-first",
      new Date(firstCutAt - 5 * hour).toISOString(),
      "Words then."
    );
    const atLater = message(
      "m-later",
      new Date(laterCutAt - 5 * hour).toISOString(),
      "Words later."
    );
    const recent = message("m-recent", new Date(now - hour).toISOString(), "Words now.");
    const session = newSession();
    const sinces: (string | null)[] = [];
    /** The cut the session's token reads at, or undefined for the present. */
    let tokenCut: number | undefined = firstCutAt;
    const { fetchImpl } = fakeDispatchFetch({
      handler: (call) => {
        const asked = call.url.searchParams.get("since");
        sinces.push(asked);
        const end = tokenCut ?? Date.now();
        const since = asked === null ? end - 72 * hour : Date.parse(asked);
        if (since < end - 7 * 24 * hour) {
          return json({ code: "INVALID_QUERY", error: "since is more than 7 days back" }, 400);
        }
        const items = [atFirst, atLater, recent].filter(
          (item) => Date.parse(item.at) >= since && Date.parse(item.at) <= end
        );
        const body = { session_id: session, since: asked, total: items.length, items };
        return new Response(JSON.stringify(body), {
          status: 200,
          headers: {
            "Content-Type": "application/json",
            ...(tokenCut === undefined ? {} : { [DISPATCH_AS_OF_HEADER]: named(tokenCut) }),
          },
        });
      },
    });
    const options = { session, dispatch: dispatchAt(), env: envAt(stateDir()), fetchImpl };

    const first = await readSessionAnswers(options);
    expect(first.text).toContain(atFirst.text);

    // The token now reads at a cut 5 days later: one request with no `since`, answered for the 72
    // hours before that cut.
    tokenCut = laterCutAt;
    sinces.length = 0;
    const later = await readSessionAnswers(options);
    expect(later.source).toBe("fresh");
    expect(later.text).toContain(atLater.text);
    expect(later.text).not.toContain(atFirst.text);
    expect(later.since).toBe(new Date(laterCutAt - 72 * hour).toISOString());
    expect(sinces).toEqual([null]);

    // The token now reads the present: the answer names no cut, so the read asks again by this
    // host's clock.
    tokenCut = undefined;
    sinces.length = 0;
    const present = await readSessionAnswers(options);
    expect(present.source).toBe("fresh");
    expect(present.text).toContain(recent.text);
    expect(present.text).not.toContain(atLater.text);
    expect(sinces).toHaveLength(2);
    expect(sinces[0]).toBeNull();
    expect(Date.parse(sinces[1] ?? "")).toBeGreaterThan(laterCutAt);

    // The present's list kept no cut, so the next read asks by the host's clock at once.
    sinces.length = 0;
    const again = await readSessionAnswers(options);
    expect(again.text).toContain(recent.text);
    expect(sinces).toHaveLength(1);
    expect(sinces[0]).not.toBeNull();
  });
});
