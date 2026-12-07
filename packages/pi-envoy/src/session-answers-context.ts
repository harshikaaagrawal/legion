import {
  decodeSessionAnswerWord,
  isSessionAnswersText,
  renderSessionAnswers,
  SESSION_ANSWERS_MARKER,
  type SessionAnswersRead,
  type SessionAnswersSnapshot,
  sessionAnswersChanged,
  sessionAnswersFailureLine,
  sessionAnswersWindow,
  sessionAnswersWithinWindow,
} from "@legion/envoy-client/session-answers";
import { leadingText, userTextMessage } from "./context-message";
import { customEntries } from "./custom-entries";
import { withdrawnMessages } from "./stop-withdrawn";

/** The first line of Oh My Pi's side-turn notice (`side-channel-no-tools.md`): the `developer`
 *  message `AgentSession.runEphemeralTurn` puts after the conversation, before the side prompt. */
const SIDE_TURN_NOTICE = "Ephemeral side-channel turn; reuses current conversation context.";

/** How Oh My Pi's handoff prompt (`handoff-document.md`) begins. */
const HANDOFF_PROMPT = "<critical>\nWrite a handoff document for another instance of yourself.";

/** The requests a copy of this extension already decided the list for: the messages array the
 *  host hands each `context` handler of one request in turn, which a handler that returns nothing
 *  passes on as it is. It lives on `globalThis` under a registered symbol, as the read state of
 *  `@legion/envoy-client/session-answers` does, because Oh My Pi loads each copy of this extension
 *  as a module of its own. A change to its shape takes a new key (`.v2`). */
const DECIDED_KEY: unique symbol = Symbol.for("legion.pi-envoy.session-answers-requests.v1");
const processGlobal = globalThis as typeof globalThis & { [DECIDED_KEY]?: WeakSet<object> };
const decided = processGlobal[DECIDED_KEY] ?? new WeakSet<object>();
processGlobal[DECIDED_KEY] = decided;

/** The text of `message` when the host wrote it (`attribution: "agent"`) with `role`. */
function hostText(message: unknown, role: string): string | undefined {
  return typeof message === "object" &&
    message !== null &&
    "attribution" in message &&
    message.attribution === "agent"
    ? leadingText(message, role)
    : undefined;
}

/**
 * Whether the request's last message is the list of people's answers as an older copy of this
 * extension appends it, after the last message on every request: a user message whose first text
 * block starts with the list's marker or the failure line's. Only that one position is checked,
 * as `withDispatchFirst` checks only its own: a tool result, delivered message or reply quoting
 * the marker earlier in the conversation is conversation, which must not switch the list off. A
 * copy of this version records the array it returns in `decided` instead, wherever its list sits.
 */
function endsWithSessionAnswers(messages: readonly unknown[]): boolean {
  const text = leadingText(messages.at(-1), "user");
  return text !== undefined && isSessionAnswersText(text);
}

/** A context message as matching reads it: its role and timestamp, and a tool result's call id,
 *  since the tool results of one round can share a timestamp. */
function messageKey(message: unknown): string {
  if (typeof message !== "object" || message === null) return "";
  const role = "role" in message ? String(message.role) : "";
  const timestamp = "timestamp" in message ? String(message.timestamp) : "";
  const call = "toolCallId" in message ? `#${String(message.toolCallId)}` : "";
  return `${role}@${timestamp}${call}`;
}

/**
 * Whether the request is a side turn: Oh My Pi's `runEphemeralTurn` (a Dispatch BTW, the stop-time
 * self-check, `/btw`, the idle recap) converts `[...conversation, notice, ...history, prompt]`,
 * where the notice is a host `developer` message, the history `/btw`'s earlier questions and
 * answers, and the prompt a host user message.
 */
function isSideTurn(messages: readonly unknown[]): boolean {
  if (hostText(messages.at(-1), "user") === undefined) return false;
  for (let index = messages.length - 2; index >= 0; index -= 1) {
    const message = messages[index];
    const role =
      typeof message === "object" && message !== null && "role" in message
        ? message.role
        : undefined;
    if (role !== "user" && role !== "assistant") {
      return hostText(message, "developer")?.includes(SIDE_TURN_NOTICE) === true;
    }
  }
  return false;
}

/**
 * The context message a branch entry becomes, as far as matching reads it, or undefined for an
 * entry that becomes none. Oh My Pi builds a compaction's messages from the branch with
 * `getMessageFromEntry` (`packages/agent/src/compaction/messages.ts:313-331` at the pinned tag;
 * 18.12.2's bundle named it `MI`, and the two constructors `yu` and `hm`):
 *   if (entry.type === "message") return entry.message;
 *   if (entry.type === "custom_message") return createCustomMessage(entry.customType, entry.content,
 *     entry.display, entry.details, entry.timestamp, entry.attribution);
 *   if (entry.type === "branch_summary") return createBranchSummaryMessage(entry.summary,
 *     entry.fromId, entry.timestamp);
 * where `createCustomMessage` returns `{role: "custom", ..., timestamp: new Date(timestamp).getTime()}`
 * and `createBranchSummaryMessage` `{role: "branchSummary", ..., timestamp: new Date(timestamp).getTime()}`.
 * A `compaction` entry becomes no message there: the earlier summary heads the conversion, so no cut
 * ends on it.
 */
function entryMessage(entry: unknown):
  | {
      readonly role?: unknown;
      readonly timestamp?: unknown;
      readonly stopReason?: unknown;
      readonly content?: unknown;
      readonly toolCallId?: unknown;
    }
  | undefined {
  if (typeof entry !== "object" || entry === null || !("type" in entry)) return undefined;
  if (entry.type === "message") {
    return "message" in entry && typeof entry.message === "object" && entry.message !== null
      ? entry.message
      : undefined;
  }
  const role =
    entry.type === "custom_message"
      ? "custom"
      : entry.type === "branch_summary"
        ? "branchSummary"
        : undefined;
  if (role === undefined) return undefined;
  const timestamp =
    "timestamp" in entry && typeof entry.timestamp === "string"
      ? new Date(entry.timestamp).getTime()
      : undefined;
  return { role, timestamp };
}

/** Where a request ends on the session's branch: at a message with a later one after it, at the
 *  branch's last message (`tip`, the id of the branch's last entry that becomes a message), or at
 *  a message the branch does not hold. */
type BranchPosition =
  | { readonly at: "before" }
  | { readonly at: "last"; readonly tip: string }
  | { readonly at: "absent" };

/** The tool call ids of `message` when it is an assistant reply that failed or was aborted. */
function failedCalls(message: {
  readonly role?: unknown;
  readonly stopReason?: unknown;
  readonly content?: unknown;
}): string[] {
  if (
    message.role !== "assistant" ||
    (message.stopReason !== "error" && message.stopReason !== "aborted")
  ) {
    return [];
  }
  return (Array.isArray(message.content) ? message.content : []).flatMap((block: unknown) =>
    typeof block === "object" &&
    block !== null &&
    "type" in block &&
    block.type === "toolCall" &&
    "id" in block
      ? [String(block.id)]
      : []
  );
}

/**
 * Where the request's last message sits on the session's branch, matched by role and timestamp.
 * Oh My Pi's Anthropic remote compaction (`buildLiveProviderContext`) converts the conversation up
 * to its cut alone, counts the result, and keeps that many messages of the whole conversation's
 * conversion: a list on the first would make it keep one message past the cut. A main-loop request
 * ends at a message not yet written, or at the branch's last. A failed or aborted reply, and the
 * results the host wrote for its tool calls, which a retry drops from the context but not from the
 * branch (`turn-recovery`), do not count as later.
 */
function branchPosition(messages: readonly unknown[], entries: readonly unknown[]): BranchPosition {
  const last = messages.at(-1);
  if (typeof last !== "object" || last === null || !("timestamp" in last) || !("role" in last)) {
    return { at: "absent" };
  }
  const dropped = new Set(
    entries.flatMap((entry) => {
      const message = entryMessage(entry);
      return message === undefined ? [] : failedCalls(message);
    })
  );
  let later = false;
  let tip: string | undefined;
  for (let index = entries.length - 1; index >= 0; index -= 1) {
    const entry = entries[index];
    const message = entryMessage(entry);
    if (message === undefined) continue;
    tip ??= typeof entry === "object" && entry !== null && "id" in entry ? String(entry.id) : "";
    if (message.role === last.role && message.timestamp === last.timestamp) {
      return later ? { at: "before" } : { at: "last", tip };
    }
    const failed =
      (message.role === "assistant" &&
        (message.stopReason === "error" || message.stopReason === "aborted")) ||
      (message.role === "toolResult" && dropped.has(String(message.toolCallId)));
    if (!failed) later = true;
  }
  return { at: "absent" };
}

/** A session's last decided conversion: a remote compaction's cut (`"cut"`), or a request with its
 *  key (undefined unless it ended at the branch's last message) and whether it came right after a
 *  cut. */
type Conversion = "cut" | { readonly key: string | undefined; readonly afterCut: boolean };

/** Each session's last decided conversion, by the session's `sessionManager`. It lives on
 *  `globalThis` as `decided` does, since only the copy that decides a request records it. */
const CONVERSIONS_KEY: unique symbol = Symbol.for("legion.pi-envoy.session-answers-conversions.v1");
const conversionsGlobal = globalThis as typeof globalThis & {
  [CONVERSIONS_KEY]?: WeakMap<object, Conversion>;
};
const conversions = conversionsGlobal[CONVERSIONS_KEY] ?? new WeakMap<object, Conversion>();
conversionsGlobal[CONVERSIONS_KEY] = conversions;

/** The decision of the newest request of each session to start a read, by the session's
 *  `sessionManager`: a promise that settles, and never rejects, once that request has decided or
 *  failed, which is never before every request of the session that started a read before it has.
 *  Each such request waits on the one before it (`decidedInTurn`), so the requests of one session
 *  decide one after another in the order they started, whatever order their reads settle in. On
 *  `globalThis` as `decided` is, since any copy of this extension may decide a request of the
 *  session. A change to its shape takes a new key (`.v2`). */
const DECIDING_KEY: unique symbol = Symbol.for("legion.pi-envoy.session-answers-deciding.v1");
const decidingGlobal = globalThis as typeof globalThis & {
  [DECIDING_KEY]?: WeakMap<object, Promise<void>>;
};
const deciding = decidingGlobal[DECIDING_KEY] ?? new WeakMap<object, Promise<void>>();
decidingGlobal[DECIDING_KEY] = deciding;

/** What one request's read hands on (`carriedAnswers`): its text, the list or the failure line,
 *  undefined when the read gave none; when the read gave them, what the people wrote in every item
 *  Dispatch sent inside the read's window (`SessionAnswersRead.words`) and where that window starts
 *  (`SessionAnswersRead.since`); when the read failed, why, from one of three sources: this copy's
 *  read gives `SessionAnswersRead.reason` with the cached list (`source: "cache"`) and with the
 *  failure line (`source: "failure"`), a read that threw gives its error's message with the
 *  failure line (the extension's `sessionAnswersText`), and a list an older copy rendered from its
 *  cache gives the sentence its read line names (`placedLegacy`), as that copy's renderer wrote it,
 *  ending with a full stop, `?` or `!`; whether Dispatch answered the read (`source: "fresh"`
 *  or `"omitted"`, or an older copy's list with no read line), which ends the session's failure
 *  episode (`episodes`); and whether that answer was an explicit omission at a cut
 *  (`source: "omitted"`), whose empty snapshot is no structured source for an affected legacy
 *  list after Stop (`safeSent`). */
export interface CarriedAnswers {
  readonly text: string | undefined;
  readonly words?: readonly string[] | undefined;
  readonly since?: string | undefined;
  readonly reason?: string | undefined;
  readonly answered?: boolean | undefined;
  readonly omittedAtCut?: boolean | undefined;
  readonly snapshot?: SessionAnswersSnapshot;
}

/** A read that gave text: what `showsNew` compares the newest answers message sent with. */
type ShownAnswers = CarriedAnswers & { readonly text: string };

/**
 * What `SessionAnswersRequest.read` hands on for `read`: its text, its `words` and `since`
 * whenever it gave them (a read that answered, or that gave the cached list), with its text or
 * without, since a read whose window holds no item still tells which items of the newest list
 * sent left it (`SESSION_ANSWERS_NO_ITEM`), the `reason` of a read that gave the cached list
 * (`source: "cache"`) or the failure line (`source: "failure"`), which the log names, and whether
 * Dispatch answered the read (`source: "fresh"`, or `"omitted"`: an explicit omission at a cut is
 * Dispatch's answer too), and whether it was that omission (`omittedAtCut`). A snapshot is
 * retained even when neither text nor words is present, so Stop can rebuild legacy lists from an
 * empty or expired structured cache. Without a snapshot, a read with neither text nor words gives
 * undefined. The extension's `sessionAnswersText` calls it, and so does
 * `session-answers-read.test.ts`, whose cases check on reads through the real
 * `readSessionAnswers` the rules by which `withSessionAnswers` keeps every list sent, so those
 * cases check the extension's own mapping.
 */
export function carriedAnswers(read: SessionAnswersRead): CarriedAnswers | undefined {
  if (read.text === undefined && read.words === undefined && read.snapshot === undefined) {
    return undefined;
  }
  const reason = read.source === "cache" || read.source === "failure" ? read.reason : undefined;
  const answered = read.source === "fresh" || read.source === "omitted";
  return {
    text: read.text,
    words: read.words,
    since: read.since,
    reason,
    answered,
    omittedAtCut: read.source === "omitted",
    ...(read.snapshot === undefined ? {} : { snapshot: read.snapshot }),
  };
}

/**
 * The custom type of the session entry (`pi.appendEntry`) that records one answers message a
 * main-loop request sent (`AnswersSent`): a list, the "no item" list, or the failure line. The copy
 * of this extension that decides a request writes one when it appends a message after the
 * request's last message (`SessionAnswersRequest.record`), and every later main-loop request of the
 * session, in this process or in one that resumed the session, rebuilds each message the branch
 * records at its old place (`withSessionAnswers`). Its bytes stay unchanged unless Stop withdrew
 * one of its message items. Oh My Pi builds no context message from a `custom` entry, so the model
 * reads each one only as a request carries it. An incompatible required shape takes a new custom
 * type. The optional structured snapshot is absent in records from older builds.
 */
export const ANSWERS_SENT_ENTRY = "envoy-answers-sent";

/** One answers message a request sent, as the session records it (`ANSWERS_SENT_ENTRY`'s data):
 *  `after`, the `messageKey` of the request's last message before the answers message was added,
 *  which every later request that still holds that message carries it right after; `blocks`, the
 *  exact text of each of its text blocks in order, of which there is at least one, which it is
 *  rebuilt from with no constant read again, so a later release that rewords the sentence still
 *  rebuilds the old bytes unless Stop withdrew an item; and `words`, the read's words when the
 *  read gave them (`CarriedAnswers.words`). Its kind is its first block's: a list, the "no item"
 *  list included, starts with `SESSION_ANSWERS_MARKER`, and the failure line with its own marker. */
export interface AnswersSent {
  readonly after: string;
  readonly blocks: readonly [string, ...string[]];
  readonly words?: readonly string[];
  /** Structured source for selective Stop withdrawal. Absent in records from older builds. */
  readonly snapshot?: SessionAnswersSnapshot;
}

/** The sentence every list a request appends carries as its second text block, the "no item"
 *  list's too. A newer list never takes an earlier one's place, since that would change bytes a
 *  request already sent: it goes after the last message, and this sentence tells the model that
 *  it replaces every earlier list and failure line, any a compaction summary repeats included. The
 *  list stays the first block, so its text stays the renderer's capped output and an older copy's
 *  check of the first block still finds the marker. The failure line carries no sentence. */
export const SESSION_ANSWERS_REPLACES =
  "This list replaces every earlier list of people's answers in this conversation, and every earlier line saying the list could not be read: read only the newest one as current.";

/** The first block of the list a request appends in place of taking a list out: when a read gives
 *  no text and its words show an item of the newest list sent withdrawn while its time is inside
 *  the read's window (`sessionAnswersChanged`), or the newest list sent is an older copy's, which
 *  has no words. Its entry records the read's words (`[]`), so a later read with no text compares
 *  equal and appends nothing. */
export const SESSION_ANSWERS_NO_ITEM = `${SESSION_ANSWERS_MARKER}\n\nNo item: every item an earlier list showed was withdrawn or is now older than 72 hours.`;

/** The sessions, by `sessionManager` and then session id (Oh My Pi keeps one `sessionManager` when
 *  it switches sessions), inside a failure episode: from the first read that failed
 *  (`CarriedAnswers.reason`) to the next read Dispatch answers (`CarriedAnswers.answered`, or an
 *  older copy's list with no read line). `SessionAnswersRequest.readFailed` is told on the first
 *  read of an episode, whether the request shows the model a message for it or not, and not again
 *  inside it, so a lasting failure, such as a Dispatch with no answers route or one that misses
 *  the read's deadline on every request, is one log line. On `globalThis` as `conversions` is. A
 *  change to its shape takes a new key (`.v2`). */
const EPISODES_KEY: unique symbol = Symbol.for("legion.pi-envoy.session-answers-episodes.v1");
const episodesGlobal = globalThis as typeof globalThis & {
  [EPISODES_KEY]?: WeakMap<object, Set<string>>;
};
const episodes = episodesGlobal[EPISODES_KEY] ?? new WeakMap<object, Set<string>>();
episodesGlobal[EPISODES_KEY] = episodes;

/** Sessions already told that an unsafe legacy list had no structured source. This tracks only
 *  the warning, not withdrawn message ids, and is shared by extension copies like `episodes`. */
const LEGACY_NOTICES_KEY: unique symbol = Symbol.for("legion.pi-envoy.answers-legacy-notices.v1");
const legacyNoticesGlobal = globalThis as typeof globalThis & {
  [LEGACY_NOTICES_KEY]?: WeakMap<object, Set<string>>;
};
const legacyNotices = legacyNoticesGlobal[LEGACY_NOTICES_KEY] ?? new WeakMap<object, Set<string>>();
legacyNoticesGlobal[LEGACY_NOTICES_KEY] = legacyNotices;

/** How the line naming the read that produced a list begins (`As read at <time>; this read failed:
 *  <reason>`), which `renderSessionAnswers` writes on the list's second line, under the marker,
 *  when it answers from the cache, and only then. */
const READ_LINE_PREFIX = "As read at ";

/** `text` without the line naming the read that produced it (`READ_LINE_PREFIX`). Two texts whose
 *  rest is the same show the same items. */
function withoutReadLine(text: string): string {
  const lines = text.split("\n");
  return lines[1]?.startsWith(READ_LINE_PREFIX) === true
    ? [lines[0], ...lines.slice(2)].join("\n")
    : text;
}

/** Why the read that produced `text` failed, as the line naming that read (`READ_LINE_PREFIX`)
 *  says it: the sentence after `this read failed: `, as the renderer wrote it. Undefined when
 *  `text` has no such line: a list rendered from a read Dispatch answered, or the failure line. */
function readLineFailure(text: string): string | undefined {
  const line = text.split("\n")[1];
  if (line?.startsWith(READ_LINE_PREFIX) !== true) return undefined;
  const failed = "; this read failed: ";
  const at = line.indexOf(failed);
  return at < 0 ? undefined : line.slice(at + failed.length);
}

/** Whether `text` is a list of what people wrote, rather than the failure line, which says the
 *  list could not be read and shows nothing a person wrote. */
function isList(text: string): boolean {
  return text.startsWith(SESSION_ANSWERS_MARKER);
}

/**
 * Whether `next` shows something `sent` did not: an item, an answer or comment a person changed,
 * an item a person retracted, or that the list could not be read. `sent` is the newest answers
 * message a request sent, as its entry records it (`AnswersSent`), read by its first block and
 * its words. The failure line, which a read gives when it has no list to give (a Dispatch config
 * error, a changed Dispatch URL, a cache whose every item aged out, a read that threw), is a
 * change after a list sent, so it is appended after the last message and the model reads that
 * this read failed rather than bytes sent before that look like a read that answered. A read that
 * fails but gives the cached list is a list: with the same items it appends nothing, the request
 * keeps the bytes sent, and only the log says that this read failed
 * (`SessionAnswersRequest.readFailed`). A list after a failure line sent is a change too. Two
 * failure lines show the same thing and differ only in their reason, so a failure line after one
 * sent appends nothing, and the one sent stays the newest message with its own reason, as a list
 * does with its read note.
 *
 * Between two lists, the two reads' words (`sessionAnswersWords`, one string per item Dispatch
 * sent inside the read's window, shown or left out by the list's character cap) answer it
 * (`sessionAnswersChanged`): an item new to `next`, or one whose words changed, is a change, so a
 * new item or an edit the cap leaves out still appends a list, and the model reads the new text
 * with its left-out line rather than the person's old words as current. An item `next` no longer
 * holds is a change while its time is inside `next`'s window, since a person retracted it or
 * Dispatch removed it, and no change once the window has left it behind.
 *
 * A list an older copy of this extension added has no words, and neither has its entry, which
 * records it as this copy's (`placedLegacy`), and then only its rendered text is left to compare.
 * The comparison there is deliberately crude: the texts are the same only when they differ in
 * nothing but the line naming the read, and every other difference counts as something new, so a
 * new list is appended after the last message. Reading that text more closely — by paragraph, or
 * cut into items, each without the line counting what the character cap left out — was tried
 * twice and defeated twice by an item whose own words read like the renderer's: a person's answer
 * quoting another item's first lines, or ending in a sentence of the cap line's shape, was taken
 * for something already shown, and what they wrote reached no request at all. A list appended
 * because only this read's note changed costs a list's worth of new bytes, on a path that lasts
 * only until every copy of this extension carries this change; a swallowed answer costs a
 * person's words. So this path pays the bytes. `addedBlocks` holds the same path's rule for a
 * read with no text, which appends the "no item" list after such a list whenever the read gives
 * words; the older-copy path is in both places, and goes from both.
 */
function showsNew(sent: AnswersSent, next: ShownAnswers): boolean {
  const [shown] = sent.blocks;
  if (isList(shown) !== isList(next.text)) return true;
  if (!isList(next.text)) return false;
  if (sent.words === undefined || next.words === undefined) {
    return withoutReadLine(shown) !== withoutReadLine(next.text);
  }
  return sessionAnswersChanged(sent.words, next.words, next.since);
}

/** Whether `value` is an array of strings. */
function isTexts(value: unknown): value is readonly string[] {
  return Array.isArray(value) && value.every((item) => typeof item === "string");
}

/** Whether `data` reads as an answers message sent (`AnswersSent`): `after` a string, `blocks`
 *  strings of which there is at least one and the first is a list or the failure line
 *  (`isSessionAnswersText`), and `words`, when set, strings. */
function isAnswersSent(data: unknown): data is AnswersSent {
  if (typeof data !== "object" || data === null) return false;
  if (!("after" in data) || typeof data.after !== "string") return false;
  if (!("blocks" in data) || !isTexts(data.blocks)) return false;
  const first = data.blocks[0];
  if (first === undefined || !isSessionAnswersText(first)) return false;
  if ("words" in data && data.words !== undefined && !isTexts(data.words)) return false;
  if (!("snapshot" in data) || data.snapshot === undefined) return true;
  const snapshot = data.snapshot;
  return (
    typeof snapshot === "object" &&
    snapshot !== null &&
    "items" in snapshot &&
    Array.isArray(snapshot.items) &&
    "options" in snapshot &&
    typeof snapshot.options === "object" &&
    snapshot.options !== null &&
    "now" in snapshot.options &&
    typeof snapshot.options.now === "number" &&
    "shown" in snapshot &&
    Array.isArray(snapshot.shown) &&
    Number.isFinite(snapshot.options.now)
  );
}

/** A structured list with only Stop-withdrawn message items removed. All other kinds and ids,
 *  including a person's identical words on another item, retain their normal rendering. */
function withoutWithdrawn(
  carried: CarriedAnswers | undefined,
  withdrawn: ReadonlySet<string>
): CarriedAnswers | undefined {
  const snapshot = carried?.snapshot;
  if (snapshot === undefined || withdrawn.size === 0) return carried;
  let items: SessionAnswersSnapshot["items"][number][] | undefined;
  for (const [index, item] of snapshot.items.entries()) {
    if (item.kind === "message" && withdrawn.has(item.id)) {
      items ??= snapshot.items.slice(0, index);
    } else {
      items?.push(item);
    }
  }
  if (items === undefined) return carried;
  const removed = snapshot.items.length - items.length;
  const inWindow = sessionAnswersWithinWindow(snapshot.items, snapshot.options.now);
  // The renderer already knows the server-omitted tail expired if any original item did.
  // Removing that item must not make the older tail count again.
  const tailExpired = inWindow.length !== snapshot.items.length;
  const options = {
    ...snapshot.options,
    total: tailExpired
      ? items.length
      : Math.max(0, (snapshot.options.total ?? snapshot.items.length) - removed),
  };
  const rendered = renderSessionAnswers(items, options);
  return {
    ...carried,
    text:
      rendered.text ??
      (carried?.reason === undefined || options.withoutCommand === true
        ? undefined
        : sessionAnswersFailureLine(carried.reason)),
    ...sessionAnswersWindow(items, options.now),
    snapshot: { items, options, shown: rendered.shown },
  };
}

/** Whether a record actually showed a withdrawn message, or an older record's comparison words
 *  name one when no shown identities were recorded. */
function hasWithdrawnWord(sent: AnswersSent, withdrawn: ReadonlySet<string>): boolean {
  if (sent.snapshot !== undefined) {
    return sent.snapshot.shown.some((item) => item.kind === "message" && withdrawn.has(item.id));
  }
  return (
    sent.words?.some((word) => {
      const item = decodeSessionAnswerWord(word);
      return item?.kind === "message" && item.id !== undefined && withdrawn.has(item.id);
    }) === true
  );
}

/** Whether `carried` is a structured source for a legacy list a Stop affected: it has a snapshot,
 *  and is no explicit omission at a cut (`omittedAtCut`), whose empty snapshot shows no list. */
function hasStructuredSource(
  carried: CarriedAnswers | undefined
): carried is CarriedAnswers & { readonly snapshot: SessionAnswersSnapshot } {
  return carried?.snapshot !== undefined && carried.omittedAtCut !== true;
}

/** A recorded list safe to rebuild. Structured records retain every unrelated item. Legacy
 *  records cannot be split safely, so an affected one uses this request's safe structured list;
 *  an explicit omission at a cut is no such list, so without one the record is left out. */
function safeSent(
  sent: AnswersSent,
  withdrawn: ReadonlySet<string>,
  carried: CarriedAnswers | undefined
): AnswersSent | undefined {
  if (!isList(sent.blocks[0]) || withdrawn.size === 0) return sent;
  if (sent.snapshot === undefined) {
    if (sent.words !== undefined && !hasWithdrawnWord(sent, withdrawn)) return sent;
    if (!hasStructuredSource(carried)) return undefined;
    return {
      after: sent.after,
      blocks:
        carried.text !== undefined && !isList(carried.text)
          ? [carried.text]
          : [carried.text ?? SESSION_ANSWERS_NO_ITEM, ...sent.blocks.slice(1)],
      words: carried.words,
      snapshot: carried.snapshot,
    };
  }
  if (!hasWithdrawnWord(sent, withdrawn)) return sent;
  const filtered = withoutWithdrawn(
    { text: sent.blocks[0], words: sent.words, snapshot: sent.snapshot },
    withdrawn
  );
  return {
    after: sent.after,
    blocks: [filtered?.text ?? SESSION_ANSWERS_NO_ITEM, ...sent.blocks.slice(1)],
    words: filtered?.words,
    snapshot: filtered?.snapshot,
  };
}

/**
 * `messages` with every answers message the branch `entries` record (`ANSWERS_SENT_ENTRY`)
 * rebuilt from its blocks right after the last message whose `messageKey` is its `after`, several
 * after one message (a retried request's) in branch order, and those entries in branch order
 * (`present`); undefined when the request holds none of them. An entry whose message the request
 * no longer holds, because a compaction summarized it or the branch moved, is left out of both. An
 * entry whose data does not read as one (`isAnswersSent`) is passed over, with no error and no log:
 * that costs a byte change only after a change of the entry's shape, which takes a new custom type.
 */
function rebuilt(
  messages: readonly unknown[],
  entries: readonly unknown[],
  withdrawn: ReadonlySet<string>,
  carried: CarriedAnswers | undefined
):
  | {
      readonly messages: unknown[];
      readonly present: readonly AnswersSent[];
      readonly omittedLegacy: boolean;
    }
  | undefined {
  const recorded = customEntries(entries, ANSWERS_SENT_ENTRY).filter(isAnswersSent);
  if (recorded.length === 0) return undefined;
  const lastAt = new Map<string, number>();
  for (const [index, message] of messages.entries()) lastAt.set(messageKey(message), index);
  const after = new Map<number, AnswersSent[]>();
  const present: AnswersSent[] = [];
  let omittedLegacy = false;
  for (const recordedSent of recorded) {
    const index = lastAt.get(recordedSent.after);
    if (index === undefined) continue;
    // Compare the read with what was sent, not with this request's sanitized rendering. The
    // removal still appends one new current list, even though no old list may repeat its body.
    present.push(recordedSent);
    const sent = safeSent(recordedSent, withdrawn, carried);
    if (sent === undefined) {
      omittedLegacy = true;
      continue;
    }
    const there = after.get(index);
    if (there === undefined) after.set(index, [sent]);
    else there.push(sent);
  }
  if (present.length === 0) return undefined;
  const withSent: unknown[] = [];
  for (const [index, message] of messages.entries()) {
    withSent.push(message);
    for (const sent of after.get(index) ?? []) withSent.push(userTextMessage(...sent.blocks));
  }
  return { messages: withSent, present, omittedLegacy };
}

/**
 * The failure episode rule for `carried`, the read a request is decided with (this copy's own, or
 * an older copy's list): a read Dispatch answered ends the session's episode (`episodes`); the
 * first failed read of an episode tells `request.readFailed` why it failed, and whether the
 * request appends a message for it (`shown`); a later failed read of the same episode tells
 * nothing. The model reads a failure only in a message a request appends: the failure line, or
 * the cached list when it shows something new, whose read line names it. A failed read that gives
 * the cached list with the same items, or a failure line after one already sent, keeps the
 * messages sent, which do not name this read's failure, and then only the log says it.
 */
function tellFailure(
  carried: CarriedAnswers | undefined,
  request: SessionAnswersRequest,
  shown: boolean
): void {
  if (carried?.answered === true) {
    episodes.get(request.session)?.delete(request.id);
    return;
  }
  const reason = carried?.reason;
  if (reason === undefined) return;
  const failing = episodes.get(request.session) ?? new Set<string>();
  episodes.set(request.session, failing);
  if (failing.has(request.id)) return;
  failing.add(request.id);
  request.readFailed(reason, shown);
}

/**
 * `messages` for a request made while a compaction may be converting the conversation: the read's
 * text after the last message, as a request that holds no answers message sent appends it
 * (`addedBlocks`), with none of the messages sent rebuilt and nothing recorded; undefined when the
 * read gave no text. A remote compaction keeps only as many messages of its whole conversion as
 * its cut's conversion holds, so a message before the cut would push one out. A main-loop request
 * beside a running speculative compaction therefore carries none of the messages sent where they
 * went, and its bytes differ from the request before it from the first of them on: the known
 * limit of this path. The next request made with no compaction running rebuilds every message
 * sent whose anchor it holds, and compares its read with the newest of them, so a change this path
 * showed is appended again.
 */
function whileCompacting(
  messages: readonly unknown[],
  carried: CarriedAnswers | undefined,
  request: SessionAnswersRequest
): unknown[] | undefined {
  const added = addedBlocks([], carried);
  tellFailure(carried, request, added !== undefined);
  return added === undefined ? undefined : [...messages, userTextMessage(...added)];
}

/** The blocks of the answers message `carried` appends after `present`, the answers messages sent
 *  that the request holds, in branch order, under `withAnswersSent`'s rule; undefined when it
 *  appends none. */
function addedBlocks(
  present: readonly AnswersSent[],
  carried: CarriedAnswers | undefined
): AnswersSent["blocks"] | undefined {
  const text = carried?.text;
  if (carried !== undefined && text !== undefined) {
    const next = { ...carried, text };
    const newest = present.at(-1);
    if (newest !== undefined && !showsNew(newest, next)) return undefined;
    return isList(text) ? [text, SESSION_ANSWERS_REPLACES] : [text];
  }
  const words = carried?.words;
  if (words === undefined) return undefined;
  const list = present.findLast((sent) => isList(sent.blocks[0]));
  return list !== undefined &&
    (list.words === undefined || sessionAnswersChanged(list.words, words, carried?.since))
    ? [SESSION_ANSWERS_NO_ITEM, SESSION_ANSWERS_REPLACES]
    : undefined;
}

/**
 * `messages` for a main-loop request with `carried`, the read it is decided with, under the one
 * rule this copy's own reads and an older copy's list (`placedLegacy`) both follow. Every answers
 * message the branch `entries` record whose anchor the request holds is rebuilt where it went,
 * with its bytes (`rebuilt`), and one is appended after the last message only when the read shows
 * a change against them (`addedBlocks`):
 *
 * - a read with text appends it when the request holds none of them, or when it shows something
 *   the newest of them did not (`showsNew`): a list with `SESSION_ANSWERS_REPLACES` as its second
 *   block, the failure line alone;
 * - a read with no text that gives words appends the "no item" list (`SESSION_ANSWERS_NO_ITEM`)
 *   when the newest list among them shows an item those words no longer hold while its time is
 *   inside the read's window (`sessionAnswersChanged`), or is an older copy's, which has no words.
 *   An item that only aged out appends nothing, and so does a read when nothing was listed before,
 *   and a failure line sent after the newest list stays the newest message: a recovery to an empty
 *   window has nothing new to say;
 * - a read with neither text nor words (Dispatch off, or no answers route and nothing cached)
 *   appends nothing.
 *
 * The message appended is recorded (`request.record`) with the key of the request's last message
 * and the read's words, so the next request rebuilds it right after that message and compares its
 * own read with it; the request carries it whether or not the write happened. The read's failure
 * episode is told whether a message is appended (`tellFailure`). Undefined when the request
 * carries no answers message at all.
 */
function withAnswersSent(
  messages: readonly unknown[],
  entries: readonly unknown[],
  carried: CarriedAnswers | undefined,
  request: SessionAnswersRequest,
  withdrawn: ReadonlySet<string>,
  omittedLegacy = false
): unknown[] | undefined {
  const sent = rebuilt(messages, entries, withdrawn, carried);
  const omitted = omittedLegacy || sent?.omittedLegacy === true;
  if (omitted) {
    const warned = legacyNotices.get(request.session) ?? new Set<string>();
    legacyNotices.set(request.session, warned);
    if (!warned.has(request.id)) {
      warned.add(request.id);
      request.legacyOmitted?.();
    }
  }
  const current =
    omitted && carried?.text === undefined
      ? {
          ...carried,
          text: sessionAnswersFailureLine(
            "an older reference list could not be rebuilt after Stop withdrew a message"
          ),
        }
      : carried;
  const added = addedBlocks(sent?.present ?? [], current);
  tellFailure(carried, request, added !== undefined);
  if (added === undefined) return sent?.messages;
  const words = current?.words;
  request.record({
    after: messageKey(messages.at(-1)),
    blocks: added,
    ...(words === undefined ? {} : { words }),
    ...(current?.snapshot === undefined ? {} : { snapshot: current.snapshot }),
  });
  return [...(sent?.messages ?? messages), userTextMessage(...added)];
}

/** `messages` decided with `carried`: through the compaction path (`whileCompacting`) when
 *  `compacting`, else through the rule over the answers messages the branch `entries` record
 *  (`withAnswersSent`), the only path that calls `entries`. `withSessionAnswers` hands it the
 *  branch read again after the read, once every earlier request of the session has decided
 *  (`decidedInTurn`); `placedLegacy`, which awaits nothing, the branch as it is. A result is added
 *  to `decided`, so no other copy of this extension decides the request again. */
function decide(
  messages: readonly unknown[],
  entries: () => readonly unknown[],
  carried: CarriedAnswers | undefined,
  request: SessionAnswersRequest,
  compacting: boolean,
  omittedLegacy = false
): unknown[] | undefined {
  const branch = entries();
  const withdrawn = withdrawnMessages(request.withdrawals?.() ?? branch);
  let current = carried;
  if (
    withdrawn.size > 0 &&
    carried?.snapshot !== undefined &&
    carried.text === undefined &&
    carried.words === undefined
  ) {
    // An unavailable read is not an answered empty read. Normalize its structured source only
    // for Stop filtering; without a withdrawal, every ordinary prompt prefix stays unchanged.
    current = {
      ...carried,
      ...sessionAnswersWindow(carried.snapshot.items, carried.snapshot.options.now),
    };
  }
  const safe = withoutWithdrawn(current, withdrawn);
  const result = compacting
    ? whileCompacting(messages, safe, request)
    : withAnswersSent(
        messages,
        branch,
        safe,
        request,
        withdrawn,
        omittedLegacy && withdrawn.size > 0
      );
  if (result !== undefined) decided.add(result);
  return result;
}

export interface SessionAnswersRequest {
  /** The session's branch entries (`sessionManager.getBranch`), or undefined once the host is on
   *  another session than the one the request was built from (`id`), whose branch holds none of
   *  this request's answers messages. `withSessionAnswers` reads it before the read, for where the
   *  request ends (`branchPosition`), and again after it, once every earlier request of the
   *  session has decided, for every answers message an earlier request of the session sent
   *  (`ANSWERS_SENT_ENTRY`); when the second read gives undefined, the request decides from the
   *  first. */
  readonly branch: () => readonly unknown[] | undefined;
  /** The branch that owns the answers list, when it differs from this conversation's branch.
   *  A task subagent reads its parent's Stop records, including changes while the read waits. */
  readonly withdrawals?: () => readonly unknown[] | undefined;
  /** The session the request is for (its `sessionManager`): the key of its last conversion, and
   *  with `id` the key of its failure episode. */
  readonly session: object;
  /** The session's id (`sessionManager.getSessionId`) as the request began: with `session`, the
   *  key of its failure episode. */
  readonly id: string;
  /** Whether Oh My Pi is compacting the session now: the live `AgentSession`'s `isCompacting`, or
   *  its `compactionSpeculation` reading `"running"`. */
  readonly compacting: () => boolean;
  /** This request's read (`carriedAnswers`): the list or the failure line, a read with no text
   *  that still gives its words or structured snapshot, or undefined when it gave none. A read
   *  with text is appended when it shows something the newest answers message sent did not;
   *  a read with no text appends the "no item" list when its words show that the newest list
   *  includes an item withdrawn inside the window; any other read appends nothing
   *  (`withAnswersSent`). */
  readonly read: () => Promise<CarriedAnswers | undefined>;
  /** Records in the session the answers message this request appends after its last message
   *  (`ANSWERS_SENT_ENTRY`), so every later request of the session, in this process or in one
   *  that resumed the session, rebuilds it where it went with the bytes it carried. Called at
   *  most once per request, only by the copy that decided the request: after its read and after
   *  every earlier request of the session that read has decided, or at once for a list an older
   *  copy added (`placedLegacy`), and never while a compaction may be converting the
   *  conversation. The request carries the message whether or not the write happened: the
   *  extension writes nothing when the host moved to another session while the read waited, since
   *  the entry belongs to the session the request was built from, and logs that, or a write that
   *  failed. */
  readonly record: (entry: AnswersSent) => void;
  /** Told why a read failed (`CarriedAnswers.reason`) on the first failed read of the session's
   *  failure episode (`episodes`), and whether this request shows the model a message for it
   *  (`shown`: the failure line, or the cached list when it shows something new, appended after
   *  the last message) or keeps the answers messages sent, which do not name this read's failure.
   *  Not told again until a read of the session has answered (`CarriedAnswers.answered`, or an
   *  older copy's list with no read line), so a lasting failure, such as a Dispatch with no
   *  answers route, is told once, shown or not. The extension logs it. */
  readonly readFailed: (reason: string, shown: boolean) => void;
  /** Told once per session when an unsafe legacy list has no structured source and is omitted
   *  from this request. The current list, the omission notice or the failure line still goes
   *  through the normal rule. */
  readonly legacyOmitted?: () => void;
}

/**
 * The messages one main-loop provider request carries, with what people wrote to the session as
 * separate user messages. Later requests retain their positions and bytes unless Stop withdrew
 * a listed message. Every appended answers message is recorded in the session
 * (`ANSWERS_SENT_ENTRY`, through `request.record`),
 * except while a compaction may be converting the conversation (below), and each later request
 * rebuilds every one whose anchor it still holds right after that message, from the blocks
 * recorded (`withAnswersSent`). A read that shows a change appends one more message after the last
 * message and records it: a list, when the request holds no message sent or the list shows
 * something the newest of them did not, with the sentence `SESSION_ANSWERS_REPLACES` as its second
 * block, so the model reads only the newest as current; the failure line, when the request holds
 * no message sent or the newest is a list, so a run of failed reads appends it once; the "no item"
 * list (`SESSION_ANSWERS_NO_ITEM`), when a read with no text shows an item of the newest list sent
 * withdrawn inside the window. Nothing else is appended: a failed read that gives the cached list
 * with the same items keeps the bytes sent, and a recovery to an empty window keeps the failure
 * line sent as the newest message. Except for Stop filtering, a request whose read shows nothing
 * new carries the same bytes as the request before it. Other changes preserve those bytes up to a new
 * message, and the first request of a process that resumed the session rebuilds the same messages
 * from the session file. An answers message whose anchor a compaction summarized, or that the
 * branch moved away from, leaves the request and the comparison, so the next read with text goes
 * after the last message. The first failed read of a failure episode is told to
 * `request.readFailed`, which the extension logs, and not again until a read answers.
 *
 * The branch is read before the read, for where the request ends (`branchPosition`), and again
 * after it, for the answers messages sent, once every earlier request of the session has decided
 * (`deciding`): the request starts its read at once, and decides when both its read and the
 * decision of the request before it have settled (`decidedInTurn`). Oh My Pi does not wait for
 * the `context` handler of a run that was stopped: it races the handler against the run and drops
 * what the handler returns, and the handler goes on to its read and its record. The next run's
 * request can start while that read is still open; in this order it decides after the stopped
 * one, rebuilds the message that one appended where it went, and appends only what that message
 * did not show, so a stopped request whose handler goes on and the request after it never both
 * append the same change, whichever read settles first. A read waits on Dispatch at most its
 * deadline (800 ms, `readSessionAnswers`), and the reads of the requests before this one started
 * before its own, so this request waits on them about as long as on its own read. The second read
 * of the branch is of the session the request was built from: once the host is on another,
 * `request.branch` gives undefined, and the request decides from the branch as it began, and the
 * extension's `record` writes nothing.
 *
 * While a compaction may be converting the conversation (`request.compacting`, or the request
 * right after a remote compaction's cut) the request carries none of the messages sent, and the
 * read's text goes after the last message and is not recorded (`whileCompacting`): such a
 * request's bytes differ from the request before it from the first message sent on, this path's
 * known limit. Undefined when the request carries no answers message: the read appends nothing and
 * the request holds no message sent, or one of these, for which `read` is not called and which
 * takes no place in that order:
 *
 * - another copy of this extension already decided this request: it added its answers messages
 *   (and passed on the array it returned), or it read and found none to carry, or the request is
 *   one of those below;
 * - a side turn, whose last message must stay its prompt and which must not wait on a read;
 * - the handoff prompt, whose last message must stay that prompt;
 * - a conversion of the conversation up to a remote compaction's cut: it ends at a message the
 *   branch holds a later one after (`branchPosition`);
 * - a remote compaction's whole conversion when it keeps no tail: then it converts the same
 *   messages as its cut, both ending at the branch's last message, so the second of the two is a
 *   repeat of the conversion before it, over the same branch, while the session compacts. With no
 *   list on that one, the compaction keeps no list whatever the first carried:
 *     const ve = (await this.convertMessagesToLlm(Se, ce, pe)).length;
 *     const Re = await this.agent.buildSideRequestContext(await this.convertMessagesToLlm([...Se, ...le], ce, pe));
 *     for (let Ue = 0;Le < Re.messages.length && Ue < ve; Le++) ...
 *     return { ...Re, messages: Re.messages.slice(0, Le) };
 *   A repeat right after a cut is the main loop's next request beside a speculative compaction
 *   with a tail, whose whole conversion it matches, and carries the read's list.
 *
 * No answers message is ever at the head, and none is ever merged into a message of the
 * conversation, whose bytes and cache anchors are the conversation's. Oh My Pi marks a message a
 * `context` handler adds as per-call, and its Anthropic placement puts no cache anchor on a
 * per-call message, so every byte before the message a change appends, the messages sent before
 * it included, is the cached prefix of the request before it.
 */
export function withSessionAnswers(
  messages: readonly unknown[],
  request: SessionAnswersRequest
): Promise<unknown[] | undefined> {
  return withAnswersContext(messages, request, false);
}

/** The common request path, including an unsafe rendered list removed from an older copy. */
async function withAnswersContext(
  messages: readonly unknown[],
  request: SessionAnswersRequest,
  unsafeLegacy: boolean
): Promise<unknown[] | undefined> {
  if (decided.has(messages)) return undefined;
  decided.add(messages);
  if (endsWithSessionAnswers(messages)) return placedLegacy(messages, request, unsafeLegacy);
  if (
    isSideTurn(messages) ||
    hostText(messages.at(-1), "user")?.startsWith(HANDOFF_PROMPT) === true
  ) {
    return undefined;
  }
  const entries = request.branch() ?? [];
  const position = branchPosition(messages, entries);
  const previous = conversions.get(request.session);
  if (position.at === "before") {
    conversions.set(request.session, "cut");
    return undefined;
  }
  // What the request converted, for telling a repeat of it apart: the branch's last message and
  // each message's role and timestamp.
  const key =
    position.at === "last" ? [position.tip, ...messages.map(messageKey)].join("\n") : undefined;
  conversions.set(request.session, { key, afterCut: previous === "cut" });
  if (
    key !== undefined &&
    typeof previous === "object" &&
    previous.key === key &&
    !previous.afterCut &&
    request.compacting()
  ) {
    return undefined;
  }
  const earlier = deciding.get(request.session);
  const decision = decidedInTurn(messages, entries, earlier, previous, request, unsafeLegacy);
  deciding.set(
    request.session,
    decision.then(
      () => undefined,
      () => undefined
    )
  );
  return decision;
}

/**
 * `messages` for a request that read, decided in its turn among the session's requests: it starts
 * `request.read` at once, and decides once both that read and `earlier`, the decision of the
 * session's request before it (`deciding`), have settled, whichever settles first, with the branch
 * read again then; with `entries`, the branch as the request began, when the second read gives
 * undefined because the host is on another session. A read that throws still waits on `earlier`
 * before this decision fails with its error, so the request after it never decides ahead of the
 * one before it. `previous` is the session's conversion before this request (`conversions`):
 * right after a remote compaction's cut, the request goes through the compaction path.
 */
async function decidedInTurn(
  messages: readonly unknown[],
  entries: readonly unknown[],
  earlier: Promise<void> | undefined,
  previous: Conversion | undefined,
  request: SessionAnswersRequest,
  unsafeLegacy: boolean
): Promise<unknown[] | undefined> {
  const [read] = await Promise.allSettled([request.read(), earlier]);
  if (read.status === "rejected") throw read.reason;
  const compacting = previous === "cut" || request.compacting();
  return decide(
    messages,
    () => request.branch() ?? entries,
    read.value,
    request,
    compacting,
    unsafeLegacy && !hasStructuredSource(read.value)
  );
}

/**
 * The request an older copy of this extension, which puts the list after the last message of
 * every request, already gave its list: that list stands in for this copy's read, with no read of
 * this copy's own, and the request without it goes through the same rule as this copy's reads
 * (`withAnswersSent`), or the compaction path (`whileCompacting`). So the messages sent are
 * rebuilt where they went, and the older copy's list is appended, and recorded as this copy's
 * message with the sentence, only when it shows something the newest message sent did not. The
 * older copy decided which requests carry one. A list it rendered from its cache names the failed
 * read on its second line (`As read at …; this read failed: …`); that failure is the read's
 * `reason` (`readLineFailure`), so `readFailed` is told it under the same episode rule as this
 * copy's own reads. Every renderer writes a list without that line only for a read Dispatch
 * answered, so such a list ends the session's failure episode, as this copy's own answered read
 * does, and the next failure an older copy's list names is told again. An older copy's failure
 * line names no reason here and ends no episode.
 *
 * Without a Stop withdrawal it decides at once, with no await, from the branch as it is, and
 * takes no place in the session's read order (`deciding`). After Stop it discards the rendered
 * list and uses this copy's ordered read path. If that read has no structured source, and an
 * explicit omission at a cut is none (`decidedInTurn`), the discarded list follows the same
 * warning and failure fallback as an unsafe recorded list.
 */
function placedLegacy(
  messages: readonly unknown[],
  request: SessionAnswersRequest,
  unsafeLegacy: boolean
): unknown[] | undefined | Promise<unknown[] | undefined> {
  const last = messages.at(-1);
  const text = leadingText(last, "user");
  // The list a copy adds is stamped 0 (`userTextMessage`); a person's own message quoting the
  // marker is theirs, never moved.
  const added =
    typeof last === "object" && last !== null && "timestamp" in last && last.timestamp === 0;
  if (text === undefined || !added) return undefined;
  // An older copy's rendered list has no structured source. Read through this copy rather than
  // accept it as a read when a local Stop could have withdrawn one of its messages.
  if (withdrawnMessages(request.withdrawals?.() ?? request.branch() ?? []).size > 0) {
    const clean = messages.slice(0, -1);
    return withAnswersContext(clean, request, unsafeLegacy || isList(text)).then(
      (result) => result ?? clean
    );
  }
  const recorded = conversions.get(request.session);
  const compacting = (typeof recorded === "object" && recorded.afterCut) || request.compacting();
  const reason = readLineFailure(text);
  const carried: CarriedAnswers = {
    text,
    reason,
    answered: reason === undefined && isList(text),
  };
  return decide(messages.slice(0, -1), () => request.branch() ?? [], carried, request, compacting);
}
