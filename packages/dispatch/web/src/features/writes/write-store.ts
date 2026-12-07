import { DISPATCH_LOGIN_CHANGED } from "@legion/contracts/dispatch-api-constants";
import { type QueryClient, useQueryClient } from "@tanstack/react-query";
import { useRef, useSyncExternalStore } from "react";

import {
  ApiError,
  api,
  goesUnderKey,
  type WriteBounds,
  type WriteMethod,
  type WriteRequest,
} from "../../api/client";
import { askSignInAgain } from "../../api/query-client";
import type { AuthenticatedUser } from "../../api/types";
import { endNamedWrite } from "../../lib/browser-timings";
import { newSendKey } from "../../lib/send-key";
import { isConflict } from "./conflicts";
import { indexedDbFiles, type KeptFiles } from "./kept-files";
import {
  endedWithoutVerdict,
  KEYED_SEND_ATTEMPT_MS,
  retriesUnderItsKey,
  SEND_DEADLINE_MS,
  SendStoppedError,
  WriteDiscardedError,
  writeUnderKey,
} from "./keyed-write";
import type { Shape } from "./tab-storage";
import {
  KEPT_SEND_RESUME_MS,
  type KeptState,
  type KeptWrite,
  keptRefusal,
  keptRequest,
  type Presentation,
  refusalFrom,
  requestFrom,
  resumesOnItsOwn,
  type WriteStorage,
  writeStorage,
} from "./write-storage";

/** Where a write stands: waiting its turn behind an earlier write to its target (`queued`), out
 *  within its deadline (`sending`), out past it (`late`, `stopping` once the reader pressed Stop
 *  trying), refused - by Dispatch, or stopped - and not yet retried or discarded, or made: Dispatch
 *  answered it, and its kind shows the answer until it lets it go (`WriteKind.keepsMade`). A
 *  refused one is `claimed` while a surface shows it (`WriteSpec.inline`) or settles its
 *  conflict with the reader (`WriteKind.claims`, `Writes.claim`). The shell's line leaves it
 *  to that surface. */
export type WriteState =
  | { readonly status: "queued" }
  | { readonly status: "sending" }
  | { readonly status: "late"; readonly stopping: boolean }
  | { readonly status: "refused"; readonly refusal: Error; readonly claimed: boolean }
  | { readonly status: "made"; readonly answer: unknown };

/** A write apart from where it stands: its key, its kind and its kind's record (`detail`), the
 *  login of the person who pressed it (stamped at the press, never again), whether it goes under
 *  its key, what it is called and where it shows, and the target its line is ordered on. */
export interface WriteBase<D = unknown> {
  readonly id: number;
  readonly key: string;
  /** The key it went under at its press, or at a Retry that made it again under a new key:
   *  `key`, but for a write its kind made in its place (`WriteKind.fallback`), which goes under a
   *  key of its own and keeps this one. What a surface that holds its press knows it by
   *  (`useKeyedWrite`). */
  readonly pressedKey: string;
  readonly kind: string;
  readonly login: string | undefined;
  /** Whether the request it makes goes under its key (`goesUnderKey`): a `POST` or a `PATCH`,
   *  whose Retry after it ended without Dispatch's verdict asks again under that key, and not a
   *  `PUT` or a `DELETE`, which sends none, nor a write whose spec says it goes under none
   *  (`WriteSpec.keyed`). Read from what its spec names at the press (`WriteSpec`), never from
   *  what goes out later, since a write can end stopped before any attempt of it sends a
   *  request; kept with it (`KeptWrite.keyed`), so a reload reads it back. */
  readonly keyed: boolean;
  readonly label: string;
  readonly presentation: Presentation;
  readonly target: string | undefined;
  /** The issue the write changes, where it names one: its press's (`WriteSpec.issue`), or the
   *  issue of a request under `/api/v1/issues/{key}`, known from the press for a write made from
   *  its request and from its first attempt's request for one made by an attempt. It is kept with
   *  the write, so one resumed after a reload names it again, and one kept before the issue was
   *  kept names the issue of its kept request's path. A write of an issue is told to that issue's
   *  listeners from going out to settling (`onIssueWrite`). */
  readonly issue: string | undefined;
  readonly pressedAt: number;
  /** Its place in its target's line, in the order writes joined it; a Retry joins at the back. */
  readonly joined: number;
  /** Whether an attempt of it under its key has gone out. One that has not was never sent, so
   *  while it waits its turn it reads "Waiting to send" and is the reader's to discard. */
  readonly sent: boolean;
  /** How much of an upload's body its current attempt has sent, in percent; `undefined` for a
   *  write with no body going up. */
  readonly uploaded: number | undefined;
  /** Whether an attempt of it has ended without Dispatch's verdict - a connection that failed, an
   *  attempt gone silent, a 5xx - so it is being tried again, not still on its first try. */
  readonly retried: boolean;
  /** Whether its person's sign-out in another tab of this browser is out, which holds it - no
   *  attempt of it starts - until that tab says how it ended or stops saying it is out
   *  (`Writes.holdFor`). */
  readonly signingOutElsewhere: boolean;
  readonly detail: D;
}

/** One write the store holds, from its press until Dispatch answers it and its refusal is retried
 *  or discarded. */
export type Write<D = unknown> = WriteBase<D> & WriteState;

/** Whether `write` may still reach Dispatch: waiting its turn, or out, within its deadline or
 *  past it and still being tried. A refused or discarded write is not. */
export function isLive(write: Write): boolean {
  return write.status === "queued" || write.status === "sending" || write.status === "late";
}

/** `write` apart from where it stands, for a new state to be put on. */
function baseOf<D>(write: Write<D>): WriteBase<D> {
  const { detail, id, issue, joined, key, keyed, kind, label, login, presentation } = write;
  const { pressedAt, pressedKey, retried, sent, signingOutElsewhere, target, uploaded } = write;
  return {
    detail,
    id,
    issue,
    joined,
    key,
    keyed,
    kind,
    label,
    login,
    presentation,
    pressedAt,
    pressedKey,
    retried,
    sent,
    signingOutElsewhere,
    target,
    uploaded,
  };
}

/** One attempt of a write, under the bounds the store gives it: its key, its login and its
 *  deadline. */
export type Attempt<T> = (bounds: WriteBounds) => Promise<T>;

/**
 * A kind of write: what its record is (`D`) and how it is kept (`K`), checked as a reload reads it
 * (`kept`), and what the store does for it beyond making it. Every kind is defined once
 * (`defineWriteKind`), so a reload finds any kept write's kind by its `name`.
 */
export interface WriteKind<D, K = D> {
  readonly name: string;
  readonly kept: Shape<K>;
  /** The record as it is kept; left out, the record itself. */
  readonly keep?: (detail: D) => K;
  /** The record a kept one names; left out, the kept one itself. */
  readonly restore?: (kept: K) => D;
  /** One attempt of a write of this kind a reload took up, from its record and the request it
   *  last went out as; left out, that request verbatim. `undefined` has nothing to make, and the
   *  write is let go. */
  readonly resume?: (detail: D, request: WriteRequest | null) => Attempt<unknown> | undefined;
  /** This write's composer cannot be remounted after a reload. The shell then owns its Retry
   *  and offers its draft to copy on any refusal. */
  readonly recoverInIndicator?: (detail: D) => boolean;
  /** The write to make in place of one of this kind Dispatch refused `refusal`, from its record
   *  (`detail`): its record and the request it makes, the same change put the way a build of
   *  Dispatch that cannot read the refused request takes it. The store asks before it reads the
   *  refusal as a verdict or not, whatever answered the write's attempts before, so a press, a
   *  Retry and a reload's take-up alike go on as that write: in the write's own place in its
   *  line, and under a new key, since Dispatch answers every attempt under the old one with the
   *  refusal it kept. A write the reader stopped meanwhile ends stopped as that write instead,
   *  nothing of it sent, for a Retry to send. The shell's line and a reload hold that write from
   *  then on, and each of its refusals is asked about too, so a kind answers `undefined` for a
   *  write it made this way. Only for a kind whose writes are made from their request alone
   *  (`WriteSpec.request`, no `resume`), with no file. Left out, or `undefined`, the refusal
   *  stands. */
  readonly fallback?: (
    detail: D,
    refusal: Error
  ) => { readonly detail: D; readonly request: WriteRequest } | undefined;
  /** What a write of this kind that landed refreshes, whether or not a surface awaits it:
   *  `answer` is Dispatch's, `null` for a landing it had no answer to give for, and `awaited`
   *  says whether the surface that made it is still waiting for it. Left out, every query is read
   *  again for a write no surface awaits and for a landing without an answer. */
  readonly landed?: (
    client: QueryClient,
    write: Write<D>,
    answer: unknown,
    awaited: boolean
  ) => void;
  /** What a write of this kind undoes once it is refused, discarded or dropped. */
  readonly undone?: (client: QueryClient, write: Write<D>) => void;
  /** Whether a surface takes `refusal`, a conflict only the reader can settle (`isConflict`), to
   *  settle with them: a page that shows what the write was of, which keeps the reader's text
   *  beside it. A claimed write stays, kept for a reload as any refusal is, but `claimed`: the
   *  shell's line leaves it to that surface, which lets it go once the reader settles it there
   *  (`Writes.settle`) and hands it back to the line as it goes (`Writes.unclaim`). Its kind
   *  still undoes it, and its outcome is still told. A reload's kept one is asked again: no
   *  claim outlives the page. Left out, none is. */
  readonly claims?: (client: QueryClient, write: Write<D>, refusal: ApiError) => boolean;
  /** The reader's own text, if any, to offer to copy on a conflict or in the shell's recovery. */
  readonly draft?: (write: Write<D>) => string | undefined;
  /** Whether `refused`, a write of this kind that went out and a conflict refused, carries what
   *  `unsent` does: a write of this kind claimed with none of it sent (`Writes.claimUnsent`). The
   *  store then lets `unsent` go and `refused` stands for it alone, so the shell's line never names
   *  the reader's text twice: claimed or not as such a refusal lands or a reload takes the writes
   *  up, and else once `unsent` is handed back to the line (`Writes.unclaim`). Left out, no write
   *  takes another's place. */
  readonly supersedes?: (refused: Write<D>, unsent: Write<D>) => boolean;
  /** Whether `carrier`, a write of this kind that landed or that such a landing carries, carries
   *  `earlier`, another write of this kind that stands refused: the newer write was made on the
   *  older one's change, so a Retry of the older would only go back over it. Which of the two is
   *  the newer is the kind's to say: the store's own order (`id`) follows the line, which a Retry
   *  and a reload reorder. The store makes `earlier` needless where it ended with no verdict of
   *  Dispatch's (`endedWithoutVerdict`) - stopped, its key spent, or refused after an attempt
   *  that went unanswered: it keeps it no longer, so a reload does not take it up, and its Retry
   *  lets it go and sends nothing (`Writes.retry`). Either way it asks the same of `earlier`, as
   *  `carrier`, so a run of writes, each made on the one before, goes with the landing that
   *  carries the last of them, through any a verdict refused. Left out, no landing makes another
   *  write needless. */
  readonly outdates?: (carrier: Write<D>, earlier: Write<D>) => boolean;
  /** What a kind lets go of once whoever is signed in changes, or the person signs out: what it
   *  remembered of their answers, which the next person's writes must not build on. The writes
   *  that change drops are undone first (`undone`), from what the kind still remembers. */
  readonly reset?: () => void;
  /** Told once of each store as it is made, with the client it lives with: what a kind keeps of
   *  that client for its whole life, from before the first write of the kind. */
  readonly opened?: (client: QueryClient, writes: Writes) => void;
  /** Whether a write of this kind Dispatch made and answered stays, `made`, until its surface lets
   *  it go (`letGo`); one made with no answer to give has nothing to show, and goes. */
  readonly keepsMade?: boolean;
  /** Told each time a write of this kind joins its line - its press, a Retry, a reload - with
   *  what settles once it lands or is refused, and whether it is past its deadline already. */
  readonly started?: (
    client: QueryClient,
    write: Write<D>,
    settled: Promise<unknown>,
    late: boolean
  ) => void;
}

// biome-ignore lint/suspicious/noExplicitAny: each write's record is read only by its own kind.
type AnyKind = WriteKind<any, any>;

const kinds = new Map<string, AnyKind>();

/** Defines a kind of write, once, so a reload finds it by name. */
export function defineWriteKind<D, K = D>(kind: WriteKind<D, K>): WriteKind<D, K> {
  kinds.set(kind.name, kind);
  return kind;
}

/** `write` as a write of `kind`, with its record typed, or `undefined` for another kind's. A
 *  write's record is only ever made by its own kind (`run`, `resume`, `WriteKind.fallback`). */
export function ofKind<D, K>(write: Write, kind: WriteKind<D, K>): Write<D> | undefined {
  return write.kind === kind.name ? (write as Write<D>) : undefined;
}

/** The reader's own text to copy from a refused write in the pending indicator. */
export function writeDraft(write: Write): string | undefined {
  if (write.status !== "refused") return undefined;
  const kind = kinds.get(write.kind);
  if (!isConflict(write.refusal) && kind?.recoverInIndicator?.(write.detail) !== true) {
    return undefined;
  }
  return kind?.draft?.(write);
}

/** The kind of every write that has no record of its own: a status, a priority, an answer, a read
 *  mark. A reload makes it again as the request it last went out as, and a landing no surface
 *  awaits - or one without an answer - reads every query again, since the surface that made it
 *  may be gone. */
export const plainWrite = defineWriteKind<null>({
  kept: (value): value is null => value === null,
  name: "write",
});

/** One write to make: its kind and record, what the indicator names it, where it shows, the
 *  target it is ordered on, and how it is made - from its request alone, or by an attempt of its
 *  own. */
export type WriteSpec<T, D, K> = WriteSpecBase<D, K> &
  (
    | {
        /** The request the write makes, as its press names it: every attempt of the write is
         *  `api.send(request)`, so the request a reload makes again and the one that goes out are
         *  one value, and nothing of the write runs until its turn comes. A write of a kind that
         *  is made again from its request (no `resume`) that names a `target` is made this way,
         *  and no other: `Writes.run` refuses one that names an attempt (`write`) instead. */
        readonly request: WriteRequest<T>;
        readonly write?: undefined;
        /** The request's own (`request.method`). */
        readonly method?: undefined;
      }
    | {
        readonly request?: undefined;
        /** One attempt of the write, which may make its request afresh each time (a pin's, from
         *  the state the last answer left); the request is kept as its first attempt goes out,
         *  and every attempt must make that one (`OneRequestPerWriteError`). */
        readonly write: Attempt<T>;
        /** The method of the request every attempt of `write` makes, which no attempt says
         *  until it goes out: what tells whether the write goes under its key (`Write.keyed`). */
        readonly method: WriteMethod;
      }
  );

type InlineRefusal = boolean | ((refusal: Error) => boolean | "claim");

interface WriteSpecBase<D, K> {
  readonly kind: WriteKind<D, K>;
  readonly detail: D;
  readonly label: string;
  readonly presentation: Presentation;
  /** `true` drops the refusal because its surface shows it. A function can decide for each
   *  refusal, or return `"claim"` to keep it for reload but leave it to the press's surface
   *  until it settles or unclaims it. A Retry from the shell has no press to claim this way. */
  readonly inline?: InlineRefusal;
  /** Writes to one target go out in press order: a later one waits while an earlier one is still
   *  being tried. A write of a kind that is made again from its request (no `resume`) is made
   *  from its `request` alone when it names a target. */
  readonly target?: string;
  /** Names the write's issue for `onIssueWrite` and `writesOutOf` when the request path does not
   *  name it (a comment's resolve, a Keep). */
  readonly issue?: string;
  /** The key of a write the surface makes again after it ended without Dispatch's verdict (the
   *  reader stopped it): that write's own, so Dispatch answers it with what the first did. Left
   *  out, the press gets a key of its own. */
  readonly key?: string;
  /** An upload's file, kept apart so a reload can make it again (`kept-files.ts`). */
  readonly file?: File;
  /** Whether the write ends the person's session - a sign-out - so a lapse of that session has
   *  done what it was for: the write lands, with no answer, rather than being held for the next
   *  sign-in. */
  readonly endsWithSession?: boolean;
  /** `false` for a write that goes under no key whatever its method: the sign-out, a `POST` to
   *  `/auth/logout`, which sits outside Dispatch's keyed layer (`api.logout`). */
  readonly keyed?: false;
}

/** The reader's own text a surface claims as a write a conflict refused, though no write of it
 *  went out (`Writes.claimUnsent`): its kind and record, what the shell's line names it, the
 *  target it is ordered on, the conflict that stands for it (`isConflict`), and the request a
 *  write of it would make, which a reload makes it again from as it makes any refused write. */
export interface UnsentClaimSpec<D, K>
  extends Pick<WriteSpecBase<D, K>, "detail" | "kind" | "label" | "target"> {
  readonly refusal: ApiError;
  readonly request: WriteRequest;
}

/** What became of a write: it landed (with Dispatch's answer, `null` for none), was refused, or
 *  the reader discarded its refusal. */
export type WriteOutcome =
  | { readonly kind: "landed"; readonly write: Write; readonly answer: unknown }
  | { readonly kind: "refused"; readonly write: Write; readonly refusal: Error }
  | { readonly kind: "discarded"; readonly write: Write };

/** Where a write of an issue stands for that issue's listeners (`onIssueWrite`): gone out - from
 *  its press, or from its first attempt where only that names the issue - or settled: landed,
 *  refused, or discarded, a write let go wherever it stood: discarded while queued, or dropped by a
 *  sign-out, another person's sign-in, a quiet write's expiry or a `409 LOGIN_CHANGED`. A
 *  discarded write may have been made. A Retry of a refused one goes out again. */
export type IssueWritePhase = "out" | "landed" | "refused" | "discarded";

/** How a write of an issue stands, as `onIssueWrite` tells it: its phase, the write, and, for a
 *  landing, whether the store refreshed every query the app holds as it landed (`#landed`: a
 *  landing with no answer, or one nothing awaited), so a listener need not ask for those again. */
export type IssueWriteListener = (
  phase: IssueWritePhase,
  write: Write,
  refreshedAll: boolean
) => void;

/** The issue a request names in its path (`/api/v1/issues/{key}`), or none. */
function issueOfPath(path: string | undefined): string | undefined {
  const match = path === undefined ? null : /^\/api\/v1\/issues\/([^/?]+)/u.exec(path);
  return match === null ? undefined : decodeURIComponent(match[1] ?? "");
}

/** How a joined write starts once its turn comes: within its deadline, past it, or past it and
 *  stopped. */
type From = "late" | "sending" | "stopping";

/** A promise and what settles it: a press awaiting its write, or a kind awaiting its turn. */
interface Settlement {
  readonly promise: Promise<unknown>;
  readonly resolve: (value: unknown) => void;
  readonly reject: (reason: unknown) => void;
}

/** How a write's turn starts, and what settles once it has. */
interface Turn {
  readonly from: From;
  readonly settled: Settlement;
}

/** A keep of an upload's file still in flight: the key it is being kept under, and what answers
 *  once it is there or the browser has said it kept nothing. Nothing may name that key - no
 *  record of it, no attempt under it - until this answers. */
interface Keeping {
  readonly key: string;
  readonly settled: Promise<void>;
}

/** What the store holds of a write beside it: how to make it, the request its press named or it
 *  last went out as, what stops its trying, its file, the press that awaits it, and how its turn
 *  starts. A write its kind makes in place of a refused one (`WriteKind.fallback`) is made from
 *  its own request from then on. */
interface Entry {
  write: Write;
  attempt: Attempt<unknown>;
  request: WriteRequest | null;
  stop: AbortController;
  readonly file: File | undefined;
  /** The press waiting for it, until it settles; none for a Retry or a reload. */
  press: Settlement | undefined;
  /** How it starts once its turn comes; none while it is out. */
  turn: Turn | undefined;
  /** Ends a quiet write left unconfirmed five minutes after its press. */
  expiry: ReturnType<typeof setTimeout> | undefined;
  /** Whether its trying stopped for a lapsed session (`signedIn(undefined)`), so the attempt loop
   *  ending puts it back in its line to wait for the sign-in rather than refusing it. */
  held: boolean;
  /** A keep of its file still in flight, which its record under that key and its attempt wait
   *  for; none for a write with no file, and none once the keep has answered. While one is in
   *  flight the write is not the reader's to retry again, and letting the write go deletes the
   *  key being kept too. */
  keeping: Keeping | undefined;
  /** Whether this browser kept nothing of its file (`KeptFiles.put` answered `false`), so no
   *  record of it is ever written: a record naming a file that is not there is one a reload
   *  drops with nothing shown and nothing sent, where no record at all leaves the upload to
   *  land on this page, as it does in a browser with no IndexedDB. */
  unkept: boolean;
  /** Whether a newer write that landed carries it, made needless while it stood refused
   *  (`WriteKind.outdates`): it is kept nowhere since, and its Retry lets it go and sends nothing.
   *  It stays for the reader to press Retry or Discard, and loses nothing of theirs: the newer
   *  write landed. */
  outdated: boolean;
  readonly endsWithSession: boolean;
  /** `WriteSpec.inline`: what the press's surface does with a refusal. A reload has no such
   *  surface. */
  readonly inline: InlineRefusal;
  /** Whether the write's issue was told it went out and not yet that it settled. */
  out: boolean;
}

const NO_WRITES: readonly Write[] = Object.freeze([]);

/** The login of the person `client`'s app is signed in as (`["whoami"]`), which every write is
 *  stamped with at its press; undefined while no one is signed in. */
export function signedInLogin(client: QueryClient): string | undefined {
  return client.getQueryData<AuthenticatedUser>(["whoami"])?.login;
}

/** Told of each store as it is made: nothing in the app, which holds no store but its own
 *  (`writesOf`), and the unit tests' preload, which stops every one after each test
 *  (`watchWriteStores`). */
let watcher: ((store: Writes) => void) | undefined;

/**
 * Every write the page makes, one per press, beside the app's `QueryClient` (`writesOf`), above
 * the router, so leaving the page that made one never drops it: a composer's send, a broadcast, a
 * pin, a read mark, a status, an answer, a form's save. Each is made under a key minted at the
 * press and tried under it until Dispatch decides it (`writeUnderKey`), whether or not the browser
 * says it is online; past `SEND_DEADLINE_MS` it is late, and Stop trying ends it. Writes to one
 * target go out in press order: a later one waits only while an earlier one is still being tried,
 * and a refused or stopped one no longer holds the line (its Retry joins at the back). Every write
 * is kept (`write-storage.ts`, an upload's file in `kept-files.ts`) from its press until Dispatch
 * answers, so a reload takes it up again (`resume`). A refusal stays, with Retry and Discard,
 * until the reader takes one - unless its surface shows and drops it (`inline`), or it is never
 * shown (`quiet`), when it goes at once. One its surface claims (`inline`, `WriteKind.claims`)
 * stays kept as any refusal is, and is that surface's until the reader settles it there
 * (`settle`) or the surface goes (`unclaim`); so does a text of the reader's a surface claims
 * though no write of it was sent (`claimUnsent`), until a refused write that went out carries it
 * too (`WriteKind.supersedes`). A refused write that ended with no verdict, and
 * that a newer write made on its change carries as that one lands (`WriteKind.outdates`), is
 * kept no longer, and its Retry sends nothing. A conflict (`isConflict`) refuses the same body
 * every time, so no Retry makes it again. A refusal its kind meets with the same change put the
 * way an older build of Dispatch takes it (`WriteKind.fallback`) is no refusal: that write goes on
 * in its place. A write belongs to the person who pressed it: a session that lapses (whoami
 * answers 401, or the write itself is answered 401) stops every write's trying and starts none,
 * but keeps them all, in memory and in storage, until someone signs in - the same person's sign-in
 * takes them up again, and anyone else's drops every write of another login (`signedIn`).
 * Dispatch refuses one that reaches it under another session first (`Dispatch-Login`,
 * `409 LOGIN_CHANGED`).
 */
export class Writes {
  /** The method of the request each of this page's send keys has already carried. A write's key
   *  is spent only where something has gone out under it (`keySpent`), and no entry can answer
   *  that for its key: a composer's Retry is a press of its own, under the refused send's key,
   *  in an entry that has sent nothing yet, and the entry it replaces is gone. So the store
   *  keeps the fact under the key it belongs to - set as each attempt goes out, written into
   *  every record it keeps (`KeptWrite.carried`) and read back from the records a reload takes
   *  up (`resume`), so a reload decides as this page does - and tells the retry loop
   *  (`writeUnderKey`'s `carried`) and every refusal a reload rebuilds (`refusalFrom`). A key is
   *  kept for as long as the page lives, since what went out under it never stops having gone
   *  out. */
  readonly #carried = new Map<string, WriteMethod>();
  readonly #client: QueryClient;
  readonly #kept: WriteStorage;
  readonly #files: KeptFiles;
  readonly #entries = new Map<number, Entry>();
  #rows: readonly Write[] = NO_WRITES;
  readonly #listeners = new Set<() => void>();
  readonly #outcomes = new Set<(outcome: WriteOutcome) => void>();
  readonly #issueWrites = new Map<string, Set<IssueWriteListener>>();
  readonly #signedOut = new Set<(login: string) => void>();
  #ids = 0;
  #joins = 0;
  #resumed = false;
  /** Whether the session of the person signed in has lapsed: no write starts until someone signs
   *  in again. */
  #lapsed = false;
  /** Who was signed in last; `undefined` before the first sign-in and once a session lapsed. */
  #login: string | undefined;
  /** The logins whose sign-out this page has out (`endsWithSession`), so none of their writes but
   *  the sign-out itself starts until Dispatch has answered it: nothing the person chose to
   *  discard goes out after they confirmed it. */
  readonly #signingOut = new Set<string>();
  /** The logins whose sign-out another tab of this browser has out (`holdFor`), held the same way
   *  until that tab says how it ended, goes, or stops saying it is out (`SignInChannel`), each
   *  under the mark its hold was taken with: a release names the hold it ends (`heldSignOut`), so
   *  one taken since - another tab's sign-out of the same person, begun while an earlier release
   *  was still deciding - is never lifted by it. */
  readonly #signingOutElsewhere = new Map<string, number>();
  /** The mark of the last hold taken, counted up for each (`holdFor`). */
  #heldMark = 0;
  /** The logins whose sign-out in another tab ended without a word - that tab went - while
   *  Dispatch still named them (`releaseUnsettled`), each with the time until which a lapse of
   *  theirs is that sign-out landing late rather than a lapse. */
  readonly #unsettledSignOuts = new Map<string, number>();

  constructor(
    client: QueryClient,
    kept: WriteStorage = writeStorage(),
    files: KeptFiles = indexedDbFiles()
  ) {
    this.#client = client;
    this.#kept = kept;
    this.#files = files;
    watcher?.(this);
    for (const kind of kinds.values()) kind.opened?.(client, this);
  }

  /** Every write held, in press order: one array until a write changes. */
  readonly rows = (): readonly Write[] => this.#rows;

  /** The request the write `id` makes - the one its press named, or the one it last went out as
   *  - or undefined where the store holds no such write or it names none yet (one made by an
   *  attempt of its own that has not gone out). What a reader of a line asks of the writes on it:
   *  which change each one makes (`issue-field-writes.ts`). */
  readonly requestOf = (id: number): WriteRequest | undefined =>
    this.#entries.get(id)?.request ?? undefined;

  readonly subscribe = (listener: () => void): (() => void) => {
    this.#listeners.add(listener);
    return () => this.#listeners.delete(listener);
  };

  /** Tells `listener` what becomes of every write from now on. */
  readonly onOutcome = (listener: (outcome: WriteOutcome) => void): (() => void) => {
    this.#outcomes.add(listener);
    return () => this.#outcomes.delete(listener);
  };

  /** Tells `listener` each time a write of issue `issue` goes out or settles (`IssueWritePhase`),
   *  from now on. */
  readonly onIssueWrite = (issue: string, listener: IssueWriteListener): (() => void) => {
    let listeners = this.#issueWrites.get(issue);
    if (listeners === undefined) {
      listeners = new Set();
      this.#issueWrites.set(issue, listeners);
    }
    listeners.add(listener);
    return () => {
      listeners.delete(listener);
      if (listeners.size === 0 && this.#issueWrites.get(issue) === listeners)
        this.#issueWrites.delete(issue);
    };
  };

  /** The writes of issue `issue` gone out and not settled yet. */
  writesOutOf(issue: string): readonly Write[] {
    const out: Write[] = [];
    for (const entry of this.#entries.values()) {
      if (entry.out && entry.write.issue === issue) out.push(entry.write);
    }
    return out;
  }

  /** Tells `listener` whom each sign-out that lands from now on signed out, once their writes are
   *  gone: this page's (`signedOut`), another tab's (`dropLogin`), and one a lapse lands
   *  (`signedIn`). What else the page holds of theirs goes on the same word: every draft they
   *  typed and did not send (`app.tsx`). A lapse that lands none tells nothing. */
  readonly onSignedOut = (listener: (login: string) => void): (() => void) => {
    this.#signedOut.add(listener);
    return () => this.#signedOut.delete(listener);
  };

  /** Makes `spec`'s write, stamped with the person signed in now, and answers with Dispatch's 2xx,
   *  `null` for a write that landed with no answer to give, or rejects with its refusal - or
   *  `SendStoppedError` once the reader stops it. A write that names its request is made from it
   *  alone (`api.send`). A write on a line of a kind made again from its request that names none
   *  is a page bug, refused at once: waiting its turn, it could not be kept for a reload without
   *  running an attempt, and the request kept could differ from the one sent. A sign-out
   *  (`endsWithSession`) holds every other write of its person until Dispatch answers it, as
   *  another tab's does (`holdFor`): refused, they go on; landed, they wait for the page to let
   *  them go (`signedOut`). */
  run<T, D, K>(spec: WriteSpec<T, D, K>): Promise<T | null> {
    const { request } = spec;
    if (spec.target !== undefined && request === undefined && spec.kind.resume === undefined) {
      return Promise.reject(
        new TypeError(
          `${spec.label}: a write on a line is made from its request (WriteSpec.request)`
        )
      );
    }
    const press = Promise.withResolvers<unknown>();
    const login = signedInLogin(this.#client);
    const key = spec.key ?? newSendKey();
    if (spec.endsWithSession === true && login !== undefined) {
      this.#signingOut.add(login);
      this.#holdWritesOf(login);
    }
    const entry: Entry = {
      attempt: request === undefined ? spec.write : (bounds) => api.send(request, bounds),
      endsWithSession: spec.endsWithSession ?? false,
      expiry: undefined,
      file: spec.file,
      held: false,
      inline: spec.inline ?? false,
      keeping: undefined,
      out: false,
      outdated: false,
      press,
      request: request ?? null,
      stop: new AbortController(),
      turn: undefined,
      unkept: false,
      write: {
        detail: spec.detail,
        id: this.#nextId(),
        issue: spec.issue ?? issueOfPath(request?.path),
        joined: this.#nextJoin(),
        key,
        keyed: spec.keyed ?? goesUnderKey(request === undefined ? spec.method : request.method),
        kind: spec.kind.name,
        label: spec.label,
        login,
        presentation: spec.presentation,
        pressedAt: Date.now(),
        pressedKey: key,
        retried: false,
        sent: false,
        signingOutElsewhere: login !== undefined && this.#signingOutElsewhere.has(login),
        status: "queued",
        target: spec.target,
        uploaded: undefined,
      },
    };
    // The entry joins at once, whatever its file is doing: every lifecycle method works over
    // `#entries`, so a write that joined late would outlive a sign-out, a lapse or another
    // tab's sign-in and then go out under a login nobody is signed in as. What waits for the
    // file is the record of the write and its first attempt (`#keep`, `#start`), so nothing
    // ever names a key IndexedDB holds no file under.
    if (spec.file !== undefined && login !== undefined) {
      this.#keepFile(entry, key, login, spec.file, () => this.#keep(entry));
    }
    this.#join(entry, "sending");
    return press.promise as Promise<T | null>;
  }

  /** Stops trying the late write `id` (Stop trying): no attempt is made after the one in flight,
   *  whose answer is still the write's, and it is then refused with `SendStoppedError`, which a
   *  Retry makes again under the same key. Says whether it stopped one. */
  stop(id: number): boolean {
    const entry = this.#entries.get(id);
    if (entry?.write.status !== "late" || entry.write.stopping) return false;
    entry.stop.abort();
    this.#update(entry, { ...baseOf(entry.write), status: "late", stopping: true });
    return true;
  }

  /** Makes the refused write `id` again, at the back of its target's line: under its own key when
   *  it ended without Dispatch's verdict, under a new one when Dispatch refused it
   *  (`retriesUnderItsKey`), an upload's kept file moving to that new key with it. A Retry that
   *  moves a file waits for it: the file is kept under the new key first, and the key, the
   *  record and the attempt move together in the tick that answers, so nothing names the new
   *  key before the file is under it. Until then the write stands refused under its old key
   *  with its old file, and a reload brings it back for the reader to retry again; a second
   *  press inside that window does nothing, since the first one is still moving the file. A
   *  conflict (`isConflict`) is not made again: Dispatch would refuse its body the same way. One a
   *  newer write that landed made needless (`Entry.outdated`) is let go instead, and nothing is
   *  sent. */
  retry(id: number): void {
    const entry = this.#entries.get(id);
    if (entry?.write.status !== "refused" || entry.keeping !== undefined) return;
    if (isConflict(entry.write.refusal)) return;
    if (entry.outdated) {
      this.#remove(entry);
      return;
    }
    const old = entry.write.key;
    if (retriesUnderItsKey(entry.write.refusal)) {
      this.#retryUnder(entry, old, entry.write.sent);
      return;
    }
    const key = newSendKey();
    const { file } = entry;
    const { login } = entry.write;
    if (file !== undefined && login !== undefined) {
      // The put stamps the new row with the time it was made, which is the age `keepOnly`
      // measures, so the file's day and its key's run together. The old row goes once the new
      // one is there, and goes too where the browser kept nothing: the write's key is the new
      // one by then, so no reload would read the old row, and the upload is let go as one a
      // page with no IndexedDB at all is.
      this.#keepFile(entry, key, login, file, () => {
        this.#kept.forget(old);
        void this.#files.delete(old);
        this.#retryUnder(entry, key, false);
      });
      return;
    }
    this.#kept.forget(old);
    this.#retryUnder(entry, key, false);
  }

  /** Puts the refused `entry` back in its target's line under `key`, at the back, to be made
   *  again: `sent` says whether something has already gone out under that key. A Retry under its
   *  own key keeps the key it was pressed under (`Write.pressedKey`). */
  #retryUnder(entry: Entry, key: string, sent: boolean): void {
    entry.stop = new AbortController();
    entry.write = {
      ...baseOf(entry.write),
      joined: this.#nextJoin(),
      key,
      pressedAt: Date.now(),
      pressedKey: key === entry.write.key ? entry.write.pressedKey : key,
      retried: false,
      sent,
      status: "queued",
      uploaded: undefined,
    };
    this.#join(entry, "sending");
  }

  /** Keeps `file` under `key` for `entry`, records whether the browser kept it (`Entry.unkept`)
   *  and tells `landed`, in the tick that answers. While it is in flight nothing may name
   *  `key`: `#keep` writes no record of a write already under it and `#start` sends no attempt,
   *  and letting the write go deletes `key` too (`#forget`). A keep whose write has gone
   *  meanwhile tells nothing. A `put` that rejects rather than answering is read as a browser
   *  that kept nothing, so a rejection leaves no write stuck. A `put` that never settles does,
   *  differently at each caller: at the press the write stays `sending` with no attempt, so no
   *  deadline starts and neither Stop trying nor Discard takes it; at a Retry it stays
   *  `refused` under its old key, where another Retry does nothing while the keep stands but
   *  Discard still drops it and deletes both keys (`#forget`). Nothing in the page can do that
   *  - `indexedDbFiles` answers every path, and its open is never blocked, the version being
   *  fixed at 1 - and an implementation of `KeptFiles` that may hang is a page bug this does
   *  not cover. */
  #keepFile(entry: Entry, key: string, login: string, file: File, landed: () => void): void {
    const answered = (kept: boolean) => {
      if (entry.keeping !== keeping) return;
      entry.keeping = undefined;
      entry.unkept = !kept;
      if (this.#entries.get(entry.write.id) === entry) landed();
    };
    const keeping: Keeping = {
      key,
      settled: this.#files.put(key, login, file).then(answered, () => answered(false)),
    };
    entry.keeping = keeping;
  }

  /** Drops the write `id` the reader discards, and says whether there was one: a refused one, or
   *  one waiting its turn that was never sent, whose press is refused (`WriteDiscardedError`). A
   *  write that is out, or that went out before and waits to go again, is not the reader's to
   *  drop: it may have reached Dispatch, so it stays until Dispatch answers or the reader stops
   *  it. */
  discard(id: number): boolean {
    const entry = this.#entries.get(id);
    if (entry === undefined) return false;
    const waiting = entry.write.status === "queued" && !entry.write.sent;
    if (entry.write.status !== "refused" && !waiting) return false;
    const discarded = new WriteDiscardedError();
    entry.press?.reject(discarded);
    entry.press = undefined;
    entry.turn?.settled.reject(discarded);
    entry.turn = undefined;
    this.#remove(entry);
    kinds.get(entry.write.kind)?.undone?.(this.#client, entry.write);
    this.#emit({ kind: "discarded", write: entry.write });
    this.#settleOut(entry, "discarded");
    this.#advance(entry.write.target);
    return true;
  }

  /** Lets the refused write `id` go because its surface makes it again as a press of its own - a
   *  composer's Retry, with what the reader wrote over the refusal - which takes its place. It is
   *  no Discard: the reader dropped nothing, so no outcome is told, and its kind already undid
   *  what it showed at the refusal. Says whether there was one. */
  supersede(id: number): boolean {
    const entry = this.#entries.get(id);
    if (entry?.write.status !== "refused") return false;
    this.#remove(entry);
    return true;
  }

  /** Takes the refused write `id` for a surface that settles its conflict with the reader after
   *  the fact: a page drawn after the refusal arrived, which keeps the reader's text beside what
   *  the write was of, as one drawn then would have (`WriteKind.claims`). The write stays, kept as
   *  any refusal is, until the reader settles it there (`settle`) or the surface goes
   *  (`unclaim`). Says whether it took it: a conflict no surface holds. */
  claim(id: number): boolean {
    const entry = this.#entries.get(id);
    if (entry?.write.status !== "refused" || entry.write.claimed) return false;
    if (!isConflict(entry.write.refusal)) return false;
    this.#show(entry, { ...entry.write, claimed: true });
    return true;
  }

  /** Claims the reader's own text for a surface that kept it on its own, as another person's text
   *  arrived over it, where no write of it was refused: made as a write the conflict `spec.refusal`
   *  refused already, which the surface has claimed (`claim`). It is never sent, and no Retry
   *  sends it, since its refusal is a conflict (`isConflict`). From there it is any claimed
   *  write: kept for a reload, which takes it up refused, the surface's until the reader settles
   *  it there (`settle`) or the surface goes (`unclaim`), and the shell's line's in between, until
   *  a refused write that went out carries it too (`WriteKind.supersedes`). No outcome is told,
   *  since nothing was pressed. Answers its id. A refusal that is no conflict is a page bug,
   *  refused at once: a Retry of it would send a write the reader never pressed. */
  claimUnsent<D, K>(spec: UnsentClaimSpec<D, K>): number {
    const { refusal, request } = spec;
    if (!isConflict(refusal)) {
      throw new TypeError(
        `${spec.label}: an unsent claim stands for a conflict (UnsentClaimSpec.refusal)`
      );
    }
    const login = signedInLogin(this.#client);
    const key = newSendKey();
    const entry: Entry = {
      attempt: (bounds) => api.send(request, bounds),
      endsWithSession: false,
      expiry: undefined,
      file: undefined,
      held: false,
      inline: false,
      keeping: undefined,
      out: false,
      outdated: false,
      press: undefined,
      request,
      stop: new AbortController(),
      turn: undefined,
      unkept: false,
      write: {
        claimed: true,
        detail: spec.detail,
        id: this.#nextId(),
        // Never sent, so it never goes out and its issue's listeners are not told (`onIssueWrite`).
        issue: issueOfPath(request.path),
        joined: this.#nextJoin(),
        key,
        keyed: goesUnderKey(request.method),
        kind: spec.kind.name,
        label: spec.label,
        login,
        presentation: "indicator",
        pressedAt: Date.now(),
        pressedKey: key,
        refusal,
        retried: false,
        sent: false,
        signingOutElsewhere: login !== undefined && this.#signingOutElsewhere.has(login),
        status: "refused",
        target: spec.target,
        uploaded: undefined,
      },
    };
    this.#entries.set(entry.write.id, entry);
    this.#update(entry, entry.write);
    return entry.write.id;
  }

  /** Hands the claimed write `id` back to the shell's line for Retry and Discard, or to copy
   *  its draft and Discard if its refusal is a conflict. A surface drawn later can take a
   *  conflict again (`claim`). An unsent claim on the line that a refused write which went out
   *  carries too goes, whichever of the two came back first (`#supersedeUnsent`). */
  unclaim(id: number): void {
    const entry = this.#entries.get(id);
    if (entry?.write.status !== "refused" || !entry.write.claimed) return;
    this.#show(entry, { ...entry.write, claimed: false });
    this.#supersedeUnsent("unclaimed");
  }

  /** Releases a composer's write to its recovery surface without changing its request or turn. */
  releaseComposer<D, K>(id: number, kind: WriteKind<D, K>, detail: D): void {
    const entry = this.#entries.get(id);
    const write = entry === undefined ? undefined : ofKind(entry.write, kind);
    if (entry === undefined || write?.presentation !== "composer" || write.status === "made")
      return;
    const presentation = kind.recoverInIndicator?.(detail) === true ? "indicator" : "composer";
    const released: Write<D> = { ...write, detail, presentation };
    this.#update(entry, released.status === "refused" ? { ...released, claimed: false } : released);
  }

  /** Lets the claimed write `id` go when the surface that showed it no longer needs to report
   *  it. No outcome is told: its refusal was told already. Says whether there was one. */
  settle(id: number): boolean {
    const entry = this.#entries.get(id);
    if (entry?.write.status !== "refused" || !entry.write.claimed) return false;
    this.#remove(entry);
    return true;
  }

  /** Lets the made write `id` go, as its surface does once it is gone. */
  letGo(id: number): void {
    const entry = this.#entries.get(id);
    if (entry?.write.status === "made") this.#remove(entry);
  }

  /** Writes `change` over the record of the refused write `id`, a write of `kind`: what the
   *  reader wrote over a refusal, which its Retry sends and a reload restores. */
  amend<D, K>(id: number, kind: WriteKind<D, K>, change: (detail: D) => D): void {
    const entry = this.#entries.get(id);
    const write = entry === undefined ? undefined : ofKind(entry.write, kind);
    if (entry === undefined || write?.status !== "refused") return;
    this.#update(entry, { ...write, detail: change(write.detail) });
  }

  /**
   * Who is signed in now: `login`, or no one (`undefined`: the session lapsed, whoami answered
   * 401). A lapse keeps every write, in memory and in storage, a refused one's draft and an
   * upload's file with it: each one out stops trying after the attempt in flight, and none starts,
   * until someone signs in. The same person's sign-in takes them up again where they stood, each in
   * its line; anyone else's drops every write not theirs, its trying stopped and its press refused.
   * A sign-out still out (`endsWithSession`) has done what it was for once the session lapses, and
   * lands; so has another tab's sign-out of the person whose session lapsed, while it still holds
   * their writes here (`holdFor`): the lapse is that sign-out landing, whether it reaches this
   * page before or after that tab's hold ends, so their writes go (`dropLogin`) rather than wait
   * for a sign-in they were discarded before. A lapse with no such hold keeps them. Whenever who
   * is signed in changes, every hold this page's sign-out put on writes ends, and each kind lets
   * go of what it remembered of the person before (`reset`) - once the writes the change drops
   * are gone, so each of those is undone (`undone`) from what its kind still remembers of that
   * person's answers. Another tab's hold is that tab's to end (`holdFor`), or this lapse's.
   */
  signedIn(login: string | undefined): void {
    const before = this.#login;
    const changed = login !== before;
    if (changed) this.#signingOut.clear();
    this.#login = login;
    if (login === undefined) {
      this.#lapsed = true;
      const unsettledUntil = before === undefined ? undefined : this.#unsettledSignOuts.get(before);
      this.#unsettledSignOuts.clear();
      const landed =
        before !== undefined &&
        (this.#signingOutElsewhere.has(before) ||
          (unsettledUntil !== undefined && Date.now() <= unsettledUntil));
      if (landed) this.dropLogin(before);
      if (changed) this.#resetKinds();
      for (const entry of [...this.#entries.values()]) this.#hold(entry);
      return;
    }
    // Dispatch names someone, so no sign-out of this browser's is still unaccounted for.
    this.#unsettledSignOuts.clear();
    this.#lapsed = false;
    this.#take([...this.#entries.values()].filter((entry) => entry.write.login !== login));
    if (changed) this.#resetKinds();
    void this.#files.keepOnly(login);
    this.#advanceEvery();
  }

  /** Lets every write go, out or refused, and everything kept with them, every kept file
   *  included: what a sign-out of this page's that landed does (`signedOut`), and the unit-test
   *  preload after each test. */
  clear(): void {
    this.#take([...this.#entries.values()]);
    this.#signingOut.clear();
    this.#resetKinds();
    void this.#files.keepOnly(undefined);
    this.#kept.clear();
  }

  /** This page's sign-out of `login` landed: every write goes (`clear`), and every listener is
   *  told (`onSignedOut`). */
  signedOut(login: string): void {
    this.clear();
    for (const listener of this.#signedOut) listener(login);
  }

  /** Drops every write `login` pressed, out or refused, its trying stopped and everything kept
   *  of it, its file included, and tells every listener (`onSignedOut`): that person's sign-out
   *  landed in another tab of this browser, which discards their writes in every tab
   *  (`app.tsx`), or under a lapse here (`signedIn`). */
  dropLogin(login: string): void {
    this.#signingOut.delete(login);
    this.#signingOutElsewhere.delete(login);
    this.#drop([...this.#entries.values()].filter((entry) => entry.write.login === login));
    for (const listener of this.#signedOut) listener(login);
  }

  /** Holds every write `login` pressed while their sign-out in another tab of this browser is
   *  out, as this page's own sign-out holds them: each one out stops trying after the attempt in
   *  flight, whose answer is still its own, and waits in its line, none starts, and each says it
   *  waits for that sign-out (`Write.signingOutElsewhere`), until that tab says how it ended.
   *  Signed out, they go (`dropLogin`); still signed in, or that tab gone or silent past its
   *  lease, they go on (`release`). */
  holdFor(login: string): void {
    this.#heldMark += 1;
    this.#signingOutElsewhere.set(login, this.#heldMark);
    this.#holdWritesOf(login);
    this.#markHeld();
  }

  /** The mark of the hold another tab's sign-out of `login` has on their writes here, or nothing
   *  while none has: what a release that decides over time names, so it ends the hold it was
   *  deciding about and no later one (`release`, `releaseUnsettled`). */
  heldSignOut(login: string): number | undefined {
    return this.#signingOutElsewhere.get(login);
  }

  /** Lets `login`'s writes go on where they stood: no other tab's sign-out holds them now. With
   *  `held`, only the hold of that mark is ended: a sign-out of theirs that began since holds
   *  them still, and nothing of theirs goes out while it is in flight. */
  release(login: string, held?: number): void {
    const mark = this.#signingOutElsewhere.get(login);
    if (mark === undefined || (held !== undefined && mark !== held)) return;
    this.#signingOutElsewhere.delete(login);
    this.#markHeld();
    this.#advanceEvery();
  }

  /** Lets `login`'s writes go on, as `release` does, for a sign-out in another tab that ended
   *  without a word - its tab went - while Dispatch still named the person. That sign-out may
   *  still land: the closed tab's request can reach Dispatch after this tab's own read did. So a
   *  lapse of theirs within `KEYED_SEND_ATTEMPT_MS`, the longest the page waits on a silent
   *  request, is that sign-out landing late, and their writes go (`signedIn`); a lapse after that
   *  is a lapse, and keeps them. A hold taken since `held` ends nothing and opens no window: that
   *  sign-out is live, and its own end will decide. */
  releaseUnsettled(login: string, held?: number): void {
    const mark = this.#signingOutElsewhere.get(login);
    if (mark === undefined || (held !== undefined && mark !== held)) return;
    this.#unsettledSignOuts.set(login, Date.now() + KEYED_SEND_ATTEMPT_MS);
    this.release(login, held);
  }

  /** Stops the trying of every write `login` pressed but a sign-out (`#hold`): a sign-out of
   *  theirs is out. */
  #holdWritesOf(login: string): void {
    for (const entry of this.#entries.values()) {
      if (entry.write.login === login && !entry.endsWithSession) this.#hold(entry);
    }
  }

  /** Marks every write whose person's sign-out in another tab holds it, and unmarks every other,
   *  telling the listeners once. */
  #markHeld(): void {
    let changed = false;
    for (const entry of this.#entries.values()) {
      const { login } = entry.write;
      const held = login !== undefined && this.#signingOutElsewhere.has(login);
      if (entry.write.signingOutElsewhere === held) continue;
      entry.write = { ...entry.write, signingOutElsewhere: held };
      changed = true;
    }
    if (changed) this.#publish();
  }

  /** Starts every write whose turn has come, in every line. */
  #advanceEvery(): void {
    const targets = new Set([...this.#entries.values()].map((entry) => entry.write.target));
    for (const target of targets) this.#advance(target);
  }

  /** The person follows the sign-in link of a lapsed session: the page goes and comes back to
   *  this tab, where every write it keeps resumes, so this navigation asks nothing on leaving
   *  (`WriteStorage.letLeave`). */
  leavingToSignIn(): void {
    this.#kept.letLeave();
  }

  /** Has every kind let go of what it remembered of the person signed in until now. */
  #resetKinds(): void {
    for (const kind of kinds.values()) kind.reset?.();
  }

  /**
   * Takes up, once, the writes a reload interrupted that `login`, the person signed in, pressed
   * (`write-storage.ts`), in press order, each in its target's line; another person's are dropped
   * unmade. One still out and pressed within `KEPT_SEND_RESUME_MS` is made again under its key, as
   * the request it last was, past its deadline already if it was then, and Dispatch answers the
   * repeat with what the first did; one the reader was stopping is asked once more and lands or
   * ends stopped. One pressed longer ago is not made again on its own: it shows refused
   * (`SendInterruptedError`), for a Retry under its key or Discard. A refusal shows again; a
   * conflict a surface takes to settle with the reader (`WriteKind.claims`) comes back as that
   * surface's, claimed, and an unsent claim a refused write carries too goes
   * (`#supersedeUnsent`). A quiet write is let go rather than shown. The app calls this once
   * signed in.
   */
  resume(login: string): void {
    if (this.#resumed) return;
    this.#resumed = true;
    const now = Date.now();
    // A write pressed in this page before this take-up is kept in the tab from its press, so the
    // tab holds it too: it is already in its line here, and is not taken up beside itself. The app
    // resumes in the shell's effect, which React runs after every effect of the shell's children,
    // so a write a child makes as it mounts is pressed first.
    const held = new Set([...this.#entries.values()].map((entry) => entry.write.key));
    for (const kept of this.#kept.load(login)) {
      if (held.has(kept.key)) continue;
      // What the key has carried is the entry's own record of it (`KeptWrite.carried`): the
      // store wrote it from this map as the write was kept, so a write re-pressed under the key
      // of the one it replaced - kept with nothing sent and no request of its own - still says
      // what its key carried before, and `null` is the answer that nothing went out under it.
      // An entry of the shape the release before this one wrote holds no such record, and
      // `WriteStorage.load` has already read it as that release read it, so nothing here asks
      // the question a second way.
      if (kept.carried !== null) this.#carried.set(kept.key, kept.carried);
      const kind = kinds.get(kept.kind);
      if (kind === undefined || !kind.kept(kept.detail)) {
        this.#kept.forget(kept.key);
        continue;
      }
      const detail = kind.restore === undefined ? kept.detail : kind.restore(kept.detail);
      if (kept.request !== null && "form" in kept.request) {
        void this.#files.get(kept.key).then((file) => this.#resume(kept, kind, detail, now, file));
      } else {
        this.#resume(kept, kind, detail, now, undefined);
      }
    }
    this.#supersedeUnsent("all");
    void this.#files.keepOnly(login);
  }

  #resume(kept: KeptWrite, kind: AnyKind, detail: unknown, now: number, file?: File): void {
    const request = kept.request === null ? null : (requestFrom(kept.request, file) ?? null);
    let attempt: Attempt<unknown> | undefined;
    if (kind.resume !== undefined) attempt = kind.resume(detail, request);
    else if (request !== null) attempt = (bounds) => api.send(request, bounds);
    const out = kept.state.status !== "refused";
    const onItsOwn = out && resumesOnItsOwn(kept.pressedAt, now);
    if (attempt === undefined || (kept.presentation === "quiet" && !onItsOwn)) {
      this.#kept.forget(kept.key);
      if (file !== undefined) void this.#files.delete(kept.key);
      return;
    }
    const entry: Entry = {
      attempt,
      endsWithSession: false,
      expiry: undefined,
      file,
      held: false,
      inline: false,
      keeping: undefined,
      out: false,
      outdated: false,
      press: undefined,
      request,
      stop: new AbortController(),
      turn: undefined,
      unkept: false,
      write: {
        detail,
        id: this.#nextId(),
        issue: kept.issue ?? issueOfPath(request?.path),
        joined: this.#nextJoin(),
        key: kept.key,
        keyed: kept.keyed,
        kind: kept.kind,
        label: kept.label,
        login: kept.login,
        presentation: kind.recoverInIndicator?.(detail) === true ? "indicator" : kept.presentation,
        pressedAt: kept.pressedAt,
        pressedKey: kept.key,
        retried: false,
        sent: kept.sent,
        signingOutElsewhere: this.#signingOutElsewhere.has(kept.login),
        status: "queued",
        target: kept.target ?? undefined,
        uploaded: undefined,
      },
    };
    if (onItsOwn) {
      this.#join(entry, resumedFrom(kept.state));
      return;
    }
    const refusal = refusalFrom(
      kept.state.status === "refused" ? kept.state.refusal : { kind: "interrupted" },
      kept.key,
      // What the key has carried, read where the retry loop reads it (`#start`) rather than
      // worked out a second time here: `resume` put the entry's own record of it in this map.
      // Not what the file the write needs made of it either: a missing file leaves the write
      // nothing to make again, and its key has carried what it carried all the same.
      this.#carried.get(kept.key) ?? null,
      now
    );
    const write: Write = { ...entry.write, claimed: false, refusal, status: "refused" };
    this.#entries.set(entry.write.id, entry);
    this.#update(entry, { ...write, claimed: this.#claimed(write, refusal) });
  }

  /** Puts `entry` in its target's line, to start at once if nothing ahead of it is still being
   *  tried - within its deadline (`sending`), as a write already past it (`late`), or as one past
   *  it the reader has stopped (`stopping`), which makes one attempt and no other. */
  #join(entry: Entry, from: From): void {
    this.#entries.set(entry.write.id, entry);
    this.#goOut(entry);
    const settled = Promise.withResolvers<unknown>();
    // The press settles its own surface; this one only tells the kind (`started`).
    settled.promise.catch(() => {});
    entry.turn = { from, settled };
    if (entry.write.presentation === "quiet" && entry.expiry === undefined) {
      const left = entry.write.pressedAt + KEPT_SEND_RESUME_MS - Date.now();
      entry.expiry = setTimeout(() => this.#drop([entry]), Math.max(0, left));
    }
    this.#update(entry, entry.write);
    kinds
      .get(entry.write.kind)
      ?.started?.(this.#client, entry.write, settled.promise, from !== "sending");
    this.#advance(entry.write.target);
  }

  /** Starts every write of `target` whose turn has come: in join order, each queued one that no
   *  earlier one is still being tried ahead of. A write with no target starts at once. None starts
   *  while the session is lapsed, and none of a person whose sign-out is out - this page's
   *  (`#signingOut`) or another tab's (`#signingOutElsewhere`) - but that sign-out: it waits,
   *  holding its place in its line. */
  #advance(target: string | undefined): void {
    if (this.#lapsed) return;
    const line = [...this.#entries.values()]
      .filter((entry) => entry.write.target === target)
      .sort((a, b) => a.write.joined - b.write.joined);
    for (const entry of line) {
      const { status } = entry.write;
      if (status === "queued") {
        if (this.#starts(entry)) this.#start(entry);
        if (target !== undefined) return;
      } else if (target !== undefined && (status === "sending" || status === "late")) {
        return;
      }
    }
  }

  /** Whether `entry` may go out now: no lapsed session, and no sign-out of its person's out -
   *  this page's (`#signingOut`) or another tab's (`#signingOutElsewhere`) - but its own. */
  #starts(entry: Entry): boolean {
    if (this.#lapsed) return false;
    const { login } = entry.write;
    return (
      entry.endsWithSession ||
      login === undefined ||
      !(this.#signingOut.has(login) || this.#signingOutElsewhere.has(login))
    );
  }

  /** Makes the write `entry` under its key until Dispatch decides it. An upload waits here for
   *  its file: the write reads `sending` from the press, so the indicator says so at once, and
   *  its attempt and its deadline start once the file is kept. A write whose session lapsed, or
   *  whose person's sign-out went out, while its file was being kept waits in its line instead,
   *  as a queued one does. */
  #start(entry: Entry): void {
    const { turn } = entry;
    if (turn === undefined) return;
    entry.turn = undefined;
    const { stop } = entry;
    if (turn.from === "stopping") stop.abort();
    this.#update(
      entry,
      turn.from === "sending"
        ? { ...baseOf(entry.write), status: "sending" }
        : { ...baseOf(entry.write), status: "late", stopping: turn.from === "stopping" }
    );
    const current = () => this.#entries.get(entry.write.id) === entry && entry.stop === stop;
    const { keeping } = entry;
    if (keeping === undefined) {
      this.#send(entry, turn, stop, current);
      return;
    }
    void keeping.settled.then(() => {
      if (!current()) {
        turn.settled.reject(new SendStoppedError());
        return;
      }
      if (!this.#starts(entry)) {
        entry.held = false;
        turn.settled.reject(new SendStoppedError());
        this.#rejoin(entry);
        return;
      }
      this.#send(entry, turn, stop, current);
    });
  }

  /** Tries `entry` under its key until Dispatch decides it, within the deadline this starts. A
   *  refusal its kind meets with a write to make in its place (`WriteKind.fallback`) decides
   *  nothing: that write is tried on in the same turn and within the same deadline, under its own
   *  key (`#fallBack`); where a lapse held the write meanwhile, it goes back in its line, and
   *  where the reader stopped it, it ends stopped with nothing of it sent. */
  #send(entry: Entry, turn: Turn, stop: AbortController, current: () => boolean): void {
    const deadline =
      turn.from === "sending"
        ? setTimeout(() => {
            if (current() && entry.write.status === "sending") {
              this.#update(entry, { ...baseOf(entry.write), status: "late", stopping: false });
            }
          }, SEND_DEADLINE_MS)
        : undefined;
    const decided = (): Promise<void> =>
      writeUnderKey(entry.attempt, entry.write.key, {
        carried: this.#carried.get(entry.write.key) ?? null,
        login: entry.write.login,
        planned: entry.request ?? undefined,
        sent: (request) => {
          // The request is going out under this key now, whatever becomes of this entry.
          this.#carried.set(entry.write.key, request.method);
          if (!current()) return;
          entry.request = request;
          const issue = entry.write.issue ?? issueOfPath(request.path);
          if (entry.write.sent && issue === entry.write.issue) this.#keep(entry);
          else this.#update(entry, { ...entry.write, issue, sent: true });
          this.#goOut(entry);
        },
        uploading: (loaded, total) => {
          if (!current() || total <= 0) return;
          const uploaded = Math.min(100, Math.floor((loaded * 100) / total));
          if (uploaded !== entry.write.uploaded) this.#show(entry, { ...entry.write, uploaded });
        },
        failed: () => {
          if (current() && (!entry.write.retried || entry.write.uploaded !== undefined)) {
            this.#show(entry, { ...entry.write, retried: true, uploaded: undefined });
          }
        },
        signal: stop.signal,
        // The person's session may have lapsed under the write: the page reads who is signed in
        // again, and a lapse holds every write until the sign-in that follows (`signedIn`). The
        // answer says whether the check, read afresh, still names the person who pressed it,
        // which makes a repeated 401 Dispatch's refusal (`writeUnderKey`). The answer read is
        // the newest check's, once it is in (`askSignInAgain`): another ask made meanwhile starts
        // a check of its own, and a check paused offline has not answered yet.
        unauthorized: async () => {
          await askSignInAgain(this.#client);
          const state = this.#client.getQueryState<AuthenticatedUser>(["whoami"]);
          return (
            state?.status === "success" &&
            !state.isInvalidated &&
            state.data?.login === entry.write.login
          );
        },
      }).then(
        (answer) => {
          entry.held = false;
          if (current()) this.#landed(entry, answer);
          turn.settled.resolve(answer);
        },
        (error: unknown) => {
          let refusal = error instanceof Error ? error : new Error(String(error));
          const held = entry.held;
          entry.held = false;
          if (current()) {
            // Asked before the refusal is read as a verdict or not: the write its kind makes in
            // its place goes on as this one.
            const fellBack = this.#fallBack(entry, refusal);
            if (fellBack && !held) {
              if (!stop.signal.aborted) return decided();
              // The reader pressed Stop trying before the answer came: the write made in its
              // place ends as they asked, stopped, with no verdict and nothing of it sent, as a
              // write does whose answer after its Stop is none, and its Retry sends it under its
              // own key.
              refusal = new SendStoppedError();
            }
            // A write a lapse held goes back in its line, to be made again under its key once
            // its person signs in, the new key of the write made in its place included; one
            // whose key Dispatch has forgotten meanwhile has no key to go under, so it is refused
            // for the reader to Retry as a new write.
            if (held && (fellBack || retriesUnderItsKey(refusal))) this.#rejoin(entry);
            else this.#refused(entry, refusal);
          }
          turn.settled.reject(refusal);
        }
      );
    void decided().finally(() => clearTimeout(deadline));
  }

  /** Puts in the place of `entry`'s write the one its kind makes after `refusal`
   *  (`WriteKind.fallback`), and says whether there was one: its record, made from its own
   *  request, under a new key nothing has gone out under, kept under that key in place of the old
   *  one. It keeps its place in its line, where it stands, its press and its turn, and the key it
   *  was pressed under (`Write.pressedKey`). */
  #fallBack(entry: Entry, refusal: Error): boolean {
    const made = kinds.get(entry.write.kind)?.fallback?.(entry.write.detail, refusal);
    if (made === undefined) return false;
    const { detail, request } = made;
    this.#kept.forget(entry.write.key);
    entry.attempt = (bounds) => api.send(request, bounds);
    entry.request = request;
    const key = newSendKey();
    this.#update(entry, { ...entry.write, detail, key, retried: false, sent: false });
    return true;
  }

  /** Stops `entry`'s trying for a lapsed session: one out ends after the attempt in flight, whose
   *  answer is still its own, and goes back in its line (`#rejoin`); a queued one waits where it
   *  is, and one the reader was stopping ends as they asked. A sign-out has landed instead: the
   *  session it was to end has ended, so its press settles as a landing with no answer, and its
   *  surface discards what the person chose to discard rather than leaving it held for a sign-in
   *  (`app.tsx`). */
  #hold(entry: Entry): void {
    if (entry.endsWithSession) {
      entry.stop.abort();
      const { press, turn } = entry;
      entry.press = undefined;
      entry.turn = undefined;
      this.#remove(entry);
      press?.resolve(null);
      turn?.settled.resolve(null);
      this.#emit({ answer: null, kind: "landed", write: entry.write });
      this.#settleOut(entry, "landed");
      return;
    }
    const { write } = entry;
    if (write.status === "sending" || (write.status === "late" && !write.stopping)) {
      entry.held = true;
      entry.stop.abort();
    }
  }

  /** Puts `entry`, whose trying a lapse stopped, back in its line where it stood - past its
   *  deadline already if it was then - to go once its person signs in again. */
  #rejoin(entry: Entry): void {
    const late = entry.write.status === "late";
    entry.stop = new AbortController();
    entry.write = { ...baseOf(entry.write), status: "queued" };
    this.#join(entry, late ? "late" : "sending");
  }

  /** The write `entry` landed with `answer` (`null` for a landing with none): it leaves, or stays
   *  made for its kind to show, its kind refreshes what it wrote, and each refused write it
   *  carries that ended with no verdict is made needless and kept no longer (`#outdate`). The
   *  landing is told before the store reads anything again for it, so every read it starts was
   *  sent after it: a listener that orders Dispatch's answers by when each read went out
   *  (`issue-field-writes.ts`) counts those reads as newer than the landing. */
  #landed(entry: Entry, answer: unknown): void {
    const kind = kinds.get(entry.write.kind);
    const awaited = entry.press !== undefined;
    entry.press?.resolve(answer);
    entry.press = undefined;
    if (kind?.keepsMade === true && answer !== null) {
      clearTimeout(entry.expiry);
      this.#forget(entry);
      this.#update(entry, { ...baseOf(entry.write), answer, status: "made" });
    } else {
      this.#remove(entry);
    }
    this.#outdate(entry.write);
    const refreshedAll = kind?.landed === undefined && (!awaited || answer === null);
    if (kind?.landed !== undefined) kind.landed(this.#client, entry.write, answer, awaited);
    this.#emit({ answer, kind: "landed", write: entry.write });
    if (refreshedAll) void this.#client.invalidateQueries();
    this.#settleOut(entry, "landed", refreshedAll);
    this.#advance(entry.write.target);
  }

  /** The write `entry` was refused: it stays for Retry or Discard unless it is dropped inline
   *  or never shown. A refusal its press's surface takes, or a conflict its kind claims
   *  (`#claimed`), stays claimed. The next write of its target goes. A conflict that stays
   *  takes the place of each unsent claim it carries too (`#supersedeUnsent`). One Dispatch
   *  refused because someone else is signed in goes with every write of its login, and the page
   *  reads who is signed in again. A refused sign-out leaves its person signed in, so every write
   *  of theirs it held goes on. */
  #refused(entry: Entry, refusal: Error): void {
    const press = entry.press;
    press?.reject(refusal);
    entry.press = undefined;
    if (
      refusal instanceof ApiError &&
      refusal.status === 409 &&
      refusal.code === DISPATCH_LOGIN_CHANGED
    ) {
      const login = entry.write.login;
      this.#drop([...this.#entries.values()].filter((other) => other.write.login === login));
      void askSignInAgain(this.#client);
      return;
    }
    const inline = typeof entry.inline === "function" ? entry.inline(refusal) : entry.inline;
    const stays = inline !== true && entry.write.presentation !== "quiet";
    const refused: Write = { ...baseOf(entry.write), claimed: false, refusal, status: "refused" };
    const claimed =
      stays && ((inline === "claim" && press !== undefined) || this.#claimed(refused, refusal));
    const write = claimed ? { ...refused, claimed } : refused;
    if (stays) this.#update(entry, write);
    else this.#remove(entry);
    if (stays && isConflict(refusal)) this.#supersedeUnsent("all");
    kinds.get(write.kind)?.undone?.(this.#client, write);
    this.#emit({ kind: "refused", refusal, write });
    this.#settleOut(entry, "refused");
    this.#advance(write.target);
    if (
      entry.endsWithSession &&
      write.login !== undefined &&
      this.#signingOut.delete(write.login)
    ) {
      this.#advanceEvery();
    }
  }

  /** Whether a surface takes `write`'s refusal to settle with the reader: a conflict
   *  (`isConflict`) its kind's surface claims (`WriteKind.claims`). */
  #claimed(write: Write, refusal: Error): boolean {
    if (!isConflict(refusal)) return false;
    return kinds.get(write.kind)?.claims?.(this.#client, write, refusal) === true;
  }

  /** Lets go of each write claimed with none of it sent (`claimUnsent`) that a refused write which
   *  went out carries too (`WriteKind.supersedes`): the refused write stands for the reader's text
   *  alone, so the shell's line never names it twice. `all` lets such a claim go whether a surface
   *  holds it still or not, as a conflict that stays lands and once a reload has taken every write
   *  up, in whatever order. `unclaimed` lets go only one on the shell's line, as a surface hands a
   *  write back (`unclaim`): a surface that still draws its claim keeps it until it goes too. */
  #supersedeUnsent(which: "all" | "unclaimed"): void {
    const conflicts = [...this.#entries.values()].filter(
      ({ write }) => write.status === "refused" && isConflict(write.refusal)
    );
    for (const entry of conflicts) {
      const unsent = entry.write;
      const supersedes = kinds.get(unsent.kind)?.supersedes;
      if (unsent.status !== "refused" || unsent.sent || supersedes === undefined) continue;
      if (which === "unclaimed" && unsent.claimed) continue;
      const carried = conflicts.some(
        ({ write }) => write.sent && write.kind === unsent.kind && supersedes(write, unsent)
      );
      if (carried) this.#remove(entry);
    }
  }

  /** Makes needless each write the landed `landed` carries (`WriteKind.outdates`), and keeps it no
   *  longer: one of its kind that stands refused with no verdict of Dispatch's
   *  (`endedWithoutVerdict`), for a Retry - no conflict, which no Retry makes again. The run goes
   *  on through every refused write of the kind that a write it reached carries, whatever refused
   *  it, each once: a write Dispatch refused with a verdict, a conflict among them, is no write to
   *  let go, but what it was made on is carried all the same. A write the store no longer holds -
   *  one discarded - is no link, so the run stops there. A Retry of a write made needless lets it
   *  go (`retry`), and a reload does not take it up. */
  #outdate(landed: Write): void {
    const outdates = kinds.get(landed.kind)?.outdates;
    if (outdates === undefined) return;
    const reached = new Set<number>();
    const carriers = [landed];
    for (let carrier = carriers.pop(); carrier !== undefined; carrier = carriers.pop()) {
      for (const entry of this.#entries.values()) {
        const { write } = entry;
        if (reached.has(write.id) || write.kind !== carrier.kind) continue;
        if (write.status !== "refused" || !outdates(carrier, write)) continue;
        reached.add(write.id);
        carriers.push(write);
        if (entry.outdated || isConflict(write.refusal)) continue;
        if (!endedWithoutVerdict(write.refusal)) continue;
        entry.outdated = true;
        this.#forget(entry);
      }
    }
  }

  /** Drops every one of `entries` wherever it stands (`#take`), and only then starts the writes
   *  whose turn that gives, each line once: a write waiting behind a dropped one is either
   *  dropped with it or still holds its place, and is never started on the way. */
  #drop(entries: readonly Entry[]): void {
    for (const target of this.#take(entries)) this.#advance(target);
  }

  /** Takes every one of `entries` out of the store first, then lets each go wherever it stood: its
   *  trying stops, its press is refused, nothing of it is kept, and its kind undoes what it showed
   *  of it. Starts nothing, and answers the targets whose lines it took writes from. */
  #take(entries: readonly Entry[]): Set<string | undefined> {
    const taken = entries.filter((entry) => this.#entries.get(entry.write.id) === entry);
    for (const entry of taken) this.#entries.delete(entry.write.id);
    for (const entry of taken) {
      clearTimeout(entry.expiry);
      entry.stop.abort();
      entry.press?.reject(new SendStoppedError());
      entry.press = undefined;
      entry.turn?.settled.reject(new SendStoppedError());
      entry.turn = undefined;
      this.#forget(entry);
      kinds.get(entry.write.kind)?.undone?.(this.#client, entry.write);
      endNamedWrite(entry.write.pressedKey);
      this.#settleOut(entry, "discarded");
    }
    if (taken.length > 0) this.#publish();
    return new Set(taken.map((entry) => entry.write.target));
  }

  #remove(entry: Entry): void {
    clearTimeout(entry.expiry);
    if (this.#entries.get(entry.write.id) !== entry) return;
    this.#entries.delete(entry.write.id);
    this.#forget(entry);
    this.#publish();
  }

  /** Lets go of what is kept of `entry`: its entry, an upload's file, and the file of a keep
   *  still in flight under another key, whose row `kept-files` drops rather than leaving it for
   *  `keepOnly` to reap a day later. */
  #forget(entry: Entry): void {
    this.#kept.forget(entry.write.key);
    if (entry.file !== undefined) void this.#files.delete(entry.write.key);
    const { keeping } = entry;
    if (keeping !== undefined && keeping.key !== entry.write.key) {
      void this.#files.delete(keeping.key);
    }
  }

  /** Puts `write` in the place of `entry`'s, keeps what a reload must take up, and tells every
   *  listener. */
  #update(entry: Entry, write: Write): void {
    entry.write = write;
    if (this.#entries.get(write.id) !== entry) return;
    this.#keep(entry);
    this.#publish();
  }

  /** Keeps the write `entry` as it stands, for the person who pressed it, with what its key has
   *  carried - `null` where nothing has gone out under it, written like any other answer: the
   *  page after a reload reads that fact back rather than working it out from the entry, which
   *  a write re-pressed under another's key cannot answer for (`#carried`). An upload whose
   *  file is not under its key - the keep is still in flight, or the browser kept nothing - is
   *  kept nowhere, since a record naming a file that is not there is one a reload drops with
   *  nothing shown and nothing sent; leaving the page is still confirmed while it is out. Nor is
   *  a write a newer landing made needless (`Entry.outdated`). */
  #keep(entry: Entry): void {
    const { write } = entry;
    const state = keptState(write);
    if (write.login === undefined || state === undefined || entry.outdated) return;
    if (entry.unkept || entry.keeping?.key === write.key) {
      this.#kept.keepNothing({ key: write.key, presentation: write.presentation, state });
      return;
    }
    const kind = kinds.get(write.kind);
    this.#kept.keep({
      carried: this.#carried.get(write.key) ?? null,
      detail: kind?.keep === undefined ? write.detail : kind.keep(write.detail),
      issue: write.issue ?? null,
      key: write.key,
      keyed: write.keyed,
      kind: write.kind,
      label: write.label,
      login: write.login,
      presentation: write.presentation,
      pressedAt: write.pressedAt,
      request: entry.request === null ? null : keptRequest(entry.request),
      sent: write.sent,
      state,
      target: write.target ?? null,
    });
  }

  /** Puts `write` in the place of `entry`'s and tells every listener, keeping nothing: what changed
   *  - an upload's progress, a failed attempt - is not what a reload takes up. */
  #show(entry: Entry, write: Write): void {
    entry.write = write;
    if (this.#entries.get(write.id) === entry) this.#publish();
  }

  #publish(): void {
    const rows = [...this.#entries.values()]
      .map((entry) => entry.write)
      .sort((a, b) => a.id - b.id);
    this.#rows = rows.length === 0 ? NO_WRITES : rows;
    for (const listener of this.#listeners) listener();
  }

  /** Tells every listener how a write ended. A named press still waiting on the write for an
   *  answer gets none, so its run ends with it (`endNamedWrite`), under the key it was pressed
   *  under. */
  #emit(outcome: WriteOutcome): void {
    endNamedWrite(outcome.write.pressedKey);
    for (const listener of this.#outcomes) listener(outcome);
  }

  /** Tells the issue of `entry`'s write that it went out, once until it settles: from its join
   *  where the write names its issue then, else from its first attempt's request. */
  #goOut(entry: Entry): void {
    const { issue } = entry.write;
    if (entry.out || issue === undefined) return;
    entry.out = true;
    for (const listener of this.#issueWrites.get(issue) ?? []) listener("out", entry.write, false);
  }

  /** Tells the issue of `entry`'s write, where it was told the write went out, how it settled:
   *  with `refreshedAll` where the store refreshed every query as it landed. */
  #settleOut(entry: Entry, phase: Exclude<IssueWritePhase, "out">, refreshedAll = false): void {
    const { issue } = entry.write;
    if (!entry.out || issue === undefined) return;
    entry.out = false;
    for (const listener of this.#issueWrites.get(issue) ?? []) {
      listener(phase, entry.write, refreshedAll);
    }
  }

  #nextId(): number {
    this.#ids += 1;
    return this.#ids;
  }

  #nextJoin(): number {
    this.#joins += 1;
    return this.#joins;
  }
}

/** How a kept state resumes once its write is made again. */
function resumedFrom(state: KeptState): From {
  if (state.status === "late") return state.stopping ? "stopping" : "late";
  return "sending";
}

/** How `write`'s state is kept, or `undefined` for one that is made and so kept no longer. */
function keptState(write: Write): KeptState | undefined {
  switch (write.status) {
    case "queued":
    case "sending":
      return { status: write.status };
    case "late":
      return { status: "late", stopping: write.stopping };
    case "refused":
      return { refusal: keptRefusal(write.refusal), status: "refused" };
    case "made":
      return undefined;
  }
}

const stores = new WeakMap<QueryClient, Writes>();

/** The writes that live with `client`: one store per app, as there is one client. */
export function writesOf(client: QueryClient): Writes {
  let store = stores.get(client);
  if (store === undefined) {
    store = new Writes(client);
    stores.set(client, store);
  }
  return store;
}

/** Has `watch` told of every store made from now on (none when `undefined`), for the unit tests'
 *  preload, which stops each one's trying after every test (`Writes.clear`). A store outlives the
 *  test that made it, and a write it left out goes on retrying on its backoff once the test's spies
 *  are restored, so against the real client: into the tests after it, and into the next file's when
 *  `bun test` runs every file in one process, where the network guard fails whichever test is
 *  running when the retry reaches the network. */
export function watchWriteStores(watch: ((store: Writes) => void) | undefined): void {
  watcher = watch;
}

export function useWrites(): Writes {
  return writesOf(useQueryClient());
}

/**
 * What `select` picks out of every write the store holds, re-rendering only when that changes:
 * the pick is made again only when a write changes or `key` - what the pick is of, by name - does,
 * and handed back as the same value while it holds the same items (an array) or is the same value.
 */
export function useWriteSelection<R>(key: string, select: (rows: readonly Write[]) => R): R {
  const store = useWrites();
  const last = useRef<{
    readonly key: string;
    readonly rows: readonly Write[];
    readonly picked: R;
  }>(undefined);
  const pick = useRef(select);
  pick.current = select;
  return useSyncExternalStore(store.subscribe, () => {
    const rows = store.rows();
    const before = last.current;
    if (before?.rows === rows && before.key === key) return before.picked;
    const picked = pick.current(rows);
    const same =
      before !== undefined &&
      (Object.is(before.picked, picked) ||
        (Array.isArray(before.picked) &&
          Array.isArray(picked) &&
          before.picked.length === picked.length &&
          before.picked.every((item, index) => Object.is(item, picked[index]))));
    const kept = same ? before.picked : picked;
    last.current = { key, picked: kept, rows };
    return kept;
  });
}
