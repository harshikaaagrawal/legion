import {
  type AgentInterruptNoAnswerCause,
  AgentInterruptNoAnswerResponseSchema,
  type AskThreadPage,
  type AskThreadRow,
  type CommentThreadPage,
  type IdempotencyLandedCode,
  type InboxThreadKind,
  type MessageThreadPage,
} from "@legion/contracts";
import {
  AUTH_NO_IDENTITY,
  answerNotKept,
  DISPATCH_LOGIN_HEADER,
  everyBuildReadsSearch,
  ID_AMBIGUOUS,
  IDEMPOTENCY_ANSWER_NOT_KEPT,
  IDEMPOTENCY_KEY_COMMITTED,
  IDEMPOTENCY_KEY_HEADER,
  IDEMPOTENCY_KEY_IN_FLIGHT,
  IDEMPOTENCY_REPLAYED_HEADER,
  NO_ROUTE_MESSAGE_PREFIX,
  NO_ROUTE_ROLLING_RELEASE_MESSAGE,
  REFERENCE_TARGETS_MAX,
  retryNoRoute,
  type Sleep,
  sleep,
} from "@legion/contracts/dispatch-api-constants";
import {
  DISPATCH_ASKS_HEADER,
  type DISPATCH_FILE_PICKER_UPLOAD_SOURCE,
  type DISPATCH_LIVE_VIEW_MESSAGE_SOURCE,
  DISPATCH_MESSAGE_SOURCE_HEADER,
  DISPATCH_TIMING_GET_ROUTES,
  DISPATCH_TIMING_POST_ROUTES,
  DISPATCH_UPLOAD_SOURCE_FIELD,
  DISPATCH_WEB_BUILD_HEADER,
} from "@legion/contracts/dispatch-api-limits";

import {
  type BrowserRequestTiming,
  type InboxPressRoute,
  type NamedPress,
  timeInboxRead,
  timeNamedWrite,
  type WritePressRoute,
} from "../lib/browser-timings";
import { runningBuild } from "./build";
import { setDispatchOrigins } from "./origins";
import {
  type Answer,
  type Body,
  type FormBody,
  type Json200,
  type Op,
  type PathParams,
  type PathsOf,
  type Query,
  type QueryParams,
  type RequestBody,
  repoParams,
  routeUrl,
  storedRepoParams,
} from "./paths";
import { reachable, routeOf, unreachable } from "./reachability";

import type {
  ArtifactVersionContent,
  ArtifactVersionText,
  AskRewriteAnswer,
  AuthenticatedUser,
  CommentWithTrees,
  CreateArtifactInput,
  DispatchEvent,
  DispatchUser,
  DuplicateCandidate,
  IDCandidate,
  IssueAskRow,
  IssueAskThreadRow,
  IssueReferencesAnswer,
  MessageRead,
  NewIssueSettings,
  ParentStatusConflictIssue,
  StatusChangeEntry,
  TargetCandidate,
  UserIssueState,
} from "./types";

export type FetchImplementation = (
  input: RequestInfo | URL,
  init?: RequestInit
) => Promise<Response>;

/**
 * How an upload reaches Dispatch: `init` (its body a multipart form) sent to `path`, answered with
 * Dispatch's response, and `progress` called as each piece of the body goes up - with how much of
 * it has gone (`sent`), when the transport knows - and as the answer comes back. The browser's
 * `fetch` reports no upload progress, so a large file on a slow line would look silent for as long
 * as it uploads; `xhrUpload` is the one that reports it.
 */
export type UploadImplementation = (
  path: string,
  init: RequestInit,
  progress: (sent?: UploadProgress) => void
) => Promise<Response>;

/** How much of an upload's body has gone up, in bytes, out of how many. */
export interface UploadProgress {
  readonly loaded: number;
  readonly total: number;
}

/** The largest body a write the page lets finish as it goes (`keepalive`) may carry: the browser
 *  caps every such request's body together at 64 KiB. */
const maxKeepaliveBodyBytes = 30 * 1024;
const utf8 = new TextEncoder();

/** Whether the page is going: from its `pagehide` until the browser shows it again (`pageshow`,
 *  a page it kept and brings back). A small write that starts then, its body under
 *  `maxKeepaliveBodyBytes`, is let finish as the page goes (`keepalive`), under its key or not:
 *  the write a field makes as the tab closes (`InPlaceField`, `PriorityDescription`) has no
 *  reload after it to make it again. A larger one is not, and one that waits then behind a write
 *  of the same target still out (`write-store.ts`'s `#advance`) does not start before the page is
 *  gone. This module listens as it loads, before any field adds its own `pagehide` listener, so
 *  a field's write finds the page going. */
let pageGoing = false;
if (typeof window !== "undefined") {
  window.addEventListener("pagehide", () => {
    pageGoing = true;
  });
  window.addEventListener("pageshow", () => {
    pageGoing = false;
  });
}

/** Forgets that the page went: the unit-test preload, between tests, whose `pagehide` ends no
 *  page. */
export function resetPageGoing(): void {
  pageGoing = false;
}

/** One item a refusal lists for the caller to choose between: the items an ambiguous id prefix
 *  names (`ID_AMBIGUOUS`), the issues a duplicate check found, or the positions an anchored
 *  quote resolved at. Each refusal's own `code` says which of the three its list holds. */
export type ErrorCandidate = IDCandidate | DuplicateCandidate | TargetCandidate;

interface ErrorPayload {
  code?: string;
  error?: string;
  cause?: unknown;
  state?: UserIssueState;
  candidates?: readonly ErrorCandidate[];
  changes_reason?: string;
  refusal?: string;
  issues?: readonly ParentStatusConflictIssue[] | null;
  changed?: readonly StatusChangeEntry[] | null;
}

export class ApiError extends Error {
  readonly code: string | undefined;
  readonly status: number;
  readonly state: UserIssueState | undefined;
  /** What the refusal listed for the caller to choose between, read by the page that shows the
   *  choice; the shape of each entry follows `code` (`ErrorCandidate`). Undefined for a refusal
   *  that listed nothing, which is almost all of them. */
  readonly candidates: readonly ErrorCandidate[] | undefined;
  /** The issues a `409 PARENT_STATUS_CONFLICT` names: each one whose status the write would put
   *  out of line with its parent's or its children's, with its status and whether it is the
   *  parent or a child. Undefined for every other refusal. */
  readonly issues: readonly ParentStatusConflictIssue[] | undefined;
  /** What a refused `POST /api/v1/issues/{key}/status-change` changed before the refusal: the
   *  entry of each step that committed, in the order the steps ran. Empty when no step did, and
   *  undefined for a refusal of any other route. */
  readonly changed: readonly StatusChangeEntry[] | undefined;
  /** How long the server asked the caller to wait before trying again (`Retry-After` in
   *  delta-seconds, as Dispatch sends with a 503 refusing excess load), in milliseconds;
   *  undefined when the response carried none. */
  readonly retryAfterMs: number | undefined;
  /** The reason a request for changes sends to the author once Dispatch refused the person's
   *  approval for the form of The Spec (`SPEC_FORM`); undefined on every other refusal. */
  readonly changesReason: string | undefined;
  /** A refusal for the form of The Spec (`SPEC_FORM`) without its next step, which Dispatch keeps
   *  apart (`next_step`): a page that names a next step of its own shows it after these words.
   *  The message is the whole refusal, as Dispatch wrote it. Undefined on every other refusal. */
  readonly refusal: string | undefined;
  /** The validated cause of a Stop's AGENT_NO_ANSWER refusal. Missing or unknown causes say
   *  nothing about whether the session heard it. This is not Error.cause's exception chain. */
  readonly stopNoAnswerCause: AgentInterruptNoAnswerCause | undefined;

  constructor(status: number, payload: ErrorPayload, retryAfterMs?: number) {
    super(payload.error ?? `Dispatch request failed (${status})`);
    this.name = "ApiError";
    this.code = payload.code;
    this.status = status;
    this.state = payload.state;
    this.candidates = payload.candidates;
    this.issues = payload.issues ?? undefined;
    this.changed = payload.changed ?? undefined;
    this.retryAfterMs = retryAfterMs;
    this.changesReason = payload.changes_reason;
    this.refusal = payload.refusal;
    const noAnswer = AgentInterruptNoAnswerResponseSchema.safeParse(payload);
    this.stopNoAnswerCause = noAnswer.success ? noAnswer.data.cause : undefined;
  }
}

/** The items an `ID_AMBIGUOUS` refusal listed, or undefined for any other failure and for a
 *  refusal that listed none, which there is no list to show for. The code is what says the
 *  entries are these and not a duplicate check's issues (`ErrorCandidate`). */
export function ambiguousItems(error: unknown): readonly IDCandidate[] | undefined {
  if (!(error instanceof ApiError) || error.code !== ID_AMBIGUOUS) {
    return undefined;
  }
  const items = error.candidates?.filter(isIDCandidate) ?? [];
  return items.length === 0 ? undefined : items;
}

function isIDCandidate(candidate: ErrorCandidate): candidate is IDCandidate {
  return "id" in candidate && "kind" in candidate;
}

/** The message of a `NetworkError`. */
export const NETWORK_ERROR_MESSAGE = "Dispatch could not be reached";

/** A request the browser could not get an answer to at all: the connection failed or dropped
 *  (`fetch`'s and XHR's own error). It is no refusal - the request may have reached Dispatch - so
 *  a read is asked again by the queries' policy and a write again under its key. */
export class NetworkError extends Error {
  readonly path: string;

  constructor(path: string, cause: unknown) {
    super(NETWORK_ERROR_MESSAGE, { cause });
    this.name = "NetworkError";
    this.path = path;
  }
}

/** A 2xx whose body is not JSON - a proxy's page, a body cut short - so it says nothing of what
 *  Dispatch did. The write is asked again under its key, and Dispatch answers the repeat with the
 *  first's answer. */
export class UnreadableAnswerError extends Error {
  readonly status: number;

  constructor(status: number, cause: unknown) {
    super(`Dispatch answered ${status} with a body that is not JSON`, { cause });
    this.name = "UnreadableAnswerError";
    this.status = status;
  }
}

/** The kinds `GET /api/v1/references/questions` reads a reference source as, from the route's
 *  own query schema: a document version, an ask, a comment or an issue message. */
export type ReferenceSourceKind = NonNullable<
  QueryParams<Op<"/api/v1/references/questions", "get">>["kind"]
>;

/** How long the page lets Dispatch go silent on a request - no response headers yet, no piece of
 *  its body, and for an upload no piece of the request body sent either - before it gives the
 *  request up (`RequestTimeoutError`). A read Dispatch never answers, or stops answering halfway,
 *  would otherwise hold its page loading for good; given up, it is retried by the queries' shared
 *  policy, as a dropped connection is. A body that keeps moving, either way, goes on however long
 *  it takes: the deadline is on the silence, not the transfer. */
export const REQUEST_DEADLINE_MS = 30_000;

/** What a read of the text routes sends beside the page's own headers: `Dispatch-Asks: 1`
 *  (`DISPATCH_ASKS_HEADER`), which says the page reads each ask's state and answer from the
 *  answer's `asks` member, so Dispatch serves markdown with none of an ask block's server-owned
 *  attributes rather than the form it keeps for one release for the readers of the release before. */
const readsAsks: RequestInit = { headers: [[DISPATCH_ASKS_HEADER, "1"]] };

/** How many references one `getReferenceTargets` may name: `REFERENCE_TARGETS_MAX`, the literal in
 *  `@legion/contracts` that is generated into Go and that the server reads as its own cap
 *  (`referenceTargetsMax` in `packages/envoy/internal/dispatch/api/reference_targets.go`). Past
 *  it the read is refused `400 CAP_EXCEEDED`, so a caller holding more reads them in batches. */
export { REFERENCE_TARGETS_MAX };

/** The budget, in characters of query string, that the batches of `referenceTargetsQuery` keep
 *  each `getReferenceTargets` call inside (`referenceTargetBatches` in `queries.ts`), except a
 *  batch of one address longer than the budget, which goes alone and passes it: a batch of no
 *  address would name nothing. `getReferenceTargets` itself writes every reference it is given
 *  and applies no budget. The server bounds a batch by the count alone and says so
 *  (`referenceTargetsMax` in `packages/envoy/internal/dispatch/api/reference_targets.go`): it
 *  sets no limit on the request line itself, but a proxy in front of it can set one, and 16 KB is
 *  one known such limit (an AWS load balancer's). A full batch of comment or message references
 *  encodes to more than that, so a caller splits by the length it writes as well as by the
 *  count, which is the two-request read that comment describes. The budget is the query alone,
 *  which leaves the route, the verb and the version of the request line room of their own inside
 *  16 KB. It is set under that one known limit, not measured against the deployed Dispatch. */
export const REFERENCE_TARGETS_MAX_QUERY_CHARS = 12_000;

/** The message of a `RequestTimeoutError` given up after `deadlineMs` of silence. */
export function requestTimeoutMessage(deadlineMs: number): string {
  return `Dispatch did not answer within ${deadlineMs / 1000} seconds`;
}

/** A request Dispatch went silent on for its deadline, which the page then aborted. It is no
 *  refusal: the request may still have reached Dispatch, so only a read, or a write made again
 *  under its key (`writeUnderKey`), is asked again. */
export class RequestTimeoutError extends Error {
  readonly path: string;

  constructor(path: string, deadlineMs: number) {
    super(requestTimeoutMessage(deadlineMs));
    this.name = "RequestTimeoutError";
    this.path = path;
  }
}

/** How a caller bounds one attempt of a request: how long Dispatch may go silent on it (`null` for
 *  no limit; left out, `REQUEST_DEADLINE_MS` for a GET, and no limit for any other method). */
export interface RequestBounds {
  readonly deadlineMs?: number | null;
}

/** Every method a write goes as: the one list `WriteRequest.method` and the check of a kept write
 *  (`write-storage.ts`) are both read from. */
export const WRITE_METHODS = ["DELETE", "PATCH", "POST", "PUT"] as const;

export type WriteMethod = (typeof WRITE_METHODS)[number];

/** Whether a write of `method` goes under its key, which it sends as `Idempotency-Key`: a `POST`
 *  or a `PATCH`, each of which Dispatch would do a second time when a dropped answer has the page
 *  ask again. A `PUT` or a `DELETE` is the same change however often it is made, so it sends no
 *  key and Dispatch keeps nothing under one for it. The one place that rule is written: `send`
 *  reads it as it builds the headers, the write store as it records each write (`Write.keyed`),
 *  and `keySpent` reads it to decide whether a key's age stops a write, which is how both the
 *  retry loop (`writeUnderKey`) and a kept refusal (`refusalFrom`) reach it.
 */
export function goesUnderKey(method: WriteMethod): boolean {
  return method === "POST" || method === "PATCH";
}

/** What a request is answered with, for the type checker alone: no request carries it. */
declare const answeredWith: unique symbol;

export type AgentMessageSource = typeof DISPATCH_LIVE_VIEW_MESSAGE_SOURCE;

/** One write as it goes to Dispatch: its method, its path and its body - JSON, a multipart form
 *  (an upload), or none - and, for the type checker, what Dispatch answers it with (`T`): a
 *  request's builder names it (`issuePatchRequest` answers an `Issue`), so a write made from its
 *  request alone (`WriteSpec.request`) is answered as its client method's is. A kept write is
 *  this, made again after a reload (`send`). */
export interface WriteRequest<T = unknown> {
  readonly method: WriteMethod;
  readonly path: string;
  readonly body?: unknown;
  readonly messageSource?: AgentMessageSource;
  readonly [answeredWith]?: T;
}

/** One attempt of a write, as the one write path (`Writes.run`) hands it over from the press it
 *  belongs to: the key that names the person's action - minted when the person acts, the same on
 *  every attempt of it, and what the store keeps it under; sent as `Idempotency-Key` on a `POST`
 *  and a `PATCH`, and never on a `PUT` or a `DELETE`, which are the same however often they are
 *  made - the login of the person who pressed it (`Dispatch-Login`, sent on every write, so
 *  Dispatch refuses it under anyone else's session), the attempt's silence deadline, `sent`, told
 *  the request as it goes out, for a caller that keeps it to make again, and `progress`, told how
 *  much of an upload's body has gone up. Every write method takes these, so a write made outside
 *  the store does not type-check. */
export interface WriteBounds extends RequestBounds {
  readonly key: string;
  readonly login?: string;
  readonly sent?: (request: WriteRequest) => void;
  readonly progress?: (loaded: number, total: number) => void;
}

/** A write Dispatch had already made, with no answer it can give for it (`code`): Dispatch gives
 *  no copy of the first answer, which was too large for it to keep or holds a comment or an issue
 *  message that was deleted, or a document version name a delete replaced, so the repeat came
 *  back with the first one's status and no resource
 *  (`IDEMPOTENCY_ANSWER_NOT_KEPT`), or the answer was lost before Dispatch stored it, so the repeat
 *  came back `409 KEY_COMMITTED` (`isKeyCommitted`). The write landed; its caller reads what it
 *  wrote again, and shows no refusal. */
export class AnswerNotKeptError extends Error {
  readonly code: IdempotencyLandedCode;
  readonly status: number;

  constructor(code: IdempotencyLandedCode, status: number, message: string) {
    super(message);
    this.name = "AnswerNotKeptError";
    this.code = code;
    this.status = status;
  }
}

/** Whether Dispatch is still running the first request under this write's key: nothing ran, and
 *  the write is asked again under the same key. */
export function isKeyInFlight(error: unknown): error is ApiError {
  return (
    error instanceof ApiError && error.status === 409 && error.code === IDEMPOTENCY_KEY_IN_FLIGHT
  );
}

/** Whether Dispatch made this write's key's write already, and lost the answer before it stored
 *  it (`409 KEY_COMMITTED`, even after a 5xx the first attempt was answered): the write landed, and
 *  Dispatch will not run it again. */
export function isKeyCommitted(error: unknown): error is ApiError {
  return (
    error instanceof ApiError && error.status === 409 && error.code === IDEMPOTENCY_KEY_COMMITTED
  );
}

// A 401 means "not signed in" and should never be retried or confused with a transient
// network/5xx failure, which the caller should retry and eventually surface with a Retry
// affordance instead of bouncing the user to the sign-in page.
export function isUnauthorized(error: unknown): boolean {
  return error instanceof ApiError && error.status === 401;
}

/** Whether `error` is Dispatch's refusal of the request (a `4xx`), which the same request sent
 *  again would be answered alike, rather than a failure to answer it (a 5xx, a dropped
 *  connection). */
export function isRefusal(error: unknown): boolean {
  return error instanceof ApiError && error.status >= 400 && error.status < 500;
}

/** Whether `error` is the sign-in check's `503 EVENT_HEAD_UNAVAILABLE`: Dispatch has no event id
 *  it can vouch for as final yet, which a process just restarted while an event write from before
 *  it is still open answers until that write ends. The page asks again until it answers
 *  (`queryRetry`); nothing about the session is wrong. */
export function isEventHeadUnavailable(error: unknown): boolean {
  return (
    error instanceof ApiError && error.status === 503 && error.code === "EVENT_HEAD_UNAVAILABLE"
  );
}

/** Whether `error` is Dispatch's own answer that the caller is signed in to nobody
 *  (`401 AUTH_NO_IDENTITY`), rather than a 401 from something in front of Dispatch - an
 *  authenticating proxy refusing the request, which says nothing about the Dispatch session. A
 *  sign-out's landing turns on the difference: Dispatch's 401 means the session it was ending is
 *  already gone, and a proxy's means the sign-out never reached Dispatch at all.
 */
export function isNoIdentity(error: unknown): boolean {
  return error instanceof ApiError && error.status === 401 && error.code === AUTH_NO_IDENTITY;
}

// The architecture TREE read answers this 404 for a project with no source — definitive like an
// auth outcome, since retrying changes nothing. The project's source list answers `[]` instead:
// the question it asks has "no source" as an ordinary answer, and a 404 made every reader of an
// ordinary project page log a failed request.
export function isSourceNotFound(error: unknown): boolean {
  return error instanceof ApiError && error.status === 404 && error.code === "SOURCE_NOT_FOUND";
}

// A document that no longer exists cannot be restored, so its browser-held edits are discarded
// when the admission read confirms this exact server response. Other 404s remain retryable.
export function isArtifactNotFound(error: unknown): boolean {
  return error instanceof ApiError && error.status === 404 && error.code === "ARTIFACT_NOT_FOUND";
}

// An unsubscribe of a session the owner's subscriptions no longer name: removed already - by an
// earlier unsubscribe whose answer the page never had, or by someone else - which is the state
// the unsubscribe asks for.
export function isSubscriberNotFound(error: unknown): boolean {
  return error instanceof ApiError && error.status === 404 && error.code === "SUBSCRIBER_NOT_FOUND";
}

// An unfollow of a session that does not follow the ask: taken off already, which is the state
// the unfollow asks for.
export function isFollowerNotFound(error: unknown): boolean {
  return error instanceof ApiError && error.status === 404 && error.code === "FOLLOWER_NOT_FOUND";
}

/**
 * A removal - a `DELETE` - that lands on finding the thing gone already. A `DELETE` sends no key,
 * so Dispatch keeps no answer for one: made again after one that landed - stopped, or its answer
 * lost - it finds nothing to remove, and Dispatch answers the `404` that `gone` names. That is the
 * removal done, which is what the person asked, so it resolves as a `204` does; any other error
 * rejects as `removal` did.
 */
export async function removedEvenIfGone(
  removal: Promise<unknown>,
  gone: (error: unknown) => boolean
): Promise<void> {
  try {
    await removal;
  } catch (error) {
    if (!gone(error)) throw error;
  }
}

// A Dispatch with no secrets broker configured (no DISPATCH_AGENT_SECRETS_URL) answers every
// credential route but the pending list with this 404 — the same class as the architecture-source
// 404 above it: retrying changes nothing. The pending list, which every page reads, answers `null`
// instead (`getCredentialPending`).
export function isCredentialFeatureOff(error: unknown): boolean {
  return error instanceof ApiError && error.status === 404 && error.code === "FEATURE_OFF";
}

// The delivery timeline answers this 404 until someone sets its configuration: definitive like the
// two above, since retrying changes nothing until the settings form is saved.
export function isDeliveryNotConfigured(error: unknown): boolean {
  return (
    error instanceof ApiError && error.status === 404 && error.code === "DELIVERY_NOT_CONFIGURED"
  );
}

// A stored document outside the Proof schema is a repairable state, not a transient failure:
// retrying the read cannot repair it, while opening its live editor could let the browser rewrite it.
export function isDocumentSchemaError(error: unknown): boolean {
  return error instanceof ApiError && error.status === 409 && error.code === "DOC_SCHEMA";
}

// The server refusing a send because the document does not hold the mark it names
// (`docs.VerifyMark`): the margin answers it by writing the mark again over the same words.
export function isAnchorMissing(error: unknown): boolean {
  return error instanceof ApiError && error.status === 409 && error.code === "ANCHOR_MISSING";
}

// The server refusing a write because its text passes a bound Dispatch holds it to: one block
// too long, too many blocks, or an ask's question and options too long together. The refusal
// names what passed which bound, so a page shows those words rather than wording of its own.
export function isCapExceeded(error: unknown): error is ApiError {
  return error instanceof ApiError && error.code === "CAP_EXCEEDED";
}

// The server refusing an approval request, or a person's approval, because a text of The Spec in
// the document breaks its form (409 `SPEC_FORM`). The refusal names each text and the rule it
// breaks, so a page shows those words; the same document is refused again until it changes.
export function isSpecFormRefusal(error: unknown): error is ApiError {
  return error instanceof ApiError && error.code === "SPEC_FORM";
}

// The server refusing a write because its text holds a decision block, which nobody can answer
// where it stands (`itemblocks.DecisionBlock`, INFRA-1201). The refusal names the block and says
// where the question belongs, so a page shows those words rather than wording of its own; a
// retry of the same text is refused again, as it is for a bound.
export function isDecisionBlockInBody(error: unknown): error is ApiError {
  return error instanceof ApiError && error.code === "DECISION_BLOCK_IN_BODY";
}

// A document whose stored history cannot load at all: the state a rebuild from its latest saved
// version repairs, and retrying the read cannot.
export function isDocumentUnloadable(error: unknown): boolean {
  return error instanceof ApiError && error.status === 409 && error.code === "DOCUMENT_UNLOADABLE";
}

// An issue's references read, one hop each way, cut at the server's 2 s bound (`503
// REFERENCES_TIMEOUT`): a read that reaches the bound costs the database the whole of it, so an
// automatic retry only multiplies that cost and shows nothing more. The page offers its own Retry
// instead.
export function isReferencesTimeout(error: unknown): boolean {
  return error instanceof ApiError && error.status === 503 && error.code === "REFERENCES_TIMEOUT";
}

// A search whose keyword or meaning statement ran past the server's 15 s bound (`503
// SEARCH_TIMEOUT`): a search that reaches the bound costs the database the whole of it, so sending
// it again on its own only multiplies that cost and finds nothing more. It gets no automatic retry
// (`isRetryableQueryError`), and no focus, reconnect or refresh of the live feed sends it again
// (`heldAfterSearchTimeout` in `api/query-client.ts`). The bar offers its own Retry instead.
export function isSearchTimeout(error: unknown): boolean {
  return error instanceof ApiError && error.status === 503 && error.code === "SEARCH_TIMEOUT";
}

// A GitHub read of a repository Dispatch holds no GitHub App installation for (`503
// GITHUB_TOKEN_UNAVAILABLE`): no read changes it until a person installs the App, and each one
// costs the server an installation lookup on the App's own rate limit. It gets no automatic retry
// (`isRetryableQueryError`), and a GitHub query asks it no more on its interval (`GITHUB` in
// `api/queries.ts`).
export function isGitHubTokenUnavailable(error: unknown): boolean {
  return (
    error instanceof ApiError && error.status === 503 && error.code === "GITHUB_TOKEN_UNAVAILABLE"
  );
}

// A stored document holding an element this Dispatch process's build cannot read: a newer build
// wrote it while two builds serve one database during a release. It is not a repairable state, and
// a replacement would delete the element. A later read can reach a build that reads it, so the read
// is retried like any transient failure.
export function isDocumentNewerContent(error: unknown): boolean {
  return error instanceof ApiError && error.status === 409 && error.code === "DOC_NEWER_CONTENT";
}

// Whether `error` is a Dispatch process's answer that it has no route for the request (`404
// NOT_FOUND`, NO_ROUTE_MESSAGE_PREFIX). While a release rolls out, two builds of Dispatch answer
// the page, and the older one answers this way for a route only the newer one serves. No handler
// ran, so the request is safe to send again whatever its method. A `404 NOT_FOUND` for a resource
// the server does not know says "not found" instead.
export function isNoRoute(error: unknown): boolean {
  return (
    error instanceof ApiError &&
    error.status === 404 &&
    error.code === "NOT_FOUND" &&
    error.message.startsWith(NO_ROUTE_MESSAGE_PREFIX)
  );
}

/** What a page read of an issue's comments, messages or asks rejects with where the build that
 *  answered serves no page: a build from before the pages answers `order=activity` with the
 *  route's bare list, as one does while a release rolls out, so the read says what a route no
 *  build answering it serves says once its attempts are spent (`answered`): the read is not
 *  offered yet. */
function threadPageNotOffered(): ApiError {
  return new ApiError(404, { code: "NOT_FOUND", error: NO_ROUTE_ROLLING_RELEASE_MESSAGE });
}

/** The query a page read of one of an issue's three thread lists takes: the route's own, from
 *  the document, but `order`, which the read sends itself as `activity`. */
type ThreadPageQuery<P extends PathsOf<"get">> = Omit<Query<P, "get">, "order">;

/** The ask page as `thread=1` answers it: each row carries its ask's thread, which the document
 *  leaves optional since asking for it is what makes it present (`IssueAskThreadRow`). */
type AskThreadPageWithThreads = Omit<AskThreadPage, "threads"> & {
  threads: (AskThreadRow & IssueAskThreadRow)[] | null;
};

/** What every view says while Envoy's agent list refills: the server's own `ENVOY_REFILLING`
 *  message, shown wherever a view would otherwise say an agent is absent. */
export const AGENT_LIST_REFILLING = "The agent list is refilling. Try again in a moment.";

// The agents list and the subscriber reads answer this 503 while the Envoy listener refills its
// copy of the session registry: the list is not known yet, so nothing on it may be read as gone.
// It is transient, so the shared retry policy keeps retrying it like any other 5xx.
export function isAgentListRefilling(error: unknown): boolean {
  return error instanceof ApiError && error.status === 503 && error.code === "ENVOY_REFILLING";
}

export function isAgentHistoryNoAnswer(error: unknown): boolean {
  return (
    error instanceof ApiError && error.status === 409 && error.code === "AGENT_HISTORY_NO_ANSWER"
  );
}

// The retry policy every query in the app shares: an auth outcome (401), a missing architecture
// source, an unconfigured credential broker or delivery timeline, a stored document outside
// Proof's schema, a stored history that cannot load, a reference closure or a search cut at its
// bound, or a GitHub read of a repository without the App installed is definitive or too costly to
// send again at once; any other failure (dropped connection, a read past its deadline, 5xx, a
// document holding content this build cannot read yet) is worth a couple of automatic attempts
// before surfacing a Retry affordance to the user.
export function isRetryableQueryError(error: unknown): boolean {
  return (
    !isUnauthorized(error) &&
    !isSourceNotFound(error) &&
    !isCredentialFeatureOff(error) &&
    !isDeliveryNotConfigured(error) &&
    !isDocumentSchemaError(error) &&
    !isDocumentUnloadable(error) &&
    !isReferencesTimeout(error) &&
    !isSearchTimeout(error) &&
    !isGitHubTokenUnavailable(error)
  );
}

/** The codes of the two `503`s Dispatch answers with a `Retry-After` it means: its database is
 *  too busy to take the request now (`DATABASE_BUSY`), or the request ran past the time Dispatch
 *  gives one (`REQUEST_TIMEOUT`). Any other `503` - a gateway's, or Dispatch's own without one of
 *  these codes - names no wait the page can trust, and keeps the page's own backoff. */
const BUSY_CODES: ReadonlySet<string> = new Set(["DATABASE_BUSY", "REQUEST_TIMEOUT"]);

/** How long Dispatch asked to be left before this request is asked again, when it was too busy
 *  for it (`BUSY_CODES`) and said so with a `Retry-After`; `undefined` for anything else. A
 *  write's retry waits it out (`features/writes/keyed-write.ts`). */
export function busyRetryAfterMs(error: unknown): number | undefined {
  if (!(error instanceof ApiError) || error.status !== 503) return undefined;
  return error.code !== undefined && BUSY_CODES.has(error.code) ? error.retryAfterMs : undefined;
}

// The reason to show a reader for a failed write: the server's own message when it answered
// with one, that it did not answer in time when it did not, otherwise the caller's fallback line
// (the request never reached the server, or died in transit).
export function apiErrorMessage(error: unknown, fallback: string): string {
  return error instanceof ApiError || error instanceof RequestTimeoutError
    ? error.message
    : fallback;
}

// Whether the server refused with one of `codes`: a refusal the same request meets every time,
// which its caller shows without a Retry.
export function apiErrorCodeIn(error: unknown, codes: ReadonlySet<string>): error is ApiError {
  return error instanceof ApiError && error.code !== undefined && codes.has(error.code);
}

/** Who an uploaded file belongs to: an issue, a project (its documents), or an agent's
 *  conversation, named by the agent's session id (direct messages on the Agents page). */
export type ArtifactOwner = { issue: string } | { project: string } | { session: string };

export type CreateArtifactReviewInput = Body<"/api/v1/artifacts/{id}/reviews", "post">;

/** What a decline carries: the person's own note, which is optional. */
export type DeclineAskInput = Body<"/api/v1/asks/{id}/decline", "post">;

/** Every write verb, as the document names a route's operation; the request carries the method
 *  it uppercases to, which is `WRITE_METHODS`' member of the same name. */
type WriteVerb = Lowercase<WriteMethod>;

/**
 * One write as it goes to Dispatch, named by the route pattern the document holds it under: the
 * URL built from `params` (`routeUrl`, which throws for a parameter the pattern does not hold or
 * has no value for), the body the document gives that route, and - for the type checker alone -
 * the body the document says it is answered with. Nothing here restates a wire shape.
 */
export function writeRequest<M extends WriteVerb, P extends PathsOf<M>>(
  verb: M,
  pattern: P,
  params: PathParams<Op<P, M>>,
  body?: RequestBody<Op<P, M>> | FormBody<Op<P, M>>
): WriteRequest<Answer<Op<P, M>>> {
  return {
    ...(body === undefined ? {} : { body }),
    method: verb.toUpperCase() as WriteMethod,
    path: routeUrl(pattern, params),
  };
}

/** The same-origin URL of one GET route, for a reader that makes no request of its own (an
 *  `<img>` loading a stored version's bytes). */
function readUrl<P extends PathsOf<"get">>(pattern: P, params: PathParams<Op<P, "get">>): string {
  return routeUrl(pattern, params);
}

// The requests of the writes that wait their turn on a line (`WriteSpec.request`), each the exact
// request its client method sends, answered as that method is: a surface names it at the press,
// and the write is made from it alone (`api.send`), so a write waiting behind another is kept as
// the very request that goes out, and nothing of it runs before its turn.

/** `PATCH /api/v1/issues/{key}`: one change of an issue's fields (`patchIssue`). */
export function issuePatchRequest(key: string, input: Body<"/api/v1/issues/{key}", "patch">) {
  return writeRequest("patch", "/api/v1/issues/{key}", { key }, input);
}

/** `PATCH /api/v1/priorities/{id}`: the priority's title, description or owner, and its place in
 *  the one order (`rank: {before, after}`, the priorities it lands between, as the issue board's
 *  own drag names them). Each field left out is left alone. `expected` names the title or
 *  description the write goes over: the newest of the page's own writes of it still out or not
 *  yet drawn by a read, and else the text the field took in from a read (`usePriorityWrites`).
 *  One the priority no longer stores refuses the write `409 PRIORITY_CHANGED`, and nothing is
 *  written. */
export function priorityPatchRequest(id: string, input: Body<"/api/v1/priorities/{id}", "patch">) {
  return writeRequest("patch", "/api/v1/priorities/{id}", { id }, input);
}

/** `POST /api/v1/issues/{key}/status-change`: an issue's status with what happens to the issues
 *  under it or above it (`include_children`, `unlink_children`, `include_parent`), so that each
 *  parent's status stays in line with its children's. With `dry_run` it writes nothing and
 *  answers what the call would change, or the refusal the call would get. */
export function statusChangeRequest(
  key: string,
  input: Body<"/api/v1/issues/{key}/status-change", "post">
) {
  return writeRequest("post", "/api/v1/issues/{key}/status-change", { key }, input);
}

const agentMessagesPath = DISPATCH_TIMING_POST_ROUTES.live;

/** `POST /api/v1/agents/{session_id}/messages`: a person's message to one session
 *  (`createAgentMessage`). */
export function agentMessageRequest(
  sessionID: string,
  input: Body<typeof agentMessagesPath, "post">,
  messageSource?: AgentMessageSource
) {
  return {
    ...writeRequest("post", agentMessagesPath, { session_id: sessionID }, input),
    messageSource,
  };
}

/** `POST /api/v1/agents/{session_id}/interrupts`: a stop of the named turn (`interruptAgent`). */
export function interruptRequest(
  sessionID: string,
  input: Body<"/api/v1/agents/{session_id}/interrupts", "post">
) {
  return writeRequest(
    "post",
    "/api/v1/agents/{session_id}/interrupts",
    { session_id: sessionID },
    input
  );
}

/** `PUT /api/v1/me/asks/{id}/snooze` (`snoozeAsk`). */
export function askSnoozeRequest(id: string, snoozedUntil: string) {
  return writeRequest(
    "put",
    "/api/v1/me/asks/{id}/snooze",
    { id },
    { snoozed_until: snoozedUntil }
  );
}

/** `PUT /api/v1/me/threads/{id}/read`: a thread's read mark (`markThreadRead`). */
export function threadReadRequest(threadId: string, readThrough: string) {
  return writeRequest(
    "put",
    "/api/v1/me/threads/{id}/read",
    { id: threadId },
    { read_through: readThrough }
  );
}

/** `POST /api/v1/me/inbox/read`: the Inbox's **Mark all read** (`markInboxRead`). One request
 *  marks every unread thread the list route would answer under the same narrowing whose newest
 *  write is at or before `read_through`, which is that list read's own `as_of`. */
export function markInboxReadRequest(body: Body<"/api/v1/me/inbox/read", "post">) {
  return writeRequest("post", "/api/v1/me/inbox/read", {}, body);
}

/** `POST /api/v1/me/inbox/dismiss`: the Inbox's **Dismiss**, and the **Move to Inbox** that puts a
 *  thread back (`restore`). One request names either the row ids it changes (`reply:<thread id>`
 *  and `agent:<root message id>`, as `INBOX_DISMISS_ROW_PREFIXES` spells them) or the narrowing
 *  the list is under with `dismiss_through`, that list read's own `as_of`; naming both is refused. */
export function inboxDismissRequest(body: Body<"/api/v1/me/inbox/dismiss", "post">) {
  return writeRequest("post", "/api/v1/me/inbox/dismiss", {}, body);
}

/** `PUT /api/v1/me/documents/{id}/read`: the person's last read version of a document
 *  (`putDocumentRead`). */
export function documentReadRequest(id: string, version: number) {
  return writeRequest("put", "/api/v1/me/documents/{id}/read", { id }, { version });
}

/** `PUT /api/v1/me/issues/{key}/state`: the person's state of an issue (`putIssueState`). */
export function issueStateRequest(
  key: string,
  input: Body<"/api/v1/me/issues/{key}/state", "put">
) {
  return writeRequest("put", "/api/v1/me/issues/{key}/state", { key }, input);
}

/** `PUT /api/v1/me/agents/{session_id}/state`: the person's state of a session (`putAgentState`) -
 *  a Clear, a read mark, or the pin the rail's Agents list is drawn from (`pinned`). */
export function agentStateRequest(
  sessionID: string,
  input: Body<"/api/v1/me/agents/{session_id}/state", "put">
) {
  return writeRequest(
    "put",
    "/api/v1/me/agents/{session_id}/state",
    { session_id: sessionID },
    input
  );
}

/** The same-origin route of one stored version's bytes, addressed by the owner and the artifact's
 *  slug as a picture's `dispatch://` reference names it, so an `<img>` loads it with the reader's
 *  own cookie. A version never changes, so the server lets the browser keep it. */
export function artifactVersionPath(owner: ArtifactOwner, slug: string, version: number): string {
  const number = String(version);
  if ("issue" in owner) {
    return readUrl("/api/v1/issues/{key}/artifacts/{slug}/versions/{number}", {
      key: owner.issue,
      number,
      slug,
    });
  }
  if ("project" in owner) {
    return readUrl("/api/v1/projects/{key}/artifacts/{slug}/versions/{number}", {
      key: owner.project,
      number,
      slug,
    });
  }
  return readUrl("/api/v1/agents/{session_id}/artifacts/{slug}/versions/{number}", {
    number,
    session_id: owner.session,
    slug,
  });
}

type BrowserArtifactUploadInput = CreateArtifactInput &
  (
    | { readonly file: Blob; readonly uploadSource?: typeof DISPATCH_FILE_PICKER_UPLOAD_SOURCE }
    | { readonly file?: undefined; readonly uploadSource?: never }
  );

/** What an upload carries: the JSON body the document gives the three artifact routes for text
 *  written in the browser and for a title typed with nothing under it, and a multipart form - the
 *  body those same routes take as `multipart/form-data` - for a file picked, pasted or dropped.
 *  A create carrying neither a file nor content makes an empty document, so it goes as JSON with
 *  the name alone. An upload that names the base it replaces carries it either way, as the field
 *  `precondition`, which the form sends as the object's JSON text. */
function artifactUploadBody(
  input: BrowserArtifactUploadInput
): Body<"/api/v1/issues/{key}/artifacts", "post"> | FormData {
  if (input.file === undefined) {
    return {
      actor: input.actor,
      content: input.content,
      name: input.name,
      precondition: input.precondition,
      summary: input.summary,
    };
  }
  const form = new FormData();
  form.set("name", input.name);
  if (input.summary !== undefined) {
    form.set("summary", input.summary);
  }
  if (input.precondition !== undefined) {
    form.set("precondition", JSON.stringify(input.precondition));
  }
  if (input.actor !== undefined) {
    form.set("actor", JSON.stringify(input.actor));
  }
  if (input.uploadSource !== undefined) {
    form.set(DISPATCH_UPLOAD_SOURCE_FIELD, input.uploadSource);
  }
  form.set("file", input.file);
  return form;
}

/** The wait `Retry-After` names, in milliseconds: its delta-seconds form, which is the one
 *  Dispatch sends. An HTTP-date (Dispatch never sends one) or any other value is no delay. */
function retryAfterMs(response: Response): number | undefined {
  const retryAfter = response.headers.get("Retry-After")?.trim();
  return retryAfter !== undefined && /^\d+$/.test(retryAfter)
    ? Number(retryAfter) * 1_000
    : undefined;
}

async function errorFrom(response: Response): Promise<ApiError> {
  const payload = (await response.json().catch(() => ({}))) as ErrorPayload;
  return new ApiError(response.status, payload, retryAfterMs(response));
}

/** The statuses whose response carries no body, which `new Response` refuses one for. */
const NULL_BODY_STATUSES: ReadonlySet<number> = new Set([101, 204, 205, 304]);

/** `XMLHttpRequest`'s response headers (`getAllResponseHeaders`), as `Headers`. */
function headersOf(xhr: XMLHttpRequest): Headers {
  const headers = new Headers();
  for (const line of xhr
    .getAllResponseHeaders()
    .trim()
    .split(/[\r\n]+/u)) {
    const colon = line.indexOf(":");
    if (colon > 0) headers.append(line.slice(0, colon).trim(), line.slice(colon + 1).trim());
  }
  return headers;
}

/**
 * An upload through `XMLHttpRequest`, the one transport whose upload progress every engine the
 * suite runs reports (`upload.onprogress`), so a file on a slow line is never mistaken for a
 * silent Dispatch: `progress` runs as each piece of the body goes up, as the response's headers
 * arrive, and as each piece of the answer does. The request fails as `fetch` does - a `TypeError`
 * for a connection that failed, the signal's reason once `init.signal` aborts.
 */
export function xhrUpload(
  makeXhr: () => XMLHttpRequest = () => new XMLHttpRequest()
): UploadImplementation {
  return (path, init, progress) => {
    const { promise, reject, resolve } = Promise.withResolvers<Response>();
    const xhr = makeXhr();
    const signal = init.signal ?? undefined;
    const aborted = () => xhr.abort();
    xhr.open(init.method ?? "POST", path);
    xhr.withCredentials = init.credentials === "include";
    for (const [name, value] of new Headers(init.headers)) xhr.setRequestHeader(name, value);
    xhr.upload.onprogress = (event) =>
      progress(
        event?.lengthComputable === true ? { loaded: event.loaded, total: event.total } : undefined
      );
    xhr.onprogress = () => progress();
    xhr.onreadystatechange = () => {
      if (xhr.readyState === xhr.HEADERS_RECEIVED) progress();
    };
    xhr.onload = () => {
      signal?.removeEventListener("abort", aborted);
      resolve(
        new Response(NULL_BODY_STATUSES.has(xhr.status) ? null : xhr.responseText, {
          headers: headersOf(xhr),
          status: xhr.status,
          statusText: xhr.statusText,
        })
      );
    };
    xhr.onerror = () => {
      signal?.removeEventListener("abort", aborted);
      reject(new TypeError("Failed to upload"));
    };
    xhr.onabort = () => reject(signal?.reason ?? new DOMException("Aborted", "AbortError"));
    if (signal?.aborted === true) {
      reject(signal.reason);
      return promise;
    }
    signal?.addEventListener("abort", aborted, { once: true });
    xhr.send(init.body as XMLHttpRequestBodyInit | null | undefined);
    return promise;
  };
}

/** `response` with its body watched: `arrived` runs as each piece of it does, for a reader that
 *  bounds the silence between them (`exchange`'s idle deadline) rather than the download. A
 *  response with no body - a 204, a 304 - is handed back as it is: Chromium and WebKit give one
 *  an empty stream all the same, and refuse a new 204 Response built around it. */
function watchBody(response: Response, arrived: () => void): Response {
  const body = response.body;
  if (body === null || NULL_BODY_STATUSES.has(response.status)) return response;
  const pieces = body.getReader();
  const watched = new ReadableStream<Uint8Array>({
    async pull(toReader) {
      const piece = await pieces.read();
      if (piece.done) {
        toReader.close();
        return;
      }
      arrived();
      toReader.enqueue(piece.value);
    },
    cancel: (reason) => pieces.cancel(reason),
  });
  return new Response(watched, {
    headers: response.headers,
    status: response.status,
    statusText: response.statusText,
  });
}

export class DispatchApiClient {
  /** `upload` is the transport of a multipart form; left out, it goes by `fetchImpl`, which
   *  reports no upload progress, so an upload's deadline then runs from its send. `wait` is how
   *  a no-route retry waits (`answered`). */
  constructor(
    private readonly fetchImpl: FetchImplementation,
    private readonly upload?: UploadImplementation,
    private readonly wait: Sleep = sleep
  ) {}

  /** One request to Dispatch, answered with what `read` makes of its response. It is held to a
   *  deadline on Dispatch's silence - `deadlineMs`, or `REQUEST_DEADLINE_MS` for a GET that names
   *  none, and none for any other method that names none - that starts over as the request's body
   *  goes up (an upload's), as the response's headers arrive and as each piece of its body does,
   *  `read` included: a transfer that keeps moving goes on however slowly, either way, and one
   *  that stops fails as headers that never come do. A caller's `init.signal` still aborts the
   *  request, as itself. */
  private async exchange<T>(
    path: string,
    init: RequestInit,
    deadlineMs: number | null | undefined,
    read: (response: Response) => Promise<T>,
    timing?: BrowserRequestTiming,
    uploaded?: (loaded: number, total: number) => void
  ): Promise<T> {
    const limit =
      deadlineMs !== undefined
        ? deadlineMs
        : (init.method ?? "GET").toUpperCase() === "GET"
          ? REQUEST_DEADLINE_MS
          : null;
    const readAnswer =
      timing === undefined
        ? read
        : async (response: Response) => {
            const result = await read(response);
            timing.answered(response, result);
            return result;
          };
    if (limit === null) {
      try {
        return await readAnswer(await this.answered(path, init, undefined, timing, uploaded));
      } catch (error) {
        timing?.failed();
        throw error;
      }
    }
    const deadline = new AbortController();
    let timer = setTimeout(() => deadline.abort(), limit);
    const caller = init.signal ?? undefined;
    const arrived = () => {
      clearTimeout(timer);
      timer = setTimeout(() => deadline.abort(), limit);
    };
    try {
      const signal =
        caller === undefined ? deadline.signal : AbortSignal.any([caller, deadline.signal]);
      return await readAnswer(
        await this.answered(path, { ...init, signal }, arrived, timing, uploaded)
      );
    } catch (error) {
      timing?.failed();
      // An answer Dispatch gave stays its answer and the caller's abort stays the caller's: only
      // what the deadline cut short is a timeout.
      if (deadline.signal.aborted && !(error instanceof ApiError) && caller?.aborted !== true) {
        // Dispatch went silent on it: its route cannot be reached, as far as the page knows.
        unreachable(routeOf(init.method, path));
        throw new RequestTimeoutError(path, limit);
      }
      throw error;
    } finally {
      clearTimeout(timer);
    }
  }

  /** Dispatch's response to one request, or its refusal as an `ApiError`; a connection that
   *  failed is a `NetworkError`, and says Dispatch cannot be reached on its route - its method
   *  and path (`unreachable`). `arrived`, for a request held to a deadline, runs as the request's
   *  body goes up (an upload's), as the response's headers arrive and as each piece of its body
   *  does, the body of a refusal included; `uploaded` is told how much of an upload's body has gone
   *  up. Any answer of Dispatch's own - one below 500, which no gateway gives for a Dispatch that
   *  is down - says it can be reached on that route (`reachable`), which matters only once it
   *  could not be.
   *
   *  A no-route answer is sent again after each of `NO_ROUTE_RETRY_DELAYS_MS`, with the same
   *  `init`, so the same body: while a release rolls out, the next attempt may reach the build
   *  that serves the route. After the last attempt it throws
   *  `NO_ROUTE_ROLLING_RELEASE_MESSAGE`. An abort of `init.signal` during a wait - the caller's,
   *  or the deadline's - rejects at once with the abort's reason and sends nothing more. */
  private answered(
    path: string,
    init: RequestInit,
    arrived?: () => void,
    timing?: BrowserRequestTiming,
    uploaded?: (loaded: number, total: number) => void
  ): Promise<Response> {
    // Every read and write of the page funnels through here, so this one line asks Dispatch for
    // the display tree of every stored text it answers with (`Dispatch-Trees`); no other client
    // sends it, and no other client's bytes change. It also names the page's build, which
    // Dispatch writes on the request's log line and grants nothing by; a page with no build names
    // none.
    const build = runningBuild();
    const sent = {
      credentials: "same-origin",
      ...init,
      headers: [
        ...new Headers(init.headers),
        ["Dispatch-Trees", "1"],
        ...(build === "" ? [] : [[DISPATCH_WEB_BUILD_HEADER, build] as [string, string]]),
      ],
    } satisfies RequestInit;
    const progress = (part?: UploadProgress) => {
      arrived?.();
      if (part !== undefined) uploaded?.(part.loaded, part.total);
    };
    const attempt = async (): Promise<Response> => {
      let answer: Response;
      try {
        const header = timing?.attempt();
        const outgoing: RequestInit =
          header === undefined ? sent : { ...sent, headers: [...sent.headers, header] };
        answer =
          outgoing.body instanceof FormData && this.upload !== undefined
            ? await this.upload(path, outgoing, progress)
            : await this.fetchImpl(path, outgoing);
      } catch (error) {
        // An abort is the deadline's or the caller's (`exchange`), never the network's.
        if (init.signal?.aborted === true) throw error;
        unreachable(routeOf(init.method, path));
        throw new NetworkError(path, error);
      }
      timing?.received(answer);
      if (answer.status < 500) reachable("answer", routeOf(init.method, path));
      arrived?.();
      const response = arrived === undefined ? answer : watchBody(answer, arrived);
      if (!response.ok) throw await errorFrom(response);
      return response;
    };
    return retryNoRoute(attempt, isNoRoute, {
      exhausted: () =>
        new ApiError(404, { code: "NOT_FOUND", error: NO_ROUTE_ROLLING_RELEASE_MESSAGE }),
      signal: init.signal,
      sleep: this.wait,
    });
  }

  /** The response itself, for a caller that reads its body: the deadline holds until the
   *  response arrives, and the caller reads the body on its own time. */
  private response(
    path: string,
    init: RequestInit = {},
    deadlineMs?: number | null
  ): Promise<Response> {
    return this.exchange(path, init, deadlineMs, async (response) => response);
  }

  private json<T>(path: string, init: RequestInit = {}, deadlineMs?: number | null): Promise<T> {
    return this.exchange(path, init, deadlineMs, (response) => response.json() as Promise<T>);
  }

  /**
   * The one path every write to Dispatch takes. A `POST` or a `PATCH` goes under `bounds.key`, the
   * `Idempotency-Key` that names the person's action, so a repeat of it - a retry after a dropped
   * answer, a reload resuming it - is answered with what the first did rather than done twice; a
   * `PUT` or a `DELETE` is the same however often it is made, so it carries none. A write that
   * carries no body, or a JSON body under `maxKeepaliveBodyBytes`, is let finish as the page goes
   * (`keepalive`): a `PUT` or a `DELETE` whenever it is sent, and a `POST` or a `PATCH`, key and
   * all, only when it starts as the page goes (`pageGoing`). A larger one is not, and one that
   * waits behind a write of the same target still out (`write-store.ts`'s `#advance`) does not
   * start before the page is gone. A keyed write the page did not let finish is made again under
   * its key by a reload. The key is the caller's, minted when the person acts (`Writes.run`),
   * never here; so is `bounds.login` (`Dispatch-Login`), the person who pressed it. A JSON body
   * goes as JSON and a multipart form as itself, through the upload transport; `bounds.sent` is
   * told the request as it goes out. Answers what Dispatch answered (nothing for an empty body),
   * as the request's builder names it (`WriteRequest`), or rejects with its refusal; a 2xx whose
   * body is not JSON rejects with `UnreadableAnswerError`, a 2xx whose body stops part way with
   * `NetworkError`, and a replay of an answer Dispatch did not keep with `AnswerNotKeptError`.
   */
  send<T>(
    request: WriteRequest<T>,
    { deadlineMs, key, login, progress, sent }: WriteBounds,
    timingRoute?: WritePressRoute
  ): Promise<T> {
    const { body, method, path } = request;
    const keyed = goesUnderKey(method);
    const form = body instanceof FormData ? body : undefined;
    const json = body === undefined || form !== undefined ? undefined : JSON.stringify(body);
    const keepalive =
      (!keyed || pageGoing) &&
      (json === undefined || utf8.encode(json).byteLength < maxKeepaliveBodyBytes);
    const init: RequestInit = {
      ...(form !== undefined ? { body: form } : json !== undefined ? { body: json } : {}),
      headers: {
        ...(keyed ? { [IDEMPOTENCY_KEY_HEADER]: key } : {}),
        ...(login === undefined ? {} : { [DISPATCH_LOGIN_HEADER]: login }),
        ...(json === undefined ? {} : { "Content-Type": "application/json" }),
        ...(request.messageSource === undefined
          ? {}
          : { [DISPATCH_MESSAGE_SOURCE_HEADER]: request.messageSource }),
      },
      ...(keepalive ? { keepalive: true } : {}),
      method,
    };
    sent?.(request);
    const read = async (response: Response): Promise<T> => {
      let text: string;
      try {
        text = await response.text();
      } catch (error) {
        // The connection dropped as the answer's body came down: the page knows nothing of what
        // Dispatch did, as for one that never answered, so the write is made again under its key.
        throw new NetworkError(path, error);
      }
      let answer: unknown;
      try {
        answer = text === "" ? undefined : JSON.parse(text);
      } catch (error) {
        throw new UnreadableAnswerError(response.status, error);
      }
      const replayed = response.headers.has(IDEMPOTENCY_REPLAYED_HEADER);
      if (answerNotKept(response.status, replayed, answer)) {
        const reason = Reflect.get(answer as object, "error");
        throw new AnswerNotKeptError(
          IDEMPOTENCY_ANSWER_NOT_KEPT,
          response.status,
          typeof reason === "string" ? reason : "Dispatch did not keep this write's answer"
        );
      }
      return answer as T;
    };
    const timing = timingRoute === undefined ? undefined : timeNamedWrite(key, timingRoute);
    return this.exchange(path, init, deadlineMs, read, timing, progress);
  }

  /** One read of a route the document holds, named by its own path pattern: `params` fills the
   *  pattern's `{name}`s and `query` its query parameters, and what it answers is the document's
   *  `200` body for that route, the display trees Dispatch adds to every stored text it answers
   *  this client with (`Dispatch-Trees`, in `answered`) included: the route table names each
   *  shaped read, so the trees are part of the body the document holds. A read states a response
   *  shape of its own only where the document cannot hold it, each saying beside it what that
   *  is: `getIssueEvents` and `listIssueAskThreads`, which go through `json` with `routeUrl`, and
   *  `getIssueReferences`, which a build older than the document answers with less. */
  private async read<P extends PathsOf<"get">>(
    pattern: P,
    params: PathParams<Op<P, "get">>,
    query?: QueryParams<Op<P, "get">>,
    init: RequestInit = {},
    deadlineMs?: number | null
  ): Promise<Json200<Op<P, "get">>> {
    return this.json<Json200<Op<P, "get">>>(routeUrl(pattern, params, query), init, deadlineMs);
  }

  /** The reading pane opts in only for a cold read it started in response to a row press. */
  #inboxRead<P extends InboxPressRoute>(
    pattern: P,
    params: PathParams<Op<P, "get">>,
    query: QueryParams<Op<P, "get">> | undefined,
    press: NamedPress | undefined
  ): Promise<Json200<Op<P, "get">>> {
    const timing = timeInboxRead(pattern, press);
    if (timing === undefined) return this.read(pattern, params, query);
    return this.exchange(
      routeUrl(pattern, params, query),
      {},
      undefined,
      (response) => response.json() as Promise<Json200<Op<P, "get">>>,
      timing
    );
  }

  /** Timed ask-answer and issue-comment POSTs use this async wrapper.
   *  Immediate refusals settle at the same async step as untimed calls.
   *  Timed live Send calls use send directly. */
  private async post<P extends PathsOf<"post">>(
    pattern: P,
    params: PathParams<Op<P, "post">>,
    body: RequestBody<Op<P, "post">> | FormBody<Op<P, "post">>,
    bounds: WriteBounds,
    timingRoute?: WritePressRoute
  ): Promise<Answer<Op<P, "post">>> {
    return this.send<Answer<Op<P, "post">>>(
      writeRequest("post", pattern, params, body),
      bounds,
      timingRoute
    );
  }

  private async put<P extends PathsOf<"put">>(
    pattern: P,
    params: PathParams<Op<P, "put">>,
    body: RequestBody<Op<P, "put">>,
    bounds: WriteBounds
  ): Promise<Answer<Op<P, "put">>> {
    return this.send<Answer<Op<P, "put">>>(writeRequest("put", pattern, params, body), bounds);
  }

  private async patch<P extends PathsOf<"patch">>(
    pattern: P,
    params: PathParams<Op<P, "patch">>,
    body: RequestBody<Op<P, "patch">>,
    bounds: WriteBounds
  ): Promise<Answer<Op<P, "patch">>> {
    return this.send<Answer<Op<P, "patch">>>(writeRequest("patch", pattern, params, body), bounds);
  }

  private async remove<P extends PathsOf<"delete">>(
    pattern: P,
    params: PathParams<Op<P, "delete">>,
    bounds: WriteBounds
  ): Promise<Answer<Op<P, "delete">>> {
    return this.send<Answer<Op<P, "delete">>>(writeRequest("delete", pattern, params), bounds);
  }

  listProjects() {
    return this.read("/api/v1/projects", {});
  }

  /** Answers `CreatedProject`: the project as created, with the default assignee the create
   *  stored, which the project list leaves out (`listProjectDefaultAssignees` is the one read of
   *  every project's default). */
  createProject(input: Body<"/api/v1/projects", "post">, bounds: WriteBounds) {
    return this.post("/api/v1/projects", {}, input, bounds);
  }

  /** Every project with the person it defaults to: each one names somebody, so none is left out.
   *  Needs the `person` scope. */
  listProjectDefaultAssignees() {
    return this.read("/api/v1/settings/project-default-assignees", {});
  }

  /** Moves the person a project's unowned work lands on, and the person a question on an issue
   *  nobody holds reaches. A project always names somebody: an assignee that is absent, null or
   *  blank is refused `400 INVALID_PROJECT`, so nothing clears a default. Needs the `person`
   *  scope, and a login nobody has signed in as is refused `400 ASSIGNEE_NOT_ALLOWED`. */
  putProjectDefaultAssignee(
    project: string,
    input: Body<"/api/v1/projects/{key}/default-assignee", "put">,
    bounds: WriteBounds
  ) {
    return this.put("/api/v1/projects/{key}/default-assignee", { key: project }, input, bounds);
  }

  /** Sets the repository an issue of the project resolves to when neither the issue nor an issue
   *  above it names one, `owner/name`. `{ repo: null }` clears it. The server stores the name in
   *  lower case with no `.git`, and its answer holds the stored value. A name GitHub could hold no
   *  repository at is refused `400 INVALID_PROJECT`. The write belongs to the deployment: it needs
   *  no `person` scope, and a credential of one project is refused. */
  putProjectDefaultRepository(
    project: string,
    input: Body<"/api/v1/projects/{key}/default-repository", "put">,
    bounds: WriteBounds
  ) {
    return this.put("/api/v1/projects/{key}/default-repository", { key: project }, input, bounds);
  }

  /** Every project's architecture sources, by project and then in the order each was added. */
  listArchitectureSources() {
    return this.read("/api/v1/settings/architecture-sources", {});
  }

  /** The project's sources, one per repository, in the order they were added; `[]` when it has
   *  none: having none is the common answer, not a failure. */
  listProjectArchitectureSources(project: string) {
    return this.read("/api/v1/projects/{key}/architecture-sources", { key: project });
  }

  /** Adds `repo` as a source of the project, or changes the branch of the source it already is.
   *  `repo` is `owner/name` as a person typed it, which the server stores in its own form
   *  (`repoParams`). */
  async putArchitectureSource(
    project: string,
    repo: string,
    input: Body<"/api/v1/projects/{key}/architecture-sources/{owner}/{repo}", "put">,
    bounds: WriteBounds
  ) {
    return this.put(
      "/api/v1/projects/{key}/architecture-sources/{owner}/{repo}",
      { key: project, ...repoParams(repo) },
      input,
      bounds
    );
  }

  /** Imports one source's model now; the row's `last_error` says whether the import failed.
   *  `repo` is the source's stored name, as the server answers it (`storedRepoParams`). */
  async syncArchitectureSource(project: string, repo: string, bounds: WriteBounds) {
    return this.post(
      "/api/v1/projects/{key}/architecture-sources/{owner}/{repo}/sync",
      { key: project, ...storedRepoParams(repo) },
      undefined,
      bounds
    );
  }

  /** `repo` is the source's stored name, as the server answers it (`storedRepoParams`). */
  async deleteArchitectureSource(
    project: string,
    repo: string,
    bounds: WriteBounds
  ): Promise<void> {
    await this.remove(
      "/api/v1/projects/{key}/architecture-sources/{owner}/{repo}",
      { key: project, ...storedRepoParams(repo) },
      bounds
    );
  }

  /** The project's component tree with the work attached; 404 SOURCE_NOT_FOUND without a source. */
  getArchitecture(project: string) {
    return this.read("/api/v1/projects/{key}/architecture", { key: project });
  }

  listAgentTokens() {
    return this.read("/api/v1/me/agent-tokens", {});
  }

  createAgentToken(input: Body<"/api/v1/me/agent-tokens", "post">, bounds: WriteBounds) {
    return this.post("/api/v1/me/agent-tokens", {}, input, bounds);
  }

  /** `PATCH /api/v1/me/agent-tokens/{id}`: the whole set of scopes the token is to hold, which
   *  replaces the set it holds now, answering the updated token. A scope the caller does not hold
   *  itself is refused, as it is at the mint. */
  setAgentTokenScopes(
    id: string,
    scopes: NonNullable<Body<"/api/v1/me/agent-tokens/{id}", "patch">>["scopes"],
    bounds: WriteBounds
  ) {
    return this.patch("/api/v1/me/agent-tokens/{id}", { id }, { scopes }, bounds);
  }

  async revokeAgentToken(id: string, bounds: WriteBounds): Promise<void> {
    await this.remove("/api/v1/me/agent-tokens/{id}", { id }, bounds);
  }

  /** Everyone who has signed in, sorted by email: the assignee picker's options. Dispatch
   *  answers `null` for nobody, which is the empty list. */
  async listUsers(): Promise<DispatchUser[]> {
    return (await this.read("/api/v1/users", {})).users ?? [];
  }

  /** The issue list's rows. The route answers the plain list, or a page object when the caller
   *  asks for one (`limit`/`offset`); either arm is read here, so a caller sees rows whichever
   *  it was answered with. */
  async listIssues(query: Query<"/api/v1/issues", "get"> = {}) {
    const answer = await this.read("/api/v1/issues", {}, query);
    return Array.isArray(answer) ? answer : (answer.issues ?? []);
  }
  /** `GET /api/v1/search/results`, or `GET /api/v1/search` for a request `everyBuildReadsSearch`
   *  keeps there: the same search either way, from the same handler. `kind` names the kinds to
   *  rank, count and page, one `kind=` per entry; with none named every kind the index holds is
   *  searched. `project`, `status`,
   *  `author` (an actor id: a person's login or a session id) and `updated_since` (RFC 3339)
   *  each narrow every leg of the search rather than striking rows out of the page it answers.
   *  `number_project` narrows nothing: it is the project of the page the search was made from,
   *  which a query that is a bare issue number is read in, and a request naming `project` too
   *  reads the number in that project instead. `keywords_only` runs the keyword leg alone and
   *  makes no embedding call, whatever embedder the deployment configured, which is what the
   *  bar sends behind a keystroke; a request leaving it out searches by meaning too wherever an
   *  embedder is configured. The route refuses a value it cannot read under its own code
   *  (`INVALID_QUERY`, `INVALID_PROJECT`, `INVALID_NUMBER_PROJECT`, `INVALID_STATUS`,
   *  `INVALID_AUTHOR`, `INVALID_UPDATED_SINCE`, `INVALID_KEYWORDS_ONLY`). The bar searches
   *  while a person types,
   *  so it passes the `signal` of the search it is still interested in: an aborted request ends
   *  the route's own work with it, the embedding a search by meaning had asked for included.
   *  The path is `everyBuildReadsSearch`'s to pick, because a Dispatch released before the
   *  results route refuses that path outright rather than answering `GET /api/v1/search` with
   *  the member dropped, which is unnarrowed rows under the filters a person chose. A request
   *  naming a `kind` is such a request, so it goes to the results route like the other five. */
  search(
    query: string,
    options: Omit<Query<"/api/v1/search/results", "get">, "q"> = {},
    init: { signal?: AbortSignal } = {}
  ) {
    const request = { q: query, ...options };
    return everyBuildReadsSearch(request)
      ? this.read("/api/v1/search", {}, request, init)
      : this.read("/api/v1/search/results", {}, request, init);
  }

  /** `POST /api/v1/search-records/{id}/opened-hits`: a hit a person opened from a search's
   *  answer, named as that answer named it (`kind`, `id`) at its `rank` - its 1-based place in the
   *  answer's `results` plus the answer's `offset` - under the record id the answer carried
   *  (`search_id`). Dispatch stores it only for the caller's own search at that rank, and answers
   *  `404 SEARCH_RECORD_NOT_FOUND` for a search whose record it has not stored yet, which a hit
   *  opened at once can reach before the record does; `features/search/opened-hits.ts` is the one
   *  sender, and says what it does with each answer. */
  reportOpenedHit(
    searchId: string,
    input: Body<"/api/v1/search-records/{id}/opened-hits", "post">,
    bounds: WriteBounds
  ) {
    return this.post("/api/v1/search-records/{id}/opened-hits", { id: searchId }, input, bounds);
  }

  /**
   * `GET /api/v1/projects/{key}/related`: the related-item check over a title, recording nothing.
   * The create dialog asks while a person types, so a caller passes the `signal` of the check it
   * is still interested in and a superseded one is aborted rather than raced.
   */
  relatedItems(project: string, title: string, options: { signal?: AbortSignal } = {}) {
    return this.read(
      "/api/v1/projects/{key}/related",
      { key: project },
      { title },
      { signal: options.signal }
    );
  }

  createIssue(input: Body<"/api/v1/issues", "post">, bounds: WriteBounds) {
    return this.post("/api/v1/issues", {}, input, bounds);
  }

  getIssue(key: string) {
    return this.read("/api/v1/issues/{key}", { key });
  }

  /** What a reference to the issue or one of its documents shows: title, status and each
   *  document's name, kind and latest version, without the full issue read. */
  getIssueSummary(key: string) {
    return this.read("/api/v1/issues/{key}/summary", { key });
  }

  async patchIssue(key: string, input: Body<"/api/v1/issues/{key}", "patch">, bounds: WriteBounds) {
    return this.send(issuePatchRequest(key, input), bounds);
  }

  /** `DELETE /api/v1/issues/{key}/claim`: release the claim. A human may release any claim;
   *  the issue's status does not move. */
  releaseIssueClaim(key: string, bounds: WriteBounds) {
    return this.remove("/api/v1/issues/{key}/claim", { key }, bounds);
  }

  /** `GET /api/v1/issues/{key}/events`: a page of the issue's event log. The document types every
   *  event's `payload` as `unknown`, because Go carries it as the bytes it was written as and no
   *  OpenAPI schema can say which payload belongs to which `type`; `DispatchEvent` is that union
   *  over the same bytes, so this one response shape is named here rather than read. */
  async getIssueEvents(
    key: string,
    query: Query<"/api/v1/issues/{key}/events", "get"> = {}
  ): Promise<DispatchEvent[]> {
    return this.json<DispatchEvent[]>(routeUrl("/api/v1/issues/{key}/events", { key }, query));
  }

  /** `GET /api/v1/issues/{key}/results`: the checks of the issue's Verification document in
   *  document order, each with the commits and branches its results are compared with, whether a
   *  pass of it stands, and every result recorded against it from any issue, newest first, each
   *  with where its commit stands as the server judged it against the repository. */
  getIssueResults(key: string) {
    return this.read("/api/v1/issues/{key}/results", { key });
  }

  /** `GET /api/v1/issues/{key}/coverage`: what each requirement of the issue's spec lacks. The
   *  server decides the gaps - a requirement with no plan task is no gap until the issue has a
   *  plan document - so a reader draws its answer rather than judging again. */
  getIssueCoverage(key: string) {
    return this.read("/api/v1/issues/{key}/coverage", { key });
  }

  /** `GET /api/v1/priorities`: every live priority in rank order, each with the work that
   *  advances it, and the two faults the page draws beside them - the open work under no
   *  priority and the work parked under one. A priority belongs to no project, so this reads the
   *  whole deployment; `project`, repeatable, counts only the work of those projects, and
   *  `summary: true` answers the two fault counts alone, with no row and no issue list. */
  listPriorities(query: Query<"/api/v1/priorities", "get"> = {}) {
    return this.read("/api/v1/priorities", {}, query);
  }

  /** `POST /api/v1/priorities`: one new priority, which takes the last place of the order. Its
   *  id defaults to its title as a slug, cut to `PRIORITY_ID_MAX` (200) characters at the end of
   *  a word when it is longer, so a long title is written whole under a cut id. A title the slug
   *  cannot name - one with no ASCII letter or digit, or one whose cut is `none` or `any`, which
   *  the issue listing reads as the work under no priority and under any - takes `priority-` and
   *  the first 12 hex characters of the title's SHA-256 instead (`priority-<12 hex>`), so every
   *  title gives an id. */
  createPriority(input: Body<"/api/v1/priorities", "post">, bounds: WriteBounds) {
    return this.post("/api/v1/priorities", {}, input, bounds);
  }

  /** `GET /api/v1/priorities/{id}/history`: the priority's own history, newest first - each
   *  write of its title, description, owner, order, state and visibility, and each `advances`
   *  relation an issue asserted or retracted on it, with the actor who stated it and when. A
   *  priority that was deleted still answers its history, the delete its newest act. */
  getPriorityHistory(id: string) {
    return this.read("/api/v1/priorities/{id}/history", { id });
  }

  getInbox(project?: string) {
    return this.read("/api/v1/inbox", {}, { project });
  }

  /** `PUT /api/v1/me/asks/{id}/snooze`: fold this inbox row away for the caller until
   *  `snoozedUntil` (RFC3339). Needs the `person` scope, like the inbox itself. */
  async snoozeAsk(id: string, snoozedUntil: string, bounds: WriteBounds) {
    return this.send(askSnoozeRequest(id, snoozedUntil), bounds);
  }

  /** `DELETE /api/v1/me/asks/{id}/snooze`: bring the row back now. A row that is not snoozed
   *  answers the same 204. */
  async unsnoozeAsk(id: string, bounds: WriteBounds): Promise<void> {
    await this.remove("/api/v1/me/asks/{id}/snooze", { id }, bounds);
  }

  /** `PUT /api/v1/asks/{id}/asked-of`: hand an open ask to `askedOf`, the email of somebody who
   *  has signed in, so the ask waits on them wherever its issue goes and their Inbox lists it.
   *  Naming the assignee of the ask's own issue empties the stored field, which hands the ask
   *  back to whoever holds that issue. Needs the `person` scope: handing a question on is one
   *  person asking another. */
  handAskTo(id: string, askedOf: string, bounds: WriteBounds) {
    return this.put("/api/v1/asks/{id}/asked-of", { id }, { asked_of: askedOf }, bounds);
  }

  listAgents() {
    return this.read("/api/v1/agents", {});
  }

  /** `GET /api/v1/agents/known`: which of `sessions` Dispatch holds any record of - listed in its
   *  registry copy, or named by an event, a message, a delivery, an artifact or an ask it follows
   *  - each with its registry title when listed, one `id=` per session. At most
   *  `KNOWN_SESSIONS_MAX` ids per call, none longer than a `dispatch://agent/<session id>`
   *  reference's target may be (`MAX_REFERENCE_TARGET_BYTES`); `known-sessions.ts` batches a
   *  page's ids into one. */
  getKnownSessions(sessions: readonly string[]) {
    return this.read("/api/v1/agents/known", {}, { id: [...sessions] });
  }

  createAsk(key: string, input: Body<"/api/v1/issues/{key}/asks", "post">, bounds: WriteBounds) {
    return this.post("/api/v1/issues/{key}/asks", { key }, input, bounds);
  }

  /** `GET /api/v1/issues/{key}/asks`: the issue's asks with their newest reply and no thread,
   *  for a reader that renders the ask itself. */
  async listIssueAsks(
    key: string,
    state: "all" | "open" | "answered" = "all"
  ): Promise<IssueAskRow[]> {
    const answer = await this.read("/api/v1/issues/{key}/asks", { key }, { state });
    // The route pages only under `order=activity`, never sent here; a page reads as its rows.
    return Array.isArray(answer) ? answer : (answer.threads ?? []);
  }

  /** `GET /api/v1/issues/{key}/asks?thread=1`: the same rows carrying each ask's thread. The
   *  list is unpaged, so only a reader that draws the threads asks for them. The response the
   *  document gives the route leaves `thread` out, since asking for it is what makes it present,
   *  so this one read names what it is answered with. */
  async listIssueAskThreads(
    key: string,
    state: "all" | "open" | "answered" = "all"
  ): Promise<IssueAskThreadRow[]> {
    return this.json<IssueAskThreadRow[]>(
      routeUrl("/api/v1/issues/{key}/asks", { key }, { state, thread: "1" })
    );
  }

  /** `GET /api/v1/issues/{key}/asks?order=activity`: one page of the issue's ask threads, the
   *  newest last activity first, from `query.before` when it names the last page's position;
   *  `state`, `thread`, `limit`, `before` and `author` as the route takes them. Under
   *  `thread: "1"` each row carries its thread, typed as `listIssueAskThreads` types its rows. A
   *  build from before the page answers the bare list, and the read rejects
   *  (`threadPageNotOffered`). */
  listAskThreads(
    key: string,
    query: ThreadPageQuery<"/api/v1/issues/{key}/asks"> & { thread: "1" }
  ): Promise<AskThreadPageWithThreads>;
  listAskThreads(
    key: string,
    query?: ThreadPageQuery<"/api/v1/issues/{key}/asks">
  ): Promise<AskThreadPage>;
  async listAskThreads(
    key: string,
    query: ThreadPageQuery<"/api/v1/issues/{key}/asks"> = {}
  ): Promise<AskThreadPage> {
    const answer = await this.read(
      "/api/v1/issues/{key}/asks",
      { key },
      { ...query, order: "activity" }
    );
    if (Array.isArray(answer)) throw threadPageNotOffered();
    return answer;
  }

  answerAsk(id: string, input: Body<"/api/v1/asks/{id}/answer", "post">, bounds: WriteBounds) {
    const route = DISPATCH_TIMING_POST_ROUTES.askAnswer;
    return this.post(route, { id }, input, bounds, route);
  }

  /** `POST /api/v1/asks/{id}/decline`: close an open question with no answer, keeping the
   *  person's note. Needs the `person` scope, as the answer route does; an approval request is
   *  refused `409 ASK_NOT_DECLINABLE`. */
  declineAsk(id: string, input: DeclineAskInput, bounds: WriteBounds) {
    return this.post("/api/v1/asks/{id}/decline", { id }, input, bounds);
  }

  /** `POST /api/v1/asks/{id}/rewrites`: rewrite an open question so its reader can answer it
   *  without the asking agent's conversation. It answers at once, with the
   *  rewrite running (`rewrite.state` `rewriting`), and rewrites in the background: the rewrite
   *  ends with the ask's quiet `ask.edited`, or with `ask.rewrite_failed` and its reason, both of
   *  which an open page follows on the live socket. One rewrite of an ask runs at a time, so a
   *  press while one runs starts none (`started: false`) and is answered with that one. Needs the
   *  `person` scope; an approval request is refused `409 ASK_KIND_FIXED`, a closed question
   *  `409 ASK_NOT_OPEN`. The route's one success is its `202`, which `Answer` (a `200` or a
   *  `201`) does not name, so this write names what it is answered with. */
  rewriteAsk(id: string, bounds: WriteBounds): Promise<AskRewriteAnswer> {
    const { method, path } = writeRequest("post", "/api/v1/asks/{id}/rewrites", { id });
    return this.send<AskRewriteAnswer>({ method, path }, bounds);
  }

  /** `POST /api/v1/definitions`: what the words a person selected mean where they stand - in an
   *  ask (`ask_id`, a decision block's included) or in a document of an issue or a project
   *  (`document`, its id) - read from Dispatch's record and answered at once. Words in an ask
   *  also put one side question to the session that asked it, whose answer `getDefinition` reads
   *  once it comes, within 60 s. A definition changes nothing in the record and is kept for the
   *  caller alone. Needs the `person` scope. */
  defineWords(input: Body<"/api/v1/definitions", "post">, bounds: WriteBounds) {
    return this.post("/api/v1/definitions", {}, input, bounds);
  }

  /** `GET /api/v1/definitions/{id}`: one of the caller's own definitions, with the asking
   *  session's answer once it came (`agent`). */
  getDefinition(id: string) {
    return this.read("/api/v1/definitions/{id}", { id });
  }

  getAsk(id: string, press?: NamedPress) {
    return this.#inboxRead(DISPATCH_TIMING_GET_ROUTES.ask, { id }, undefined, press);
  }

  /** `GET /api/v1/me/answers`: the signed-in person's answers and ask replies, newest first,
   *  one page at a time. Needs the `person` scope. */
  listMyAnswers(page: Query<"/api/v1/me/answers", "get">) {
    return this.read("/api/v1/me/answers", {}, page);
  }

  /** `GET /api/v1/people/{login}/nodes`: one person's page — what they wrote and what reached
   *  them, newest first, one page at a time. Needs the `person` scope. */
  listPersonNodes(login: string, page: Query<"/api/v1/people/{login}/nodes", "get">) {
    return this.read("/api/v1/people/{login}/nodes", { login }, page);
  }

  /** `GET /api/v1/me/replies`: the threads the signed-in person is reading, newest write first.
   *  `kind` is the comma list the route takes (`reply` alone by default, `reply,agent` for the
   *  Inbox's own rows), `state` is `unread` (the default), `inbox` - every row of their Inbox,
   *  read or not - or `dismissed`, `issue` or `artifact` narrows to one owner, and an absent
   *  `limit` asks for every matching row. `state=dismissed` answers `INBOX_DISMISSED_PAGE` rows
   *  at a time, newest dismissal first, and `cursor` reads the next page from its `next_cursor`,
   *  which is also what says whether another page follows, since that state's `total` is the page
   *  it answers rather than the whole pile; `limit` or `offset` there, and `cursor` anywhere else,
   *  are refused. Needs the `person` scope. */
  listMyReplies(
    page: Omit<Query<"/api/v1/me/replies", "get">, "kind"> & {
      kind?: readonly InboxThreadKind[];
    }
  ) {
    // The route reads `kind` as one comma list, not as the repeated parameter `routeUrl` writes
    // an array as (`?label=`), so the one key the document types as that list is folded here.
    // Spreading `page` keeps the caller's own key order, so the request reads as the route
    // documents it.
    return this.read("/api/v1/me/replies", {}, { ...page, kind: page.kind?.join(",") });
  }

  /** `PUT /api/v1/me/threads/{id}/read`: move the signed-in person's read mark on one thread
   *  forward to `readThrough` (RFC3339, the newest reply shown). Answers 204 whether or not it
   *  moved. */
  async markThreadRead(threadId: string, readThrough: string, bounds: WriteBounds): Promise<void> {
    await this.send(threadReadRequest(threadId, readThrough), bounds);
  }

  async removeAskFollower(id: string, sessionId: string, bounds: WriteBounds): Promise<void> {
    await this.remove(
      "/api/v1/asks/{id}/followers/{session_id}",
      { id, session_id: sessionId },
      bounds
    );
  }

  async listComments(
    key: string,
    artifact?: string,
    press?: NamedPress
  ): Promise<CommentWithTrees[]> {
    const answer = await this.#inboxRead(
      DISPATCH_TIMING_GET_ROUTES.issueComments,
      { key },
      { artifact },
      press
    );
    // The route pages only under `order=activity`, never sent here; a page reads as its rows.
    return Array.isArray(answer)
      ? answer
      : (answer.threads ?? []).flatMap(({ comment, replies }) => [comment, ...(replies ?? [])]);
  }

  /** `GET /api/v1/issues/{key}/comments?order=activity`: one page of the issue's comment threads,
   *  the newest last activity first, from `query.before` when it names the last page's position;
   *  `artifact`, `limit`, `before`, `author` and `person` (`in` alone) as the route takes them.
   *  A build from before the page answers the bare list, and the read rejects
   *  (`threadPageNotOffered`). */
  async listCommentThreads(
    key: string,
    query: ThreadPageQuery<"/api/v1/issues/{key}/comments"> = {}
  ): Promise<CommentThreadPage> {
    const answer = await this.read(
      "/api/v1/issues/{key}/comments",
      { key },
      { ...query, order: "activity" }
    );
    if (Array.isArray(answer)) throw threadPageNotOffered();
    return answer;
  }

  createComment(
    key: string,
    input: Body<"/api/v1/issues/{key}/comments", "post">,
    bounds: WriteBounds
  ) {
    const route = DISPATCH_TIMING_POST_ROUTES.issueComments;
    return this.post(route, { key }, input, bounds, route);
  }

  getComment(id: string) {
    return this.read("/api/v1/comments/{id}", { id });
  }

  resolveComment(id: string, bounds: WriteBounds) {
    return this.post("/api/v1/comments/{id}/resolve", { id }, {}, bounds);
  }

  reopenComment(id: string, bounds: WriteBounds) {
    // The route takes no body at all: reopenComment resolves the person from the credential
    // (comment_actions.go), which is why the document declares none.
    return this.post("/api/v1/comments/{id}/reopen", { id }, undefined, bounds);
  }

  editComment(id: string, input: Body<"/api/v1/comments/{id}", "patch">, bounds: WriteBounds) {
    return this.patch("/api/v1/comments/{id}", { id }, input, bounds);
  }

  /** The comment's current blocks, each with its span in the stored body, and its revision: what
   *  the editor carries block ids from (`editComment`'s `blocks` and `base_revision`). */
  commentBlocks(id: string) {
    return this.read("/api/v1/comments/{id}/blocks", { id });
  }

  acceptComment(id: string, bounds: WriteBounds) {
    return this.post("/api/v1/comments/{id}/accept", { id }, {}, bounds);
  }

  rejectComment(id: string, bounds: WriteBounds) {
    return this.post("/api/v1/comments/{id}/reject", { id }, {}, bounds);
  }

  createCommentDelivery(
    id: string,
    target: string | undefined,
    delivery: "btw" | "aside" | "steer",
    bounds: WriteBounds
  ) {
    return this.post(
      "/api/v1/comments/{id}/deliveries",
      { id },
      { delivery, ...(target === undefined ? {} : { target }) },
      bounds
    );
  }

  createMessage(
    key: string,
    input: Body<"/api/v1/issues/{key}/messages", "post">,
    bounds: WriteBounds
  ) {
    return this.post("/api/v1/issues/{key}/messages", { key }, input, bounds);
  }

  /** A person's message to one session. */
  async createAgentMessage(
    sessionID: string,
    input: Body<typeof agentMessagesPath, "post">,
    bounds: WriteBounds,
    messageSource?: AgentMessageSource
  ) {
    return this.send(
      agentMessageRequest(sessionID, input, messageSource),
      bounds,
      DISPATCH_TIMING_POST_ROUTES.live
    );
  }

  interruptAgent(
    sessionID: string,
    input: Body<"/api/v1/agents/{session_id}/interrupts", "post">,
    bounds: WriteBounds
  ) {
    return this.send(interruptRequest(sessionID, input), bounds);
  }

  listAgentMessages(sessionID: string, press?: NamedPress) {
    return this.#inboxRead(
      DISPATCH_TIMING_GET_ROUTES.live,
      { session_id: sessionID },
      undefined,
      press
    );
  }

  getAgentStreamHistory(sessionID: string, before: string, signal: AbortSignal) {
    return this.read(
      "/api/v1/agents/{session_id}/stream/history",
      { session_id: sessionID },
      { before },
      { signal }
    );
  }

  /** A person's message to many sessions. */
  createBroadcast(input: Body<"/api/v1/broadcasts", "post">, bounds: WriteBounds) {
    return this.post("/api/v1/broadcasts", {}, input, bounds);
  }

  listBroadcasts() {
    return this.read("/api/v1/broadcasts", {});
  }

  getBroadcast(id: string) {
    return this.read("/api/v1/broadcasts/{id}", { id });
  }

  createMessageDelivery(id: string, delivery: "btw" | "aside" | "steer", bounds: WriteBounds) {
    return this.post("/api/v1/messages/{id}/deliveries", { id }, { delivery }, bounds);
  }

  getMessage(key: string, id: string) {
    return this.read("/api/v1/issues/{key}/messages/{id}", { id, key });
  }

  /** `GET /api/v1/messages/{id}`: the whole conversation a message belongs to, read by any
   *  message id in it, its root with every reply. Threads reads it for a record that no page it
   *  holds has (dispatch://INFRA-5704/spec#b-r-addresses); nothing on today's page calls it. */
  getMessageThread(id: string) {
    return this.read("/api/v1/messages/{id}", { id });
  }

  /** `GET /api/v1/issues/{key}/messages`: every root message of the issue, oldest first, each
   *  with its deliveries and its replies. */
  async listIssueMessages(key: string, press?: NamedPress): Promise<MessageRead[]> {
    const answer = await this.#inboxRead(
      DISPATCH_TIMING_GET_ROUTES.issueMessages,
      { key },
      undefined,
      press
    );
    // The route pages only under `order=activity`, never sent here; a page reads as its rows.
    return Array.isArray(answer) ? answer : (answer.threads ?? []);
  }

  /** `GET /api/v1/issues/{key}/messages?order=activity`: one page of the issue's message threads,
   *  the newest last activity first, from `query.before` when it names the last page's position;
   *  `limit`, `before`, `author` and `person` (`in` or `none`) as the route takes them. A build
   *  from before the page answers the bare list, and the read rejects (`threadPageNotOffered`). */
  async listMessageThreads(
    key: string,
    query: ThreadPageQuery<"/api/v1/issues/{key}/messages"> = {}
  ): Promise<MessageThreadPage> {
    const answer = await this.read(
      "/api/v1/issues/{key}/messages",
      { key },
      { ...query, order: "activity" }
    );
    if (Array.isArray(answer)) throw threadPageNotOffered();
    return answer;
  }

  /** `GET /api/v1/issues/{key}/handoffs`: every phase handoff of the issue, newest first, without
   *  its body. */
  listHandoffs(key: string) {
    return this.read("/api/v1/issues/{key}/handoffs", { key });
  }

  /** `GET /api/v1/issues/{key}/steps`: the tasks of the issue's newest plan, each with its needs
   *  and its planned steps, then each other task that ran, by its first run, each with every run of
   *  its steps Legion recorded. An issue with no plan and no run answers no task. */
  listSteps(key: string) {
    return this.read("/api/v1/issues/{key}/steps", { key });
  }

  /** `GET /api/v1/handoffs/{id}`: one handoff with the body its session wrote. */
  getHandoff(id: string) {
    return this.read("/api/v1/handoffs/{id}", { id });
  }

  /** `GET /api/v1/issues/{key}/handoffs/bodies`: the bodies of `ids`, handoffs of the issue, in one
   *  answer: one entry for each id answered, in the order asked, its `body` `null` for an id that is
   *  no handoff of the issue, and `left`, the ids the answer stopped before so as to stay within
   *  `HANDOFF_BODIES_MAX_BYTES`, for a later call. The first id is always answered. At most
   *  `HANDOFF_BODIES_MAX_IDS` ids, each a whole uuid named once: past that the server answers
   *  `400 INVALID_QUERY`. Each entry carries the trees of its body's texts (`field_trees`), but a
   *  first entry whose trees would pass the limit, which this page then reads itself. */
  getHandoffBodies(key: string, ids: readonly string[]) {
    return this.read("/api/v1/issues/{key}/handoffs/bodies", { key }, { ids: [...ids].join(",") });
  }

  listArtifacts(key: string) {
    return this.read("/api/v1/issues/{key}/artifacts", { key });
  }

  listProjectArtifacts(key: string, unlinked?: boolean) {
    return this.read("/api/v1/projects/{key}/artifacts", { key }, { unlinked });
  }

  uploadArtifact(owner: ArtifactOwner, input: BrowserArtifactUploadInput, bounds: WriteBounds) {
    const body = artifactUploadBody(input);
    if ("issue" in owner) {
      return this.post("/api/v1/issues/{key}/artifacts", { key: owner.issue }, body, bounds);
    }
    if ("project" in owner) {
      return this.post("/api/v1/projects/{key}/artifacts", { key: owner.project }, body, bounds);
    }
    return this.post(
      "/api/v1/agents/{session_id}/artifacts",
      { session_id: owner.session },
      body,
      bounds
    );
  }

  /** Corrects a document's title. The write carries the name alone: the slug, the reference key
   *  and the role do not move, so every citation of the document holds. */
  renameArtifact(id: string, input: Body<"/api/v1/artifacts/{id}", "patch">, bounds: WriteBounds) {
    return this.patch("/api/v1/artifacts/{id}", { id }, input, bounds);
  }

  /** Removes a document of an issue that is still untouched. Dispatch refuses one that holds
   *  anything, in a sentence that names which test it failed. */
  async deleteArtifact(id: string, bounds: WriteBounds): Promise<void> {
    await this.remove("/api/v1/artifacts/{id}", { id }, bounds);
  }

  getArtifact(id: string) {
    return this.read("/api/v1/artifacts/{id}", { id });
  }

  getProjectArtifact(key: string, slug: string) {
    return this.read("/api/v1/projects/{key}/artifacts/{slug}", { key, slug });
  }

  /** What a reference to a project document shows: name, kind and latest version, without its
   *  versions. */
  getProjectDocumentSummary(key: string, slug: string) {
    return this.read("/api/v1/projects/{key}/artifacts/{slug}/summary", { key, slug });
  }

  /** An artifact of an agent's conversation, with its versions. */
  getAgentArtifact(sessionId: string, slug: string) {
    return this.read("/api/v1/agents/{session_id}/artifacts/{slug}", {
      session_id: sessionId,
      slug,
    });
  }

  /** `GET /api/v1/agents/{session_id}/artifacts`: the newest 100 files and images of an agent's
   *  conversation, newest first, each with its versions. It needs the `person` scope, as the
   *  conversation it belongs to does. */
  listAgentArtifacts(sessionId: string) {
    return this.read("/api/v1/agents/{session_id}/artifacts", { session_id: sessionId });
  }

  /** `GET /api/v1/artifacts/{id}/text`: the document's live markdown, token, version and asks.
   *  The page reads each ask's state and answer from `asks`, so it sends `Dispatch-Asks: 1`
   *  (`readsAsks`) and is served markdown with none of an ask block's server-owned attributes. */
  getArtifactText(id: string) {
    return this.read("/api/v1/artifacts/{id}/text", { id }, undefined, readsAsks);
  }

  /** An issue document's text with its blocks, by the issue's key and the document's slug: what
   *  Define reads to name a block it cites (`citationLabel`). */
  getIssueArtifactTextWithBlocks(key: string, slug: string) {
    return this.read("/api/v1/issues/{key}/artifacts/{slug}/text", { key, slug }, { blocks: true });
  }

  /** A document's text with its blocks, by its id: what Define reads to name a block of an
   *  issue's spec it cites (`citationLabel`). */
  getArtifactTextWithBlocks(id: string) {
    return this.read("/api/v1/artifacts/{id}/text", { id }, { blocks: true });
  }

  /** `GET …/artifacts/{slug}/text`: the markdown, version and whole-document token of the
   *  document `owner` holds under `slug`, which may be its slug or its filename, read as
   *  `getArtifactText` reads it. `404 ARTIFACT_NOT_FOUND` when the owner holds no such document,
   *  which is what the first upload of a name reads. A conversation holds files and pictures and
   *  no document at all, and serves no such route, which is why its owner is not one this takes. */
  ownerArtifactText(owner: { issue: string } | { project: string }, slug: string) {
    if ("issue" in owner) {
      return this.read(
        "/api/v1/issues/{key}/artifacts/{slug}/text",
        { key: owner.issue, slug },
        undefined,
        readsAsks
      );
    }
    return this.read(
      "/api/v1/projects/{key}/artifacts/{slug}/text",
      { key: owner.project, slug },
      undefined,
      readsAsks
    );
  }

  rebuildArtifact(id: string, markdown: string | undefined, bounds: WriteBounds) {
    return this.post(
      "/api/v1/artifacts/{id}/rebuild",
      { id },
      markdown === undefined ? {} : { markdown },
      bounds
    );
  }

  getArtifactBlocks(id: string) {
    return this.read("/api/v1/artifacts/{id}/blocks", { id });
  }

  /** An issue's decision records: its decision nodes and asks (`entries`), the open questions
   *  its spec holds, and each decision with the spec nodes it shaped. */
  getIssueDecisions(key: string) {
    return this.read("/api/v1/issues/{key}/decisions", { key });
  }

  /** Record that the caller agrees with the decision at that block, as the text they
   *  read: `textSha256` is the decision's own `text_sha256`, and a decision that changed since
   *  is `409 DECISION_CHANGED`. */
  keepDecision(id: string, blockId: string, textSha256: string, bounds: WriteBounds) {
    return this.post(
      "/api/v1/artifacts/{id}/blocks/{block_id}/keep",
      { block_id: blockId, id },
      { text_sha256: textSha256 },
      bounds
    );
  }

  /** The caller's last read version of a document; its version is null when they have read none. */
  getDocumentRead(id: string) {
    return this.read("/api/v1/me/documents/{id}/read", { id });
  }

  /** Record the caller's last read version of a document: the Spec tab marks each block that
   *  changed since it. */
  async putDocumentRead(id: string, version: number, bounds: WriteBounds) {
    return this.send(documentReadRequest(id, version), bounds);
  }

  /** One version's bytes. A large file on a slow line can take longer than any read deadline, so
   *  this GET carries none. A document version answers as JSON, its text; a stored file's
   *  version answers its bytes under `Content-Disposition: attachment` whatever their type
   *  (`serveFileVersion`), and so does each version a document keeps from the file it was before
   *  a Markdown upload made it one. The header, never the body, tells the two apart, since a file
   *  saved as JSON can spell a document version that holds "": an attachment stays its bytes. */
  async getArtifactVersion(id: string, version: number): Promise<ArtifactVersionContent> {
    const response = await this.response(
      routeUrl("/api/v1/artifacts/{id}/versions/{number}", { id, number: String(version) }),
      {},
      null
    );
    const mime = response.headers.get("Content-Type") ?? "application/octet-stream";
    const [disposition = ""] = (response.headers.get("Content-Disposition") ?? "").split(";");

    if (mime.includes("application/json") && disposition.trim().toLowerCase() !== "attachment") {
      return (await response.json()) as ArtifactVersionText;
    }

    return { blob: await response.blob(), mime, version };
  }

  createArtifactVersion(
    id: string,
    input: Body<"/api/v1/artifacts/{id}/versions", "post">,
    bounds: WriteBounds
  ) {
    return this.post("/api/v1/artifacts/{id}/versions", { id }, input, bounds);
  }

  listArtifactReviews(id: string) {
    return this.read("/api/v1/artifacts/{id}/reviews", { id });
  }

  createArtifactReview(id: string, input: CreateArtifactReviewInput, bounds: WriteBounds) {
    return this.post("/api/v1/artifacts/{id}/reviews", { id }, input, bounds);
  }

  listArtifactAsks(id: string, state: "all" | "open" | "answered" = "all") {
    return this.read("/api/v1/artifacts/{id}/asks", { id }, { state });
  }

  createArtifactAsk(
    id: string,
    input: Body<"/api/v1/artifacts/{id}/asks", "post">,
    bounds: WriteBounds
  ) {
    return this.post("/api/v1/artifacts/{id}/asks", { id }, input, bounds);
  }

  listArtifactComments(id: string, press?: NamedPress) {
    return this.#inboxRead(DISPATCH_TIMING_GET_ROUTES.artifactComments, { id }, undefined, press);
  }

  createArtifactComment(
    id: string,
    input: Body<"/api/v1/artifacts/{id}/comments", "post">,
    bounds: WriteBounds
  ) {
    return this.post("/api/v1/artifacts/{id}/comments", { id }, input, bounds);
  }

  getArtifactSubscribers(id: string) {
    return this.read("/api/v1/artifacts/{id}/subscribers", { id });
  }

  async unsubscribeArtifactSession(
    id: string,
    sessionId: string,
    bounds: WriteBounds
  ): Promise<void> {
    await this.remove(
      "/api/v1/artifacts/{id}/subscribers/{session_id}",
      { id, session_id: sessionId },
      bounds
    );
  }

  /** The issue's references read, each member carrying its latest version alone
   *  (`versions=latest`): the Artifacts tab, its one reader, draws no member's older versions.
   *  The document's body holds `links` and `linked_from`, which a Dispatch from before the
   *  one-hop read does not send, so this read answers `IssueReferencesAnswer`, where both may be
   *  absent. */
  getIssueReferences(key: string): Promise<IssueReferencesAnswer> {
    return this.read("/api/v1/issues/{key}/references", { key }, { versions: "latest" });
  }

  /** Everyone who worked the issue, running or not: people, and agent sessions merged with the
   *  sessions that hold or held a role of the issue, as the issue's role holders record it. The
   *  server asks no listener, so `legion_registry` is `"ok"`; a server of an earlier release
   *  answers `"unavailable"` when its listener did not answer. */
  getIssueCollaborators(key: string) {
    return this.read("/api/v1/issues/{key}/collaborators", { key });
  }

  /** What many `dispatch://` references point at, in one read: one member per `ref` in the
   *  request's order, each `{ref, kind, name, gone}`. A page that names many references can read
   *  all their names through this, in as few requests as both bounds allow
   *  (`referenceTargetsQuery`), rather than one `getReferences` per reference, so a page's first
   *  load makes no request for each reference. At most `REFERENCE_TARGETS_MAX` references:
   *  past that the server answers `400 CAP_EXCEEDED`. */
  getReferenceTargets(refs: readonly string[]) {
    return this.read("/api/v1/reference-targets", {}, { ref: [...refs] });
  }

  /** The edges at a node; `kind` keeps those of one kind - `part_of` lists a document's blocks,
   *  which a document's read otherwise leaves out. */
  getReferences(reference: string, options: { kind?: string } = {}) {
    return this.read("/api/v1/references", {}, { kind: options.kind, to: reference });
  }

  /** The question map of the document one reference source's text belongs to: every question
   *  block that document's latest version declares, with the ask settled for it (for a copied
   *  block, the ask it was copied from). `kind` is the source's own kind - artifact, ask,
   *  comment or message - and `id` its id. A source whose text belongs to no document is 404. */
  getReferenceQuestions(kind: ReferenceSourceKind, id: string) {
    return this.read("/api/v1/references/questions", {}, { id, kind });
  }

  /** One deploy-repository run with every job it ran, for the drill-down's job lists. */
  getDeliveryRun(id: number) {
    return this.read("/api/v1/delivery/runs/{id}", { id: String(id) });
  }

  /** The delivery timeline's configuration record, or `null` until someone sets it. */
  getDeliverySettings() {
    return this.read("/api/v1/settings/delivery", {});
  }

  /** Replaces the delivery timeline's configuration (human callers only). The server first proves
   *  the GitHub App can read `deploy_repo`, answering `409 DELIVERY_SETTINGS_ACCESS` when not. */
  putDeliverySettings(input: Body<"/api/v1/settings/delivery", "put">, bounds: WriteBounds) {
    return this.put("/api/v1/settings/delivery", {}, input, bounds);
  }

  /** One project's Legion daemon: the base URL its state is read from, the actor that first named
   *  it and when it last changed, or `null` for a project that names none. There is no list of
   *  every project's daemon, so the Settings page's daemon section reads this once per project
   *  (`useLegionDaemons`): `null` is an ordinary answer rather than a failure. A key that is not a
   *  project key is `400 INVALID_PROJECT`, and an unknown project `404 PROJECT_NOT_FOUND`. */
  getLegionDaemon(project: string) {
    return this.read("/api/v1/projects/{key}/legion/daemon", { key: project });
  }

  /** Names the daemon a project's state is read from, and answers the row as it was stored.
   *  Deployment-scoped (`scopeDeployment`), so a credential naming one project is refused it; a
   *  `state_url` that is not an absolute http(s) URL with a host and no path, carrying no user,
   *  password, query or fragment, is `400 LEGION_SETTING_INPUT` with the server's own reason
   *  (`legionStateURL` in packages/envoy/internal/dispatch/api/settings_legion.go), and an
   *  unknown project is `404 PROJECT_NOT_FOUND`. */
  putLegionDaemon(project: string, stateUrl: string, bounds: WriteBounds) {
    return this.put(
      "/api/v1/projects/{key}/legion/daemon",
      { key: project },
      { state_url: stateUrl },
      bounds
    );
  }

  /** Stops reading a project's daemon: what was read stays, and nothing re-reads it. Scoped as
   *  the PUT is; a project with no daemon is `404 NOT_FOUND`. */
  async deleteLegionDaemon(project: string, bounds: WriteBounds): Promise<void> {
    await this.remove("/api/v1/projects/{key}/legion/daemon", { key: project }, bounds);
  }

  /** Creates a Delivery session group: its sessions' pull requests take it as their Parent agent.
   *  A session another group holds is `409 SESSION_IN_GROUP`; a name another group has, or that is
   *  the title of a session outside the group, is `409` as well, the message naming which. */
  createDeliverySessionGroup(
    input: Body<"/api/v1/delivery/session-groups", "post">,
    bounds: WriteBounds
  ) {
    return this.post("/api/v1/delivery/session-groups", {}, input, bounds);
  }

  /** Renames a session group, adds sessions to it or removes sessions from it. */
  updateDeliverySessionGroup(
    id: string,
    input: Body<"/api/v1/delivery/session-groups/{id}", "patch">,
    bounds: WriteBounds
  ) {
    return this.patch("/api/v1/delivery/session-groups/{id}", { id }, input, bounds);
  }

  /** Deletes a session group; its sessions show as themselves again. */
  async deleteDeliverySessionGroup(id: string, bounds: WriteBounds): Promise<void> {
    await this.remove("/api/v1/delivery/session-groups/{id}", { id }, bounds);
  }

  getIssueSubscribers(key: string) {
    return this.read("/api/v1/issues/{key}/subscribers", { key });
  }

  async unsubscribeIssueSession(
    key: string,
    sessionId: string,
    bounds: WriteBounds
  ): Promise<void> {
    await this.remove(
      "/api/v1/issues/{key}/subscribers/{session_id}",
      { key, session_id: sessionId },
      bounds
    );
  }

  getMyState() {
    return this.read("/api/v1/me/state", {});
  }

  async putIssueState(
    key: string,
    input: Body<"/api/v1/me/issues/{key}/state", "put">,
    bounds: WriteBounds
  ) {
    return this.send(issueStateRequest(key, input), bounds);
  }

  getMyAgentState() {
    return this.read("/api/v1/me/agents/state", {});
  }

  async putAgentState(
    sessionID: string,
    input: Body<"/api/v1/me/agents/{session_id}/state", "put">,
    bounds: WriteBounds
  ) {
    return this.send(agentStateRequest(sessionID, input), bounds);
  }

  /** The signed-in person. `/auth/*` sits outside the `/api/v1` route table the document is
   *  rendered from, so this one read names its path and its answer itself. The origins the
   *  answer names are the ones every dashboard URL is read against from then on
   *  (`setDispatchOrigins`); an answer naming none leaves the page's own alone. */
  async whoAmI(): Promise<AuthenticatedUser> {
    const user = await this.json<AuthenticatedUser>("/auth/whoami");
    setDispatchOrigins(user.origins ?? []);
    return user;
  }

  /** The scopes the caller's own credential holds, as `GET /api/v1/whoami` names them: for a
   *  person at a browser, every scope of a person's own credential. `/auth/whoami` names none.
   *  Settings offers Set P0 only where they name `p0`, which a build before it never does. A
   *  list the answer leaves null holds none. */
  async whoAmIScopes(): Promise<string[]> {
    const whoami = await this.read("/api/v1/whoami", {});
    return whoami.scopes ?? [];
  }

  /** Ends this browser's session. `/auth/logout` sits outside Dispatch's keyed layer and is the
   *  same however often it is made, so it goes with no key. */
  logout(): Promise<{ ok: true }> {
    return this.json<{ ok: true }>("/auth/logout", { method: "POST" });
  }

  /** A read through Dispatch's GitHub proxy; it makes no write. The proxy carries any GitHub path
   *  through, so the route table holds no route for what it answers. */
  githubRest(path: string, init: { readonly signal?: AbortSignal } = {}): Promise<Response> {
    return this.response(`/api/github/rest/${path.replace(/^\/+/, "")}`, init);
  }

  /** `GET /api/v1/credential-requests?approver=me`: every request the viewer may decide - the
   *  ones naming the viewer, and the ones any signed-in person may decide - as the Inbox's
   *  credential-requests section lists them, each secret request with the secrets broker's page
   *  where it is decided, or `null` when this Dispatch has no secrets broker. The pending requests
   *  come first, then the expired ones nobody has dismissed (`state: "expired"`), which nobody can
   *  decide any more; a row with no `state`, from an older broker, is pending. */
  getCredentialPending() {
    return this.read("/api/v1/credential-requests", {}, { approver: "me" });
  }

  /** Approve a machine login as the signed-in viewer with the code the viewer typed: Dispatch
   *  names the viewer's own login as the approver, and the broker decides whether that login may.
   *  A secret request is decided only on the secrets broker's own page, so the broker refuses it
   *  here with 403 `DECIDE_ON_BROKER_PAGE`. A Dispatch sign-in's body carries the scopes the viewer
   *  ticked, the empty list included; a machine login's body carries none. */
  approveCredentialRecord(
    recordId: string,
    body: Body<"/api/v1/credential-requests/{id}/approve", "post">,
    bounds: WriteBounds
  ) {
    return this.post("/api/v1/credential-requests/{id}/approve", { id: recordId }, body, bounds);
  }

  /** Deny a machine login or a Dispatch sign-in as the signed-in viewer with the code the viewer
   *  typed: a denial carries no scopes. */
  denyCredentialRecord(
    recordId: string,
    body: Body<"/api/v1/credential-requests/{id}/deny", "post">,
    bounds: WriteBounds
  ) {
    return this.post("/api/v1/credential-requests/{id}/deny", { id: recordId }, body, bounds);
  }

  /** A machine (`launcher_credential`) record is only ever selected through this route: the code
   *  the operator types in is what proves which pending login they mean, and deciding it takes
   *  the same code again. */
  lookupMachineCredential(code: string, bounds: WriteBounds) {
    return this.post("/api/v1/credential-requests/machine-lookup", {}, { code }, bounds);
  }

  /** `GET /api/v1/credential-grants?approver=me`: every live grant of the viewer's sessions,
   *  automatic or approved, and every grant the viewer approved. */
  getCredentialGrants() {
    return this.read("/api/v1/credential-grants", {}, { approver: "me" });
  }

  /** Revoke a grant as the signed-in viewer: its approver, or the person its enrollment acts for,
   *  ends it whatever project it touches. The operator's revoke of an automatic grant also ends that
   *  session's other automatic grants of those secrets and makes it ask before it gets them again.
   *  A grant revoked by a viewer it does not name is 404 when it belongs to a private project the
   *  viewer may not see, and 503 `PROJECT_ACCESS_UNAVAILABLE` while the broker cannot ask Dispatch;
   *  of the grants the viewer may see, they end one whose approver is anyone, and any other is 403
   *  `NOT_APPROVER`. A grant the broker saw move to another box each time it read it is 409
   *  `GRANT_MOVING`, revoking nothing; the same revoke succeeds once it stays put. */
  async revokeCredentialGrant(grantId: string, bounds: WriteBounds): Promise<void> {
    await this.post("/api/v1/credential-grants/{id}/revoke", { id: grantId }, undefined, bounds);
  }

  /** Dismiss an expired credential request as the signed-in viewer: one whose deadline passed
   *  before anybody decided it, which the list keeps until somebody dismisses it. Dispatch names
   *  the viewer as the person dismissing, and the request then leaves every list for good, a
   *  shared one's included. The broker refuses one the viewer's list does not hold (403
   *  `NOT_APPROVER`), one of a private project the viewer may not see (404, as an id no request
   *  has, and 503 `PROJECT_ACCESS_UNAVAILABLE` while it cannot ask Dispatch), one that can still
   *  be decided (409 `RECORD_PENDING`) and one that was decided, or cancelled before its deadline
   *  (409 `RECORD_TERMINAL`); a second dismissal answers the first one's values. */
  async dismissCredentialRequest(recordId: string, bounds: WriteBounds): Promise<void> {
    await this.post(
      "/api/v1/credential-requests/{id}/dismiss",
      { id: recordId },
      undefined,
      bounds
    );
  }

  /** `GET /api/v1/machine-logins`: the machine logins the viewer may revoke, their own machines',
   *  their own pods' (`person` set) and every service's, whoever approved it, that are unexpired
   *  or expired with a session still running. */
  getMachineLogins() {
    return this.read("/api/v1/machine-logins", {});
  }

  /** Revoke a machine login, expired or not: a service's, one of the viewer's machines', or one
   *  of the viewer's pods'. Dispatch names the viewer as the person revoking, and every session
   *  the login enrolled ends with it. */
  async revokeMachineLogin(credentialId: string, bounds: WriteBounds): Promise<void> {
    await this.post("/api/v1/machine-logins/{id}/revoke", { id: credentialId }, undefined, bounds);
  }

  /** `GET /api/v1/signins`: the viewer's own sign-ins on their machines (`agent-secrets login`),
   *  one per box key they have not revoked. Dispatch names the viewer, so nobody reads another
   *  person's. */
  getSignIns() {
    return this.read("/api/v1/signins", {});
  }

  /** End one of the viewer's own sign-ins: that machine trades no token for them again and the
   *  access tokens already minted under it end with it, while their sign-ins on other machines
   *  keep working. */
  async revokeSignIn(signInId: string, bounds: WriteBounds): Promise<void> {
    await this.post("/api/v1/signins/{id}/revoke", { id: signInId }, undefined, bounds);
  }

  /** `GET /api/v1/credentials/capabilities`: what the credential pages may offer against this
   *  deployment's secrets broker, which Dispatch relays from the broker's own RFC 8414 metadata
   *  because a browser reaches no broker. */
  getCredentialCapabilities() {
    return this.read("/api/v1/credentials/capabilities", {});
  }

  /** `GET /api/v1/settings/new-issue`: the label an issue the bar files from a person's typed
   *  words carries and the session it is routed to, as the deployment configured them; each
   *  `""` where it configured none. */
  getNewIssueSettings(): Promise<NewIssueSettings> {
    return this.json<NewIssueSettings>("/api/v1/settings/new-issue");
  }
}

/** A client over `fetchImpl`. The page's own (`api`) sends its uploads through `XMLHttpRequest`
 *  (`xhrUpload`), so their progress counts against the silence deadline; one given a `fetchImpl`
 *  of its own sends them through it unless it is given an `upload` too. */
export function createApiClient(
  fetchImpl?: FetchImplementation,
  upload?: UploadImplementation,
  wait: Sleep = sleep
): DispatchApiClient {
  return fetchImpl === undefined
    ? new DispatchApiClient((...args) => fetch(...args), upload ?? xhrUpload(), wait)
    : new DispatchApiClient(fetchImpl, upload, wait);
}

export const api = createApiClient();
