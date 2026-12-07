/**
 * Closed lists, caps, codes and header names of the Dispatch API: values the server enforces, the
 * clients refuse on, and `scripts/gen-go.ts` emits into Go, so each is one literal rather than a
 * server string and a client pattern that can drift apart. Other readers take some of them:
 * `packages/envoy-client` and `packages/pi-envoy`, and `dispatch-tools.ts`, which reads
 * `SPEC_CHECK_OBSERVED_MAX` and `SPEC_CHECK_RESULT_BOUND_MS`. The dashboard reads build and
 * access log markers, live socket settings, timing routes and `DISPATCH_ASKS_HEADER` here. Most
 * other constants the dashboard reads are in `dispatch-api-constants.ts`. This module builds no
 * schema either: it
 * imports only types, the ones it derives from that module's constants. The dashboard takes a
 * value of this module through its own subpath, `@legion/contracts/dispatch-api-limits`, never
 * through `@legion/contracts/dispatch-api` or the package index: either would bring the area
 * modules' schemas with the value.
 */
import type {
  ASK_TURNS,
  DELIVERY_CAPABILITIES,
  IDEMPOTENCY_ANSWER_NOT_KEPT,
  IDEMPOTENCY_KEY_COMMITTED,
  SEARCH_OPERATORS,
} from "./dispatch-api-constants";

/** Request header a dashboard press sends with value `1` to ask for a timing ID. */
export const DISPATCH_TIMING_HEADER = "Dispatch-Timing";

/** A fresh response UUID, logged as `request_id`, for a timed person request that succeeds
 * without replay. A timed GET that revalidates with 304 gets a fresh ID too, replacing the ID
 * on the browser's cached response. */
export const DISPATCH_TIMING_ID_HEADER = "Dispatch-Timing-Id";

/** GET route patterns the dashboard can time when an Inbox press starts a read. */
export const DISPATCH_TIMING_GET_ROUTES = {
  ask: "/api/v1/asks/{id}",
  issueComments: "/api/v1/issues/{key}/comments",
  issueMessages: "/api/v1/issues/{key}/messages",
  artifactComments: "/api/v1/artifacts/{id}/comments",
  live: "/api/v1/agents/{session_id}/messages",
} as const;

/** POST route patterns the dashboard can time. */
export const DISPATCH_TIMING_POST_ROUTES = {
  live: DISPATCH_TIMING_GET_ROUTES.live,
  askAnswer: "/api/v1/asks/{id}/answer",
  issueComments: DISPATCH_TIMING_GET_ROUTES.issueComments,
} as const;

export type AskTurn = (typeof ASK_TURNS)[number];

export type DeliveryCapability = (typeof DELIVERY_CAPABILITIES)[number];

export type MessageDeliveryMode = DeliveryCapability;

/**
 * The most bytes the entries of one `GET /api/v1/issues/{key}/handoffs/bodies` answer come to.
 * The route adds each entry's size as it is sent to a count: its body as a JSON string, each `<`,
 * `>` and `&` written as six bytes by Dispatch's encoder, and its `field_trees` where it carries
 * them. It answers no entry that would take the count past this, and names that id and every id
 * after it in `left`, for a later request. The first id asked is always answered, so a body made
 * mostly of escaped characters is the one answer that can pass it. Generated into Go as
 * `contracts.HandoffBodiesMaxBytes`, which the route enforces.
 */
export const HANDOFF_BODIES_MAX_BYTES = 1_048_576;

/** The longest `IDEMPOTENCY_KEY_HEADER` value, in characters. */
export const IDEMPOTENCY_KEY_MAX = 128;

/** A whole `IDEMPOTENCY_KEY_HEADER` value: letters, digits, `.`, `_`, `:` and `-`, from one to
 *  `IDEMPOTENCY_KEY_MAX` characters. Any other is `400 KEY_INVALID` (`IDEMPOTENCY_KEY_INVALID`). */
export const IDEMPOTENCY_KEY_PATTERN = new RegExp(`^[A-Za-z0-9._:-]{1,${IDEMPOTENCY_KEY_MAX}}$`);

/** The code of the `422` for a key already used for a different request (another method,
 *  route, path value or body); that request was not run. */
export const IDEMPOTENCY_KEY_REUSED = "KEY_REUSED";

/** The code of the `400` for an `IDEMPOTENCY_KEY_HEADER` that does not match
 *  `IDEMPOTENCY_KEY_PATTERN`, or is sent twice: named as `KEY_REUSED`, `KEY_IN_FLIGHT` and
 *  `KEY_COMMITTED` are. */
export const IDEMPOTENCY_KEY_INVALID = "KEY_INVALID";

/**
 * The request header a reader of the text routes (`GET /api/v1/artifacts/{id}/text` and its issue
 * and project slug forms) sends, as `Dispatch-Asks: 1`, to say that it reads their `asks` member.
 * Dispatch then serves markdown with none of an ask block's eight server-owned attributes, which
 * the reader can upload back unchanged. A request without it, as every reader of a release before
 * the header sends, is served the form kept for one release: each ask block keeps its state, its
 * answerer, its time and a copy's provenance on its opening line, and holds no answer's words.
 * Both forms answer the same token. The reads that send it are packages/envoy-client's
 * `DispatchClient.docRead` of a live text and `docReadWithBlocks`, which `dispatch doc-read`,
 * `dispatch request-approval` and the document targets read through, and the page's reads of the
 * text routes. `dispatch api` sends a GET of those routes as its caller writes it, a path and no
 * header, so it is served the kept form.
 */
export const DISPATCH_ASKS_HEADER = "Dispatch-Asks";

/**
 * The code of the `403` for a write by an access token the secrets broker issued that names a
 * session and a service but no person under the project scope `person`: a machine's token, and
 * the machine holding it has signed nobody in, so Dispatch has nobody to record the write under.
 * Its reads are unaffected. A job's token names a service and no person too, but under the
 * project scope `named` or `public`, and Dispatch takes its writes as that service rather than
 * refusing them; so does a token an exchange account entry naming no person minted, under the
 * project scope `named`, whose service is that account. The message names `agent-secrets
 * login`, the one command that makes the write possible, because whoever reads the refusal is
 * whoever must run it.
 */
export const DISPATCH_SIGN_IN_REQUIRED = "SIGN_IN_REQUIRED";

/**
 * The most characters (Unicode code points, Go's runes) of what a CI job observed that a result
 * of a spec check keeps (`POST /api/v1/projects/{key}/results`, `observed`). A text of this many
 * characters or fewer is kept whole. A longer text is kept as its first
 * `SPEC_CHECK_OBSERVED_START` characters, then `SPEC_CHECK_OBSERVED_CUT_NOTE`, then its last
 * `SPEC_CHECK_OBSERVED_END` characters, this many characters in all, so the stored text says
 * where it was cut. Dispatch cuts a longer text so, and `dispatch result --project` cuts it so
 * before it sends it, since a test's log can be larger than any request Dispatch takes.
 * Generated into Go as `contracts.SpecCheckObservedMax`.
 */
export const SPEC_CHECK_OBSERVED_MAX = 2000;

/** The line between the start and the end of an observed text cut to `SPEC_CHECK_OBSERVED_MAX`,
 *  which says that the middle was cut. Generated into Go as `contracts.SpecCheckObservedCutNote`. */
export const SPEC_CHECK_OBSERVED_CUT_NOTE = `\n[The middle of the text is cut here. A result keeps ${SPEC_CHECK_OBSERVED_MAX} characters of what the job observed: its start and its end.]\n`;

/** How many characters of its start a cut observed text keeps: the start names the test that
 *  ran. Generated into Go as `contracts.SpecCheckObservedStart`. */
export const SPEC_CHECK_OBSERVED_START = 500;

/** How many characters of its end a cut observed text keeps, the larger share, because a test's
 *  output says why it failed at its end (the message and the `--- FAIL` line): what
 *  `SPEC_CHECK_OBSERVED_MAX` leaves after the start and the note. Generated into Go as
 *  `contracts.SpecCheckObservedEnd`. */
export const SPEC_CHECK_OBSERVED_END =
  SPEC_CHECK_OBSERVED_MAX - SPEC_CHECK_OBSERVED_START - [...SPEC_CHECK_OBSERVED_CUT_NOTE].length;

/**
 * The one bound of a CI job's `dispatch result --project`, from the call's start: the command
 * ends every call it makes within it, answered or not (`ResultBound` in packages/envoy-client's
 * dispatch-commands/job-result.ts). Generated into Go as `contracts.SpecCheckResultBound`.
 */
export const SPEC_CHECK_RESULT_BOUND_MS = 60_000;

/** The codes of a repeat Dispatch gives no copy of its first answer for: `409 KEY_COMMITTED`, a
 *  write that landed, or a replayed 2xx reading `ANSWER_NOT_KEPT`. A client treats a write's as
 *  landed; a call that writes nothing (`IDEMPOTENCY_ANSWER_NOT_KEPT`) asks again. */
export type IdempotencyLandedCode =
  | typeof IDEMPOTENCY_KEY_COMMITTED
  | typeof IDEMPOTENCY_ANSWER_NOT_KEPT;

/** How long a key's first request holds the key: a repeat within this is
 *  `409 IDEMPOTENCY_KEY_IN_FLIGHT`. One after it, the first one's process presumed dead, is
 *  answered `409 IDEMPOTENCY_KEY_COMMITTED` when that first run's write committed, is answered
 *  from the record on the five routes that keep one (`IDEMPOTENCY_KEY_HEADER`), and otherwise
 *  takes the key over and runs the request again. 60 seconds. */
export const IDEMPOTENCY_LEASE_MS = 60 * 1000;

/**
 * The words that open the Envoy listener's refusal of a session it will not answer for, one it
 * holds no record of or whose record is past the gone horizon: its `404` to a send and to
 * `GET /v1/registry/<id>` reads `no live session <id>`, and may say more after the id
 * (`noLiveSession` in packages/envoy/cmd/listener/api.go). Dispatch writes the same words for
 * such a session itself: with the id after them when its own resolution finds the session absent
 * or gone (`resolveDeliveryTarget` in packages/envoy/internal/dispatch/api/envoy_resolve.go), and
 * bare for a delivery that names no session to send to (`sendResolvedDelivery` in
 * comment_delivery.go) and for a broadcast recipient it leaves out (`resolveBroadcastTargets` in
 * broadcasts.go).
 *
 * Dispatch reads them back: an attempt whose failure opens with them and a space pins no session
 * (`resolvedMention` in comment_delivery.go), and a failure that opens with them is one a listener
 * take-over gives, which the sender tries again (`retryableDeliveryFailure` in envoy_resolve.go).
 * The comment-delivery report classes a mention that failed with them `session-not-live`
 * (`mentionErrorClass` in scripts/dispatch/comment-delivery), and the dashboard prints them as
 * they came. Generated into Go as `contracts.NoLiveSession`, so the listener's refusal, Dispatch's
 * own failures and every reader of either are one literal. A listener and a Dispatch of different
 * releases read each other's refusals, so the words themselves do not change.
 *
 * It is not `no live session holds the role`, the Legion daemon's role refusal
 * (`notify.ErrNoHolder`).
 */
export const NO_LIVE_SESSION = "no live session";

export type SearchOperator = (typeof SEARCH_OPERATORS)[number];

/** What a `SessionAnswer` is to the session Dispatch delivered it to, one snake_case wire value per
 *  relation, each spelling the phrase a reader prints. A session owns an ask when it asked it or
 *  follows it, and only an owner reads `answered_your_ask`, `declined_your_ask` or
 *  `replied_on_your_ask`. In order: a person answered the session's ask; answered an ask the
 *  session does not own, which reached it for another reason (the issue's route or its claim);
 *  declined to answer the session's ask; declined to answer an ask the session does not own;
 *  replied in the thread of the session's ask; replied in a comment thread it wrote in; commented
 *  on a document it wrote; commented on an issue that reaches it (its route, its claim, or a
 *  credit on its primary document); mentioned it; sent it a message (direct, on an issue, or a
 *  broadcast's copy); or replied to its message. A reply in the thread of an ask the session does
 *  not own carries the relation of the reason that delivered it. A decline is the item of the
 *  kind `declined`, whose `text` is the person's own note; on `declined_your_ask` alone,
 *  `dispatch_words` is what Dispatch wrote beside it for the asking agent, so a reader draws the
 *  two apart. Mirrored in Go as the `model.SessionAnswerRelation*` constants, in this order. */
export const SESSION_ANSWER_RELATIONS = [
  "answered_your_ask",
  "answered_an_ask",
  "declined_your_ask",
  "declined_an_ask",
  "replied_on_your_ask",
  "replied_in_a_comment_thread",
  "commented_on_a_document",
  "commented_on_an_issue",
  "mentioned_you",
  "sent_you_a_message",
  "replied_to_your_message",
] as const;

export type SessionAnswerRelation = (typeof SESSION_ANSWER_RELATIONS)[number];

/**
 * The code of the `400` for an `as_of` that a route cannot answer. A route that holds no history
 * answers only the present, and it refuses every `as_of` with this code. A route that answers
 * `as_of` refuses with this code a filter parameter that it cannot evaluate at that time. The
 * message names that parameter.
 */
export const DISPATCH_AS_OF_NOT_SERVED = "AS_OF_NOT_SERVED";

/**
 * The code of the `400` for an `as_of` that Dispatch cannot read: a value that is not an RFC 3339
 * time, a time later than the server's present time, or an `as_of` that the request sends more
 * than once.
 */
export const DISPATCH_INVALID_AS_OF = "INVALID_AS_OF";

/**
 * The code of the `409` for a search at a past time that the fill of the keyword table has not
 * reached. That table holds each past version of the text of issues, comments, messages and asks.
 * Where the fill has reached a time, the message and `DISPATCH_AS_OF_FILLED_THROUGH_HEADER` name
 * that time. Where the fill has reached no time yet, the message says so and the answer has no
 * such header.
 */
export const DISPATCH_AS_OF_SEARCH_NOT_FILLED = "AS_OF_SEARCH_NOT_FILLED";

/**
 * The response header on every answer that Dispatch gives as of a past time (the cut). Dispatch
 * gives such an answer for an `as_of` in the request and for a token that carries a cut. The
 * value is the cut in RFC 3339, with six fractional digits, in UTC: `2026-11-19T22:06:00.000000Z`.
 * A server older than `as_of` ignores the parameter and sends no such header. So when a request
 * sends `as_of` and its answer has no such header, the answer is not an answer as of that time.
 */
export const DISPATCH_AS_OF_HEADER = "Dispatch-As-Of";

/**
 * The response header that names each member that a past-time answer omits because the records
 * at the cut (`DISPATCH_AS_OF_HEADER`) cannot give it. The value is a comma-separated list of
 * RFC 6901 JSON Pointers into the answer's body, such as `/route_status`. A pointer segment `*`
 * stands for every member of an array. Dispatch omits such a member and never writes it as
 * `null`, because `null` already means "none". `parseAsOfAbsent` reads the value.
 */
export const DISPATCH_AS_OF_ABSENT_HEADER = "Dispatch-As-Of-Absent";

/**
 * The response header on a `409 AS_OF_SEARCH_NOT_FILLED` (`DISPATCH_AS_OF_SEARCH_NOT_FILLED`) when
 * the fill of the keyword table has reached a time. The value is that time, in RFC 3339. A search
 * at that time or at an earlier time does not get that refusal. When the fill has reached no time
 * yet, the refusal has no such header.
 */
export const DISPATCH_AS_OF_FILLED_THROUGH_HEADER = "Dispatch-As-Of-Filled-Through";

/**
 * The JSON Pointers that a `DISPATCH_AS_OF_ABSENT_HEADER` value names, in the order of the header.
 * It splits the value at each comma, trims each part and removes each empty part. A missing or
 * empty header names no pointer.
 */
export function parseAsOfAbsent(header: string | null | undefined): string[] {
  return (header ?? "")
    .split(",")
    .map((pointer) => pointer.trim())
    .filter((pointer) => pointer !== "");
}

/** The reason the document websocket closes with `DOCUMENT_SCHEMA_CLOSE_CODE`: the code reads of
 *  that document answer (`409 DOC_SCHEMA`). Generated into Go as
 *  `contracts.DocumentSchemaCloseReason`. */
export const DOCUMENT_SCHEMA_CLOSE_REASON = "DOC_SCHEMA";

/**
 * The close code the document websocket (`/ws/doc/{room}`) is to refuse one browser's update with
 * when applying it would take the document past a bound of its own: the size bound every server
 * write obeys (`pmdoc.MaxDocumentBytes`, with a small allowance past it for the editor's own
 * derived writes and for typing, and nothing at all once the document has crept past that
 * allowance), or the values one apply may decode. No server sends this code yet. The server must
 * neither store nor relay such an update, and must close that one browser with this code and
 * `DOCUMENT_TOO_LARGE_CLOSE_REASON`. It is in the 4400-4499 band collaborative servers publish as
 * permanent, and the pinned `@hocuspocus/provider` reconnects on it
 * (`DOCUMENT_NEWER_CONTENT_CLOSE_CODE` names the codes it stops on), so the dashboard must act on
 * the close itself — drop the refused edit and re-read the document — instead of reconnecting
 * into the same refusal. The two bounds only a rebuild clears are to close with
 * `DOCUMENT_NEEDS_REBUILD_CLOSE_REASON` under this same code. Generated into Go as
 * `contracts.DocumentTooLargeCloseCode`.
 */
export const DOCUMENT_TOO_LARGE_CLOSE_CODE = 4413;

/** The reason the document websocket is to close with `DOCUMENT_TOO_LARGE_CLOSE_CODE` when the
 *  update would grow the document past a bound. Generated into Go as
 *  `contracts.DocumentTooLargeCloseReason`. */
export const DOCUMENT_TOO_LARGE_CLOSE_REASON = "DOC_TOO_LARGE";

/** The reason the document websocket is to close with `DOCUMENT_TOO_LARGE_CLOSE_CODE` when the
 *  server cannot merge the update into the document quickly enough: its merge would scan more of
 *  the document's items than the room allows one apply to scan, so the server must refuse it
 *  whole, storing and relaying nothing of it. A browser whose parked edit lands in a drain of the
 *  pending queue that would scan more, or split more of the document's items, than the apply that
 *  released it may is to be closed with it too, and the drain discarded. Permanent like the size
 *  refusal: the dashboard must drop the refused edit and re-read the document, and tell the person
 *  in words of its own. Generated into Go as `contracts.DocumentTooTangledCloseReason`. */
export const DOCUMENT_TOO_TANGLED_CLOSE_REASON = "DOC_TOO_TANGLED";

/** The reason the document websocket is to close with `DOCUMENT_TOO_LARGE_CLOSE_CODE` when the
 *  document must be rebuilt before it can take the update: the update would carry the room's
 *  encoded state past the most one room may hold, or carry the document past the structs ygo
 *  decodes in one update (counting the items a delete inside a run splits as well as the items the
 *  update carries), or its edit history has used up what the room lets its applies scan. The
 *  server must refuse the update whole, storing and relaying nothing of it.
 *  Permanent like the size refusal: the dashboard must drop the refused edit, re-read the document
 *  and offer the rebuild. Generated into Go as `contracts.DocumentNeedsRebuildCloseReason`. */
export const DOCUMENT_NEEDS_REBUILD_CLOSE_REASON = "DOC_NEEDS_REBUILD";

/** The reason the document websocket is to close with `DOCUMENT_TOO_LARGE_CLOSE_CODE` when the
 *  update holds content the document does not take: bytes the server's decoder refuses, or content
 *  the Proof editor never sends (a subdocument, a root the schema has no place for, an entry of the
 *  list a rebuild writes), or when it would leave a document this build cannot render where the
 *  document rendered before. The server must store and relay nothing of it. A browser whose parked
 *  edit lands in a drain of the pending queue that would leave such a document is to be closed
 *  with it too, and the drain discarded. Permanent like the size refusal, and for the same reason:
 *  the one browser that sent it would send it again on every reconnect, so the dashboard must drop
 *  the refused edit and re-read the document. Generated into Go as
 *  `contracts.DocumentUpdateRefusedCloseReason`. */
export const DOCUMENT_UPDATE_REFUSED_CLOSE_REASON = "DOC_UPDATE_REFUSED";

/** The reason the document websocket is to close with `DOCUMENT_TOO_LARGE_CLOSE_CODE` when the
 *  update carries an edit under a client id that is not the sender's: one Dispatch gave another
 *  person, before the sender's edit under it or while that edit was judged, one another person's
 *  edits claimed first, one at 2^35 or above, which Dispatch is never to give out
 *  (`DOCUMENT_CLIENT_ID_MESSAGE_PREFIX`), one from 2^32 up that Dispatch stores for no one while
 *  the document holds an edit under it, or that a client presenting no
 *  `DOCUMENT_CLIENT_ID_PARAMETER` sends, or one below 2^32 that the sender may not claim - one the
 *  document's history names, past the 30-day claim window or by a person who did not edit the
 *  document since, or one past the bounds every claim is held to on every socket, 64 a socket and
 *  64 a person in one document in one UTC day. The server is to send the same close for an update
 *  that would take its socket past the 128 client ids one socket may write under besides its own,
 *  its claims among them, for an edit at clocks another person claimed first, or at clocks the
 *  document holds under an id from 2^32 up given to another person, that differs from what the
 *  document holds there, and for a socket presenting no client id whose update carries such clocks
 *  under more than 4 such ids. The server must store and relay nothing of it. Permanent like the
 *  size refusal: the browser that sent it would send it again on every reconnect, so the dashboard
 *  must drop the refused edit, re-read the document and take a fresh client id with it. Generated
 *  into Go as
 *  `contracts.DocumentClientIdRefusedCloseReason`. */
export const DOCUMENT_CLIENT_ID_REFUSED_CLOSE_REASON = "DOC_CLIENT_ID_REFUSED";

/** The query parameter a document websocket's page is to present the Yjs client id it holds for
 *  that document under, empty when it holds none yet. Its presence is to say the page takes the
 *  client id Dispatch gives it (`DOCUMENT_CLIENT_ID_MESSAGE_PREFIX`); a page that sends no such
 *  parameter is a build that takes no client id from Dispatch. No server reads this parameter or
 *  sends the message `DOCUMENT_CLIENT_ID_MESSAGE_PREFIX` starts yet. Generated into Go as
 *  `contracts.DocumentClientIdParameter`. */
export const DOCUMENT_CLIENT_ID_PARAMETER = "client_id";

/** The start of the Hocuspocus stateless message a document websocket is to send first, before
 *  any other frame, on a socket that presented `DOCUMENT_CLIENT_ID_PARAMETER`: this prefix, then
 *  the decimal client id Dispatch gives that socket's page for the document. That id is to be the
 *  one the page presented where Dispatch stores that id for the same person, or where Dispatch
 *  stores it for no one and it is from 2^32 up and below 2^35 - the page's own, whose stored record
 *  Dispatch gave back or swept, or one a read-only admission sent it - or, for a page that may
 *  write, below 2^32 and one it may claim; and an id given out afresh otherwise. A writable
 *  admission must store the id it gives for the page's person. A page admitted read-only is to
 *  write under no id, and its admission is to store nothing, so an id it is sent that Dispatch
 *  stores for no one, presented or drawn as a fresh one is, stays so until a writable admission of
 *  the page, which is to keep it where Dispatch stores it for no other person by then. The page
 *  must write and announce its presence under no other id. Generated into Go as
 *  `contracts.DocumentClientIdMessagePrefix`. */
export const DOCUMENT_CLIENT_ID_MESSAGE_PREFIX = "dispatch.client_id:";

/**
 * The close code the document websocket (`/ws/doc/{room}`) is to refuse with when the memory
 * budget over the documents it holds open is full and no room can be closed: a browser asking for
 * one more document is to be closed with it before any room is made, and an update that would
 * grow a document already open is to be closed with it too, while an update that shrinks one must
 * still apply. No server sends this code yet. A browser asking for a document is to be closed with
 * it as well where its person holds the 64 client ids no edit has landed under that one document
 * allows a person, and each is held by a socket still open, and so is an update under an id from
 * 2^32 up that Dispatch would store for that person then. It is also to be the close of an update
 * the server cannot judge for now: one whose client ids it could not read from its table or write
 * to it, and one that would leave the rendering past its bound where a server write has committed
 * since the room's last rendering, so what the update started from is not known yet - with every
 * browser whose parked edit lands in a drain refused that way. And it is to be the close of a
 * browser whose first sync the server's copy memory had no room to answer within its wait bound.
 * It is in the 4500-4599 band collaborative servers publish as transient, so the dashboard is to
 * keep the edit it could not send and reconnect on its own backoff, the live socket's
 * (`reconnectDelayMs`), which spreads a crowd of tabs and caps at 30 s, to retry it.
 * Generated into Go as `contracts.DocumentBusyCloseCode`.
 */
export const DOCUMENT_BUSY_CLOSE_CODE = 4503;

/** The reason the document websocket is to close with `DOCUMENT_BUSY_CLOSE_CODE`. Generated into
 *  Go as `contracts.DocumentBusyCloseReason`. */
export const DOCUMENT_BUSY_CLOSE_REASON = "DOC_BUSY";

/** The youngest age at which Dispatch ends a live socket: 30 minutes. */
export const LIVE_SOCKET_MIN_AGE_MS = 1_800_000;
/** The age before which Dispatch ends every live socket: 60 minutes. */
export const LIVE_SOCKET_MAX_AGE_MS = 3_600_000;
/** The most subscriptions one live socket holds at once; a subscribe past it is refused with a
 *  `TOO_MANY_SUBSCRIPTIONS` error frame. */
export const LIVE_SOCKET_MAX_SUBSCRIPTIONS = 64;
/** The close code Dispatch ends a live socket with at once when the socket's page is of a retired
 *  build (`LIVE_SOCKET_WEB_BUILD_PARAM`): the live server processes serve one other dashboard build,
 *  which first started more than an hour ago, and no process of any other build has served within
 *  the hour, so the hour counts from when the fleet last served two builds, however a rollout,
 *  rollback or undone rollout ended. Dispatch accepts the upgrade first, so the page reads the
 *  code; the page stops reconnecting and offers Reload, or reloads at once while it is hidden and
 *  holds nothing the reader could lose. Generated into Go as
 *  `contracts.LiveSocketBuildRetiredClose`. */
export const LIVE_SOCKET_BUILD_RETIRED_CLOSE = 4002;
/** The path of a dashboard build's entry chunk, the one script its `index.html` loads under
 *  `/assets/index-*`: what `dashboard_builds.entry` records, what `GET /api/v1/dashboard/builds`
 *  names a build by, and the value a page names its build by. Generated into Go as
 *  `contracts.DashboardEntryChunkPattern`. */
export const DASHBOARD_ENTRY_CHUNK_PATTERN = /^\/assets\/index-[^/]+\.js$/;
/** The request header a dashboard page puts on every request it makes: its build, the entry chunk
 *  its page names (`DASHBOARD_ENTRY_CHUNK_PATTERN`), or Vite's build id where the page names none.
 *  Dispatch writes it on the request's log line as `web_build` and grants nothing by it. Generated
 *  into Go as `contracts.DispatchWebBuildHeader`. */
export const DISPATCH_WEB_BUILD_HEADER = "Dispatch-Web-Build";
/** The query parameter a page's `GET /ws/live` names its build in, the value
 *  `DISPATCH_WEB_BUILD_HEADER` carries, since a browser sets no header on a websocket. Generated
 *  into Go as `contracts.LiveSocketWebBuildParam`. */
export const LIVE_SOCKET_WEB_BUILD_PARAM = "web_build";

/** The request header that marks a direct session message from the live view. */
export const DISPATCH_MESSAGE_SOURCE_HEADER = "Dispatch-Message-Source";

/** The exact value of `DISPATCH_MESSAGE_SOURCE_HEADER` that Dispatch recognizes. */
export const DISPATCH_LIVE_VIEW_MESSAGE_SOURCE = "live-view";

/** The multipart field that marks a file picker upload to a v1 session conversation. */
export const DISPATCH_UPLOAD_SOURCE_FIELD = "upload_source";

/** The exact value of `DISPATCH_UPLOAD_SOURCE_FIELD` that Dispatch recognizes. */
export const DISPATCH_FILE_PICKER_UPLOAD_SOURCE = "file-picker";

/**
 * The subject Dispatch announces its server fleet's build on, directly on the bus rather than
 * through the outbox (it is no issue's, document's or project's event), as an Envoy envelope with
 * `source` `dispatch` whose payload is `DispatchServerStartedPayload`. One envelope each time the
 * commit every live Dispatch server process serves changes: a rolling update is announced once its
 * last process of the build before has gone, a restart on the announced build is not announced, and
 * a rollback to an earlier build is announced again. Its event id, source event id and dedupe key
 * are `dispatch-server-started-<commit>-<seq>`, `seq` being the announcement's own number. Mirrored
 * by `startup.Subject` in `packages/envoy/internal/dispatch/startup`. The Legion daemon's intake
 * matches no subject to it: an envelope on it is no fact.
 */
export const DISPATCH_SERVER_STARTED_SUBJECT = "notifications.dispatch.server.started";
