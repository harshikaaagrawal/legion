import type { InboxRow, MyReplyRow, WhoamiResponse } from "@legion/contracts";
import {
  awaitsDecision,
  inboxThreadRow,
  serviceSubjectLabel,
  signInScopes,
} from "@legion/contracts";
import { actorText, deletedMark, editedMark } from "../actor-text";
import { textHead } from "../ask-answer";
import { type CredentialPendingRow, DispatchServiceError } from "../dispatch-http";
import { dispatchChildRef, dispatchDocumentRef, dispatchIssueRef } from "../dispatch-owner";
import { messageFor } from "../errors";
import {
  isNoAnswersRoute,
  renderSessionAnswersList,
  sessionAnswersWereLeftOut,
} from "../session-answers";
import { LEFT_OUT, leftOutAt, leftOutWords, type ReadTime, readTime } from "./as-of";
import type { DispatchToolResult, ReadingContext, SessionContext } from "./context";
import { dispatchAnswered, refusalWithCode } from "./failures";
import { priorityText } from "./render-issue";

/**
 * `dispatch answers`: the answers this session's asks have been given since it last read them;
 * at a cut, those of the 72 hours before it. It names no owner, so it runs on the session's
 * context alone.
 */
export async function answersCommand(
  context: ReadingContext<SessionContext>
): Promise<DispatchToolResult> {
  const { configUrl, hostSession: sessionId, newClient: dispatchClient, reading } = context;
  if (!sessionId) throw new Error("host session id is required for dispatch answers");
  const cut = reading.cut;
  const response = await dispatchClient()
    .sessionAnswers(sessionId, { commandOutcomes: true }, cut)
    .catch((error: unknown) => {
      if (isNoAnswersRoute(error)) {
        throw new Error(
          `This Dispatch (${configUrl}) has no answers route yet: its build is older than the answers route.`
        );
      }
      throw error;
    });
  if (cut !== undefined && sessionAnswersWereLeftOut(response, cut)) {
    return {
      text: `People's answers for this session were ${leftOutWords(cut.asOf)}.`,
      details: { session: sessionId, since: response.since },
    };
  }
  // At a cut the window is the 72 hours before it, as the server reads it (decision 12 of
  // dispatch://INFRA-4620): nothing the list prints counts from this machine's clock.
  return {
    text: renderSessionAnswersList(response.items ?? [], readTime(cut)),
    details: { session: sessionId, since: response.since, total: response.total },
  };
}

/** The person a credential acts for, as `GET /api/v1/whoami` names them: the owner of a personal
 *  or broker-issued token, and a signed-in person's own login in the canonical lowercase every
 *  stored login and assignee carries. `null` for a credential that acts for nobody, which the
 *  shared token and a service-account token are. */
function whoamiPerson(identity: WhoamiResponse): string | null {
  return identity.kind === "agent" ? identity.owner : identity.login.toLowerCase();
}

/**
 * `dispatch whoami`: the identity Dispatch records this session's writes as. It names no owner,
 * so it runs on the session's context alone. A read-only credential, which Dispatch names by
 * `read` among its scopes, is told it may only read, with its cut where it has one, in place of
 * the sentences about the issues it would create.
 *
 * It names the OAuth scopes the credential holds, with a word for none, as a Dispatch sign-in's
 * person chose them, and carries them in its details; a Dispatch older than the field names none,
 * and then neither does it.
 */
export async function whoamiCommand(context: SessionContext): Promise<DispatchToolResult> {
  const { hostSession: sessionId, newClient: dispatchClient } = context;
  if (!sessionId) throw new Error("host session id is required for dispatch whoami");
  const client = dispatchClient();
  const identity = await client.whoami();
  const owner = whoamiPerson(identity);
  // A Dispatch that predates verified service tokens omits the field entirely.
  const service = identity.kind === "agent" ? (identity.service ?? null) : null;
  // So does one that predates broker-issued tokens, which are the only credential that proves
  // a session of its own: read either omission as that older build, not as "no session".
  const proved = identity.kind === "agent" ? (identity.session ?? null) : null;
  const project = identity.kind === "agent" ? (identity.project ?? null) : null;
  // A broker-issued token's project scope; every other credential carries none, and a Dispatch
  // older than the field leaves it out.
  const projectScope = identity.kind === "agent" ? (identity.project_scope ?? null) : null;
  // A Dispatch that predates read-only tokens names no `read` and no cut, and has no read-only
  // credential to name.
  const readOnly = identity.scopes?.includes("read") === true;
  const cut = identity.kind === "agent" ? (identity.cut ?? null) : null;
  const scopes = identity.scopes ?? null;
  // The session Dispatch records the writes as: the one the credential proved, else this host's.
  const session = proved ?? sessionId;
  const unowned =
    "no owner, so an issue you create without an assignee takes its parent's assignee when the parent is in the same project, else the project's default assignee, which every project names, so the issue always has one.";
  // Whether Dispatch refuses every write this credential makes until a person signs in on its
  // machine (SIGN_IN_REQUIRED). Dispatch answers it as sign_in_required, from the same decision
  // its write check makes, so a job's token and an exchange entry's token that names its account
  // and no person, whose writes Dispatch records under their service, are not told they may not
  // write. whoami is where a person asks what their credential may do, so for a caller that is
  // refused it says so rather than describing the issue creation the server would refuse, and
  // names the command that gets them a write. A Dispatch that predates the field omits it, and
  // then the rule that Dispatch kept is read from the shape: a broker token is the one credential
  // that proves a session of its own, so a caller that names a service and proves a session is
  // the machine nobody signed in on, which that Dispatch refuses every write. A verified
  // service-account token names a service and proves no session; it writes as before, and keeps
  // the sentence it had. A read-only credential is told that it reads only before this is read:
  // Dispatch answers it false, and no sign-in would let it write.
  const brokerService = owner === null && service !== null && proved !== null;
  const answered = identity.kind === "agent" ? identity.sign_in_required : undefined;
  const signInNeeded = answered ?? brokerService;
  const writesAsService = brokerService && !signInNeeded;
  // Who the session is, as each sentence names it: the person it acts for, else the service it
  // runs as. The text names the identity the way every other surface does; details keeps the
  // subject whole, because that is the persisted value.
  const who =
    owner !== null
      ? `acts for ${owner}`
      : service !== null
        ? `runs as service ${serviceSubjectLabel(service)}`
        : "runs";
  // The session the credential proved, where it is not this host's.
  const named =
    proved !== null && proved !== sessionId
      ? ` Your credential names session ${proved}, which is not this host session (${sessionId})`
      : "";
  let acting: string;
  let elsewhere =
    named === "" ? "" : `${named}: Dispatch records every write you make as ${proved}.`;
  if (readOnly) {
    // Dispatch refuses every write of a read-only credential with READ_ONLY_TOKEN, before any
    // other check, so neither the issues it would create nor a sign-in it would need are its
    // sentence, and it records no write as any session.
    acting = `Session ${session} ${who} with a read-only credential: it may read, and Dispatch refuses every write it makes.${cut === null ? "" : ` Its cut is ${cut}, the past time it reads Dispatch at.`}`;
    elsewhere = named === "" ? "" : `${named}.`;
  } else if (owner !== null) {
    acting = `Session ${session} ${who}: issues you create without an assignee are assigned to ${owner}.`;
  } else if (signInNeeded) {
    acting = `Session ${session} ${who} and no person, so it may read but Dispatch refuses every write it makes: run \`agent-secrets login\` on this machine to write as yourself.`;
  } else if (writesAsService) {
    acting = `Session ${session} ${who} and no person, and writes as that service with ${unowned}`;
  } else if (service !== null) {
    acting = `Session ${session} ${who}: ${unowned}`;
  } else {
    acting = `Session ${session} runs under the shared token: ${unowned}`;
  }
  // A token that names a project also writes other projects' objects, as a credential that
  // names none does, except in a private project it does not name. So the line names the
  // project and claims no limit on what the token writes. A job's public token and an exchange
  // entry's token naming its account name no one project, and Dispatch holds them to none: a
  // job entry's list of private projects limits none of its writes at this release. A read-only
  // credential's line names none, as it names no write.
  const projectSentence = readOnly
    ? ""
    : project !== null
      ? ` Its token names project ${project}.`
      : writesAsService
        ? " It names no one project, so it may write wherever a token that names no project may."
        : "";
  const holds =
    scopes === null
      ? ""
      : scopes.length === 0
        ? " Its credential holds no scope."
        : ` Its credential holds the ${scopes.length === 1 ? "scope" : "scopes"} ${scopes.join(", ")}.`;
  return {
    text: acting + elsewhere + projectSentence + holds,
    details: { session, owner, service, project, project_scope: projectScope, scopes },
  };
}

/**
 * `dispatch limits`: the bounds the server holds every write to, read from the server itself
 * (`GET /api/v1/limits`) rather than from a constant this client carries, so a client older or
 * newer than its Dispatch prints the numbers that Dispatch actually enforces. It names no owner,
 * so it runs on the session's context alone.
 */
export async function limitsCommand(context: SessionContext): Promise<DispatchToolResult> {
  const limits = await context.newClient().limits();
  const count = (value: number) => value.toLocaleString("en-US");
  return {
    text: [
      `One block of a body - a paragraph, list, quote, table or code block: ${count(limits.block_units)} characters (UTF-16 units).`,
      `Blocks in one body: ${count(limits.item_blocks)}.`,
      `An ask's question and its options together: ${count(limits.ask_units)} characters (UTF-16 units).`,
      `Options on one ask: ${count(limits.ask_options)}.`,
      `The body an event carries whole: ${count(limits.event_body_units)} characters (UTF-16 units); a longer body reaches a reader cut, and the item itself holds the rest.`,
      `One request: ${count(limits.request_bytes)} bytes.`,
      `One markdown document: ${count(limits.document_bytes)} bytes.`,
      `One handoff body: ${count(limits.handoff_bytes)} bytes.`,
      "Dispatch holds every write to these bounds and refuses a longer text, naming the block or the field that passed one.",
    ].join("\n"),
    details: { ...limits },
  };
}

/** How much of an ask's question the Inbox summary's line carries. The event summaries' head
 *  (`textHead`) is longer: a question is one line among four counted bands here, and the whole of
 *  it is one `dispatch read` away. */
const INBOX_QUESTION_HEAD = 80;

/**
 * Whether the person has deferred this row and its moment is still ahead: the Inbox page's own
 * `isSnoozed` (`packages/dispatch/web/src/features/inbox/snooze.ts`), re-read here and held to
 * the page by Dispatch's browser test (`packages/dispatch/e2e/inbox-cli.e2e.ts`), which compares
 * this command's bands with the page's. The window is absolute, so nothing an agent does to the
 * ask shortens it; a row Dispatch lists with no snooze at all is not deferred, and neither is one
 * whose moment has passed.
 */
function inboxSnoozed(row: InboxRow, now: number): boolean {
  if (row.snoozed_until === null) return false;
  const at = Date.parse(row.snoozed_until);
  return !Number.isNaN(at) && at > now;
}

/**
 * Which band a row sits in: the page's `sectionOf` (`.../features/inbox/sections.ts`). A snooze
 * the person set wins over everything, because deferring an ask is them saying it does not need
 * them now; every other row sits under whose turn it is. A row the Inbox lists without a turn
 * belongs to no band, as on the page, and so is listed under no heading. At a cut (`asOf`) no
 * snooze is known, so every row sits under whose turn it is.
 */
function inboxSection(row: InboxRow, time: ReadTime): "agent" | "human" | "later" | undefined {
  if ("now" in time && inboxSnoozed(row, time.now)) return "later";
  const waiting = row.waiting_on;
  return waiting === "agent" || waiting === "human" ? waiting : undefined;
}

/** Where an inbox row's ask lives: the issue key or the document slug its line is named by, and
 *  the ask's own `dispatch://` address under that owner. Every row the Inbox lists has one owner
 *  or the other; a row with neither, which no read makes, is named by the ask's id alone. */
function inboxAskOwner(row: InboxRow): { readonly label: string; readonly ref: string } {
  const key = row.issue?.key ?? row.issue_key;
  if (key !== null) {
    return { label: key, ref: dispatchChildRef(dispatchIssueRef(key), "ask", row.id) };
  }
  const document = row.document;
  if (document !== undefined) {
    return {
      label: document.slug,
      ref: dispatchChildRef(dispatchDocumentRef(document.project, document.slug), "ask", row.id),
    };
  }
  return { label: row.id, ref: row.id };
}

/** One ask of the Inbox: its owner, the priority its issue works at with the issue it takes it
 *  from where that is another (`priorityText`), or `P-` for none, its kind, the head of its
 *  question and its `dispatch://` address. */
function inboxAskLine(row: InboxRow, asOf: string | undefined): string {
  const { label, ref } = inboxAskOwner(row);
  const priority = priorityText(row) ?? "P-";
  // A read at a cut leaves out an ask's question where a restore changed its wording with no event.
  const question: string | undefined = row.question;
  const text =
    question === undefined ? leftOutWords(asOf) : textHead(question, INBOX_QUESTION_HEAD);
  return `- ${label} · ${priority} · ${row.kind} · ${text} · ${ref}`;
}

/** What an unread thread's line is named by: the issue key of a thread on an issue, the slug of
 *  one on a project document, and the session's name for an Agent row, which sits on neither.
 *  A Reply row with no owner at all is named by its thread id, the one name every row carries. */
function inboxThreadLabel(row: MyReplyRow): string {
  const thread = inboxThreadRow(row);
  if (thread.kind === "agent") return thread.session.name;
  return thread.issue?.key ?? thread.document?.slug ?? thread.thread_id;
}

/** How long ago the newest reply in a thread was written, in one short field: the largest whole
 *  unit that fits, since a list line wants an age rather than a timestamp. Anything under a
 *  minute reads `<1m`. */
function inboxReplyAge(at: string, now: number): string {
  const minutes = Math.floor(Math.max(0, now - Date.parse(at)) / 60_000);
  if (minutes < 1) return "<1m";
  if (minutes < 60) return `${minutes}m`;
  const hours = Math.floor(minutes / 60);
  if (hours < 24) return `${hours}h`;
  return `${Math.floor(hours / 24)}d`;
}

/** One unread thread: who owns it, what kind of thread it is, the head of its subject, who wrote
 *  the newest reply and how long ago, and where to read it. A thread whose root its author
 *  deleted has no subject left, and the deleted line every read prints for one (`deletedMark`)
 *  stands in its place. A thread whose root its author edited carries the mark every line prints
 *  for one (`editedMark`) after its subject, which is the head of the root's words as they stand. */
function inboxThreadLine(row: MyReplyRow, now: number): string {
  return [
    `- ${inboxThreadLabel(row)}`,
    row.kind,
    ...(row.deleted_at == null
      ? [
          textHead(row.subject, INBOX_QUESTION_HEAD),
          ...(row.edited_at == null ? [] : [editedMark(row.edited_at)]),
        ]
      : [deletedMark(row.deleted_at, row.deleted_by)]),
    actorText(row.reply.author),
    inboxReplyAge(row.reply.created_at, now),
    row.ref,
  ].join(" · ");
}

/** One credential request: what it asks for, when, whether its deadline passed before anybody
 *  decided it, the sessions it names and the page where it is decided. An expired row, which no
 *  longer `awaitsDecision` (the rule the Inbox page reads too), is marked `expired` and its
 *  deadline as the broker wrote it, the same mark the Inbox page gives it, or `expired` alone
 *  from a broker that names no deadline; a pending row carries no mark, and so does a row with no
 *  `state`, which comes from a broker older than the mark. An expired row names no page either:
 *  the broker refuses every decision of it, so, as the Inbox page links that row nowhere, the
 *  line prints no `approve_url` the broker still sends. A row that names no session leaves that
 *  field out rather than printing two dashes, and a machine login, which is decided with
 *  `dispatch` rather than on a broker page, carries no url to print.
 *
 *  A row whose `dispatch_scopes` is a list is a Dispatch sign-in (`signInScopes`, the rule the
 *  Inbox page reads too): its line names it as one, the scopes it asks for after what it names
 *  ("no scope" for none), and, in place of the session a sign-in never names, the reason its
 *  request gave, or that it gives none. Anybody who reaches the broker's device route writes
 *  that reason, and the named person's agents read this line, so it is marked as the requester's
 *  own words, unchecked, and quoted as JSON, which keeps a reason holding a line break or a
 *  control character on its one line. A row with no `dispatch_scopes`, a machine login's, a
 *  secret request's or one from a broker older than sign-ins, prints as it did before them. */
function credentialRequestLine(request: CredentialPendingRow): string {
  const session = request.session ?? null;
  const pending = awaitsDecision(request);
  const asked = signInScopes(request);
  const reason = request.reason ?? "";
  return [
    asked === null ? `- ${request.kind}` : "- Dispatch sign-in",
    (request.identifiers ?? []).join(", "),
    ...(asked === null ? [] : [`asks for ${asked.join(", ") || "no scope"}`]),
    request.requested_at,
    ...(pending
      ? []
      : [request.expires_at === undefined ? "expired" : `expired ${request.expires_at}`]),
    ...(asked !== null
      ? [
          reason === ""
            ? "gives no reason"
            : `requester's words (unchecked): ${JSON.stringify(reason)}`,
        ]
      : session === null
        ? []
        : [`session request=${session.request ?? "-"}, enrollment=${session.enrollment ?? "-"}`]),
    ...(!pending || request.approve_url === undefined ? [] : [request.approve_url]),
  ].join(" · ");
}

/** Why one of the Inbox's two side reads failed, as its warning line names it: the code and
 *  message Dispatch refused with, or whatever else went wrong. */
function inboxReadRefusal(error: unknown): string {
  return error instanceof DispatchServiceError
    ? `${error.code} ${error.message}`
    : messageFor(error);
}

/** What a side read settles into: the answer it gave, or the failure it ended in. */
type SettledSideRead<T> = { answer: T } | { error: unknown };

/** A read of the Inbox the command can do without, settled into its answer or its failure: the
 *  two reads it cannot do without throw first, and a rejection caught only after that would be
 *  an unhandled one. */
function settleSideRead<T>(read: Promise<T>): Promise<SettledSideRead<T>> {
  return read.then(
    (answer) => ({ answer }),
    (error: unknown) => ({ error })
  );
}

/** The answer of one such read, or nothing and a warning naming the band the caller loses: the
 *  asks are the greater part of the Inbox, so one failed read does not cost the caller the rest
 *  of it. A refusal for want of a scope is the exception: the credential itself is wrong, and
 *  reporting that as a missing section would hide it. */
function sideRead<T>(settled: SettledSideRead<T>, what: string, warnings: string[]): T | undefined {
  if (!("error" in settled)) return settled.answer;
  const error = settled.error;
  if (dispatchAnswered(error, 403) && error.code === "OAUTH_SCOPE_REQUIRED") {
    throw refusalWithCode(error);
  }
  warnings.push(`dispatch: warning: ${what} could not be read: ${inboxReadRefusal(error)}`);
  return undefined;
}

/**
 * What the person's Inbox page shows, as the `dispatch inbox` command prints it: each heading
 * with its count, then the rows under it, in the order the page bands them. The rows within a
 * band are the server's order and nothing re-sorts them.
 *
 * `Needs you` is the page's `needsYou` (`.../features/inbox/BlockedOnYou.tsx`): the asks waiting
 * on a person that the viewer has not deferred and that wait on them (`waitingOnYou`),
 * plus every credential request still waiting on a decision, which is the viewer's by
 * construction because the list is read as `?approver=me`. Its asks are the band's own rows and
 * nothing narrower, since `?assignee=me` keeps only the asks that wait on the caller, as the
 * page's default view does. The count is the page's rule: those rows plus the pending credential
 * requests, which are listed under `Credential requests` and not under this heading, so the
 * count is higher than the rows under it by that number. An expired credential request
 * waits on nobody (`awaitsDecision`), so it is not counted here, as the page does not count it,
 * though `Credential requests` lists and counts it until somebody dismisses it.
 *
 * `Unread threads` is the page's thread list (`GET /api/v1/me/replies?kind=reply,agent`): the
 * threads the person is reading that somebody else has written in since, and the messages they
 * sent an agent session that it answered, newest reply first.
 *
 * `Credential requests` is the broker's list as Dispatch relays it, in its order: the pending
 * requests first, then the expired ones nobody has dismissed.
 *
 * Every band and age counts from `time`: the present, or the cut (`asOf`) the Inbox was read at.
 * At a cut no event records a snooze, so `Later` is left out and each row it would hold sits
 * under whose turn it is.
 */
function formatInboxSummary(
  rows: readonly InboxRow[],
  threads: readonly MyReplyRow[] | undefined,
  requests: readonly CredentialPendingRow[] | undefined,
  time: ReadTime
): string {
  const sections = { agent: [] as InboxRow[], human: [] as InboxRow[], later: [] as InboxRow[] };
  for (const row of rows) {
    const section = inboxSection(row, time);
    if (section !== undefined) sections[section].push(row);
  }
  const asOf = "asOf" in time ? time.asOf : undefined;
  return [
    `Needs you ${sections.human.length + (requests ?? []).filter(awaitsDecision).length}`,
    ...sections.human.map((row) => inboxAskLine(row, asOf)),
    "",
    `Waiting on agents ${sections.agent.length}`,
    ...sections.agent.map((row) => inboxAskLine(row, asOf)),
    "",
    ...("asOf" in time
      ? [`Later ${leftOutAt(time.asOf)}`]
      : [
          `Later ${sections.later.length}`,
          ...sections.later.map((row) => inboxAskLine(row, asOf)),
        ]),
    // A band read at a cut from a route that holds no history is left out whole, and the
    // `Left out at` line names it: only a read of the present lists the threads, whose ages
    // count from its clock.
    ...(threads === undefined || !("now" in time)
      ? []
      : [
          "",
          `Unread threads ${threads.length}`,
          ...threads.map((row) => inboxThreadLine(row, time.now)),
        ]),
    ...(requests === undefined
      ? []
      : ["", `Credential requests ${requests.length}`, ...requests.map(credentialRequestLine)]),
  ].join("\n");
}

/**
 * `dispatch inbox`: what the person's Inbox page shows; at a cut, the asks open then, with no
 * unread threads and no credential requests, which hold no history. It names no owner, so it
 * runs on the session's context alone.
 */
export async function inboxCommand(
  context: ReadingContext<SessionContext>
): Promise<DispatchToolResult> {
  const {
    reading: { identity, cut },
  } = context;
  const client = context.newClient();
  // The three reads at once: they depend on nothing of each other, and the credential list is
  // the slow one, since Dispatch relays it to the secrets broker. Whoami was read before them
  // (`readAtCut`). At a cut the two side reads are left out: their routes hold no history.
  const pending = cut === undefined ? settleSideRead(client.credentialPending()) : undefined;
  const unread = cut === undefined ? settleSideRead(client.myReplies()) : undefined;
  if (cut !== undefined) {
    cut.leave(LEFT_OUT.unreadThreads);
    cut.leave(LEFT_OUT.credentialRequests);
    cut.leave(LEFT_OUT.snoozes);
  }
  let rows: InboxRow[];
  try {
    rows = await client.inbox("me", cut);
  } catch (error) {
    // The inbox route needs `person`, and a credential without it is refused 403
    // OAUTH_SCOPE_REQUIRED, whose message names the scope: the code is what the caller acts
    // on, so it reaches the text.
    throw refusalWithCode(error);
  }
  const viewer = whoamiPerson(identity);
  const warnings: string[] = [];
  // A Dispatch with no secrets broker answers null, which is an ordinary deployment: it has
  // no credential requests, so it lists and counts none.
  const requests: readonly CredentialPendingRow[] | undefined =
    pending === undefined
      ? undefined
      : (sideRead(await pending, "credential requests", warnings)?.pending ?? []);
  const threads: readonly MyReplyRow[] | undefined =
    unread === undefined
      ? undefined
      : (sideRead(await unread, "unread threads", warnings)?.rows ?? []);
  return {
    text: formatInboxSummary(rows, threads, requests, readTime(cut)),
    details: {
      viewer,
      asks: rows.length,
      ...(threads === undefined ? {} : { unread_threads: threads.length }),
      ...(requests === undefined ? {} : { credential_requests: requests.length }),
    },
    ...(warnings.length === 0 ? {} : { warnings }),
  };
}
