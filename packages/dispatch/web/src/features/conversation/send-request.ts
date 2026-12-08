import {
  type AgentMessageSource,
  type ArtifactOwner,
  api,
  type WriteBounds,
} from "../../api/client";
import type {
  AnchorInput,
  AskOption,
  AskUrgency,
  CreateAgentMessageInput,
  CreateCommentInput,
  DeliveryCapability,
  EditCommentInput,
} from "../../api/types";
import { newSendKey } from "../../lib/send-key";
import { draftParties } from "../refs/party-references";
import { ownWords } from "../threads/quote-reply";
import {
  keyExpired,
  retriesUnderItsKey,
  SendExpiredError,
  SendStoppedError,
  stoppedWriteNote,
} from "../writes/keyed-write";
import { KEY_HOURS } from "../writes/write-words";
import type { SeededMention } from "./composer-draft";
import type { ComposerAnchor, ComposerKind, ComposerOwner, ReplyTarget } from "./composer-model";
import type { ComposerWords } from "./composer-words";
import { ADDRESS_WORDS, DELIVERY_COMMANDS, MOVED_SEND_WORDS } from "./send-words";

/** A send's own copy of the draft, taken when it starts: what the request is built from, and
 *  what a refusal hands back. Who it addresses is in its text, written there as a reference
 *  (R4), so there is nothing beside the words to keep in step with them. */
export interface SentDraft {
  readonly body: string;
  readonly replacement: string;
}

/** The block ids an edit's save carries (`PATCH /api/v1/comments/{id}`): the revision the blocks
 *  route answered, and each carried id with where its block starts in the body sent. */
export type CarriedBlockIds = Required<Pick<EditCommentInput, "base_revision" | "blocks">>;

/** Saves an edit of comment `id`: its new body, the block ids the editor carried through the
 *  edit, or undefined to carry none, and the write's own bounds (its key among them). */
export type SaveCommentEdit = (
  id: string,
  body: string,
  carried: CarriedBlockIds | undefined,
  bounds: WriteBounds
) => Promise<unknown>;

/** The save of an edit whose host gave the composer none, and the one a send restored after a
 *  reload saves through (`held-sends.ts`): the comment's new body with the ids it carries. */
export const saveCommentEdit: SaveCommentEdit = (id, body, carried, bounds) =>
  api.editComment(id, { body, ...carried }, bounds);

/**
 * A statement of the issue's spec (one of its `requirement` blocks) that a comment is on, as the
 * issue page's box writes it: the document (its id or slug) and the statement's whole words, with
 * no occurrence and no mark, and the statement's row on the page. The server finds those words in
 * the document and anchors the comment to the lowest block that holds them, which for a statement
 * of one paragraph is that paragraph, and refuses words the document holds twice. No composer
 * holds it as its own anchor (`ComposerAnchor`): the host names it, and the send carries it beside
 * the composer's anchor (`SentRequest.statement`).
 */
export interface StatementAnchor {
  readonly artifact: string;
  readonly quote: string;
  /** The statement's row in the issue page's outline, its node id `<slug>#b-<block id>`: the row
   *  the comment lands under once it is sent (`Landing.under`). A held send keeps it with the
   *  rest, so a box that mounts again over the send - after a reload, or after the reader left
   *  the issue - lands there too. It is the page's own: the anchor the server is sent names the
   *  document and the words alone (`attempt`). */
  readonly row: string;
}

/** Whether two sends or drafts are on the same statement - the same document and the same words,
 *  which are what the server places a comment by - or both on none. */
export function sameStatement(
  a: StatementAnchor | undefined,
  b: StatementAnchor | undefined
): boolean {
  return a?.artifact === b?.artifact && a?.quote === b?.quote;
}

/**
 * A send, whole, as it stood when Send started it: where it goes (the owner, the reply it answers,
 * its kind and anchor), what it carries (the draft and an ask's fields), and, for an edit, which
 * comment it saves and how. TanStack gives a pending mutation each new render's options and calls
 * `mutationFn` only once `onMutate` has resolved, so a request read from the latest render follows
 * whatever changed in Send's own task - a host's Reply or issue pick, a kind switch, a newer
 * anchor. Built from this value alone, the request is the one the reader sent, in every host,
 * whether or not the host holds its own controls while the send is out.
 */
export interface SentRequest {
  readonly anchor: ComposerAnchor | undefined;
  readonly ask: {
    readonly multiple: boolean;
    readonly options: readonly AskOption[];
    readonly urgency: AskUrgency;
  };
  readonly draft: SentDraft;
  readonly edit:
    | {
        /** The comment's body the edit was written over, as the editor last saw it at the press:
         *  a refused edit is put back in its editor only while the comment still holds this body,
         *  or reads as the edit would save it (`useKeptDrafts`'s `changedUnder`). Undefined in a
         *  send kept by a build that kept none, which is offered beside the comment as one
         *  written over another body is. */
        readonly base?: string;
        /** The block ids the save carries, worked out at the press from the blocks the editor
         *  followed through the edit (`carriedIdsOf`), and kept with the send across a reload, so
         *  every attempt under the send's key sends the same body. Undefined when the blocks
         *  route did not answer them (it failed, or the comment is not indexed yet): the save then
         *  carries no ids, and the server matches blocks by their text. */
        readonly carried: CarriedBlockIds | undefined;
        readonly id: string;
        readonly save: SaveCommentEdit;
      }
    | undefined;
  readonly kind: ComposerKind;
  readonly owner: ComposerOwner;
  /** The original press's source, used when a Retry or a reload builds a request from this detail. */
  readonly messageSource?: AgentMessageSource;
  /** The mode a message with no delivery command goes in when it answers no thread
   *  (`plainDelivery`, from the addressed sessions' capabilities as Send found them). */
  readonly plainDelivery: DeliveryCapability;
  /** A mode the reader picked outright. A direct message or a comment goes as written in that
   *  mode, with no `/btw` or `/aside` at its start read as a command. */
  readonly pickedDelivery?: DeliveryCapability;
  readonly replyTo: ReplyTarget | null;
  /** The mentions the issue page's box wrote in front of the draft for the reply it answers and
   *  that still open it as the reader left it (`openingSeeds`), each the party and the link
   *  written for it (`partyMention`); absent where none do, and from every other send. What the
   *  reader writes over a refusal keeps them as the box then holds them (`HeldSends.keep`), and
   *  the reader's own move off the reply carries the send with none (`HeldSends.carry`). A box
   *  that mounts again over the held send - after a reload, or after the reader left the issue -
   *  takes these back out when the reply ends or moves, as the box that wrote them would, and
   *  never a link the reader wrote. They are the page's own: no request carries them
   *  (`attempt`). */
  readonly seeds?: readonly SeededMention[];
  /** The key that names this send to Dispatch (`Idempotency-Key`), so that every attempt of it,
   *  and a reload's, is that one write there. Minted when Send builds the request, and kept by a
   *  Retry of a send that ended without Dispatch's verdict (`requestFor`). */
  readonly sendKey: string;
  /** The statement a comment with no reply is on, where the issue page's box aims at one
   *  (`StatementAnchor`); absent from every other send. A send that carries one carries no
   *  `anchor` of its own. */
  readonly statement?: StatementAnchor;
}

/** The mentions the issue page's box wrote for the reply `request` answers (`SentRequest.seeds`),
 *  which a box over that held send takes out when the reply ends or moves; none where it holds no
 *  send. One the box let go of answers no reply and holds none, its mentions taken out of the
 *  draft as it went (`HeldSends.carry`). */
export function heldSeeds(request: SentRequest | undefined): readonly SeededMention[] {
  return request?.seeds ?? [];
}

function parseDelivery(body: string): { body: string; delivery: DeliveryCapability } {
  for (const mode of ["btw", "aside"] as const) {
    const command = `${DELIVERY_COMMANDS[mode]} `;
    if (body.startsWith(command)) return { body: body.slice(command.length), delivery: mode };
  }
  return { body, delivery: "steer" };
}

export interface DeliveryPlan {
  readonly body: string;
  readonly delivery: DeliveryCapability | undefined;
}

export function deliveryPlan(
  body: string,
  inherited: DeliveryCapability | undefined
): DeliveryPlan {
  const parsed = parseDelivery(body);
  const hasCommand = parsed.body !== body;
  return {
    body: inherited === undefined || !hasCommand ? body : parsed.body,
    delivery: inherited === undefined ? undefined : hasCommand ? parsed.delivery : inherited,
  };
}

/** Why a parsed delivery command without a message cannot be sent. A quote (`> ` lines, Quote
 *  reply's) is the words the message answers, not a message (`ownWords`). */
export function commandWithoutTextRefusal(
  { body, delivery }: DeliveryPlan,
  { after, before }: ComposerWords["refusals"]["afterCommand"]
): string | undefined {
  return delivery !== undefined && delivery !== "steer" && ownWords(body).trim() === ""
    ? `${before}${DELIVERY_COMMANDS[delivery]}${after}`
    : undefined;
}

/** The message a send to a session puts on the wire: its body with any delivery command stripped,
 *  the mode it names or the reply's thread or the session takes, and the reply it answers - or, in
 *  a mode the reader picked outright, the body as written in that mode. */
function agentMessage({
  draft,
  pickedDelivery,
  plainDelivery,
  replyTo,
}: Pick<
  SentRequest,
  "draft" | "pickedDelivery" | "plainDelivery" | "replyTo"
>): CreateAgentMessageInput {
  const reply = replyTo === null ? {} : { in_reply_to: replyTo.id };
  if (pickedDelivery !== undefined) return { body: draft.body, delivery: pickedDelivery, ...reply };
  const inheritedDelivery = replyTo?.thread?.delivery ?? plainDelivery;
  const plan = deliveryPlan(draft.body, inheritedDelivery);
  return { body: plan.body, delivery: plan.delivery ?? inheritedDelivery, ...reply };
}

/** Whether `next`, an edited draft, is still the refused send's message on the wire: to the same
 *  session, with the same body, mode and reply. Dispatch compares the wire, so such a message is
 *  the same write under the same key. */
function sameMessage(refused: SentRequest, next: Omit<SentRequest, "sendKey">): boolean {
  if (
    refused.owner.kind !== "session" ||
    next.owner.kind !== "session" ||
    refused.owner.sessionId !== next.owner.sessionId
  ) {
    return false;
  }
  const before = agentMessage(refused);
  const after = agentMessage(next);
  return (
    before.body === after.body &&
    before.delivery === after.delivery &&
    before.in_reply_to === after.in_reply_to
  );
}

/** Whether `a` and `b` are one owner: one issue, one document, or one session. */
function sameOwner(a: ComposerOwner, b: ComposerOwner): boolean {
  switch (a.kind) {
    case "issue":
      return b.kind === "issue" && b.issueKey === a.issueKey;
    case "artifact":
      return b.kind === "artifact" && b.artifactId === a.artifactId;
    case "session":
      return b.kind === "session" && b.sessionId === a.sessionId;
  }
}

/** Where a send goes: its owner, the mark it is anchored to, the statement it is on, the reply it
 *  answers, and, for an edit, the comment it saves - a send's, or a composer's as its props name
 *  it. */
export type Address = Pick<SentRequest, "anchor" | "owner" | "replyTo" | "statement"> & {
  readonly edit: { readonly id: string } | undefined;
};

/** The part of a send's address a move of the reader's own changes: its owner, the reply it
 *  answers and the statement it is on (Cancel reply, an Agents row's issue pick, the issue page's
 *  box's own end of its target; `HeldSends.carry`). */
export type CarriedAddress = Pick<SentRequest, "owner" | "replyTo" | "statement">;

/** Whether `next` goes where `sent` went. A refused send's draft lives at that address: a press
 *  from a composer its host has moved to another is not its Retry (`HeldSends.send`), and only a
 *  move the reader makes with the composer's own controls takes the send there with it
 *  (`HeldSends.carry`). */
export function sameAddress(sent: Address, next: Address): boolean {
  return (
    sameOwner(sent.owner, next.owner) &&
    sent.anchor?.artifact === next.anchor?.artifact &&
    sent.anchor?.mark_id === next.anchor?.mark_id &&
    sameStatement(sent.statement, next.statement) &&
    sent.replyTo?.id === next.replyTo?.id &&
    sent.edit?.id === next.edit?.id
  );
}

/** The owner Dispatch stores the files of a message for `owner` under: its issue, its document's
 *  project, or, for a direct message, the agent's conversation. */
export function artifactOwnerOf(owner: ComposerOwner): ArtifactOwner {
  switch (owner.kind) {
    case "issue":
      return { issue: owner.issueKey };
    case "artifact":
      return { project: owner.project };
    case "session":
      return { session: owner.sessionId };
  }
}

/** A preposition of `ADDRESS_WORDS`. */
type AddressPreposition = (typeof ADDRESS_WORDS.prepositions)[number];

/** What a message is for, named by the owner its files go to (`artifactOwnerOf`), in the
 *  composer's words: as a direct message, or `preposition` its issue or another document - `for
 *  CORE-1` where a draft was written or a file pasted, `to CORE-1` where a send went. The
 *  composer's words of a pasted file and of a draft's address are these alike. */
export function ownerWords(owner: ArtifactOwner, preposition: AddressPreposition): string {
  if ("issue" in owner) return `${preposition} ${owner.issue}`;
  if ("session" in owner) return ADDRESS_WORDS.direct;
  return `${preposition} ${ADDRESS_WORDS.document}`;
}

/** Where `address` sends a message, in the composer's words: as a reply, or where its owner is
 *  (`ownerWords`). */
export function addressWords(
  { owner, replyTo }: CarriedAddress,
  preposition: AddressPreposition
): string {
  return replyTo === null ? ownerWords(artifactOwnerOf(owner), preposition) : ADDRESS_WORDS.reply;
}

/**
 * What a send the reader stopped says once they have moved its draft to another address with the
 * composer's own controls (`HeldSends.carry`): the stopped write may have reached Dispatch at
 * `stopped`, its own address, and its key is used only there, so the draft sent from here is a new
 * message under a key of its own, which can make two. It says so in the words of every surface's
 * stopped write (`stoppedWriteNote`). A margin compose says the same beside a stopped send it
 * offers for its words (`stoppedOfferOf` in `useKeptDrafts`).
 */
export function movedSendNote(stopped: CarriedAddress): string {
  const { anew, made, what } = MOVED_SEND_WORDS;
  return stoppedWriteNote(`${what}${addressWords(stopped, "to")}`, made, {
    anew,
  });
}

/** What an earlier unconfirmed Compose send says when the editor is still at its address. */
export function sameAddressSendNote(
  { owner, sendKey }: Pick<SentRequest, "owner" | "sendKey">,
  refusal: Error
): string {
  const recovery = owner.kind === "session" ? "the recipient's session" : "Pending changes";
  const expired = refusal instanceof SendExpiredError || keyExpired(sendKey, Date.now());
  const resend = expired
    ? `Its key has already expired (${KEY_HOURS} hours old or more). ` +
      "Sending this text again makes a new message."
    : `Send this exact text here within ${KEY_HOURS} hours of the first attempt ` +
      "to reuse the original key. After that, sending it again makes a new message.";
  return (
    `${resend} If the first message arrived, the same text can be delivered twice. ` +
    `If you close this dialog without discarding, find this send in ${recovery}.`
  );
}

/** A send the reader stopped whose draft they have since moved to another address, which says so
 *  (`movedSendNote`). It ends as a stopped write does, with Retry and Discard. It keeps the
 *  address the stopped write went to (`stopped`), which a host that says the note in words of its
 *  own names. */
export class SendMovedError extends SendStoppedError {
  readonly stopped: CarriedAddress;

  constructor(stopped: CarriedAddress) {
    super(movedSendNote(stopped));
    this.name = "SendMovedError";
    this.stopped = stopped;
  }
}

/** Whether `next` is the refused send unedited: the same draft - its text and a suggestion's
 *  replacement, and an ask's fields - to the same place, in the same kind. */
export function unedited(refused: SentRequest, next: Omit<SentRequest, "sendKey">): boolean {
  return (
    refused.kind === next.kind &&
    sameAddress(refused, next) &&
    refused.draft.body === next.draft.body &&
    refused.draft.replacement === next.draft.replacement &&
    (next.kind !== "ask" || JSON.stringify(refused.ask) === JSON.stringify(next.ask))
  );
}

/**
 * What Send or Retry sends, given `refused`, the request of the refusal it replaces, if any, and
 * `refusal`, what ended it. A send that ended without Dispatch's verdict - stopped, or interrupted
 * by a reload - may have landed, so its unedited Retry is the refused request itself, its key
 * included, whichever surface made it and whichever presses Retry, and Dispatch answers it with
 * what the first did; an edited one keeps the key only while it is still that message on the wire
 * (`sameMessage`). A refusal Dispatch gave is its verdict on that key, so any Retry after it goes
 * under a new key: for a message to one session, unedited, the refused request as it was sent - its
 * mode, picked or plain - so a message the live view sent in a mode it picked never goes out again
 * in the Agents row's mode; for anything else, and an edited draft, the request as the composer
 * shows it now, a comment in the modes its mentioned sessions advertise now. Either way it is a
 * Retry only from a composer at the address the refused send's draft lives at (`sameAddress`):
 * the one it was sent to, or the one the reader has carried it to since with the composer's own
 * controls (`HeldSends.carry`), where a stopped send's request names a key nothing has gone out
 * under. The store refuses one from a composer its host has moved (`HeldSends.send`).
 */
export function requestFor(
  refused: SentRequest | undefined,
  refusal: Error | undefined,
  next: Omit<SentRequest, "sendKey">
): SentRequest {
  const underItsKey = refused !== undefined && retriesUnderItsKey(refusal);
  if (
    refused !== undefined &&
    (underItsKey || refused.owner.kind === "session") &&
    unedited(refused, next)
  ) {
    return underItsKey ? refused : { ...refused, sendKey: newSendKey() };
  }
  if (underItsKey && sameMessage(refused, next)) {
    return { ...next, messageSource: refused.messageSource, sendKey: refused.sendKey };
  }
  return { ...next, sendKey: newSendKey() };
}

/** One attempt of `sent`, an edit or a send to an issue or a document, under `bounds`: built from
 *  that value alone, so no later render's props or state can reach the request it makes. */
function attempt(
  sent: SentRequest & { readonly owner: Exclude<ComposerOwner, { kind: "session" }> },
  bounds: WriteBounds
): Promise<unknown> {
  const { anchor, ask, draft, kind, owner, pickedDelivery, plainDelivery, replyTo, statement } =
    sent;
  const { body, replacement } = draft;
  // A provisional mark is named by its id; a quote anchor (a closed issue's document) by its text
  // and occurrence, where the server writes the mark; a statement by its words alone, which the
  // server finds in the document, and never by its row, the page's own (`StatementAnchor`).
  const selection: AnchorInput | undefined =
    anchor === undefined
      ? statement === undefined
        ? undefined
        : { artifact: statement.artifact, quote: statement.quote }
      : anchor.mark_id === undefined
        ? { artifact: anchor.artifact, occurrence: anchor.occurrence, quote: anchor.quote }
        : { artifact: anchor.artifact, mark_id: anchor.mark_id };
  if (kind === "ask") {
    const input = {
      anchor: selection,
      multiple: ask.multiple,
      options: [...ask.options],
      question: body.trim(),
      urgency: ask.urgency,
    };
    return owner.kind === "issue"
      ? api.createAsk(owner.issueKey, input, bounds)
      : api.createArtifactAsk(owner.artifactId, input, bounds);
  }
  if (replyTo?.parentKind === "message" && owner.kind === "issue") {
    const plan = deliveryPlan(body, replyTo.thread?.delivery);
    return api.createMessage(
      owner.issueKey,
      {
        body: plan.body,
        in_reply_to: replyTo.id,
        ...(replyTo.thread === undefined
          ? {}
          : { delivery: plan.delivery, target: replyTo.thread.target }),
      },
      bounds
    );
  }
  // Who this comment addresses is in its own words (`draftParties`), so nothing names them
  // beside the body: the request carries the mode they are told in and no `mentions` array. A
  // draft that names nobody leaves a typed `/btw` the reader's own first word.
  const parties = draftParties(body);
  const baseBody = kind === "suggestion" && body.trim() === "" ? "Suggested replacement." : body;
  const plan =
    !parties.named || pickedDelivery === undefined
      ? deliveryPlan(baseBody, parties.named ? plainDelivery : undefined)
      : { body: baseBody, delivery: pickedDelivery };
  // A reply under an ask names the ask (`ask_id`), and a reply to a comment names the comment
  // (`reply_to`): the server reads `reply_to` as a comment's id alone.
  const comment: CreateCommentInput = {
    body: plan.body,
    ...(replyTo === null
      ? {}
      : replyTo.parentKind === "ask"
        ? { ask_id: replyTo.id }
        : { reply_to: replyTo.id }),
    ...(kind === "suggestion" ? { suggestion: { replace_with: replacement } } : {}),
    ...(parties.named ? { delivery: plan.delivery ?? plainDelivery } : {}),
  };
  const input = replyTo === null ? { ...comment, anchor: selection } : comment;
  return owner.kind === "issue"
    ? api.createComment(owner.issueKey, input, bounds)
    : api.createArtifactComment(owner.artifactId, input, bounds);
}

/** A request that uses the direct session message POST, rather than an edit or an ask. */
export function isSessionSend(sent: SentRequest): sent is SentRequest & {
  readonly edit: undefined;
  readonly kind: Exclude<ComposerKind, "ask">;
  readonly owner: Extract<ComposerOwner, { kind: "session" }>;
} {
  return sent.owner.kind === "session" && sent.edit === undefined && sent.kind !== "ask";
}

/**
 * One attempt of a `SentRequest`, built from that value alone, so no later render's props or state
 * can reach the request it makes, whichever surface made it and whenever the store makes it again
 * (`held-sends.ts`): an edit saves its comment, a message to one session goes as `agentMessage`
 * puts it, and anything else is an ask, a message reply or a comment on its issue or document. A
 * request no route takes - an ask to a session, a message reply on a document - is refused at once,
 * an error of the page's own.
 */
export function sendAttempt(sent: SentRequest): (bounds: WriteBounds) => Promise<unknown> {
  const { edit, messageSource, owner, replyTo } = sent;
  if (edit !== undefined) {
    const body = sent.draft.body.trim();
    return (bounds) => edit.save(edit.id, body, edit.carried, bounds);
  }
  if (isSessionSend(sent)) {
    const { sessionId } = sent.owner;
    const message = agentMessage(sent);
    return (bounds) => api.createAgentMessage(sessionId, message, bounds, messageSource);
  }
  if (owner.kind === "session") {
    return () => Promise.reject(new Error("The direct session channel does not support asks."));
  }
  if (replyTo?.parentKind === "message" && owner.kind === "artifact") {
    return () => Promise.reject(new Error("Legacy message replies belong to an issue."));
  }
  return (bounds) => attempt({ ...sent, owner }, bounds);
}
