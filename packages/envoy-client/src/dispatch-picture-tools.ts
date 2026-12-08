/**
 * The Dispatch tools' side of pictures: the files a call sends, checked and uploaded into the text
 * that shows them, and the pictures a read shows, each to a host session once. The rules both
 * sides and the hosts share (types, caps, the picture line and syntax) are `dispatch-pictures.ts`.
 */

import { basename, resolve as resolvePath } from "node:path";
import type {
  Actor,
  Artifact,
  ArtifactUploadResponse,
  AskRead,
  CreateArtifactInput,
  DispatchEvent,
} from "@legion/contracts";
import { SESSION_ID_PATTERN } from "@legion/contracts";
import { mayHaveReachedServer } from "@legion/contracts/http-status";
import { bodyWasCut, carriedItem, wholeCarriedBody } from "./delivery";
import { leftOutWords } from "./dispatch-commands/as-of";
import {
  type AsOfRead,
  type DispatchClient,
  DispatchGatewayError,
  DispatchServiceError,
  DispatchWriteLandedError,
  DispatchWriteUnsettledError,
} from "./dispatch-http";
import { parseDispatchRef } from "./dispatch-owner";
import {
  type AgentArtifactRef,
  type DatedText,
  isPictureType,
  type LocalPicture,
  oversizePictureText,
  PICTURE_SHOWN_MAX_BYTES,
  PICTURE_UPLOAD_MAX_BYTES,
  PICTURES_SHOWN_MAX,
  PICTURES_SHOWN_MAX_BYTES,
  pictureLine,
  readPictureHead,
  sniffPictureType,
  type ToolImage,
  toolImage,
  withPictureLines,
} from "./dispatch-pictures";
import { messageFor } from "./errors";

const PICTURE_TYPE_NAMES = "a PNG, JPEG, GIF or WebP";

/**
 * The `images` files, in argument order. Each must be a PNG, JPEG, GIF or WebP by its bytes, never
 * its name, and at most `PICTURE_UPLOAD_MAX_BYTES`; each file that is not lands on `problems`
 * named by its path, in argument order, so the call is refused listing them all, with nothing
 * uploaded. The files are read at once.
 */
export async function localPictures(
  images: unknown,
  cwd: string,
  problems: string[]
): Promise<LocalPicture[]> {
  if (!Array.isArray(images)) return [];
  const checked = await Promise.all(images.map((path: unknown) => localPicture(path, cwd)));
  const pictures: LocalPicture[] = [];
  for (const outcome of checked) {
    if (typeof outcome === "string") problems.push(outcome);
    else if (outcome !== undefined) pictures.push(outcome);
  }
  return pictures;
}

/** One `images` entry as the picture it uploads, or the problem that refuses it; undefined for a
 *  value that is not a path, which the schema names. */
async function localPicture(
  path: unknown,
  cwd: string
): Promise<LocalPicture | string | undefined> {
  if (typeof path !== "string" || path === "") return undefined;
  const absolute = resolvePath(cwd, path);
  const file = Bun.file(absolute);
  let size: number;
  let head: Uint8Array;
  try {
    const stats = await file.stat();
    if (!stats.isFile()) return `images: ${path} is not a file`;
    size = stats.size;
    head = await readPictureHead(absolute);
  } catch (error) {
    return `images: ${path} cannot be read: ${messageFor(error)}`;
  }
  if (size > PICTURE_UPLOAD_MAX_BYTES) {
    return `images: ${path} is ${size.toLocaleString("en-US")} bytes, over the ${PICTURE_UPLOAD_MAX_BYTES / 1024 / 1024} MiB one Dispatch upload takes`;
  }
  const type = sniffPictureType(head);
  if (type === undefined) {
    return `images: ${path} is not ${PICTURE_TYPE_NAMES} picture (judged by its bytes, not its name)`;
  }
  return { path, name: basename(absolute), file: Bun.file(absolute, { type }) };
}

/**
 * `text` with `pictures` appended as the lines that show them (`withPictureLines`), each picture
 * uploaded first, in order, through `upload` to the owner `owner` names in an address (`KEY`,
 * `PROJECT`, or `agent/<session id>`). Nothing here holds the text to a length: Dispatch holds
 * the whole text, picture lines included, to the bounds it publishes, and refuses it naming the
 * block that passed one. An upload Dispatch refuses fails the call naming its path, with nothing
 * posted; one that may have landed fails it saying so once, and to check before a retry.
 */
export async function textWithPictures(
  text: string,
  pictures: readonly LocalPicture[],
  owner: string,
  upload: (input: CreateArtifactInput) => Promise<ArtifactUploadResponse>,
  actor: Actor
): Promise<string> {
  if (pictures.length === 0) return text;
  const lines: string[] = [];
  const addresses: string[] = [];
  for (const picture of pictures) {
    let uploaded: ArtifactUploadResponse;
    try {
      uploaded = await upload({ name: picture.name, file: picture.file, actor });
    } catch (error) {
      const earlier =
        addresses.length === 0
          ? ""
          : `; the pictures before it are uploaded (${addresses.join(", ")})`;
      // Only a refusal that says the upload never took effect is "not uploaded": a gateway's page,
      // or Dispatch's own answer after which the upload may have reached it (`mayHaveReachedServer`:
      // a 5xx or a 408, as `writeMayHaveLanded` reads it), may come after Dispatch stored it, and a
      // transport failure or an unsettled write may still land. A write Dispatch says landed with no
      // answer to give (DispatchWriteLandedError, which the caller may wrap as its cause) was
      // uploaded. A refusal's own message already ends its sentence.
      const landed =
        error instanceof DispatchWriteLandedError ||
        (error instanceof Error && error.cause instanceof DispatchWriteLandedError);
      const refused =
        error instanceof DispatchGatewayError
          ? !error.mayHaveReachedDispatch
          : error instanceof DispatchServiceError && !mayHaveReachedServer(error.status);
      if (landed || refused) {
        throw new Error(
          `images: ${picture.path} ${landed ? "was uploaded" : "was not uploaded"}: ` +
            `${messageFor(error).replace(/\.$/, "")}. Nothing was posted${earlier}.`
        );
      }
      // An upload that may have landed says so once, in this line's words: what it got leads, in
      // place of the client's own words on such a write, and this line says what to do before a
      // retry, which uploads the picture again. A transport failure's advice for a moved URL is
      // among what it got.
      const got =
        error instanceof DispatchWriteUnsettledError
          ? error.answer
          : error instanceof DispatchGatewayError
            ? `${error.code}: ${error.answer}`
            : messageFor(error).replace(/\.$/, "");
      throw new Error(
        `images: ${picture.path} may or may not have been uploaded: ${got}. Nothing was ` +
          `posted${earlier}: check whether the picture was uploaded before you run the call ` +
          "again, which uploads it again."
      );
    }
    const address = `dispatch://${owner}/artifact/${uploaded.artifact.slug}@v${uploaded.version.number}`;
    addresses.push(address);
    lines.push(pictureLine(picture.name, address));
  }
  return withPictureLines(text, lines);
}

// The session id as `SESSION_ID_PATTERN` admits it, the rule the server and the dashboard read.
const AGENT_ARTIFACT_REF = new RegExp(
  `^dispatch://agent/(${SESSION_ID_PATTERN})/artifact/([^/@]+)(?:@v(\\d+))?$`,
  "u"
);

/**
 * `dispatch://agent/<session id>/artifact/<slug>[@vN]`. The session id is taken as written, never
 * percent-decoded, and is one `SESSION_ID_PATTERN` admits; the slug and the version read as an
 * issue artifact's do.
 */
export function parseAgentArtifactRef(ref: string): AgentArtifactRef | null {
  const match = ref.match(AGENT_ARTIFACT_REF);
  if (match === null) return null;
  const [, session, slug, version] = match;
  if (
    session === undefined ||
    slug === undefined ||
    (version !== undefined && Number(version) < 1)
  ) {
    return null;
  }
  return { session, slug, ...(version === undefined ? {} : { version: Number(version) }) };
}

/** The bodies of a thread's messages or comments, each dated, for the pictures a read shows. An
 *  edited post is dated at its edit: the body a read shows is the one the edit wrote, so a
 *  picture the edit added is as new as that write, and dating it at the send would rank it below
 *  pictures written before it and leave it unshown in a thread past the cap. A body a read at a
 *  cut left out (`Dispatch-As-Of-Absent`) shows no picture. */
export function datedBodies(
  records: readonly {
    readonly body: string;
    readonly created_at: string;
    readonly edited_at?: string | null;
  }[]
): DatedText[] {
  return records.flatMap((record) => {
    const body: string | undefined = record.body;
    return body === undefined ? [] : [{ text: body, at: record.edited_at ?? record.created_at }];
  });
}

/** The texts an ask read shows, dated: its question, typed answer, resolution reason and replies.
 *  A question a read at a cut left out (`Dispatch-As-Of-Absent`) shows no picture. */
export function askTexts({ ask, replies }: AskRead): DatedText[] {
  const question: string | undefined = ask.question;
  return [
    ...(question === undefined ? [] : [{ text: question, at: ask.created_at }]),
    ...(ask.answer?.text ? [{ text: ask.answer.text, at: ask.answer.at }] : []),
    ...(ask.resolution === undefined
      ? []
      : [{ text: ask.resolution.reason, at: ask.resolution.at }]),
    ...datedBodies(replies ?? []),
  ];
}

/** The texts an event in a read's event list carries, dated by the event: an ask's question,
 *  typed answer and resolution reason, or a comment's or message's body. */
export function eventTexts(event: DispatchEvent): DatedText[] {
  let texts: readonly (string | null | undefined)[];
  switch (event.type) {
    case "ask.opened":
    case "ask.anchor_refreshed":
    case "ask.edited":
    case "ask.handed_back":
    case "ask.answered":
    case "ask.resolved":
      texts = [
        event.payload.question,
        event.payload.answer?.text,
        event.payload.resolution?.reason,
      ];
      break;
    case "comment.created":
    case "comment.answered":
    case "comment.anchor_refreshed":
    case "comment.edited":
    case "comment.resolved":
    case "comment.reopened":
    case "suggestion.accepted":
    case "suggestion.rejected":
    case "message.created":
    case "message.answered":
    case "message.edited":
      texts = [event.payload.body];
      break;
    // Every other event is read for no picture, a delete's among them: a delete's own event
    // carries no body, as every event of a deleted post is read with none.
    default:
      texts = [];
  }
  return texts
    .filter((text): text is string => typeof text === "string" && text !== "")
    .map((text) => ({ text, at: event.created_at }));
}

/** The texts the events of a read carry, dated, with a body the event carried only in part
 *  (`body_truncated`) read whole from the server first, at `read`'s cut where it names one. A
 *  picture an author embedded past the cut is named nowhere in the event, so listing an issue's
 *  pictures off the events alone would lose it. A read that fails leaves that event the part it
 *  carried. */
export async function eventTextsWhole(
  client: DispatchClient,
  events: readonly DispatchEvent[],
  read: AsOfRead = {}
): Promise<DatedText[]> {
  // Several events of one page can name the same comment or message, and every read of it
  // answers the same current body, so one read serves them all. The map is written before the
  // first await, so callbacks running together share the read rather than each starting one.
  const reads = new Map<string, Promise<string | undefined>>();
  const whole = await Promise.all(
    events.map(async (event) => {
      const item = bodyWasCut(event.payload) ? carriedItem(event) : undefined;
      if (item === undefined) return eventTexts(event);
      const key = `${item.resource}:${item.id}`;
      let body = reads.get(key);
      if (body === undefined) {
        body = wholeCarriedBody(client, item, undefined, read);
        reads.set(key, body);
      }
      const text = await body;
      return text === undefined ? eventTexts(event) : [{ text, at: event.created_at }];
    })
  );
  return whole.flat();
}

/** Each picture a read shows, `PICTURES_SHOWN_MAX` and `PICTURES_SHOWN_MAX_BYTES` at most. */
export interface PicturesRead {
  /** `Pictures:`, then one line per address: the image it is shown as, or why it is not shown.
   *  Empty when there were no addresses. */
  readonly lines: readonly string[];
  /** The pictures shown, in the order `lines` numbers them. */
  readonly images: readonly ToolImage[];
  /** The addresses of the pictures shown, in `images` order: what joins the session's
   *  `shownPictures` once the model has them. */
  readonly shown: readonly string[];
}

/** The line naming the picture a result shows as its `index`th image: the one shape
 *  `shownPictureAddresses` reads back from a transcript. */
export function shownPictureLine(
  index: number,
  address: string,
  name: string,
  mimeType: string,
  bytes: number
): string {
  return `- image ${index}: ${address} (${name}, ${mimeType}, ${bytes.toLocaleString("en-US")} bytes)`;
}

// `shownPictureLine` as it starts a line, its address a versioned Dispatch address.
const SHOWN_PICTURE_LINE = /^- image [1-9][0-9]*: (dispatch:\/\/[^\s()]+@v[1-9][0-9]*) \(/gm;

/**
 * The addresses of the pictures `texts` name as shown (`shownPictureLine`), each once, in the order
 * they first appear. A host reads them from the transcript a session starts on, a fork's or a
 * resumed one's, to seed `shownPictures`: those are the pictures that history already carries.
 */
export function shownPictureAddresses(texts: Iterable<string>): string[] {
  const addresses = new Set<string>();
  for (const text of texts) {
    for (const match of text.matchAll(SHOWN_PICTURE_LINE)) addresses.add(match[1] as string);
  }
  return [...addresses];
}

/** The artifact a picture address names: an issue's, a project's or a conversation's upload, by
 *  its slug, and the version the address pins. */
interface PictureTarget {
  /** Dedupes concurrent reads of one artifact: `<owner>/<slug>`. */
  readonly key: string;
  readonly read: (client: DispatchClient, read: AsOfRead) => Promise<Artifact>;
  readonly version: number;
}

/** Undefined for an address naming no versioned artifact. */
function pictureTarget(address: string): PictureTarget | undefined {
  const agent = parseAgentArtifactRef(address);
  if (agent !== null) {
    if (agent.version === undefined) return undefined;
    return {
      key: `agent/${agent.session}/${agent.slug}`,
      read: (client, read) => client.getAgentArtifact(agent.session, agent.slug, read),
      version: agent.version,
    };
  }
  const ref = parseDispatchRef(address);
  if (ref?.kind !== "artifact" || ref.version === undefined) return undefined;
  const { owner, id: slug } = ref;
  return owner.kind === "issue"
    ? {
        key: `${owner.issue}/${slug}`,
        read: (client, read) => client.getIssueArtifact(owner.issue, slug, read),
        version: ref.version,
      }
    : {
        key: `${owner.project}/${slug}`,
        read: (client, read) => client.getProjectArtifact(owner.project, slug, read),
        version: ref.version,
      };
}

/** How many host sessions' pictures one process keeps. It serves one session, a few more while a
 *  fork or a subagent comes and goes; past this the one used longest ago is forgotten. */
const SESSIONS_SHOWN_MAX = 64;

// The addresses of the pictures each host session was shown, by session id, the session used
// most recently last.
const picturesShown = new Map<string, Set<string>>();

/**
 * The addresses of the pictures the host session `sessionId` was shown. A read or a delivery that
 * embeds one names it instead of sending its bytes again: every request a session makes carries
 * its whole history, so pictures sent again with each read add up until the provider refuses the
 * request (Anthropic's limit is 32 MB) and the session can make no progress. dispatch_doc_read
 * shows a picture whatever this holds, so a session whose history no longer has one, after
 * compaction, asks for it there.
 *
 * A picture joins this once the model has it: a tool result once it is returned, a delivery once
 * the host took the message (`readPictures` only reads it). A host that moves a session onto a
 * transcript seeds it with what that transcript shows (`shownPictureAddresses`), and forgets a
 * session it stops serving (`forgetShownPictures`); past `SESSIONS_SHOWN_MAX` sessions the one
 * used longest ago is forgotten. A host that cannot read its transcript starts a resumed session
 * empty, so that session is shown each picture once more (Claude Code's `--resume`).
 */
export function shownPictures(sessionId: string): Set<string> {
  const shown = picturesShown.get(sessionId) ?? new Set<string>();
  // Re-inserted, so the map's first entry is always the session used longest ago.
  picturesShown.delete(sessionId);
  picturesShown.set(sessionId, shown);
  const oldest = picturesShown.keys().next();
  if (picturesShown.size > SESSIONS_SHOWN_MAX && oldest.done !== true) {
    picturesShown.delete(oldest.value);
  }
  return shown;
}

/** Forgets the pictures the host session `sessionId` was shown: the host no longer serves it. */
export function forgetShownPictures(sessionId: string): void {
  picturesShown.delete(sessionId);
}

/**
 * The pictures at `addresses` (newest first, each once) as a model is shown them: up to
 * `PICTURES_SHOWN_MAX` of them and `PICTURES_SHOWN_MAX_BYTES` together, each an image upload whose
 * bytes are a picture type a model takes, of at most `PICTURE_SHOWN_MAX_BYTES`. Every other address
 * is named with why it is not shown, so the reader opens it with dispatch_doc_read. A picture
 * Dispatch cannot serve is named with the failure; it never fails the read or the delivery around
 * it. Dispatch's stated size and type rule a picture out before its bytes are fetched. An address
 * in `shown`, the pictures this session was already shown, is named as shown earlier, read
 * nothing and counts toward neither limit. `shown` is only read: the result's `shown` names the
 * pictures shown here, which the caller adds once the model has them. With `read`'s cut, each
 * picture and its bytes are read as they stood at that cut.
 */
export async function readPictures(
  client: DispatchClient,
  addresses: readonly string[],
  shown?: ReadonlySet<string>,
  read: AsOfRead = {}
): Promise<PicturesRead> {
  if (addresses.length === 0) return { lines: [], images: [], shown: [] };
  const artifacts = new Map<string, Promise<Artifact>>();
  const images: ToolImage[] = [];
  const showing: string[] = [];
  const lines = ["Pictures:"];
  let shownBytes = 0;
  const overBudget = `past this read's ${PICTURES_SHOWN_MAX_BYTES / 1024 / 1024} MiB of pictures; dispatch doc-read shows it`;
  for (const address of addresses) {
    const skip = (reason: string) => lines.push(`- not shown: ${address} (${reason})`);
    if (shown?.has(address)) {
      skip("shown earlier this session; dispatch doc-read shows it again");
      continue;
    }
    if (images.length === PICTURES_SHOWN_MAX) {
      skip(`past this read's ${PICTURES_SHOWN_MAX} pictures; dispatch doc-read shows it`);
      continue;
    }
    const target = pictureTarget(address);
    if (target === undefined) {
      skip("names no versioned Dispatch artifact");
      continue;
    }
    try {
      let artifactRead = artifacts.get(target.key);
      if (artifactRead === undefined) {
        artifactRead = target.read(client, read);
        artifacts.set(target.key, artifactRead);
      }
      const artifact = await artifactRead;
      const version = (artifact.versions ?? []).find(
        (candidate) => candidate.number === target.version
      );
      if (version === undefined) {
        skip(`${artifact.name} has no version ${target.version}`);
        continue;
      }
      // At a cut Dispatch can leave out the kind of a document an upload may have made of a file
      // (`Dispatch-As-Of-Absent`): it is shown as no picture, and its kind prints in words.
      const kind: Artifact["kind"] | undefined = artifact.kind;
      if (kind !== "image") {
        skip(
          kind === undefined
            ? `${artifact.name}'s kind is ${leftOutWords(read.asOf)}, so it is not shown as a picture`
            : `${artifact.name} is a ${kind}, not a picture`
        );
        continue;
      }
      const mime = version.mime?.split(";")[0]?.trim();
      if (mime !== undefined && !isPictureType(mime)) {
        skip(`${artifact.name} is ${mime}, not ${PICTURE_TYPE_NAMES} a model is shown`);
        continue;
      }
      if (version.size !== undefined && version.size > PICTURE_SHOWN_MAX_BYTES) {
        skip(oversizePictureText(artifact.name, version.size));
        continue;
      }
      if (version.size !== undefined && shownBytes + version.size > PICTURES_SHOWN_MAX_BYTES) {
        skip(overBudget);
        continue;
      }
      const file = await client.fileVersion(artifact.id, target.version, read);
      const image = toolImage(file.bytes);
      if (image === undefined) {
        skip(
          sniffPictureType(file.bytes) === undefined
            ? `${artifact.name} is not ${PICTURE_TYPE_NAMES} a model is shown`
            : oversizePictureText(artifact.name, file.bytes.length)
        );
        continue;
      }
      if (shownBytes + file.bytes.length > PICTURES_SHOWN_MAX_BYTES) {
        skip(overBudget);
        continue;
      }
      shownBytes += file.bytes.length;
      images.push(image);
      showing.push(address);
      lines.push(
        shownPictureLine(images.length, address, artifact.name, image.mimeType, file.bytes.length)
      );
    } catch (error) {
      skip(`unavailable: ${messageFor(error)}`);
    }
  }
  return { lines, images, shown: showing };
}
