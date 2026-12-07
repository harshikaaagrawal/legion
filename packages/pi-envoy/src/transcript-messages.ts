import type { SessionContext } from "@legion/pi-shared/pi-types";

type SessionManager = SessionContext["sessionManager"];

export interface TranscriptBranchPosition {
  leaf: string | null | undefined;
  readonly historyStart: number;
  readonly resetId: string | undefined;
}

export interface TranscriptBranchRebuild {
  readonly kind: "initial" | "reset" | "navigation";
  readonly branch: readonly unknown[];
  readonly position: TranscriptBranchPosition;
}

type TranscriptBranchDecision =
  | TranscriptBranchRebuild
  | { readonly kind: "continued"; readonly leaf: TranscriptBranchPosition["leaf"] }
  | undefined;

function entryField(entry: unknown, field: string): unknown {
  return typeof entry === "object" && entry !== null ? Reflect.get(entry, field) : undefined;
}

export const AGENT_STREAM_BRANCH_ENTRY = "envoy-stream-branch";

/** A `/clear` cuts the current branch even when a later compaction points farther back. */
export function transcriptHistoryStart(branch: readonly unknown[]): number {
  return branch.findLastIndex((entry) => entryField(entry, "type") === "reset_boundary") + 1;
}

function transcriptResetId(branch: readonly unknown[], start: number): string | undefined {
  const id = entryField(branch[start - 1], "id");
  return typeof id === "string" ? `reset:${id}` : undefined;
}

/** Read only extension metadata after the latest reset; a marker before it is abandoned. */
export function transcriptBranchId(branch: readonly unknown[], start: number): string | undefined {
  for (let index = branch.length - 1; index >= start; index -= 1) {
    const entry = branch[index];
    if (
      entryField(entry, "type") !== "custom" ||
      entryField(entry, "customType") !== AGENT_STREAM_BRANCH_ENTRY
    ) {
      continue;
    }
    const id = entryField(entryField(entry, "data"), "id");
    if (typeof id === "string") return `branch:${id}`;
  }
  return undefined;
}

/** Identify a compaction's hidden records without reading cold message bodies. */
export function transcriptMayHaveHistory(
  branch: readonly unknown[],
  start: number,
  end: number
): boolean {
  for (let index = start; index < end; index += 1) {
    const type = entryField(branch[index], "type");
    if (type === "message" || type === "custom_message") return true;
  }
  return false;
}

export function transcriptBranchLeaf(branch: readonly unknown[]): string | null | undefined {
  if (branch.length === 0) return null;
  const id = entryField(branch.at(-1), "id");
  return typeof id === "string" ? id : undefined;
}

/** Inspect only entries appended since the last observation. `/clear` emits no session event;
 *  tree navigation can move the leaf before its session event reaches the extension. */
function transcriptContinues(
  manager: SessionManager,
  previous: string | null,
  leaf: string | null
): boolean {
  for (let id = leaf; id !== previous; ) {
    if (id === null) return false;
    const entry = manager.getEntry?.(id);
    if (entryField(entry, "type") === "reset_boundary") return false;
    const parent = entryField(entry, "parentId");
    if (typeof parent !== "string" && parent !== null) return false;
    id = parent;
  }
  return true;
}

/** Older hosts expose only the branch. Walk its metadata backward to the old leaf or a reset. */
function branchContinues(branch: readonly unknown[], previous: string | null): boolean {
  for (let index = branch.length - 1; index >= 0; index -= 1) {
    const entry = branch[index];
    if (entryField(entry, "id") === previous) return true;
    if (entryField(entry, "type") === "reset_boundary") return false;
  }
  return previous === null;
}

/** Classify the branch without touching message bodies or changing the observed position.
 * Undefined means the leaf did not move. A tree hook can revisit an existing descendant, so
 * ancestry alone does not establish continuation for that hook. */
export function transcriptBranchDecision(
  manager: SessionManager,
  previous: TranscriptBranchPosition | undefined,
  knownBranch?: readonly unknown[],
  navigated = false
): TranscriptBranchDecision {
  const nativeLeaf = manager.getLeafId?.();
  const previousLeaf = previous?.leaf;
  const hasAncestry =
    nativeLeaf !== undefined && previousLeaf !== undefined && manager.getEntry !== undefined;
  if (nativeLeaf !== undefined && nativeLeaf === previousLeaf) return undefined;
  if (!navigated && hasAncestry && transcriptContinues(manager, previousLeaf, nativeLeaf)) {
    return { kind: "continued", leaf: nativeLeaf };
  }

  const branch = knownBranch ?? manager.getBranch?.() ?? [];
  const leaf = nativeLeaf === undefined ? transcriptBranchLeaf(branch) : nativeLeaf;
  if (previous !== undefined) {
    if (leaf !== undefined && leaf === previousLeaf) return undefined;
    if (
      !navigated &&
      !hasAncestry &&
      previousLeaf !== undefined &&
      branchContinues(branch, previousLeaf)
    ) {
      return { kind: "continued", leaf };
    }
  }

  const historyStart = transcriptHistoryStart(branch);
  const resetId = transcriptResetId(branch, historyStart);
  if (
    previous !== undefined &&
    !navigated &&
    historyStart === previous.historyStart &&
    resetId === previous.resetId &&
    (leaf === undefined || previousLeaf === undefined)
  ) {
    return { kind: "continued", leaf };
  }
  const kind =
    previous === undefined
      ? "initial"
      : !navigated && resetId !== undefined && resetId !== previous.resetId
        ? "reset"
        : "navigation";
  return { branch, kind, position: { historyStart, leaf, resetId } };
}

/**
 * A session branch's own messages, oldest first. A restore starts at the live context's cut;
 * a history page can walk behind compaction, but never behind the latest `/clear`.
 *
 * A `message` entry holds that message itself, the host's own object, which `restore` copies for
 * each message it keeps. A `custom_message` entry is how the host writes a custom message, an
 * Envoy card among them, and is read back as the host's own `customMessageEntryMessage` rebuilds
 * it (`packages/tui/src/chat/transcript-entry.ts` at the pinned tag): `role: "custom"`, its type,
 * content, display, details and tag (and `startedTurn` on one that started a turn, which the
 * stream does not read), stamped with the entry's time, which the host writes from the
 * message's own (`appendCustomMessageEntry`). Its content and details are read from the entry when
 * the stream asks for them, and only then: a card's details for its slot, its content for the
 * slot of a card that names no id, and both when `restore` copies a card it keeps. Any other entry
 * (a compaction, a branch summary, a model change, an extension's record) holds no message
 * `message_end` is handed, and is passed over.
 */
export function* transcriptMessages(branch: readonly unknown[], start = 0): Iterable<unknown> {
  for (let index = start; index < branch.length; index += 1) {
    const entry = branch[index];
    if (typeof entry !== "object" || entry === null || !("type" in entry)) continue;
    if (entry.type === "message") {
      if ("message" in entry) yield entry.message;
      continue;
    }
    if (entry.type !== "custom_message") continue;
    const timestamp =
      "timestamp" in entry && typeof entry.timestamp === "string"
        ? Date.parse(entry.timestamp)
        : Number.NaN;
    if (!Number.isFinite(timestamp)) continue;
    yield {
      customType: "customType" in entry ? entry.customType : undefined,
      display: "display" in entry ? entry.display : undefined,
      role: "custom",
      timestamp,
      ...("tag" in entry && typeof entry.tag === "string" && { tag: entry.tag }),
      get content(): unknown {
        return Reflect.get(entry, "content");
      },
      get details(): unknown {
        return Reflect.get(entry, "details");
      },
    };
  }
}
