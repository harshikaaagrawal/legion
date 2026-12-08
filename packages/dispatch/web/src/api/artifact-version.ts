import type { ArtifactVersionContent, ArtifactVersionText } from "./types";

/**
 * Whether a fetched version (`api.getArtifactVersion`) is a document's text, the variant that
 * carries `markdown`, rather than a blob's bytes and checksum.
 */
export function isText(
  content: ArtifactVersionContent | undefined
): content is ArtifactVersionText {
  return content !== undefined && "markdown" in content;
}

/** One side's read of a compare, as a version query's result carries it. */
export interface ComparedRead {
  readonly data: ArtifactVersionContent | undefined;
  readonly isError: boolean;
  readonly isSuccess: boolean;
}

/**
 * What a compare of two versions shows, from the reads of its two sides: their two texts, `""`
 * included; `"failed"` once either read failed or answered no text, such as a stored file's bytes
 * that a document keeps from the file it was before a Markdown upload made it one, since that read
 * is done and leaves nothing to diff; and `"loading"` only while a read is out and neither side has
 * failed.
 */
export function comparedTexts(
  before: ComparedRead,
  after: ComparedRead
): { before: string; after: string } | "failed" | "loading" {
  if (
    before.isError ||
    after.isError ||
    (before.isSuccess && !isText(before.data)) ||
    (after.isSuccess && !isText(after.data))
  ) {
    return "failed";
  }
  if (isText(before.data) && isText(after.data)) {
    return { after: after.data.markdown, before: before.data.markdown };
  }
  return "loading";
}
