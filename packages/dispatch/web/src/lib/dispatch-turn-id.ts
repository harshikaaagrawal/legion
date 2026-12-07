export const DISPATCH_TURN_PREFIX = "dispatch:";
const STREAM_ID_PREFIX = "stream:";
const SEND_ROW_PREFIX = "send:";

/** A stored message and a streamed turn that takes it over use the same key. */
export function dispatchId(messageId: string): string {
  return `${DISPATCH_TURN_PREFIX}${messageId}`;
}

/** The id of a viewer's own Send row, which keeps it from the press until after storage. */
export function sendRowId(rowKey: string): string {
  return `${SEND_ROW_PREFIX}${rowKey}`;
}

export function rowKeyFromSendId(id: string | undefined): string | undefined {
  return id?.startsWith(SEND_ROW_PREFIX) ? id.slice(SEND_ROW_PREFIX.length) : undefined;
}

/** Escape the reserved prefixes so raw frame IDs cannot claim another row's rendered ID. */
export function streamId(rawId: string): string {
  const reserved =
    rawId.startsWith(DISPATCH_TURN_PREFIX) ||
    rawId.startsWith(STREAM_ID_PREFIX) ||
    rowKeyFromSendId(rawId) !== undefined;
  return reserved ? `${STREAM_ID_PREFIX}${rawId}` : rawId;
}
