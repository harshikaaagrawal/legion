/** Presentation-only ranges. Styles set foreground variables, never backgrounds. */
export interface CodeToken {
  from: number;
  to: number;
  style: string;
}

/** The host shares and schedules requests. Undefined means unavailable, [] means plain output.
 * Cancelling releases this caller's request and prevents any later draw callback. */
export type CodeHighlighter = (
  text: string,
  language: string,
  draw: (tokens: readonly CodeToken[] | undefined) => void
) => () => void;
