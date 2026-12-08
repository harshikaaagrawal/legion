import type { IssueStatus } from "@legion/contracts/dispatch-tools-constants";

import type { Swatch } from "./palette";
import * as P from "./palette";
import {
  badgeBlocking,
  calloutDangerBg,
  calloutWarningBg,
  focusVisibleRing,
  pageInkText,
  primaryButtonBg,
  primaryButtonEnabledHoverBg,
} from "./shell-classes";

/**
 * One of the two places a component-facing colour-token className string gets built: this
 * module, and `shell-classes.ts`, which holds strings of the shell, apart from the pairs and
 * checks this one builds as it loads. Every exported class string of either
 * is a **static literal** — Tailwind's build-time scanner (`@tailwindcss/vite`) finds which
 * utility classes to generate by reading source files as plain text; it does not evaluate
 * JavaScript, so a class name assembled at runtime by concatenating a prefix variable with a
 * swatch-name variable never appears as literal text anywhere, and Tailwind silently omits it
 * from the built stylesheet. `classes-in-build-css.ts`, run with `bun run check:classes` after
 * the production build, checks every token of both against the output CSS;
 * `no-raw-colors.test.ts` additionally rejects a hyphen glued directly onto a template
 * expression in either file, the construction that assembles a class name at runtime.
 *
 * Nothing outside `theme/` should write a `bg-`/`text-`/`border-`/`ring-`/`placeholder-` color
 * literal directly — `no-raw-colors.test.ts` greps `web/src` (excluding `theme/`) for exactly
 * that and fails on any hit, so a new component cannot bypass these modules and a re-color has
 * one place to change.
 *
 * `CONTRAST_CHECKS` is built up alongside each role that pairs text against a background, using
 * the OKLCH swatches from `palette.ts` (contrast math has no Tailwind-scanning constraint — it
 * never touches a className). Keeping each literal string and its OKLCH pair next to each other
 * is what keeps them from drifting apart; a string kept in `shell-classes.ts` has its pair and
 * check here under the role's name, so that module builds no pair.
 */

export type ColorPair = Readonly<Record<"light" | "dark", Swatch>>;

function pair(light: Swatch, dark = light): ColorPair {
  return { dark, light };
}

export interface ContrastCheck {
  readonly description: string;
  readonly foreground: ColorPair;
  readonly background: ColorPair;
  /** WCAG 2 AA: 4.5:1 for normal text, 3:1 for large text (>=24px, or >=19px bold) and for the
   * boundary of a focus indicator against its background. */
  readonly minRatio: 4.5 | 3;
}

export const CONTRAST_CHECKS: ContrastCheck[] = [];

function registerText(
  description: string,
  foreground: ColorPair,
  background: ColorPair,
  minRatio: 4.5 | 3 = 4.5
): void {
  CONTRAST_CHECKS.push({ background, description, foreground, minRatio });
}

/** Every class-role `@theme` token declared in `styles.css`, each named for its role,
 *  paired with the OKLCH swatches it draws in the light and dark schemes. Exported `ColorPair`
 *  constants and `CONTRAST_CHECKS` derive from this table so the stylesheet tokens and contrast
 *  checks share one source of truth. */
export const THEME_COLORS = {
  canvas: pair(P.SLATE_50, P.SLATE_950),
  surface: pair(P.WHITE, P.SLATE_900),
  "surface-recessed": pair(P.WHITE, P.SLATE_950),
  "surface-muted": pair(P.SLATE_100, P.SLATE_800),
  "surface-muted-strong": pair(P.SLATE_200, P.SLATE_700),
  "ink-primary": pair(P.SLATE_900, P.SLATE_100),
  "ink-secondary": pair(P.SLATE_700, P.SLATE_300),
  "ink-muted": pair(P.SLATE_500, P.SLATE_400),
  "ink-muted-strong": pair(P.SLATE_600, P.SLATE_400),
  "ink-disabled": pair(P.SLATE_400, P.SLATE_600),
  "split-action-refused-ink": pair(P.SLATE_400, P.SLATE_500),
  "status-pill-ink": pair(P.SLATE_800, P.SLATE_200),
  line: pair(P.SLATE_200, P.SLATE_800),
  "line-strong": pair(P.SLATE_300, P.SLATE_700),
  "dot-unknown": pair(P.SLATE_400, P.SLATE_500),
  focus: pair(P.SKY_600, P.SKY_400),
  accent: pair(P.SKY_500, P.SKY_400),
  "accent-soft": pair(P.SKY_400, P.SKY_300),
  link: pair(P.SKY_700, P.SKY_400),
  "link-hover": pair(P.SKY_900, P.SKY_300),
  "switch-on": pair(P.SKY_600, P.SKY_500),
  "filter-active-ink": pair(P.SKY_700, P.SKY_300),
  "resize-hover": pair(P.SKY_300, P.SKY_700),
  "callout-info": pair(P.SKY_50, P.SKY_950),
  "callout-info-line": pair(P.SKY_200, P.SKY_900),
  "callout-info-title": pair(P.SKY_950, P.SKY_300),
  "badge-info": pair(P.SKY_100, P.SKY_950),
  "badge-info-ink": pair(P.SKY_800, P.SKY_300),
  "badge-info-raised": pair(P.SKY_100, P.SKY_900),
  "badge-info-hover": pair(P.SKY_200, P.SKY_900),
  "badge-info-outline": pair(P.SKY_300, P.SKY_800),
  "badge-info-edge": pair(P.SKY_200, P.SKY_800),
  danger: pair(P.ROSE_700, P.ROSE_400),
  "danger-hover": pair(P.ROSE_900, P.ROSE_300),
  "danger-hover-line": pair(P.ROSE_300, P.ROSE_800),
  "callout-danger": pair(P.ROSE_50, P.ROSE_950),
  "callout-danger-line": pair(P.ROSE_200, P.ROSE_900),
  "callout-danger-title": pair(P.ROSE_950, P.ROSE_300),
  "badge-danger": pair(P.ROSE_100, P.ROSE_950),
  "badge-danger-ink": pair(P.ROSE_800, P.ROSE_300),
  "badge-danger-raised": pair(P.ROSE_100, P.ROSE_900),
  "badge-danger-hover": pair(P.ROSE_200, P.ROSE_900),
  "diff-removed-ink": pair(P.ROSE_950, P.ROSE_100),
  "dot-danger": pair(P.ROSE_500, P.ROSE_400),
  "code-error": pair(P.WHITE, P.ROSE_950),
  "code-error-ink": pair(P.SLATE_900, P.ROSE_300),
  "warning-ink": pair(P.AMBER_800, P.AMBER_300),
  "warning-line": pair(P.AMBER_700, P.AMBER_400),
  "callout-warning": pair(P.AMBER_50, P.AMBER_950),
  "callout-warning-line": pair(P.AMBER_200, P.AMBER_900),
  "callout-warning-title": pair(P.AMBER_950, P.AMBER_300),
  "badge-warning": pair(P.AMBER_100, P.AMBER_950),
  "badge-warning-raised": pair(P.AMBER_100, P.AMBER_900),
  "search-hit-ink": pair(P.AMBER_950, P.AMBER_100),
  "dot-warning": pair(P.AMBER_500, P.AMBER_400),
  success: pair(P.EMERALD_700, P.EMERALD_400),
  "success-hover": pair(P.EMERALD_900, P.EMERALD_300),
  "success-strong": pair(P.EMERALD_600, P.EMERALD_400),
  "callout-success": pair(P.EMERALD_50, P.EMERALD_950),
  "callout-success-line": pair(P.EMERALD_200, P.EMERALD_900),
  "callout-success-body": pair(P.EMERALD_800, P.EMERALD_300),
  "diff-added": pair(P.EMERALD_100, P.EMERALD_900),
  "diff-added-ink": pair(P.EMERALD_950, P.EMERALD_100),
  "status-connected": pair(P.EMERALD_100, P.EMERALD_950),
  "dot-success": pair(P.EMERALD_500, P.EMERALD_400),
  "chart-empty": pair(P.SLATE_300, P.SLATE_600),
  "chart-target": pair(P.SLATE_500, P.SLATE_300),
  "on-accent": pair(P.WHITE),
  primary: pair(P.SKY_700),
  "primary-hover": pair(P.SKY_800),
  checkbox: pair(P.SKY_600),
  "quote-accent": pair(P.SKY_400),
  "quote-accent-success": pair(P.EMERALD_400),
  "reference-line": pair(P.SKY_300),
  backdrop: pair(P.SLATE_950),
  rail: pair(P.SLATE_950),
  "rail-raised": pair(P.SLATE_800),
  "rail-ink": pair(P.SLATE_100),
  "rail-ink-secondary": pair(P.SLATE_300),
  "rail-ink-muted": pair(P.SLATE_400),
  "rail-accent": pair(P.SKY_300),
  "rail-accent-hover": pair(P.SKY_200),
  "rail-danger": pair(P.ROSE_300),
  "rail-badge": pair(P.SKY_500),
  "rail-needs-you": pair(P.AMBER_500),
  "selection-bar": pair(P.NEUTRAL_900),
  "selection-bar-ink": pair(P.NEUTRAL_100),
  "selection-bar-key-ink": pair(P.NEUTRAL_300),
  "status-triage": pair(P.SKY_100),
  "status-icebox": pair(P.SKY_200),
  "status-backlog": pair(P.SKY_300),
  "status-todo": pair(P.SKY_400),
  "status-in-progress": pair(P.SKY_500),
  "status-testing": pair(P.SKY_700),
  "status-needs-review": pair(P.SKY_800),
  "status-retro": pair(P.SKY_900),
  "status-done": pair(P.SKY_950),
  "status-ink": pair(P.SKY_950),
} as const satisfies Readonly<Record<string, ColorPair>>;

/** The tint tokens a class utility names directly (translucent scrims and rules, no OKLCH
 *  swatch). */
export const THEME_TINTS = ["details-scrim", "split-button-rule", "selection-bar-tint"] as const;

// ---------------------------------------------------------------------------------------------
// Canvas and surfaces
// ---------------------------------------------------------------------------------------------

export const CANVAS = THEME_COLORS.canvas;
export const SURFACE = THEME_COLORS.surface;
export const SURFACE_MUTED = THEME_COLORS["surface-muted"];
export const SURFACE_MUTED_STRONG = THEME_COLORS["surface-muted-strong"];
/** An input recessed inside a `SURFACE` card needs to read as a level below it. */
export const SURFACE_RECESSED = THEME_COLORS["surface-recessed"];

export const surfaceMutedHoverBg = "hover:bg-surface-muted";
export const surfaceMutedStrongBg = "bg-surface-muted-strong";
export const surfaceRecessedBg = "bg-surface-recessed";

// ---------------------------------------------------------------------------------------------
// Text
// ---------------------------------------------------------------------------------------------

export const TEXT_PRIMARY = THEME_COLORS["ink-primary"];
export const TEXT_SECONDARY = THEME_COLORS["ink-secondary"];
export const TEXT_MUTED = THEME_COLORS["ink-muted"];
/** Disabled text is WCAG-exempt (inactive controls, SC 1.4.11) — deliberately not registered. */
export const TEXT_DISABLED = THEME_COLORS["ink-disabled"];
/** `TEXT_MUTED` (slate-500) measures 4.35:1 on `SURFACE_MUTED`'s light shade (slate-100) — under
 * AA. This pairing needs its own, slightly stronger light shade to actually clear 4.5:1. */
export const TEXT_MUTED_ON_SURFACE_MUTED = THEME_COLORS["ink-muted-strong"];

export const textPrimaryOnSurface = "text-ink-primary";
export const textMutedOnCanvas = "text-ink-muted";
export const textPrimaryOnSurfaceMuted = "text-ink-primary";
export const textSecondaryOnSurfaceMuted = "text-ink-secondary";
export const textMutedOnSelectedCard = "text-ink-muted-strong";
/** A toggle already showing secondary text: primary-emphasis on hover (e.g. an editable field's
 * placeholder-affordance button). */
export const textSecondaryHoverToPrimary = "text-ink-secondary hover:text-ink-primary";
/** `SURFACE_MUTED` used as a disabled-state background (e.g. a `<select>` that greys out rather
 * than just dimming its text). */
export const surfaceMutedDisabledBg = "disabled:bg-surface-muted";

registerText("primary text on canvas", TEXT_PRIMARY, CANVAS);
registerText("primary text on surface", TEXT_PRIMARY, SURFACE);
registerText("secondary text on canvas", TEXT_SECONDARY, CANVAS);
registerText("secondary text on surface", TEXT_SECONDARY, SURFACE);
registerText("muted text on canvas", TEXT_MUTED, CANVAS);
registerText("muted text on surface", TEXT_MUTED, SURFACE);
registerText("primary text on surface-muted", TEXT_PRIMARY, SURFACE_MUTED);
registerText("secondary text on surface-muted", TEXT_SECONDARY, SURFACE_MUTED);
registerText("muted text on surface-muted", TEXT_MUTED_ON_SURFACE_MUTED, SURFACE_MUTED);
/** A card whose background switches between `SURFACE` (resting) and a stronger-tinted
 * background (selected/highlighted) reuses this stronger muted shade for both, rather than
 * conditionally swapping the text role with the background. */
registerText("muted text (surface-muted shade) on surface", TEXT_MUTED_ON_SURFACE_MUTED, SURFACE);

// ---------------------------------------------------------------------------------------------
// Borders and focus
// ---------------------------------------------------------------------------------------------

export const BORDER_DEFAULT = THEME_COLORS.line;
export const BORDER_STRONG = THEME_COLORS["line-strong"];
/** The one border-only "identify this state" case in the app: a focus indicator. Registered at
 * 3:1 against both `CANVAS` and `SURFACE`, since a focusable control can sit on either. */
export const FOCUS_ACCENT = THEME_COLORS.focus;
/** A card or row's hover affordance — decorative, not a focus indicator; not registered. */
export const CARD_HOVER_ACCENT = THEME_COLORS["accent-soft"];
/** An outline button or input's hover affordance — decorative; not registered. */
export const CONTROL_HOVER_ACCENT = THEME_COLORS.accent;

/** A plain (non-accent) hover affordance on an editable field that otherwise has no border,
 * e.g. an inline title showing its editability on hover without a persistent outline. */
export const borderStrongHover = "hover:border-line-strong";
export const focusBorder = "focus:border-focus";
/** `focusBorder` for a wrapper that paints the field of the control focused inside it. */
export const focusWithinBorder = "focus-within:border-focus";
export const focusRing = "focus:ring-focus";
/** `focusVisibleRing` drawn on a mark inside its control (a `group`): the rewrite badge's pill,
 *  whose button is a larger tap target around it. */
export const groupFocusVisibleRing = "group-focus-visible:ring-2 group-focus-visible:ring-focus";
/** `focusVisibleRing` for a wrapper whose focusable control is invisible inside it (e.g. a
 * native `<select>` laid over a badge): the ring shows on the wrapper when the control has
 * keyboard focus. */
export const hasFocusVisibleRing = "has-focus-visible:ring-focus";
export const cardHoverBorder = "hover:border-accent-soft";
/** The `cardHoverBorder` accent while the button can be pressed: `not-refused:` (`styles.css`)
 *  skips a `disabled` button and one held with `aria-disabled` alike, so it pairs with a button
 *  dimmed by `disabled:` classes and with one dimmed by `refused:` classes. */
export const enabledCardHoverBorder = "not-refused:hover:border-accent-soft";
export const controlHoverBorder = "hover:border-accent";
/** The pressed chip's mark under forced colours, where the system draws every chip's fill and
 * border alike. The system's text colour gives the selected chip a visible outline. */
export const forcedColorsPressedOutline =
  "forced-colors:aria-pressed:outline-2 forced-colors:aria-pressed:outline-offset-2 forced-colors:aria-pressed:outline-[CanvasText]";

registerText("focus ring on canvas", FOCUS_ACCENT, CANVAS, 3);
registerText("focus ring on surface", FOCUS_ACCENT, SURFACE, 3);

// ---------------------------------------------------------------------------------------------
// Links, danger, success
// ---------------------------------------------------------------------------------------------

export const LINK = THEME_COLORS.link;
export const LINK_HOVER = THEME_COLORS["link-hover"];
export const DANGER_TEXT = THEME_COLORS.danger;
export const DANGER_HOVER_TEXT = THEME_COLORS["danger-hover"];
export const DANGER_HOVER_BORDER = THEME_COLORS["danger-hover-line"];
export const SUCCESS_TEXT = THEME_COLORS.success;
export const SUCCESS_HOVER_TEXT = THEME_COLORS["success-hover"];

export const dangerHoverText = "hover:text-danger-hover";
export const dangerHoverBorder = "hover:border-danger-hover-line";
export const successText = "text-success";
export const successHoverText = "hover:text-success-hover";
/** A secondary/outline control that jumps straight to `DANGER_TEXT`'s own shades on hover
 * (stronger than `dangerHoverText`'s emphasis tier, e.g. "remove this row"). */
export const hoverToDangerText = "hover:text-danger";

registerText("link on surface", LINK, SURFACE);
registerText("link hover on surface", LINK_HOVER, SURFACE);
registerText("link on canvas", LINK, CANVAS);
registerText("link hover on canvas", LINK_HOVER, CANVAS);
registerText("danger text on surface", DANGER_TEXT, SURFACE);
registerText("danger text on canvas", DANGER_TEXT, CANVAS);
registerText("success text on surface", SUCCESS_TEXT, SURFACE);
registerText("success text on canvas", SUCCESS_TEXT, CANVAS);

/**
 * A single light-to-dark lifecycle scale, independent of the page's background: one row per
 * issue status, holding the rendered class string of its tokens and, beside it, the
 * `THEME_COLORS` pairs of those two tokens, which the contrast check registers. The class
 * string stays a static literal (Tailwind's scanner reads this file as text), so the row is what
 * ties `bg-status-testing text-on-accent` to `THEME_COLORS["status-testing"]` and
 * `THEME_COLORS["on-accent"]`: a shade changes in `THEME_COLORS` and `styles.css`, not here, and
 * a status with no row of its own is a type error rather than an unstyled chip.
 */
const ISSUE_STATUS_SCALE: Record<IssueStatus, readonly [string, ColorPair, ColorPair]> = {
  triage: [
    "bg-status-triage text-status-ink",
    THEME_COLORS["status-triage"],
    THEME_COLORS["status-ink"],
  ],
  icebox: [
    "bg-status-icebox text-status-ink",
    THEME_COLORS["status-icebox"],
    THEME_COLORS["status-ink"],
  ],
  backlog: [
    "bg-status-backlog text-status-ink",
    THEME_COLORS["status-backlog"],
    THEME_COLORS["status-ink"],
  ],
  todo: ["bg-status-todo text-status-ink", THEME_COLORS["status-todo"], THEME_COLORS["status-ink"]],
  in_progress: [
    "bg-status-in-progress text-status-ink",
    THEME_COLORS["status-in-progress"],
    THEME_COLORS["status-ink"],
  ],
  testing: [
    "bg-status-testing text-on-accent",
    THEME_COLORS["status-testing"],
    THEME_COLORS["on-accent"],
  ],
  needs_review: [
    "bg-status-needs-review text-on-accent",
    THEME_COLORS["status-needs-review"],
    THEME_COLORS["on-accent"],
  ],
  retro: [
    "bg-status-retro text-on-accent",
    THEME_COLORS["status-retro"],
    THEME_COLORS["on-accent"],
  ],
  done: ["bg-status-done text-on-accent", THEME_COLORS["status-done"], THEME_COLORS["on-accent"]],
};
/** The class string of each row, which is all a chip needs. Written out rather than derived,
 *  because `Object.fromEntries` answers a string-keyed map and recovering the nine keys from
 *  it takes an assertion — the thing this scale is typed to avoid. */
export const issueStatusScale: Record<IssueStatus, string> = {
  triage: ISSUE_STATUS_SCALE.triage[0],
  icebox: ISSUE_STATUS_SCALE.icebox[0],
  backlog: ISSUE_STATUS_SCALE.backlog[0],
  todo: ISSUE_STATUS_SCALE.todo[0],
  in_progress: ISSUE_STATUS_SCALE.in_progress[0],
  testing: ISSUE_STATUS_SCALE.testing[0],
  needs_review: ISSUE_STATUS_SCALE.needs_review[0],
  retro: ISSUE_STATUS_SCALE.retro[0],
  done: ISSUE_STATUS_SCALE.done[0],
};
for (const [status, [, background, foreground]] of Object.entries(ISSUE_STATUS_SCALE))
  registerText(`issue status scale: ${status}`, foreground, background);
export const tableFilterActive = "bg-badge-info-raised text-filter-active-ink";
registerText(
  "active table filter",
  THEME_COLORS["filter-active-ink"],
  THEME_COLORS["badge-info-raised"]
);
export const tableResizeActive = "bg-accent";
export const tableResizeHover = "hover:bg-resize-hover";
/** `linkText`, unqualified, also renders directly inside a `SURFACE_MUTED`/`SURFACE_RECESSED`
 * container in several places (an unfurled reference card, a Conversation turn's recessed quote
 * box) — `LINK` is a single fixed pair, so these are the same values already checked above, just
 * against a background that wasn't yet registered. */
registerText("link on surface-muted", LINK, SURFACE_MUTED);
registerText("link on surface-recessed", LINK, SURFACE_RECESSED);
registerText("secondary text on surface-recessed", TEXT_SECONDARY, SURFACE_RECESSED);
registerText("muted text on surface-recessed", TEXT_MUTED, SURFACE_RECESSED);

// ---------------------------------------------------------------------------------------------
// Callouts (border + background + title/body text triplets)
// ---------------------------------------------------------------------------------------------

export const CALLOUT_DANGER_BORDER = THEME_COLORS["callout-danger-line"];
export const CALLOUT_DANGER_BG = THEME_COLORS["callout-danger"];
export const CALLOUT_DANGER_TEXT = THEME_COLORS["callout-danger-title"];
export const CALLOUT_WARNING_BORDER = THEME_COLORS["callout-warning-line"];
export const CALLOUT_WARNING_BG = THEME_COLORS["callout-warning"];
export const CALLOUT_WARNING_TEXT = THEME_COLORS["callout-warning-title"];
export const CALLOUT_SUCCESS_BORDER = THEME_COLORS["callout-success-line"];
export const CALLOUT_SUCCESS_BG = THEME_COLORS["callout-success"];
export const CALLOUT_SUCCESS_TEXT = THEME_COLORS["success-hover"];
export const CALLOUT_INFO_BORDER = THEME_COLORS["callout-info-line"];
export const CALLOUT_INFO_BG = THEME_COLORS["callout-info"];
export const CALLOUT_INFO_TITLE_TEXT = THEME_COLORS["callout-info-title"];
/** Standalone warning/orphaned-anchor text that isn't inside a bordered callout box. */
export const INLINE_WARNING_TEXT = THEME_COLORS["warning-ink"];

export const calloutSuccessBorder = "border-callout-success-line";
export const calloutSuccessBg = "bg-callout-success";
export const calloutSuccessText = "text-success-hover";
/** The answered ask's quoted anchor and "who answered" timestamp inside the success callout —
 * `SUGGESTION_ADDED_TEXT`'s exact shades, reused here under their own name because this is a
 * different semantic role (callout body text, not a suggestion diff) even though the values
 * happen to coincide. */
export const CALLOUT_SUCCESS_BODY_TEXT = THEME_COLORS["callout-success-body"];
export const CALLOUT_SUCCESS_TIMESTAMP_TEXT = THEME_COLORS.success;
export const calloutSuccessBodyText = "text-callout-success-body";
export const calloutSuccessTimestampText = "text-success";
/** A blockquote's left-border accent stripe: purely decorative (2px, no text), so it stays one
 * fixed shade in both schemes rather than a scheme-switching role. */
export const quoteAccentBorder = "border-quote-accent";
export const successQuoteAccentBorder = "border-quote-accent-success";
/** A quoted anchor's body text (the quote itself, not the callout around it) — a recurring
 * pair distinct from `TEXT_SECONDARY`/`TEXT_MUTED` (AskCard, CommentsTab, and Composer all use
 * it verbatim for their anchor blockquotes). */
export const QUOTE_BODY_TEXT = THEME_COLORS["ink-muted-strong"];
export const quoteBodyText = "text-ink-muted-strong";
/** An ask's question as the card draws it: its first paragraph, which is the decision, in the
 *  card's question type, and every paragraph after it - the facts and the recommendation a
 *  question that stands alone carries - a step down, in body type and `TEXT_SECONDARY`, so the
 *  decision reads first. */
export const askQuestionProse =
  "[&_p]:my-0 [&_p+p]:mt-2 [&_p:not(:first-child)]:text-sm [&_p:not(:first-child)]:leading-6 [&_p:not(:first-child)]:font-normal [&_p:not(:first-child)]:text-ink-secondary";
/** A selected/active card's accent border and background — `CALLOUT_INFO_BG`'s shades reused
 * for the fill, with a slightly bolder sky-500/400 border than `FOCUS_ACCENT` uses for a focus
 * ring (this is a resting selected state, not a focus indicator). */
export const SELECTED_CARD_BORDER = THEME_COLORS.accent;
export const SELECTED_CARD_BG = THEME_COLORS["callout-info"];
/** Option descriptions need a stronger muted role to clear AA on selected sky cards. */
export const TEXT_OPTION_DESCRIPTION = THEME_COLORS["ink-muted-strong"];
export const selectedCardBorder = "border-accent";
export const selectedCardBg = "bg-callout-info";
export const textOptionDescription = "text-ink-muted-strong";
/** A native checkbox's `accent-color` fill: fixed, not paired — accent-color has no reliable
 * scheme-variant support across browsers, and sky-600 already reads fine on either scheme's
 * checkbox chrome. */
export const checkboxAccent = "text-checkbox";
/** A drag handle's grip bar: `BORDER_STRONG`'s shades used as a background fill rather than a
 * border — purely decorative, no contrast check applies. */
export const dragHandleBg = "bg-line-strong";
/** A high-emphasis line (e.g. the original question) inside a success callout — `TEXT_PRIMARY`
 * rendered on `CALLOUT_SUCCESS_BG` rather than on `CANVAS`/`SURFACE`. */
export const textPrimaryOnSuccessCallout = "text-ink-primary";
export const calloutInfoBorder = "border-callout-info-line";
export const calloutInfoBg = "bg-callout-info";
export const calloutInfoTitleText = "text-callout-info-title";
export const inlineWarningText = "text-warning-ink";

registerText("danger callout text", CALLOUT_DANGER_TEXT, CALLOUT_DANGER_BG);
registerText("warning callout text", CALLOUT_WARNING_TEXT, CALLOUT_WARNING_BG);
registerText("success callout text", CALLOUT_SUCCESS_TEXT, CALLOUT_SUCCESS_BG);
registerText("primary text on success callout", TEXT_PRIMARY, CALLOUT_SUCCESS_BG);
registerText("success callout body text", CALLOUT_SUCCESS_BODY_TEXT, CALLOUT_SUCCESS_BG);
registerText("success callout timestamp text", CALLOUT_SUCCESS_TIMESTAMP_TEXT, CALLOUT_SUCCESS_BG);
registerText("quote body text on surface", QUOTE_BODY_TEXT, SURFACE);
registerText("info callout title text", CALLOUT_INFO_TITLE_TEXT, CALLOUT_INFO_BG);
registerText("inline warning text on surface", INLINE_WARNING_TEXT, SURFACE);
/** The text colours a mark draws over `SURFACE_MUTED`, the ground of a pill: a result's Pass and
 *  Fail, a check's state and a requirement's gap. Each mark gives its words one text colour, and
 *  never a second one on the element that already names one. */
registerText("success text on surface-muted", SUCCESS_TEXT, SURFACE_MUTED);
registerText("danger text on surface-muted", DANGER_TEXT, SURFACE_MUTED);
registerText("inline warning text on surface-muted", INLINE_WARNING_TEXT, SURFACE_MUTED);
/** `CALLOUT_INFO_BG` also backs the composer form and a selected margin card (`selectedCardBg`
 * reuses its exact shades under its own name), so primary, secondary, and stronger muted text
 * roles need contrast checks.
 */
registerText("primary text on callout-info", TEXT_PRIMARY, CALLOUT_INFO_BG);
registerText("secondary text on callout-info", TEXT_SECONDARY, CALLOUT_INFO_BG);
registerText(
  "muted text (surface-muted shade) on callout-info",
  TEXT_MUTED_ON_SURFACE_MUTED,
  CALLOUT_INFO_BG
);
registerText("quote body text on callout-info", QUOTE_BODY_TEXT, CALLOUT_INFO_BG);
registerText("inline warning text on callout-info", INLINE_WARNING_TEXT, CALLOUT_INFO_BG);
registerText("success text on callout-info", SUCCESS_TEXT, CALLOUT_INFO_BG);
registerText("danger text on callout-info", DANGER_TEXT, CALLOUT_INFO_BG);
registerText("link on callout-info", LINK, CALLOUT_INFO_BG);
registerText("primary text on selected card", TEXT_PRIMARY, SELECTED_CARD_BG);
registerText("option description text on selected card", TEXT_OPTION_DESCRIPTION, SELECTED_CARD_BG);
registerText("link text on selected card", LINK, SELECTED_CARD_BG);
/** The reference picker's rows wear it on the list's own recessed surface as well as on the
 *  fill of the highlighted row (`RefPickerList`), so the detail line reads the same either
 *  way. */
registerText(
  "option description text on surface-recessed",
  TEXT_OPTION_DESCRIPTION,
  SURFACE_RECESSED
);

// ---------------------------------------------------------------------------------------------
// Architecture tree: component fill bars and the trust outline
// ---------------------------------------------------------------------------------------------

/** A component's fill bar (`done/total`): the gray track is `SURFACE_MUTED_STRONG` on the row's
 * `SURFACE` card; the fill inside it is `SUCCESS_TEXT`'s shades, a UI boundary against the track
 * (3:1, like the focus ring). A component whose work is all done — and whose non-external
 * descendants all have work — renders the whole bar `progressFillDone`, a boundary against the
 * card itself. */
export const PROGRESS_TRACK = SURFACE_MUTED_STRONG;
export const PROGRESS_FILL = SUCCESS_TEXT;
export const PROGRESS_FILL_DONE = THEME_COLORS["success-strong"];
/** The hatched (dashed) outline every row wears while the model is not to be trusted — the last
 * import failed or the source has not been checked for two ticker intervals — paired with
 * `border-dashed`; a boundary against the row's card. */
export const TRUST_WARNING_BORDER = THEME_COLORS["warning-line"];

export const progressTrack = "bg-surface-muted-strong";
export const progressFill = "bg-success";
export const progressFillDone = "bg-success-strong";
export const trustWarningBorder = "border-warning-line";

registerText("progress fill on its track", PROGRESS_FILL, PROGRESS_TRACK, 3);
registerText("finished progress bar on surface", PROGRESS_FILL_DONE, SURFACE, 3);
registerText("trust warning outline on surface", TRUST_WARNING_BORDER, SURFACE, 3);
registerText("trust warning outline on canvas", TRUST_WARNING_BORDER, CANVAS, 3);

/** A decision its maker was unsure of: amber text and an amber rule on the leading edge, on the
 * Decisions tab's `Unsure:` paragraph and on the margin card beside a spec block it shaped, so a
 * reader sees which of the agent's choices it was not sure of. The text is a 4.5:1 pair on the
 * panel's surface and the rule a 3:1 boundary against it. */
export const DECISION_UNSURE_TEXT = THEME_COLORS["warning-ink"];
export const DECISION_UNSURE_BORDER = THEME_COLORS["warning-line"];
export const decisionUnsureText = "text-warning-ink";
export const decisionUnsureBorder = "border-l-warning-line";
export const decisionUnsureAccent = `${decisionUnsureBorder} ${decisionUnsureText}`;

registerText("decision unsure text on surface", DECISION_UNSURE_TEXT, SURFACE);
registerText("decision unsure rule on surface", DECISION_UNSURE_BORDER, SURFACE, 3);

// ---------------------------------------------------------------------------------------------
// Suggestion and version diffs
// ---------------------------------------------------------------------------------------------

export const SUGGESTION_ADDED_BG = THEME_COLORS["callout-success"];
export const SUGGESTION_ADDED_TEXT = THEME_COLORS["callout-success-body"];
export const SUGGESTION_REMOVED_BG = THEME_COLORS["callout-danger"];
export const SUGGESTION_REMOVED_TEXT = THEME_COLORS["badge-danger-ink"];
export const DIFF_ADDED_BG = THEME_COLORS["diff-added"];
export const DIFF_ADDED_TEXT = THEME_COLORS["diff-added-ink"];
export const DIFF_REMOVED_BG = THEME_COLORS["badge-danger-raised"];
export const DIFF_REMOVED_TEXT = THEME_COLORS["diff-removed-ink"];

export const suggestionAddedBg = "bg-callout-success";
export const suggestionAddedText = "text-callout-success-body";
export const suggestionRemovedBg = "bg-callout-danger";
export const suggestionRemovedText = "text-badge-danger-ink";
export const diffAddedBg = "bg-diff-added";
export const diffAddedText = "text-diff-added-ink";
export const diffRemovedBg = "bg-badge-danger-raised";
export const diffRemovedText = "text-diff-removed-ink";

registerText("suggestion-added text", SUGGESTION_ADDED_TEXT, SUGGESTION_ADDED_BG);
registerText("suggestion-removed text", SUGGESTION_REMOVED_TEXT, SUGGESTION_REMOVED_BG);
registerText("diff-added text", DIFF_ADDED_TEXT, DIFF_ADDED_BG);
registerText("diff-removed text", DIFF_REMOVED_TEXT, DIFF_REMOVED_BG);

export const SEARCH_HIT_BG = THEME_COLORS["badge-warning"];
export const SEARCH_HIT_TEXT = THEME_COLORS["search-hit-ink"];
export const searchHitBg = "bg-badge-warning";
export const searchHitText = "text-search-hit-ink";

registerText("search hit text", SEARCH_HIT_TEXT, SEARCH_HIT_BG);

// ---------------------------------------------------------------------------------------------
// Badges (urgency, primary-artifact, connection status)
// ---------------------------------------------------------------------------------------------

export const BADGE_BLOCKING_BG = THEME_COLORS["badge-danger"];
export const BADGE_BLOCKING_TEXT = THEME_COLORS["badge-danger-ink"];
export const BADGE_HIGH_BG = THEME_COLORS["badge-warning"];
export const BADGE_HIGH_TEXT = THEME_COLORS["warning-ink"];
export const BADGE_MED_BG = THEME_COLORS["badge-info"];
export const BADGE_MED_TEXT = THEME_COLORS["badge-info-ink"];
export const BADGE_LOW_BG = SURFACE_MUTED;
export const BADGE_LOW_TEXT = TEXT_SECONDARY;
export const BADGE_PRIMARY_BG = THEME_COLORS["badge-info"];
export const BADGE_PRIMARY_TEXT = THEME_COLORS["badge-info-ink"];

export const badgeHigh = {
  bg: "bg-badge-warning",
  text: "text-warning-ink",
};
export const badgeMed = {
  bg: "bg-badge-info",
  text: "text-badge-info-ink",
};
export const badgeLow = {
  bg: "bg-surface-muted",
  text: "text-ink-secondary",
};
export const badgePrimary = {
  bg: "bg-badge-info",
  text: "text-badge-info-ink",
};
/** The ask card's rewrite badge is a control (it shows the original wording, or tries a failed
 *  rewrite again), so each tone it wears darkens one step under the pointer. Decorative fills
 *  behind the badge's own registered text pairs; the hover shades keep the same text. */
export const badgePrimaryHoverBg = "hover:bg-badge-info-hover";
export const badgeBlockingHoverBg = "hover:bg-badge-danger-hover";
registerText(
  "primary badge text on its hover",
  BADGE_PRIMARY_TEXT,
  THEME_COLORS["badge-info-hover"]
);
registerText(
  "blocking badge text on its hover",
  BADGE_BLOCKING_TEXT,
  THEME_COLORS["badge-danger-hover"]
);

/** Priority is the only badge that uses a geometric tag rather than a pill. P2 and P3 stay
 * neutral so only genuinely urgent work competes with an ask's urgency accent. */
export const priorityBadge = [badgeBlocking, badgeHigh, badgeLow, badgeLow] as const;

/** Ask cards use a left border for urgency, keeping the distinction visible without spending
 * space in the card's content flow. */
export const askUrgencyBlockingBorder = "border-l-dot-danger";
export const askUrgencyHighBorder = "border-l-dot-warning";
export const askUrgencyMedBorder = "border-l-accent";
export const askUrgencyLowBorder = "border-l-ink-disabled";
/** Reusable urgency accents for cards that need priority without adding another chip to the
 * content flow. */
export const askUrgencyAccent = {
  blocking: askUrgencyBlockingBorder,
  high: askUrgencyHighBorder,
  low: askUrgencyLowBorder,
  med: askUrgencyMedBorder,
} as const;
/** A decision (`:::ask`) block rendered inside a document: the inbox card's left accent above,
 * plus a faint tint of the same hue on the card body so the block reads as a decision before its
 * pill is read. The three urgent tints are the danger/warning/info callout backgrounds; low
 * urgency has no hue of its own and sits on the recessed surface. Its muted text uses the
 * stronger `TEXT_MUTED_ON_SURFACE_MUTED` shade because plain `TEXT_MUTED` measures under AA on
 * the amber tint; its malformed notice is `dangerText`. */
export const askBlockTint = {
  blocking: calloutDangerBg,
  high: calloutWarningBg,
  low: surfaceRecessedBg,
  med: calloutInfoBg,
} as const;
/** The urgency pill on that tinted card, also the composer's urgency picker. The badge tones'
 * dark backgrounds are the same `*-950` shades as the tint, so a pill built from `badge*` would
 * vanish in dark mode; these lift the pill one step to `*-900` on dark and keep the badge text.
 * Low sits on the recessed surface and keeps the plain badge. */
export const ASK_BLOCK_PILL_BLOCKING_BG = THEME_COLORS["badge-danger-raised"];
export const ASK_BLOCK_PILL_HIGH_BG = THEME_COLORS["badge-warning-raised"];
export const ASK_BLOCK_PILL_MED_BG = THEME_COLORS["badge-info-raised"];
export const askBlockPill = {
  blocking: { bg: "bg-badge-danger-raised", text: badgeBlocking.text },
  high: { bg: "bg-badge-warning-raised", text: badgeHigh.text },
  low: badgeLow,
  med: { bg: "bg-badge-info-raised", text: badgeMed.text },
} as const;

registerText("primary text on danger callout", TEXT_PRIMARY, CALLOUT_DANGER_BG);
registerText("primary text on warning callout", TEXT_PRIMARY, CALLOUT_WARNING_BG);
registerText("primary text on surface-recessed", TEXT_PRIMARY, SURFACE_RECESSED);
registerText(
  "muted text (surface-muted shade) on danger callout",
  TEXT_MUTED_ON_SURFACE_MUTED,
  CALLOUT_DANGER_BG
);
registerText(
  "muted text (surface-muted shade) on warning callout",
  TEXT_MUTED_ON_SURFACE_MUTED,
  CALLOUT_WARNING_BG
);
registerText(
  "muted text (surface-muted shade) on surface-recessed",
  TEXT_MUTED_ON_SURFACE_MUTED,
  SURFACE_RECESSED
);
registerText("decision pill: blocking", BADGE_BLOCKING_TEXT, ASK_BLOCK_PILL_BLOCKING_BG);
registerText("decision pill: high", BADGE_HIGH_TEXT, ASK_BLOCK_PILL_HIGH_BG);
registerText("decision pill: med", BADGE_MED_TEXT, ASK_BLOCK_PILL_MED_BG);
registerText("danger text on danger callout", DANGER_TEXT, CALLOUT_DANGER_BG);
registerText("danger text on warning callout", DANGER_TEXT, CALLOUT_WARNING_BG);
registerText("danger text on surface-recessed", DANGER_TEXT, SURFACE_RECESSED);
/** The issue header's Status pick is a neutral control: its solid dot carries the state signal
 * while its label remains readable without requiring users to distinguish hues. */
export const STATUS_PILL_BG = THEME_COLORS["surface-muted"];
export const STATUS_PILL_TEXT = THEME_COLORS["status-pill-ink"];
export const statusPill = {
  bg: "bg-surface-muted",
  text: "text-status-pill-ink",
};
/** Decorative status-state dot inside `statusPill`; the adjacent selected value is its label. */
export const statusPillDot = "bg-ink-muted";

registerText("issue-status pill", STATUS_PILL_TEXT, STATUS_PILL_BG);

/** Outlined approval states remain distinct from filled status and label pills. */
export const approvalPill = {
  approved: "border-success text-success",
  awaiting: "border-warning-line text-warning-ink",
  changes_requested: "border-danger text-danger",
  draft: "border-dashed border-line-strong text-ink-secondary",
  stale: "border-warning-line text-warning-ink",
} as const;

registerText("approved approval pill", SUCCESS_TEXT, SURFACE);
registerText("awaiting approval pill", BADGE_HIGH_TEXT, SURFACE);
registerText("changes-requested approval pill", DANGER_TEXT, SURFACE);
registerText("stale approval pill", BADGE_HIGH_TEXT, SURFACE);

registerText("urgency:blocking badge", BADGE_BLOCKING_TEXT, BADGE_BLOCKING_BG);
registerText("urgency:high badge", BADGE_HIGH_TEXT, BADGE_HIGH_BG);
registerText("urgency:med badge", BADGE_MED_TEXT, BADGE_MED_BG);
registerText("urgency:low badge", BADGE_LOW_TEXT, BADGE_LOW_BG);
registerText("primary-artifact badge", BADGE_PRIMARY_TEXT, BADGE_PRIMARY_BG);
/** `badgeMed.text` (identical to `BADGE_MED_TEXT`) also renders standalone, without its own
 * `badgeMed.bg`, on top of an ambient `SURFACE`/`SURFACE_RECESSED` container - a reference chip
 * and a selection-menu action button both do this (`referencePillBorder`'s doc comment already
 * notes the reuse). */
registerText("badge text on surface", BADGE_MED_TEXT, SURFACE);
registerText("badge text on surface-recessed", BADGE_MED_TEXT, SURFACE_RECESSED);

export const STATUS_CONNECTED_BG = THEME_COLORS["status-connected"];
export const STATUS_CONNECTED_TEXT = THEME_COLORS["callout-success-body"];
export const STATUS_CONNECTING_BG = THEME_COLORS["badge-warning"];
export const STATUS_CONNECTING_TEXT = THEME_COLORS["warning-ink"];
export const STATUS_OFFLINE_BG = SURFACE_MUTED_STRONG;
export const STATUS_OFFLINE_TEXT = TEXT_SECONDARY;

registerText("connected pill", STATUS_CONNECTED_TEXT, STATUS_CONNECTED_BG);
registerText("connecting pill", STATUS_CONNECTING_TEXT, STATUS_CONNECTING_BG);
registerText("offline pill", STATUS_OFFLINE_TEXT, STATUS_OFFLINE_BG);

/** A live connection-status dot: fixed, solid fill per state, unlike the pale
 * `STATUS_CONNECTED_BG`/`STATUS_OFFLINE_BG` pill palettes above (a pill holds text and needs a
 * light background for contrast; a dot holds no text and needs a solid fill to stay visible at a
 * few pixels wide). Decorative — no contrast check applies, since the adjacent `sr-only` text
 * carries the accessible label. */
export const connectionDotConnected = "bg-dot-success";
export const connectionDotConnecting = "bg-dot-warning";
export const connectionDotOffline = "bg-dot-unknown";
export const connectionDotFailed = "bg-dot-danger";

/** The Inbox row's unread mark: a small filled dot beside a thread whose newest write the
 *  reader has not read. Like `liveDotBg` it carries no label text of its own, so it takes a
 *  saturated fill to stay legible at that size, and the row's own bold title says the same
 *  thing without colour. Decorative - the dot is labelled `Unread` - so no contrast check
 *  applies. */
export const unreadDotBg = "bg-accent";
// ---------------------------------------------------------------------------------------------
// Buttons and inputs
// ---------------------------------------------------------------------------------------------

export const PRIMARY_BUTTON_DISABLED_BG = THEME_COLORS["line-strong"];
/** A primary button that cannot be pressed, `disabled` or refused with `aria-disabled` (the
 * `refused:` variant, `styles.css`): slate-700 on slate-300 (slate-300 on slate-700 in dark),
 * 6.97:1 either way, since its label may be the only thing on screen saying why. */
export const primaryButtonDisabled =
  "refused:cursor-not-allowed refused:bg-line-strong refused:text-ink-secondary";
/** The whole primary button `components/RefusableButton.tsx` draws: shape, colours, the hover
 *  while it can be pressed and the look while it cannot. */
export const primaryButton = `rounded-lg px-3 py-2 text-sm font-semibold ${primaryButtonBg} ${primaryButtonEnabledHoverBg} ${primaryButtonDisabled}`;

registerText("primary button text (resting)", THEME_COLORS["on-accent"], THEME_COLORS.primary);
registerText(
  "primary button text (hover)",
  THEME_COLORS["on-accent"],
  THEME_COLORS["primary-hover"]
);
registerText(
  "primary button text (disabled or refused)",
  THEME_COLORS["ink-secondary"],
  PRIMARY_BUTTON_DISABLED_BG
);

/** `secondaryButtonHoverBorder` and `secondaryButtonDisabledText` for a box a button draws inside
 *  itself, as the priorities' trigger draws its "+" square inside its hit area: keyed to the
 *  button, which carries `group`, since `refused:` tests the element it is on and the box is
 *  never `disabled` or refused itself. */
export const secondaryButtonGroupHoverBorder = "group-not-refused:group-hover:border-accent";
export const secondaryButtonGroupDisabledText = "group-refused:text-ink-disabled";

/** The split button (`components/SplitButton.tsx`): one control in two halves, its
 *  action and the chevron that opens the card's other actions, with a thin rule between them.
 *  While the action can be pressed the control is the primary fill with a light rule; while it
 *  cannot (no option picked yet) the control is an outline, the action in the disabled shade
 *  and the chevron in secondary text, live, since the menu's actions wait on no answer. The
 *  frame's border is drawn in both states, the fill's own colour while live, so the control
 *  keeps its size. The rules are 1 px decorative lines, so no contrast check applies. */
export const splitButtonLiveFrame = "border-primary";
export const splitButtonRefusedFrame = "border-line-strong bg-surface";
export const splitButtonRule = "bg-split-button-rule";
export const splitButtonRuleRefused = "bg-line-strong";
/** The action half while it is disabled or refused: the disabled shade, which WCAG does not hold
 *  to a contrast ratio (SC 1.4.3 exempts an inactive control), so it is written under `refused:`. */
export const splitButtonRefusedAction =
  "refused:cursor-not-allowed refused:text-split-action-refused-ink";
export const splitButtonRefusedLive = "text-ink-secondary hover:bg-surface-muted";
registerText("split button chevron while the action is refused", TEXT_SECONDARY, SURFACE);
registerText(
  "split button chevron on its hover while the action is refused",
  TEXT_SECONDARY,
  SURFACE_MUTED
);
/** The rewrite badge while it shows the original wording: the Rewritten badge's own blue as an
 *  outline, so it reads as the same control pressed rather than as a busy state. */
export const badgePrimaryOutline =
  "border border-badge-info-outline text-badge-info-ink hover:bg-callout-info";
registerText("primary outline badge text on surface", BADGE_PRIMARY_TEXT, SURFACE);
/** The Rewritten badge's own edge: a 1 px rule a step darker than its fill, so the badge keeps
 *  its shape on a tinted surface (a selected comment, a decision block) where the fill alone is
 *  almost the tint. Decorative; the badge's text pair is registered above. */
export const badgePrimaryEdge = "border-badge-info-edge";

/** A menu item's fill while the pointer or the focus is on it, and the rule between a menu's
 *  groups (the card's actions menu). A refused item (`aria-disabled`, so it keeps the focus and
 *  its tooltip says why) takes the disabled shade and lights under neither. */
export const menuItemActiveBg = "not-refused:hover:bg-surface-muted focus-visible:bg-surface-muted";
export const menuItemRefusedText = "refused:cursor-default refused:text-ink-disabled";
export const menuRule = "bg-line";

/** The bar over words a reader selected in an ask, a comment or a message
 *  (`features/threads/SelectedWordsBar.tsx`): the document editor's own selection bar
 *  (`.dispatch-action-bar`, `@legion/proof-editor`'s `lib.css`, `#1f1f1f` under `#f5f5f5`) drawn
 *  again in the palette's nearest shades, the same neutral charcoal pill in either scheme, with
 *  each action's key in a faint chip beside its name, as the card's menu draws its keys. The
 *  chip's fill is a white tint over the pill, so its text is measured against the pill. */
export const selectionBarBg = "border-selection-bar-tint bg-selection-bar";
/** The bar's lift: `--color-contents-shadow`, black at 20%, the editor bar's own shadow. */
export const selectionBarShadow = "shadow-[0_6px_18px_var(--color-contents-shadow)]";
export const selectionBarText = "text-selection-bar-ink";
export const selectionBarKey = "bg-selection-bar-tint text-selection-bar-key-ink";
export const selectionBarButtonHoverBg = "hover:bg-selection-bar-tint";
registerText(
  "selection bar action",
  THEME_COLORS["selection-bar-ink"],
  THEME_COLORS["selection-bar"]
);
registerText(
  "selection bar key",
  THEME_COLORS["selection-bar-key-ink"],
  THEME_COLORS["selection-bar"]
);

/** A text box that grows with its text up to half the height of the window (`field-sizing`), and
 *  past that scrolls. Below `xl` where a pointer is coarse, the touch floor's `min-height: 44px`
 *  replaces the box's own `min-h-24` and is one line tall. `field-sizing: content` ignores `rows`,
 *  so an empty box is drawn one line tall, even with a placeholder in WebKit. The two-line
 *  minimum uses `touch-floor` (`styles.css`), so it and the floor switch together at every
 *  default font size. The minimum is `!important` because the floor is in no cascade layer,
 *  and `1rem + 2px` accounts for `MentionField`'s `py-2` and `border`. With a mouse alone the
 *  box keeps its own `min-h-24`. */
export const growingField =
  "field-sizing-content max-h-[50vh] touch-floor:min-h-[calc(2lh+1rem+2px)]!";

// ---------------------------------------------------------------------------------------------
// The navigation rail: a deliberately constant-dark surface (unlike everything else in this
// file, it does not vary with `prefers-color-scheme` — it is a fixed brand rail, the same
// design GitHub/Linear/Notion use for their sidebars). Its class strings are in
// `shell-classes.ts`; their contrast is still registered here so a future rail color change
// can't silently drop below AA.
// ---------------------------------------------------------------------------------------------

registerText("rail primary text", THEME_COLORS["rail-ink"], THEME_COLORS.rail);
registerText("rail secondary text", THEME_COLORS["rail-ink-secondary"], THEME_COLORS.rail);
registerText("rail muted text", THEME_COLORS["rail-ink-muted"], THEME_COLORS.rail);
registerText("rail link text", THEME_COLORS["rail-accent"], THEME_COLORS.rail);
registerText("rail error text", THEME_COLORS["rail-danger"], THEME_COLORS.rail);
registerText("rail unread-count badge text", THEME_COLORS.rail, THEME_COLORS["rail-badge"]);
registerText("rail needs-you badge text", THEME_COLORS.rail, THEME_COLORS["rail-needs-you"]);
/** `railActiveBg` (a nav item's selected/hover state) is a lighter shade than the base rail —
 * secondary/accent rail text sitting on it needs its own check, since it's a different
 * background from `THEME_COLORS.rail` above. */
registerText(
  "rail accent text on rail active background",
  THEME_COLORS["rail-accent"],
  THEME_COLORS["rail-raised"]
);
registerText(
  "rail secondary text on rail active background",
  THEME_COLORS["rail-ink-secondary"],
  THEME_COLORS["rail-raised"]
);

// ---------------------------------------------------------------------------------------------
// The issue page's palette (dispatch://INFRA-1196): the approved prototype's colours, as
// `styles.css` declares them in `@theme` under names that say what each is on that page. A
// token's utility (`text-page-ink`) carries both schemes itself, because `styles.css` swaps the
// value behind the name in the dark scheme, so a composite here writes no scheme variant for it.
// `PAGE_COLORS` says which swatch each name renders in each scheme: the contrast checks below are
// registered against it, and `text-on-background.test.ts` reads a composite's token through it.
// ---------------------------------------------------------------------------------------------

export const PAGE_COLORS = {
  "icon-rail": pair(P.ICON_RAIL),
  "icon-rail-accent": pair(P.ICON_RAIL_ACCENT),
  "icon-rail-active": pair(P.ICON_RAIL_ACTIVE),
  "icon-rail-text": pair(P.ICON_RAIL_TEXT),
  "page-bullet": pair(P.PAGE_BULLET, P.SLATE_500),
  "page-agent": pair(P.PAGE_AGENT, P.SLATE_400),
  "page-check": pair(P.PAGE_CHECK, P.INDIGO_400),
  "page-check-tint": pair(P.PAGE_CHECK_TINT, P.INDIGO_950),
  "page-child": pair(P.PAGE_CHILD, P.PINK_400),
  "page-child-text": pair(P.PINK_700, P.PINK_400),
  "page-child-tint": pair(P.PAGE_CHILD_TINT, P.PINK_950),
  "page-decision": pair(P.PAGE_DECISION, P.VIOLET_400),
  "page-decision-tint": pair(P.PAGE_DECISION_TINT, P.VIOLET_950),
  "page-failed": pair(P.PAGE_FAILED, P.RED_400),
  "page-guide": pair(P.PAGE_GUIDE, P.SLATE_800),
  "page-hair": pair(P.PAGE_HAIR, P.SLATE_700),
  "page-in-progress": pair(P.PAGE_IN_PROGRESS, P.BLUE_400),
  "page-ink": pair(P.PAGE_INK, P.SLATE_100),
  "page-issue": pair(P.PAGE_ISSUE, P.STONE_300),
  "page-lens": pair(P.PAGE_LENS, P.FUCHSIA_400),
  "page-lens-tint": pair(P.PAGE_LENS_TINT, P.FUCHSIA_950),
  "page-line": pair(P.PAGE_LINE, P.SLATE_800),
  "page-mark": pair(P.PAGE_MARK, P.SLATE_800),
  "page-muted": pair(P.PAGE_MUTED, P.SLATE_300),
  "page-not-run": pair(P.PAGE_NOT_RUN, P.GRAY_400),
  "page-pane": pair(P.PAGE_PANE, P.SLATE_900),
  "page-paper": pair(P.PAGE_PAPER, P.SLATE_950),
  "page-passed": pair(P.PAGE_PASSED, P.GREEN_400),
  "page-person": pair(P.PAGE_INK, P.SLATE_100),
  "page-person-tint": pair(P.PAGE_PERSON_TINT, P.STONE_800),
  "page-question": pair(P.PAGE_QUESTION, P.BLUE_400),
  "page-question-tint": pair(P.PAGE_QUESTION_TINT, P.BLUE_950),
  "page-quiet": pair(P.PAGE_QUIET, P.SLATE_400),
  "page-statement": pair(P.PAGE_STATEMENT, P.TEAL_400),
  "page-statement-tint": pair(P.PAGE_STATEMENT_TINT, P.TEAL_950),
  "page-step": pair(P.PAGE_STEP, P.AMBER_400),
  "page-step-tint": pair(P.PAGE_STEP_TINT, P.AMBER_950),
  "page-waiting": pair(P.PAGE_WAITING, P.ORANGE_400),
  "page-waiting-text": pair(P.PAGE_WAITING_TEXT, P.ORANGE_300),
  "page-waiting-tint": pair(P.PAGE_WAITING_TINT, P.ORANGE_950),
  "page-words": pair(P.PAGE_WORDS, P.SLATE_200),
} as const satisfies Readonly<Record<string, ColorPair>>;

/** The colour pair a page token renders, by its name in `PAGE_COLORS`. */
function pageColor(name: keyof typeof PAGE_COLORS): ColorPair {
  return PAGE_COLORS[name];
}

/** The page itself: its white paper and its hairline rule. Its ink, the two greys under it and
 *  its line rule are in `shell-classes.ts` (`pageInkText`, `pageMutedText`, `pageQuietText`,
 *  `pageLineBorder`). */
export const pagePaperBg = "bg-page-paper";
export const pageHairBorder = "border-page-hair";
/** The Contents pane at the page's left, its marked row, and the guide a nested row hangs from. */
export const pagePaneBg = "bg-page-pane";
export const pageMarkBg = "bg-page-mark";
export const pageGuideBg = "bg-page-guide";
/** The ink as a fill: a switch's track while it is on, and the rule that marks the current row;
 *  the hairline grey as the track while it is off. A switch's own words say its state
 *  (`aria-pressed`), so its track is decoration. */
export const pageInkBg = "bg-page-ink";
export const pageInkBorder = "border-page-ink";
export const pageHairBg = "bg-page-hair";
/** The bullet of a node by its kind: an ask, a person's words, the issue itself; and the dot of
 *  something that waits on the reader. A bullet sits beside its words, which say the kind. */
export const pageQuestionBg = "bg-page-question";
export const pagePersonBg = "bg-page-person";
export const pageIssueBg = "bg-page-issue";
export const pageWaitingBg = "bg-page-waiting";

/** The header's small bordered control (the prototype's `.hbtn`): Details, the overflow menu and
 *  the phone's `☰`. From `md` up its 20 px line, `md:py-px` and its border make it 24 px tall,
 *  and below `md`, `min-h-6` lifts it to 24 px. Below 1280 px, where a pointer of the device
 *  is coarse, the 44 px floor in `styles.css` outranks those classes until the header's own rule
 *  lowers that floor. 24 px is the least
 *  a touch target may be (WCAG 2.5.8), and ruling 3 gives the header's controls that size at
 *  390 px because the header there is held to eight lines and 250 px, nine and 280 px while an
 *  approval request waits on the reader, which leaves no room for more (dispatch://INFRA-1196
 *  R13, rulings 3 and 8 of its build-rulings-md). */
export const pageHeaderControl = `inline-flex min-h-6 min-w-6 shrink-0 items-center justify-center gap-1.5 rounded-[7px] border px-2.5 text-xs leading-5 font-medium md:min-h-0 md:min-w-0 md:py-px border-page-line bg-page-paper text-page-muted ${focusVisibleRing}`;
/** The filter row's box for words, opened from its control (`IssuePresets.tsx`): the page's
 *  hairline rule, its paper and its ink, the rule in the ink while it holds the caret. */
export const pageField =
  "border-page-hair bg-page-paper text-page-ink placeholder:text-page-quiet focus:border-page-ink";
/** An issue's status as the header's pill draws it (the prototype's `.st-*`): in progress, under
 *  test and in review in the in-progress blue, done in the passed green, and every other status
 *  in the not-run grey. The pill's glyph and its word say the status; the colour repeats it. */
export const pageStatusProgressText = "text-page-in-progress";
export const pageStatusDoneText = "text-page-passed";
export const pageStatusIdleText = "text-page-not-run";
/** The count of what waits on the reader (the prototype's `.waitchip`): its words on the waiting
 *  tint, inside a rule and beside a dot of the waiting colour. */
export const pageWaitingChip = "border-page-waiting bg-page-waiting-tint text-page-waiting-text";
/** A label as the header and Details draw it (the prototype's `.lchip`). */
export const pageLabelChip = "border-page-hair bg-page-pane text-page-muted";
/** A person's initial in a filled circle (the prototype's `.ava`). */
export const pageAvatar = "bg-page-ink text-page-paper";
export const pageSegmentProgressBg = "bg-page-in-progress";
export const pageSegmentBg = "bg-page-hair";
/** A row of Details (the prototype's `.frow`): its rule, and the hover of a row that is a
 *  control of its own (a file, a menu item). */
export const pageRowBorder = "border-page-line";
export const pageRowHoverBg = "hover:bg-page-mark";
/** What the header says of a write Dispatch refused, in the failed red on the page's paper; and
 *  the filter row's word for the checks that failed (the prototype's `.sig.bad`). */
export const pageFailedText = "text-page-failed";
/** The filter row's word for the decisions waiting for the reader's review (the prototype's
 *  `.sig.dec`), in the decisions' violet. */
export const pageDecisionText = "text-page-decision";

/** A node's row of the outline (the prototype's `.card`): its words, one step off the ink; the
 *  reader's own words in the ink itself (`.k-his .body`); the grey of what stands beside them
 *  in the margin; the faint guide each level hangs from (`.tn > .kids`); and the focused row,
 *  on the pane's grey inside a hairline, with the muted rule at its leading edge
 *  (`.card.focused`). The prototype's `#F5F5F4` is the pane's `#FAFAF9` here, because its
 *  quiet grey margin reads 4.40:1 on the darker one and 4.59:1 on this, AA's 4.5:1 for 12 px. */
export const pageWordsText = "text-page-words";
export const pageGuideLineBg = "bg-page-line";
export const pageFocusedRow =
  "bg-page-pane shadow-[0_0_0_1px_var(--color-page-hair),inset_3px_0_0_var(--color-page-muted)]";
/** The ink rule at the leading edge of the reader's own words (`.k-his .nc`), which is their
 *  second left edge: 2 px of ink and 10 px of padding (R34). */
export const pageOwnWordsRule = "shadow-[inset_2px_0_0_var(--color-page-ink)] pl-2.5";
/** A folded branch's bullet keeps a halo of the hairline grey around it (`.card.collapsed`). */
export const pageFoldedHalo = "shadow-[0_0_0_4px_var(--color-page-hair)]";
/** The conversation's current point, the node the reader's next turn answers: a quiet ring 2 px
 *  off the bullet's dot on the point's own row. It is an outline and not a shadow because a
 *  folded branch's halo is a box-shadow, and the ring has to stand outside it without the two
 *  classes fighting over one property; an outline is also still drawn in forced colours, where a
 *  shadow is not. The colour is part B's `--color-page-quiet` (styles.css), which Tailwind serves
 *  as `outline-page-quiet`. */
export const pagePointRing = "outline-[1.5px] outline-offset-2 outline-page-quiet";
/** The same ring on a folded branch's bullet (R12), 5 px off the dot so it stands outside the
 *  4 px halo (`pageFoldedHalo`). */
export const pagePointRingFolded = "outline-[1.5px] outline-offset-[5px] outline-page-quiet";
/** A lighter ring on the bullet of each row above the current point on its path while the
 *  point's own row is folded away (R12), so the reader sees which branch to open: thinner, and
 *  in part B's `--color-page-bullet`, served as `outline-page-bullet`. An outline for the same
 *  reasons as `pagePointRing`. */
export const pagePathRing = "outline-1 outline-offset-2 outline-page-bullet";
/** The path's ring on a folded branch's bullet (R12), outside its 4 px halo. */
export const pagePathRingFolded = "outline-1 outline-offset-[5px] outline-page-bullet";
/** Each kind of node's colour (the prototype's `--k`): its bullet's fill, and the words of the
 *  tag that names a typed kind at the right of its row (R34). An agent's words have the quiet
 *  grey bullet and no tag; a person's the ink. The tag's word says the kind, and the author's
 *  name and shape say whose words a turn is, so the colour repeats what is written (R6). A
 *  child issue's tag is drawn in a deeper shade of its pink than its bullet, `pink-700`: the
 *  prototype's `#DB2777` reads 4.40:1 on the focused row's ground and 3.93:1 on the Contents
 *  pane's marked row, under the 4.5:1 WCAG 1.4.3 asks of text wherever it is drawn. */
export const pageKindBullet = {
  agent: "bg-page-bullet",
  check: "bg-page-check",
  child: "bg-page-child",
  context: "bg-page-hair",
  decision: "bg-page-decision",
  issue: "bg-page-issue",
  person: "bg-page-person",
  question: "bg-page-question",
  statement: "bg-page-statement",
  step: "bg-page-step",
} as const;
export const pageKindTag = {
  agent: "text-page-quiet",
  check: "text-page-check",
  child: "text-page-child-text",
  context: "text-page-quiet",
  decision: "text-page-decision",
  issue: "text-page-issue",
  person: "text-page-ink",
  question: "text-page-question",
  statement: "text-page-statement",
  step: "text-page-step",
} as const;
/** A node's state and a check's result, each in its own colour. In the margin's second line
 *  (`.ms`), what waits on the reader is in the waiting orange, a decision waiting for review in
 *  the decisions' violet, and every other state quiet. In a check's result (`.res`), one that
 *  passed is in the passed green, one that failed in the failed red, and one not run or out of
 *  date in the not-run grey (`.res.not_run, .res.stale`). Each is a word and a shape as well
 *  (R6, R17). */
export const pageStateText = {
  decision: "text-page-decision",
  failed: "text-page-failed",
  notRun: "text-page-not-run",
  passed: "text-page-passed",
  quiet: "text-page-quiet",
  waiting: "text-page-waiting-text",
} as const;

/**
 * The issue page's one place to write, at the foot of its outline (the prototype's `#composer`
 * and `.cbox`): a box on the paper inside the hairline, its ink rule while the caret is in it,
 * and while it answers a question the waiting colour around it and on the line naming the
 * question (`.cbox.answering`, `.tgt.ans`). Its foot fades the outline into the paper above it.
 * The line is one row of text that grows to 150 px; the kinds it writes are chips in their
 * kind's colour, filled while pressed (`.ck`), and on a phone they are drawn only while the
 * caret is in the box. Every word in it says what it is, so the colours repeat what is written
 * (R6). A phone here is a window 760 px wide or narrower, the prototype's breakpoint; Tailwind
 * builds `max-[761px]:` as a width under 761 px, so it holds 760 px, as the issue page's design
 * decided.
 */
export const pageComposer = {
  answering:
    "border-page-waiting shadow-[0_0_0_1px_var(--color-page-waiting),0_2px_12px_var(--color-composer-shadow)] focus-within:border-page-waiting",
  box: "group flex min-w-0 flex-col gap-[3px] rounded-[10px] border border-page-hair bg-page-paper py-[5px] pr-1.5 pl-3 shadow-[0_2px_12px_var(--color-composer-shadow)] focus-within:border-page-ink",
  // The kinds' chips, which `components/Chip.tsx` draws as its composer kind shape
  // (`ChipPageShape`): the shape here, and the kind's colours at rest and while pressed.
  chip: "inline-flex items-center gap-1 rounded-full border px-2 text-xs leading-5 font-semibold max-[761px]:hidden max-[761px]:group-focus-within:inline-flex",
  chipOff: {
    ask: "border-page-question bg-page-paper text-page-question",
    comment: "border-page-ink bg-page-paper text-page-ink",
  },
  chipOn: {
    ask: "border-page-question bg-page-question text-page-paper",
    comment: "border-page-ink bg-page-ink text-page-paper",
  },
  controls: "flex flex-none flex-wrap items-center gap-[5px] pb-px",
  // The placeholder is one line, cut by its box: the field grows with what is typed and reads
  // its own scroll height for that (`MentionComposer`'s autosize), which a wrapped placeholder
  // would count, so the empty box at rest would be as tall as its hint (162 px at 390 px).
  // On a phone the field takes the line's whole width once the box holds the caret, and the
  // kinds and Send stand under it (the prototype's `.cbox:focus-within .crow1`).
  field:
    "block max-h-[150px] min-h-[26px] min-w-0 flex-1 resize-none border-0 bg-transparent py-px text-[15px] leading-6 text-page-ink outline-none placeholder:truncate placeholder:text-page-quiet max-[761px]:group-focus-within:basis-full",
  foot: "bg-[linear-gradient(transparent,var(--color-page-paper)_8px)] pt-2 pb-2 max-[761px]:pt-2.5",
  line: "flex min-w-0 items-end gap-2 max-[761px]:group-focus-within:flex-wrap",
  option:
    "inline-flex items-center gap-1 rounded-full border border-page-waiting px-2 text-xs leading-5 font-semibold text-page-waiting-text aria-pressed:bg-page-waiting-tint aria-pressed:text-page-ink",
  target:
    "flex min-w-0 max-w-full items-center gap-1.5 self-start rounded-md bg-page-pane pl-2 text-xs leading-[22px] text-page-muted",
  targetAnswering: "bg-page-waiting-tint text-page-waiting-text",
  targetClear: "flex-none px-1.5 text-sm leading-5 text-page-quiet",
} as const;
/** Send as the composer draws it (`#csend`): the ink, the waiting colour's text shade while it
 *  sends an answer, and the hairline grey while it refuses (`RefusableButton`'s `page-send`). */
const pageSendBox = `ml-1 rounded-[7px] px-3 py-px text-xs leading-[22px] font-semibold text-page-paper refused:cursor-default refused:bg-page-hair refused:text-page-muted ${focusVisibleRing}`;
export const pageSend = `${pageSendBox} bg-page-ink`;
export const pageSendAnswer = `${pageSendBox} bg-page-waiting-text`;

/** A control of the issue page's box - a kind's chip, the control that ends its target, a
 *  refusal's Retry and Discard draft - with its words centred in its target. The target's 24 by
 *  24 px at every width (WCAG 2.2's 2.5.8, which `pageComposer`'s 22 px chips and 20 px clear
 *  control fall short of) is one rule of `styles.css`, which holds every button of the box to it,
 *  Send and Stop trying too. Below 1280 px, where a pointer of the device is coarse, this rule
 *  replaces the 44 px floor. */
export const pageComposerControl = "inline-flex items-center justify-center";

/** The quiet line of what the focused row's reader can do with it, under its words (the
 *  prototype's `.acts`): plain words in the muted grey, each a control that underlines on hover,
 *  and an open question's options as the choices of its answer, the picked one on the waiting
 *  tint (`button.opt`). An option's words are in the waiting colour only while the question
 *  waits on the reader, which the row adds (`NodeRow.tsx`'s `NodeOptions`); every other open
 *  question's are the quiet grey. */
export const pageRowActs =
  "flex min-w-0 flex-wrap items-center gap-x-4 text-xs leading-6 font-medium text-page-muted";
export const pageRowAct = "hover:text-page-ink hover:underline";
export const pageRowOption =
  "-ml-1.5 flex w-[calc(100%+6px)] items-baseline gap-2 rounded-[5px] px-1.5 text-left hover:bg-page-waiting-tint aria-pressed:bg-page-waiting-tint aria-pressed:font-semibold aria-pressed:text-page-ink";

/** The shape of the issue page's Add menu (`IssueAddMenu.tsx`), the prototype's `#menu`. The
 *  caller says which edge it hangs from (`left-0` or `right-0`). */
export const pageMenu = `absolute top-full z-30 mt-1 flex min-w-[260px] flex-col rounded-[10px] border p-1.5 shadow-[0_12px_30px_var(--color-menu-shadow)] ${pageHairBorder} ${pagePaperBg}`;
/** One item of that menu, the prototype's `.mi`: 14 px in the ink, the mark grey under the
 *  pointer. */
export const pageMenuItem = `min-h-11 rounded-[7px] px-2 py-[7px] text-left text-sm font-medium md:min-h-0 ${pageInkText} ${pageRowHoverBg}`;

for (const ground of ["page-paper", "page-pane"] as const) {
  for (const ink of ["page-ink", "page-words", "page-muted", "page-quiet"] as const) {
    registerText(`${ink} text on ${ground}`, pageColor(ink), pageColor(ground));
  }
}
registerText("page-paper text on page-ink", pageColor("page-paper"), pageColor("page-ink"));
registerText("page-ink text on page-mark", pageColor("page-ink"), pageColor("page-mark"));
// A check's command in a node's body: the muted grey on the mark grey (`NodeFacts.tsx`).
registerText("page-muted text on page-mark", pageColor("page-muted"), pageColor("page-mark"));
// A row's twisty is a control's shape on the marked row's ground (WCAG 1.4.11).
registerText("page-quiet twisty on page-mark", pageColor("page-quiet"), pageColor("page-mark"), 3);
// Each kind's colour as the words of its tag on the paper, and on the tint drawn behind it.
for (const kind of [
  "page-agent",
  "page-check",
  "page-child",
  "page-decision",
  "page-failed",
  "page-in-progress",
  "page-issue",
  "page-lens",
  "page-not-run",
  "page-passed",
  "page-question",
  "page-statement",
  "page-step",
] as const) {
  registerText(`${kind} text on page-paper`, pageColor(kind), pageColor("page-paper"));
}
for (const [kind, tint] of [
  ["page-check", "page-check-tint"],
  ["page-decision", "page-decision-tint"],
  ["page-lens", "page-lens-tint"],
  ["page-person", "page-person-tint"],
  ["page-question", "page-question-tint"],
  ["page-statement", "page-statement-tint"],
  ["page-step", "page-step-tint"],
  ["page-waiting-text", "page-waiting-tint"],
] as const) {
  registerText(`${kind} text on ${tint}`, pageColor(kind), pageColor(tint));
}
for (const ground of ["page-waiting-text", "page-question", "page-failed"] as const) {
  registerText(`page-paper text on ${ground}`, pageColor("page-paper"), pageColor(ground));
}
registerText(
  "page-ink text on page-waiting-tint",
  pageColor("page-ink"),
  pageColor("page-waiting-tint")
);
// The waiting colour's words on the paper: a state that waits on the reader in the margin
// (`pageStateText.waiting`) and a waiting question's options in the composer
// (`pageComposer.option`). The quiet grey on the waiting tint: the control that clears the
// composer's target while it answers a question (`pageComposer.targetClear` inside
// `targetAnswering`), and under the pointer an option of an open question that does not wait on
// the reader (`pageRowOption`'s hover).
registerText(
  "page-waiting-text text on page-paper",
  pageColor("page-waiting-text"),
  pageColor("page-paper")
);
registerText(
  "page-quiet text on page-waiting-tint",
  pageColor("page-quiet"),
  pageColor("page-waiting-tint")
);
// The words a row draws in its kind's colour - its tag, its state, a waiting question's
// options - on the focused row's ground, and the marks of a Contents entry on the pane and on
// its marked row: text, so 4.5:1 wherever it is drawn, the focused row included (WCAG 1.4.3).
for (const kind of [
  "page-check",
  "page-child-text",
  "page-decision",
  "page-failed",
  "page-issue",
  "page-not-run",
  "page-passed",
  "page-question",
  "page-statement",
  "page-step",
  "page-waiting-text",
] as const) {
  registerText(`${kind} text on page-pane`, pageColor(kind), pageColor("page-pane"));
}
registerText(
  "page-child-text text on page-paper",
  pageColor("page-child-text"),
  pageColor("page-paper")
);
for (const kind of ["page-statement", "page-decision", "page-child-text", "page-failed"] as const) {
  registerText(`${kind} text on page-mark`, pageColor(kind), pageColor("page-mark"));
}
// A bullet and a waiting dot are shapes beside the words that name them (WCAG 1.4.11).
//
// The agent's bullet, `page-bullet` (the prototype's `#A8A29E`), is not registered: it reads
// 2.52:1 on the paper, under 1.4.11's 3:1, and is kept because it is never what says a thing.
// Whose words a turn is is said by the author's name and its shape in the row's margin, and an
// untyped turn's bullet says nothing else (R9, R34); whether a branch is folded is said by its
// fold control's name, `aria-expanded`, and the count of what it holds beside its one line
// (R1). The same holds for a context row's `page-hair` bullet, whose row is marked by its quiet
// words. A kind whose bullet were the only thing telling it apart would have to be registered
// here and pass.
for (const ground of ["page-paper", "page-pane"] as const) {
  for (const bullet of ["page-question", "page-person", "page-issue", "page-waiting"] as const) {
    registerText(`${bullet} bullet on ${ground}`, pageColor(bullet), pageColor(ground), 3);
  }
}

// The page colour pairs of the `ON_PAGE` tables of `MultiSelect.tsx`, `ApprovalChip.tsx` and
// `AskCard.tsx` that no registration above holds, so `palette.test.ts` measures each
// (`shared-controls.tooltips.test.tsx` holds every pair of those tables registered): a picker
// option's detail, muted words on the mark grey of its active row and of the row under the
// pointer; and a refused filled action's words, Approve's or Answer's, muted on the hairline
// grey it turns.
registerText("page-muted text on page-mark", pageColor("page-muted"), pageColor("page-mark"));
registerText("page-muted text on page-hair", pageColor("page-muted"), pageColor("page-hair"));

/** The icon rail the issue page draws in place of the navigation column (R14): the prototype's
 *  `#rail`, dark in both schemes, its current entry white on a lighter ground with an accent
 *  rule at its leading edge. */
export const iconRailBg = "bg-icon-rail";
export const iconRailText = "text-icon-rail-text";
export const iconRailHoverBg = "hover:bg-icon-rail-active";
export const iconRailActive =
  "bg-icon-rail-active text-on-accent shadow-[inset_3px_0_0_var(--color-icon-rail-accent)]";
export const iconRailAccentBg = "bg-icon-rail-accent";
registerText("icon rail text", pageColor("icon-rail-text"), pageColor("icon-rail"));
registerText("icon rail current entry", THEME_COLORS["on-accent"], pageColor("icon-rail-active"));
registerText("icon rail text on hover", pageColor("icon-rail-text"), pageColor("icon-rail-active"));
registerText("icon rail accent", pageColor("icon-rail-accent"), pageColor("icon-rail"), 3);

/** A modal/drawer/sheet backdrop: a fixed translucent black, unchanged between schemes (a
 * backdrop is never itself read as text or a surface color — no contrast check applies). */
export const backdrop40 = "bg-backdrop/40";
/** The darker backdrop a picture opened at full size sits on (`picture-lightbox.ts`). */
export const backdrop80 = "bg-backdrop/80";
/** The Details drawer's scrim uses the prototype's translucent ink in both schemes. */
export const detailsBackdrop25 = "bg-details-scrim";

/** An invisible fill, same reasoning as `borderTransparent` (an editable field that only shows
 * its surface color once something else — a hover border, a focus ring — signals it's live). */
export const bgTransparent = "bg-transparent";

/** The active-tab underline/indicator border: identical values to `FOCUS_ACCENT`, reused under
 * its own name since a tab indicator is a different semantic role even though it happens to
 * share a palette entry. */
export const activeTabIndicatorBorder = "border-focus";
export const activeTabIndicatorText = "text-link";

/** A raw code/text block inside a danger callout (the Mermaid render-error preview): the
 * block's own light background stays `SURFACE`, but in dark mode it reuses the enclosing
 * `CALLOUT_DANGER_BG`/`CALLOUT_DANGER_TEXT` shades rather than `SURFACE`'s, so the block doesn't
 * read as a jarring plain-white/dark-slate rectangle floating inside a rose callout. Genuinely
 * asymmetric (its light and dark sides come from two different roles) — no new contrast check
 * is registered either, since its light half is exactly "primary text on surface" (already
 * checked above) and its dark half is exactly "danger callout text"'s dark side (already
 * checked above). */
export const errorCodeBlockBg = "bg-code-error";
export const errorCodeBlockText = "text-code-error-ink";

/** A highlighted artifact card's accent ring: fixed both schemes, purely decorative (the card
 * also gets a background/border change elsewhere), so no contrast check applies. */
export const highlightRing = "ring-2 ring-quote-accent";

/** A composer reference chip's border: fixed both schemes (its `sky-800`/`sky-300` text is
 * `badgeMed.text`'s own values, reused directly; its hover border is `controlHoverBorder`). */
export const referencePillBorder = "border-reference-line";

/** The "new since you last read" divider's rule lines: purely decorative (a 1px-tall bar), no
 * contrast check applies. */
export const newDividerLine = "bg-callout-info-line";

/** An issue's progress bar: a 6px-tall decorative fill on `surfaceMutedStrongBg`'s track, so no
 * contrast check applies; the link accent, so it reads as the page's one accent colour. */
export const progressBarFill = "bg-focus";

/** A two-state switch's track (the delivery timeline's Swimlanes): the link accent while on, the
 * strong border's shades while off, and a fixed white thumb. Decorative fills - the switch's own
 * label and `aria-checked` carry its state - so no contrast check applies. */
export const switchOnBg = "bg-switch-on";
export const switchOffBg = "bg-line-strong";
export const switchThumbBg = "bg-on-accent";
/** The delivery timeline's brush: a translucent accent band between two accent rules while a drag
 * selects a window, fixed in both schemes and purely decorative. */
export const brushBand = "border-quote-accent/70 bg-quote-accent/15";

/** The delivery charts' bar fills: neutral where no target exists, met/missed against one, the
 *  faint p90 behind a median, the stub drawn on a day with nothing to measure, and the dashed
 *  target line. One token per role so the panel and the Pipeline page share one scale. */
export const chartBar = {
  neutral: "fill-accent",
  met: "fill-dot-success",
  missed: "fill-dot-danger",
  neutralFaint: "fill-callout-info-line",
  metFaint: "fill-callout-success-line",
  missedFaint: "fill-callout-danger-line",
  empty: "fill-chart-empty",
  targetLine: "stroke-chart-target",
} as const;

// ---------------------------------------------------------------------------------------------
// Sizing-agnostic composites the components import directly
// ---------------------------------------------------------------------------------------------

/**
 * A 32 px fade at the trailing edge of a horizontally scrolling strip. It is a mask, not a
 * colour: the strip's own content fades to nothing over the last 32 px, whatever surface is
 * behind it, so it carries no palette role and stays correct in both schemes.
 *
 * A strip wears it only while it has somewhere left to scroll. Applied at the end of the scroll
 * it would fade the last item, which nothing brings back into view.
 */
export const scrollFadeTrailing =
  "[mask-image:linear-gradient(to_right,black_calc(100%-32px),transparent)]";

// ---------------------------------------------------------------------------------------------
// Spec block marks: editor decorations (`ProofEditorHandle.setBlockMarks`), never classes written
// into the editor's DOM
// ---------------------------------------------------------------------------------------------

/** A spec block a decision shaped that the decision has changed since: a dashed amber rule down
 *  its leading edge. The rule identifies the state, so it is registered as a UI boundary against
 *  the document's surface and canvas; the block's `title` says what it means. */
export const STALE_BLOCK_BORDER = THEME_COLORS["warning-line"];
export const staleBlockMark = "border-l-2 border-dashed border-l-warning-line pl-2";
registerText("stale block rule on surface", STALE_BLOCK_BORDER, SURFACE, 3);
registerText("stale block rule on canvas", STALE_BLOCK_BORDER, CANVAS, 3);

/** A spec block that changed since the version the person last read: a faint accent fill behind
 *  the document's own text. */
export const CHANGED_SINCE_READ_BG = THEME_COLORS["callout-info"];
export const changedSinceReadMark = "bg-callout-info";
registerText("primary text on a changed-since-read block", TEXT_PRIMARY, CHANGED_SINCE_READ_BG);
registerText("secondary text on a changed-since-read block", TEXT_SECONDARY, CHANGED_SINCE_READ_BG);
