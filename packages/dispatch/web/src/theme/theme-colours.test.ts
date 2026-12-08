import { describe, expect, test } from "bun:test";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import * as ts from "typescript";

import { stripComments } from "../__tests__/strip-comments";
import { type ThemeTokenDeclaration, themeTokenDeclarations } from "./built-css-tokens";
import * as classes from "./classes";
import { classStringsOf, SHELL_CLASS_FUNCTION_BRANCHES } from "./classes-in-build-css";
import { type CssBlock, ruleDeclarations, topLevelBlocks, withoutComments } from "./css-source";
import { COLOR_FAMILIES } from "./raw-color-pattern";
import * as shellClasses from "./shell-classes";

/**
 * The colour tokens of the web app's classes, held to the token tables below from both sides:
 * `styles.css` declares each token with its light value in `@theme` (or `@theme static`, for a
 * token no class names) and its dark value in the dark scheme's `:root`, and `classes.ts` says
 * which swatch each token renders in each scheme (`THEME_COLORS`), which its `ColorPair`
 * constants and so its contrast checks read. `page-colours.test.ts` holds the issue page's own
 * tokens (`--color-page-*`, `--color-icon-rail*`) and `PAGE_COLORS` the same way.
 *
 * The two modules of classes are held to a baseline: every export name each keeps exporting, and
 * for each colour export each colour it draws in each scheme, so a class string drawn through
 * tokens draws its baseline colours. `styles.css`'s own rules are held to the token each one
 * reads, by selector and property, and its dark scheme to token declarations alone.
 */

const THEME_DIR = import.meta.dir;
const WEB_SRC_ROOT = join(THEME_DIR, "..");
const stylesCss = readFileSync(join(WEB_SRC_ROOT, "styles.css"), "utf8");

function collapsed(text: string): string {
  return text.replace(/\s+/g, " ").trim();
}

// ------------------------------------------------------------------------------------------
// The token tables.
// ------------------------------------------------------------------------------------------

/** A token, its light value and its dark value; one with no dark value is the same in both. */
type TokenRow = readonly [token: string, light: string, dark?: string];

/** The class-role tokens, each a Tailwind shade in each scheme (`THEME_COLORS`). */
const THEME_TOKENS: readonly TokenRow[] = [
  ["canvas", "slate-50", "slate-950"],
  ["surface", "white", "slate-900"],
  ["surface-recessed", "white", "slate-950"],
  ["surface-muted", "slate-100", "slate-800"],
  ["surface-muted-strong", "slate-200", "slate-700"],
  ["ink-primary", "slate-900", "slate-100"],
  ["ink-secondary", "slate-700", "slate-300"],
  ["ink-muted", "slate-500", "slate-400"],
  ["ink-muted-strong", "slate-600", "slate-400"],
  ["ink-disabled", "slate-400", "slate-600"],
  ["split-action-refused-ink", "slate-400", "slate-500"],
  ["status-pill-ink", "slate-800", "slate-200"],
  ["line", "slate-200", "slate-800"],
  ["line-strong", "slate-300", "slate-700"],
  ["dot-unknown", "slate-400", "slate-500"],
  ["focus", "sky-600", "sky-400"],
  ["accent", "sky-500", "sky-400"],
  ["accent-soft", "sky-400", "sky-300"],
  ["link", "sky-700", "sky-400"],
  ["link-hover", "sky-900", "sky-300"],
  ["switch-on", "sky-600", "sky-500"],
  ["filter-active-ink", "sky-700", "sky-300"],
  ["resize-hover", "sky-300", "sky-700"],
  ["callout-info", "sky-50", "sky-950"],
  ["callout-info-line", "sky-200", "sky-900"],
  ["callout-info-title", "sky-950", "sky-300"],
  ["badge-info", "sky-100", "sky-950"],
  ["badge-info-ink", "sky-800", "sky-300"],
  ["badge-info-raised", "sky-100", "sky-900"],
  ["badge-info-hover", "sky-200", "sky-900"],
  ["badge-info-outline", "sky-300", "sky-800"],
  ["badge-info-edge", "sky-200", "sky-800"],
  ["danger", "rose-700", "rose-400"],
  ["danger-hover", "rose-900", "rose-300"],
  ["danger-hover-line", "rose-300", "rose-800"],
  ["callout-danger", "rose-50", "rose-950"],
  ["callout-danger-line", "rose-200", "rose-900"],
  ["callout-danger-title", "rose-950", "rose-300"],
  ["badge-danger", "rose-100", "rose-950"],
  ["badge-danger-ink", "rose-800", "rose-300"],
  ["badge-danger-raised", "rose-100", "rose-900"],
  ["badge-danger-hover", "rose-200", "rose-900"],
  ["diff-removed-ink", "rose-950", "rose-100"],
  ["dot-danger", "rose-500", "rose-400"],
  ["code-error", "white", "rose-950"],
  ["code-error-ink", "slate-900", "rose-300"],
  ["warning-ink", "amber-800", "amber-300"],
  ["warning-line", "amber-700", "amber-400"],
  ["callout-warning", "amber-50", "amber-950"],
  ["callout-warning-line", "amber-200", "amber-900"],
  ["callout-warning-title", "amber-950", "amber-300"],
  ["badge-warning", "amber-100", "amber-950"],
  ["badge-warning-raised", "amber-100", "amber-900"],
  ["search-hit-ink", "amber-950", "amber-100"],
  ["dot-warning", "amber-500", "amber-400"],
  ["success", "emerald-700", "emerald-400"],
  ["success-hover", "emerald-900", "emerald-300"],
  ["success-strong", "emerald-600", "emerald-400"],
  ["callout-success", "emerald-50", "emerald-950"],
  ["callout-success-line", "emerald-200", "emerald-900"],
  ["callout-success-body", "emerald-800", "emerald-300"],
  ["diff-added", "emerald-100", "emerald-900"],
  ["diff-added-ink", "emerald-950", "emerald-100"],
  ["status-connected", "emerald-100", "emerald-950"],
  ["dot-success", "emerald-500", "emerald-400"],
  ["chart-empty", "slate-300", "slate-600"],
  ["chart-target", "slate-500", "slate-300"],
  ["on-accent", "white"],
  ["primary", "sky-700"],
  ["primary-hover", "sky-800"],
  ["checkbox", "sky-600"],
  ["quote-accent", "sky-400"],
  ["quote-accent-success", "emerald-400"],
  ["reference-line", "sky-300"],
  ["backdrop", "slate-950"],
  ["rail", "slate-950"],
  ["rail-raised", "slate-800"],
  ["rail-ink", "slate-100"],
  ["rail-ink-secondary", "slate-300"],
  ["rail-ink-muted", "slate-400"],
  ["rail-accent", "sky-300"],
  ["rail-accent-hover", "sky-200"],
  ["rail-danger", "rose-300"],
  ["rail-badge", "sky-500"],
  ["rail-needs-you", "amber-500"],
  ["selection-bar", "neutral-900"],
  ["selection-bar-ink", "neutral-100"],
  ["selection-bar-key-ink", "neutral-300"],
  ["status-triage", "sky-100"],
  ["status-icebox", "sky-200"],
  ["status-backlog", "sky-300"],
  ["status-todo", "sky-400"],
  ["status-in-progress", "sky-500"],
  ["status-testing", "sky-700"],
  ["status-needs-review", "sky-800"],
  ["status-retro", "sky-900"],
  ["status-done", "sky-950"],
  ["status-ink", "sky-950"],
];

/** The two class-role tokens no class string names, only a `ColorPair` constant a contrast check
 *  reads; `@theme static` keeps Tailwind from pruning them. */
const STATIC_THEME_TOKENS: ReadonlySet<string> = new Set([
  "callout-danger-title",
  "status-connected",
]);

/** Each exported `ColorPair` constant of `classes.ts` and the class-role token it renders: 75 read
 *  from `THEME_COLORS` and the 6 aliases `PROGRESS_TRACK`, `PROGRESS_FILL`, `BADGE_LOW_BG`,
 *  `BADGE_LOW_TEXT`, `STATUS_OFFLINE_BG` and `STATUS_OFFLINE_TEXT`. */
const COLOR_PAIR_TOKENS: Readonly<Record<string, string>> = {
  ASK_BLOCK_PILL_BLOCKING_BG: "badge-danger-raised",
  ASK_BLOCK_PILL_HIGH_BG: "badge-warning-raised",
  ASK_BLOCK_PILL_MED_BG: "badge-info-raised",
  BADGE_BLOCKING_BG: "badge-danger",
  BADGE_BLOCKING_TEXT: "badge-danger-ink",
  BADGE_HIGH_BG: "badge-warning",
  BADGE_HIGH_TEXT: "warning-ink",
  BADGE_LOW_BG: "surface-muted",
  BADGE_LOW_TEXT: "ink-secondary",
  BADGE_MED_BG: "badge-info",
  BADGE_MED_TEXT: "badge-info-ink",
  BADGE_PRIMARY_BG: "badge-info",
  BADGE_PRIMARY_TEXT: "badge-info-ink",
  BORDER_DEFAULT: "line",
  BORDER_STRONG: "line-strong",
  CALLOUT_DANGER_BG: "callout-danger",
  CALLOUT_DANGER_BORDER: "callout-danger-line",
  CALLOUT_DANGER_TEXT: "callout-danger-title",
  CALLOUT_INFO_BG: "callout-info",
  CALLOUT_INFO_BORDER: "callout-info-line",
  CALLOUT_INFO_TITLE_TEXT: "callout-info-title",
  CALLOUT_SUCCESS_BG: "callout-success",
  CALLOUT_SUCCESS_BODY_TEXT: "callout-success-body",
  CALLOUT_SUCCESS_BORDER: "callout-success-line",
  CALLOUT_SUCCESS_TEXT: "success-hover",
  CALLOUT_SUCCESS_TIMESTAMP_TEXT: "success",
  CALLOUT_WARNING_BG: "callout-warning",
  CALLOUT_WARNING_BORDER: "callout-warning-line",
  CALLOUT_WARNING_TEXT: "callout-warning-title",
  CANVAS: "canvas",
  CARD_HOVER_ACCENT: "accent-soft",
  CHANGED_SINCE_READ_BG: "callout-info",
  CONTROL_HOVER_ACCENT: "accent",
  DANGER_HOVER_BORDER: "danger-hover-line",
  DANGER_HOVER_TEXT: "danger-hover",
  DANGER_TEXT: "danger",
  DECISION_UNSURE_BORDER: "warning-line",
  DECISION_UNSURE_TEXT: "warning-ink",
  DIFF_ADDED_BG: "diff-added",
  DIFF_ADDED_TEXT: "diff-added-ink",
  DIFF_REMOVED_BG: "badge-danger-raised",
  DIFF_REMOVED_TEXT: "diff-removed-ink",
  FOCUS_ACCENT: "focus",
  INLINE_WARNING_TEXT: "warning-ink",
  LINK: "link",
  LINK_HOVER: "link-hover",
  PRIMARY_BUTTON_DISABLED_BG: "line-strong",
  PROGRESS_FILL: "success",
  PROGRESS_FILL_DONE: "success-strong",
  PROGRESS_TRACK: "surface-muted-strong",
  QUOTE_BODY_TEXT: "ink-muted-strong",
  SEARCH_HIT_BG: "badge-warning",
  SEARCH_HIT_TEXT: "search-hit-ink",
  SELECTED_CARD_BG: "callout-info",
  SELECTED_CARD_BORDER: "accent",
  STALE_BLOCK_BORDER: "warning-line",
  STATUS_CONNECTED_BG: "status-connected",
  STATUS_CONNECTED_TEXT: "callout-success-body",
  STATUS_CONNECTING_BG: "badge-warning",
  STATUS_CONNECTING_TEXT: "warning-ink",
  STATUS_OFFLINE_BG: "surface-muted-strong",
  STATUS_OFFLINE_TEXT: "ink-secondary",
  STATUS_PILL_BG: "surface-muted",
  STATUS_PILL_TEXT: "status-pill-ink",
  SUCCESS_HOVER_TEXT: "success-hover",
  SUCCESS_TEXT: "success",
  SUGGESTION_ADDED_BG: "callout-success",
  SUGGESTION_ADDED_TEXT: "callout-success-body",
  SUGGESTION_REMOVED_BG: "callout-danger",
  SUGGESTION_REMOVED_TEXT: "badge-danger-ink",
  SURFACE: "surface",
  SURFACE_MUTED: "surface-muted",
  SURFACE_MUTED_STRONG: "surface-muted-strong",
  SURFACE_RECESSED: "surface-recessed",
  TEXT_DISABLED: "ink-disabled",
  TEXT_MUTED: "ink-muted",
  TEXT_MUTED_ON_SURFACE_MUTED: "ink-muted-strong",
  TEXT_OPTION_DESCRIPTION: "ink-muted-strong",
  TEXT_PRIMARY: "ink-primary",
  TEXT_SECONDARY: "ink-secondary",
  TRUST_WARNING_BORDER: "warning-line",
};

/** The script-read tokens: those a script reads with `getComputedStyle` (the delivery charts and a
 *  collaborator's presence), in `@theme static`, each a 6-digit hex. */
const SCRIPT_READ_TOKENS: readonly TokenRow[] = [
  ["chart-axis", "#cbd5e1", "#334155"],
  ["chart-label", "#64748b", "#94a3b8"],
  ["chart-split", "#e2e8f0", "#1e293b"],
  ["chart-outline", "#ffffff", "#0f172a"],
  ["chart-deploy", "#22c55e"],
  ["chart-failure", "#ef4444"],
  ["chart-waiting", "#f59e0b"],
  ["series-1", "#38bdf8"],
  ["series-2", "#f472b6"],
  ["series-3", "#a3e635"],
  ["series-4", "#fb923c"],
  ["series-5", "#c084fc"],
  ["series-6", "#facc15"],
  ["series-7", "#2dd4bf"],
  ["series-8", "#f87171"],
  ["series-9", "#818cf8"],
  ["series-10", "#4ade80"],
  ["series-placeholder", "#64748b"],
  ["series-other", "#a8a29e"],
  ["presence-1", "#0284c7"],
  ["presence-2", "#7c3aed"],
  ["presence-3", "#c2410c"],
  ["presence-4", "#047857"],
  ["presence-5", "#be123c"],
  ["presence-6", "#4338ca"],
];

const TINT_TOKENS: readonly TokenRow[] = [
  ["header-shadow", "rgb(28 25 23 / 0.06)"],
  ["composer-shadow", "rgb(28 25 23 / 0.07)"],
  ["margin-shadow", "rgb(28 25 23 / 0.14)"],
  ["menu-shadow", "rgb(28 25 23 / 0.18)"],
  ["details-scrim", "rgb(28 25 23 / 0.25)"],
  ["split-button-rule", "rgb(255 255 255 / 0.35)"],
  ["selection-bar-tint", "rgb(255 255 255 / 0.12)"],
  ["contents-shadow", "rgb(0 0 0 / 0.2)"],
  ["sheet-shadow", "rgb(15 23 42 / 0.08)"],
];

/** The prose tokens: the colours of Markdown's `prose`, in place of `dark:prose-invert`, in
 *  `@theme`. */
const PROSE_TOKENS: readonly TokenRow[] = [
  ["prose-link", "#0069a8", "#00bcff"],
  ["prose-counters", "var(--color-slate-500)", "var(--color-slate-400)"],
  ["prose-bullets", "var(--color-slate-300)", "var(--color-slate-600)"],
  ["prose-hr", "var(--color-slate-200)", "var(--color-slate-700)"],
  ["prose-quote-borders", "var(--color-slate-200)", "var(--color-slate-700)"],
  ["prose-kbd", "var(--color-slate-900)", "var(--color-white)"],
  [
    "prose-kbd-shadows",
    "color-mix(in oklab, var(--color-slate-900) 10%, transparent)",
    "rgb(255 255 255 / 10%)",
  ],
  ["prose-code", "var(--color-slate-900)", "var(--color-white)"],
  ["prose-pre-code", "var(--color-slate-200)", "var(--color-slate-300)"],
  ["prose-pre-bg", "var(--color-slate-800)", "rgb(0 0 0 / 50%)"],
  ["prose-th-borders", "var(--color-slate-300)", "var(--color-slate-600)"],
  ["prose-td-borders", "var(--color-slate-200)", "var(--color-slate-700)"],
];

/** The rule tokens: the colours `styles.css`'s own rules read, in `@theme`. */
const RULE_TOKENS: readonly TokenRow[] = [
  ["root-ink", "#0f172b", "#f1f5f9"],
  ["root-canvas", "#f8fafc", "#020618"],
  ["editor-code-bg", "#f1f5f9", "#1d293d"],
  ["editor-pre-bg", "#0f172b", "#020618"],
  ["editor-pre-ink", "#f1f5f9"],
  ["editor-quote-line", "#cad5e2", "#45556c"],
  ["editor-quote-ink", "#45556c", "#cad5e2"],
  ["editor-table-head-bg", "#f8fafc", "#1d293d"],
  ["doc-active-mark", "#0084d1", "#00bcff"],
  ["block-meta-ink", "#62748e", "#90a1b9"],
  ["block-badge-ink", "#45556c", "#90a1b9"],
  ["search-highlight", "#fee685", "#973c00"],
  ["mark-comment", "var(--color-amber-300)"],
  ["mark-comment-active-line", "var(--color-amber-400)"],
  ["mark-compose-line", "var(--color-amber-500)"],
  ["mark-insert", "var(--color-green-500)"],
  ["mark-delete", "var(--color-red-500)"],
  ["mark-delete-ink", "var(--color-slate-500)"],
];

/** Each colour declaration of `styles.css`'s own rules and the rule token it reads. */
const RULE_READINGS: readonly (readonly [selector: string, property: string, value: string])[] = [
  [":root", "color", "var(--color-root-ink)"],
  [":root", "background", "var(--color-root-canvas)"],
  [".dispatch-doc .proof-editor", "--code-bg", "var(--color-editor-code-bg)"],
  [".dispatch-doc .proof-editor", "--pre-bg", "var(--color-editor-pre-bg)"],
  [".dispatch-doc .proof-editor", "--pre-color", "var(--color-editor-pre-ink)"],
  [".dispatch-doc .proof-editor", "--blockquote-border", "var(--color-editor-quote-line)"],
  [".dispatch-doc .proof-editor", "--blockquote-color", "var(--color-editor-quote-ink)"],
  [
    ":is(.dispatch-doc .milkdown, .dispatch-markdown) :is(th, td)",
    "border",
    "1px solid var(--color-editor-quote-line)",
  ],
  [
    ":is(.dispatch-doc .milkdown, .dispatch-markdown) th",
    "background-color",
    "var(--color-editor-table-head-bg)",
  ],
  [
    ".dispatch-doc .dispatch-mark-active, .dispatch-doc .dispatch-block-active",
    "box-shadow",
    "inset 0 -2px 0 var(--color-doc-active-mark)",
  ],
  [".dispatch-doc .dispatch-change-block", "box-shadow", "inset 2px 0 0 var(--color-dot-success)"],
  [".dispatch-doc .dispatch-change-added", "background-color", "var(--color-diff-added)"],
  [".dispatch-doc .dispatch-change-added", "color", "var(--color-diff-added-ink)"],
  [
    ".dispatch-doc .dispatch-change-removed, .dispatch-doc .dispatch-change-removed-words",
    "background-color",
    "var(--color-badge-danger-raised)",
  ],
  [
    ".dispatch-doc .dispatch-change-removed, .dispatch-doc .dispatch-change-removed-words",
    "color",
    "var(--color-diff-removed-ink)",
  ],
  [
    ".dispatch-doc .mark-comment",
    "background-color",
    "color-mix(in oklab, var(--color-mark-comment) 30%, transparent)",
  ],
  [".dispatch-doc .mark-comment", "border-bottom", "2px solid var(--color-mark-comment)"],
  [
    ".dispatch-doc .mark-comment.mark-active",
    "background-color",
    "color-mix(in oklab, var(--color-mark-comment) 50%, transparent)",
  ],
  [
    ".dispatch-doc .mark-comment.mark-active",
    "border-bottom-color",
    "var(--color-mark-comment-active-line)",
  ],
  [
    ".dispatch-doc .mark-compose-anchor",
    "background-color",
    "color-mix(in oklab, var(--color-mark-comment) 22%, transparent)",
  ],
  [
    ".dispatch-doc .mark-compose-anchor",
    "border-bottom",
    "2px dashed var(--color-mark-compose-line)",
  ],
  [
    ".dispatch-doc .mark-insert",
    "background-color",
    "color-mix(in oklab, var(--color-mark-insert) 25%, transparent)",
  ],
  [".dispatch-doc .mark-insert", "border-bottom", "2px solid var(--color-mark-insert)"],
  [
    ".dispatch-doc .mark-delete",
    "background-color",
    "color-mix(in oklab, var(--color-mark-delete) 20%, transparent)",
  ],
  [".dispatch-doc .mark-delete", "color", "var(--color-mark-delete-ink)"],
  [
    ":is(.dispatch-doc, .dispatch-markdown) [data-proof-block-name]",
    "color",
    "var(--color-block-meta-ink)",
  ],
  [
    ":is(.dispatch-doc, .dispatch-markdown) [data-proof-block-badge]",
    "background-color",
    "var(--color-editor-code-bg)",
  ],
  [
    ":is(.dispatch-doc, .dispatch-markdown) [data-proof-block-badge]",
    "color",
    "var(--color-block-badge-ink)",
  ],
  [
    ":is(.dispatch-doc, .dispatch-markdown) [data-proof-block-title]",
    "color",
    "var(--color-root-ink)",
  ],
  [
    ":is(.dispatch-doc, .dispatch-markdown) [data-proof-block-attributes]",
    "color",
    "var(--color-block-meta-ink)",
  ],
  [".dispatch-doc .milkdown a", "color", "var(--color-prose-link)"],
  [
    ".dispatch-doc ::highlight(dispatch-search)",
    "background-color",
    "var(--color-search-highlight)",
  ],
  [".dispatch-doc ::highlight(dispatch-search)", "color", "var(--color-root-ink)"],
  [".dispatch-markdown", "--tw-prose-links", "var(--color-prose-link)"],
  [".dispatch-markdown", "--tw-prose-counters", "var(--color-prose-counters)"],
  [".dispatch-markdown", "--tw-prose-bullets", "var(--color-prose-bullets)"],
  [".dispatch-markdown", "--tw-prose-hr", "var(--color-prose-hr)"],
  [".dispatch-markdown", "--tw-prose-quote-borders", "var(--color-prose-quote-borders)"],
  [".dispatch-markdown", "--tw-prose-kbd", "var(--color-prose-kbd)"],
  [".dispatch-markdown", "--tw-prose-kbd-shadows", "var(--color-prose-kbd-shadows)"],
  [".dispatch-markdown", "--tw-prose-code", "var(--color-prose-code)"],
  [".dispatch-markdown", "--tw-prose-pre-code", "var(--color-prose-pre-code)"],
  [".dispatch-markdown", "--tw-prose-pre-bg", "var(--color-prose-pre-bg)"],
  [".dispatch-markdown", "--tw-prose-th-borders", "var(--color-prose-th-borders)"],
  [".dispatch-markdown", "--tw-prose-td-borders", "var(--color-prose-td-borders)"],
];

/** Each consumer of a tint token, the mark that names its token in its classes, and where the
 *  classes are read: an export of `classes.ts`, whose class string is the fourth column, or else
 *  a feature file's source without comments. */
const TINT_CONSUMERS: readonly (readonly [
  consumer: string,
  token: string,
  mark: string,
  exportClasses?: string,
])[] = [
  [
    "theme/classes.ts pageComposer.answering",
    "composer-shadow",
    "var(--color-composer-shadow)",
    classes.pageComposer.answering,
  ],
  [
    "theme/classes.ts pageComposer.box",
    "composer-shadow",
    "var(--color-composer-shadow)",
    classes.pageComposer.box,
  ],
  ["theme/classes.ts pageMenu", "menu-shadow", "var(--color-menu-shadow)", classes.pageMenu],
  [
    "theme/classes.ts detailsBackdrop25",
    "details-scrim",
    "bg-details-scrim",
    classes.detailsBackdrop25,
  ],
  [
    "theme/classes.ts splitButtonRule",
    "split-button-rule",
    "bg-split-button-rule",
    classes.splitButtonRule,
  ],
  [
    "theme/classes.ts selectionBarBg",
    "selection-bar-tint",
    "border-selection-bar-tint",
    classes.selectionBarBg,
  ],
  [
    "theme/classes.ts selectionBarKey",
    "selection-bar-tint",
    "bg-selection-bar-tint",
    classes.selectionBarKey,
  ],
  [
    "theme/classes.ts selectionBarButtonHoverBg",
    "selection-bar-tint",
    "hover:bg-selection-bar-tint",
    classes.selectionBarButtonHoverBg,
  ],
  [
    "theme/classes.ts selectionBarShadow",
    "contents-shadow",
    "var(--color-contents-shadow)",
    classes.selectionBarShadow,
  ],
  ["features/issue-page/IssueHeader.tsx", "header-shadow", "var(--color-header-shadow)"],
  ["features/margin/Margin.tsx", "margin-shadow", "var(--color-margin-shadow)"],
  ["features/issue-page/IssueActionsMenu.tsx", "menu-shadow", "var(--color-menu-shadow)"],
  ["features/issue-page/contents-frame.tsx", "contents-shadow", "var(--color-contents-shadow)"],
  ["features/margin/MarginSheet.tsx", "sheet-shadow", "var(--color-sheet-shadow)"],
];

// ------------------------------------------------------------------------------------------
// The baseline exports of the two modules of classes.
// ------------------------------------------------------------------------------------------

/** Every export name `shell-classes.ts` keeps exporting: 67. */
const BASE_SHELL_CLASSES_EXPORTS: readonly string[] = [
  "surfaceBg",
  "surfaceMutedBg",
  "skeletonBg",
  "textPrimaryOnCanvas",
  "textSecondaryOnCanvas",
  "textSecondaryOnSurface",
  "textMutedOnSurface",
  "textMutedOnSurfaceMuted",
  "dismissButtonText",
  "disclosureButtonText",
  "textMutedHoverToSecondary",
  "kbdHint",
  "borderDefault",
  "borderStrong",
  "focusVisibleRing",
  "linkText",
  "linkHoverText",
  "dangerText",
  "calloutDangerBorder",
  "calloutDangerBg",
  "calloutWarningBorder",
  "calloutWarningBg",
  "calloutWarningText",
  "badgeBlocking",
  "statusConnecting",
  "liveDotBg",
  "stalledDotBorder",
  "offlineDotBorder",
  "unknownDotBorder",
  "primaryButtonBg",
  "primaryButtonHoverBg",
  "primaryButtonEnabledHoverBg",
  "secondaryButtonText",
  "secondaryButtonBorder",
  "secondaryButtonHoverBorder",
  "secondaryButtonDisabledText",
  "inputClasses",
  "secondaryButtonCompact",
  "secondaryButton",
  "railBg",
  "railBorder",
  "railHoverBg",
  "railText",
  "railSecondaryText",
  "railMutedText",
  "railAccentText",
  "railAccentHoverText",
  "railHoverText",
  "railActiveBg",
  "railFocusOverlayBg",
  "railFocusOverlayText",
  "railDangerText",
  "railBadgeBg",
  "railBadgeText",
  "railNeedsYouBadgeBg",
  "railNeedsYouBadgeText",
  "pageInkText",
  "pageMutedText",
  "pageQuietText",
  "pageLineBorder",
  "pageInkFill",
  "pageSegmentDoneBg",
  "backdrop50",
  "borderTransparent",
  "textTransparent",
  "card",
  "canvasText",
];

/** Every export name `classes.ts` keeps exporting: 244, its two interfaces among them. */
const BASE_CLASSES_EXPORTS: readonly string[] = [
  "ColorPair",
  "ContrastCheck",
  "CONTRAST_CHECKS",
  "CANVAS",
  "SURFACE",
  "SURFACE_MUTED",
  "SURFACE_MUTED_STRONG",
  "SURFACE_RECESSED",
  "surfaceMutedHoverBg",
  "surfaceMutedStrongBg",
  "surfaceRecessedBg",
  "TEXT_PRIMARY",
  "TEXT_SECONDARY",
  "TEXT_MUTED",
  "TEXT_DISABLED",
  "TEXT_MUTED_ON_SURFACE_MUTED",
  "textPrimaryOnSurface",
  "textMutedOnCanvas",
  "textPrimaryOnSurfaceMuted",
  "textSecondaryOnSurfaceMuted",
  "textMutedOnSelectedCard",
  "textSecondaryHoverToPrimary",
  "surfaceMutedDisabledBg",
  "BORDER_DEFAULT",
  "BORDER_STRONG",
  "FOCUS_ACCENT",
  "CARD_HOVER_ACCENT",
  "CONTROL_HOVER_ACCENT",
  "borderStrongHover",
  "focusBorder",
  "focusRing",
  "hasFocusVisibleRing",
  "cardHoverBorder",
  "enabledCardHoverBorder",
  "controlHoverBorder",
  "forcedColorsPressedOutline",
  "LINK",
  "LINK_HOVER",
  "DANGER_TEXT",
  "DANGER_HOVER_TEXT",
  "DANGER_HOVER_BORDER",
  "SUCCESS_TEXT",
  "SUCCESS_HOVER_TEXT",
  "dangerHoverText",
  "dangerHoverBorder",
  "successText",
  "successHoverText",
  "hoverToDangerText",
  "issueStatusScale",
  "tableFilterActive",
  "tableResizeActive",
  "tableResizeHover",
  "CALLOUT_DANGER_BORDER",
  "CALLOUT_DANGER_BG",
  "CALLOUT_DANGER_TEXT",
  "CALLOUT_WARNING_BORDER",
  "CALLOUT_WARNING_BG",
  "CALLOUT_WARNING_TEXT",
  "CALLOUT_SUCCESS_BORDER",
  "CALLOUT_SUCCESS_BG",
  "CALLOUT_SUCCESS_TEXT",
  "CALLOUT_INFO_BORDER",
  "CALLOUT_INFO_BG",
  "CALLOUT_INFO_TITLE_TEXT",
  "INLINE_WARNING_TEXT",
  "calloutSuccessBorder",
  "calloutSuccessBg",
  "calloutSuccessText",
  "CALLOUT_SUCCESS_BODY_TEXT",
  "CALLOUT_SUCCESS_TIMESTAMP_TEXT",
  "calloutSuccessBodyText",
  "calloutSuccessTimestampText",
  "quoteAccentBorder",
  "successQuoteAccentBorder",
  "QUOTE_BODY_TEXT",
  "quoteBodyText",
  "SELECTED_CARD_BORDER",
  "SELECTED_CARD_BG",
  "TEXT_OPTION_DESCRIPTION",
  "selectedCardBorder",
  "selectedCardBg",
  "textOptionDescription",
  "checkboxAccent",
  "dragHandleBg",
  "textPrimaryOnSuccessCallout",
  "calloutInfoBorder",
  "calloutInfoBg",
  "calloutInfoTitleText",
  "inlineWarningText",
  "PROGRESS_TRACK",
  "PROGRESS_FILL",
  "PROGRESS_FILL_DONE",
  "TRUST_WARNING_BORDER",
  "progressTrack",
  "progressFill",
  "progressFillDone",
  "trustWarningBorder",
  "DECISION_UNSURE_TEXT",
  "DECISION_UNSURE_BORDER",
  "decisionUnsureText",
  "decisionUnsureBorder",
  "decisionUnsureAccent",
  "SUGGESTION_ADDED_BG",
  "SUGGESTION_ADDED_TEXT",
  "SUGGESTION_REMOVED_BG",
  "SUGGESTION_REMOVED_TEXT",
  "DIFF_ADDED_BG",
  "DIFF_ADDED_TEXT",
  "DIFF_REMOVED_BG",
  "DIFF_REMOVED_TEXT",
  "suggestionAddedBg",
  "suggestionAddedText",
  "suggestionRemovedBg",
  "suggestionRemovedText",
  "diffAddedBg",
  "diffAddedText",
  "diffRemovedBg",
  "diffRemovedText",
  "SEARCH_HIT_BG",
  "SEARCH_HIT_TEXT",
  "searchHitBg",
  "searchHitText",
  "BADGE_BLOCKING_BG",
  "BADGE_BLOCKING_TEXT",
  "BADGE_HIGH_BG",
  "BADGE_HIGH_TEXT",
  "BADGE_MED_BG",
  "BADGE_MED_TEXT",
  "BADGE_LOW_BG",
  "BADGE_LOW_TEXT",
  "BADGE_PRIMARY_BG",
  "BADGE_PRIMARY_TEXT",
  "badgeHigh",
  "badgeMed",
  "badgeLow",
  "badgePrimary",
  "priorityBadge",
  "askUrgencyBlockingBorder",
  "askUrgencyHighBorder",
  "askUrgencyMedBorder",
  "askUrgencyLowBorder",
  "askUrgencyAccent",
  "askBlockTint",
  "ASK_BLOCK_PILL_BLOCKING_BG",
  "ASK_BLOCK_PILL_HIGH_BG",
  "ASK_BLOCK_PILL_MED_BG",
  "askBlockPill",
  "STATUS_PILL_BG",
  "STATUS_PILL_TEXT",
  "statusPill",
  "statusPillDot",
  "approvalPill",
  "STATUS_CONNECTED_BG",
  "STATUS_CONNECTED_TEXT",
  "STATUS_CONNECTING_BG",
  "STATUS_CONNECTING_TEXT",
  "STATUS_OFFLINE_BG",
  "STATUS_OFFLINE_TEXT",
  "connectionDotConnected",
  "connectionDotConnecting",
  "connectionDotOffline",
  "connectionDotFailed",
  "unreadDotBg",
  "PRIMARY_BUTTON_DISABLED_BG",
  "primaryButtonDisabled",
  "primaryButton",
  "secondaryButtonGroupHoverBorder",
  "secondaryButtonGroupDisabledText",
  "growingField",
  "PAGE_COLORS",
  "pagePaperBg",
  "pageHairBorder",
  "pagePaneBg",
  "pageMarkBg",
  "pageGuideBg",
  "pageInkBg",
  "pageInkBorder",
  "pageHairBg",
  "pageQuestionBg",
  "pagePersonBg",
  "pageIssueBg",
  "pageWaitingBg",
  "pageHeaderControl",
  "pageField",
  "pageStatusProgressText",
  "pageStatusDoneText",
  "pageStatusIdleText",
  "pageWaitingChip",
  "pageLabelChip",
  "pageAvatar",
  "pageSegmentProgressBg",
  "pageSegmentBg",
  "pageRowBorder",
  "pageRowHoverBg",
  "pageFailedText",
  "pageDecisionText",
  "pageWordsText",
  "pageGuideLineBg",
  "pageFocusedRow",
  "pageOwnWordsRule",
  "pageFoldedHalo",
  "pagePointRing",
  "pagePointRingFolded",
  "pagePathRing",
  "pagePathRingFolded",
  "pageKindBullet",
  "pageKindTag",
  "pageStateText",
  "pageComposer",
  "pageSend",
  "pageSendAnswer",
  "pageComposerControl",
  "pageRowActs",
  "pageRowAct",
  "pageRowOption",
  "pageMenu",
  "pageMenuItem",
  "iconRailBg",
  "iconRailText",
  "iconRailHoverBg",
  "iconRailActive",
  "iconRailAccentBg",
  "backdrop40",
  "backdrop80",
  "detailsBackdrop25",
  "bgTransparent",
  "activeTabIndicatorBorder",
  "activeTabIndicatorText",
  "errorCodeBlockBg",
  "errorCodeBlockText",
  "highlightRing",
  "referencePillBorder",
  "newDividerLine",
  "progressBarFill",
  "switchOnBg",
  "switchOffBg",
  "switchThumbBg",
  "brushBand",
  "chartBar",
  "scrollFadeTrailing",
  "STALE_BLOCK_BORDER",
  "staleBlockMark",
  "CHANGED_SINCE_READ_BG",
  "changedSinceReadMark",
];

/**
 * What each colour export of the two modules draws, one entry per colour utility group: its
 * variants (less `dark:`), its property, its light and dark swatch, and its alpha, as
 * `variants:property=light/dark@alpha`, the form `colourEntries` below reads an export's class
 * string into. `detailsBackdrop25`'s scrim is written as the tint token holding its value,
 * `details-scrim`.
 */
const BASE_COLOUR_ENTRIES: Readonly<Record<string, readonly string[]>> = {
  "shell-classes.ts › backdrop50": ["bg=slate-950/slate-950@50"],
  "shell-classes.ts › badgeBlocking.bg": ["bg=rose-100/rose-950"],
  "shell-classes.ts › badgeBlocking.text": ["text=rose-800/rose-300"],
  "shell-classes.ts › borderDefault": ["border=slate-200/slate-800"],
  "shell-classes.ts › borderStrong": ["border=slate-300/slate-700"],
  "shell-classes.ts › borderTransparent": ["border=transparent/transparent"],
  "shell-classes.ts › calloutDangerBg": ["bg=rose-50/rose-950"],
  "shell-classes.ts › calloutDangerBorder": ["border=rose-200/rose-900"],
  "shell-classes.ts › calloutWarningBg": ["bg=amber-50/amber-950"],
  "shell-classes.ts › calloutWarningBorder": ["border=amber-200/amber-900"],
  "shell-classes.ts › calloutWarningText": ["text=amber-950/amber-300"],
  "shell-classes.ts › canvasText": ["bg=slate-50/slate-950", "text=slate-900/slate-100"],
  "shell-classes.ts › card": ["bg=white/slate-900", "border=slate-200/slate-800"],
  "shell-classes.ts › dangerText": ["text=rose-700/rose-400"],
  "shell-classes.ts › disclosureButtonText": [
    "hover:text=slate-700/slate-300",
    "text=slate-400/slate-600",
  ],
  "shell-classes.ts › dismissButtonText": [
    "hover:text=slate-900/slate-100",
    "text=slate-700/slate-300",
  ],
  "shell-classes.ts › focusVisibleRing": ["focus-visible:ring=sky-600/sky-400"],
  "shell-classes.ts › inputClasses(true)": [
    "bg=white/slate-950",
    "border=slate-300/slate-700",
    "focus:border=sky-600/sky-400",
  ],
  "shell-classes.ts › inputClasses(false)": [
    "bg=white/slate-900",
    "border=slate-300/slate-700",
    "focus:border=sky-600/sky-400",
  ],
  "shell-classes.ts › kbdHint": ["bg=slate-100/slate-800", "text=slate-600/slate-400"],
  "shell-classes.ts › linkHoverText": ["hover:text=sky-900/sky-300"],
  "shell-classes.ts › linkText": ["text=sky-700/sky-400"],
  "shell-classes.ts › liveDotBg": ["bg=emerald-500/emerald-400"],
  "shell-classes.ts › offlineDotBorder": ["border=slate-400/slate-600"],
  "shell-classes.ts › pageInkFill": ["bg=page-ink/slate-100", "text=page-paper/slate-950"],
  "shell-classes.ts › pageInkText": ["text=page-ink/slate-100"],
  "shell-classes.ts › pageLineBorder": ["border=page-line/slate-800"],
  "shell-classes.ts › pageMutedText": ["text=page-muted/slate-300"],
  "shell-classes.ts › pageQuietText": ["text=page-quiet/slate-400"],
  "shell-classes.ts › pageSegmentDoneBg": ["bg=page-passed/green-400"],
  "shell-classes.ts › primaryButtonBg": ["bg=sky-700/sky-700", "text=white/white"],
  "shell-classes.ts › primaryButtonEnabledHoverBg": ["not-refused:hover:bg=sky-800/sky-800"],
  "shell-classes.ts › primaryButtonHoverBg": ["hover:bg=sky-800/sky-800"],
  "shell-classes.ts › railAccentHoverText": ["hover:text=sky-200/sky-200"],
  "shell-classes.ts › railAccentText": ["text=sky-300/sky-300"],
  "shell-classes.ts › railActiveBg": ["bg=slate-800/slate-800"],
  "shell-classes.ts › railBadgeBg": ["bg=sky-500/sky-500"],
  "shell-classes.ts › railBadgeText": ["text=slate-950/slate-950"],
  "shell-classes.ts › railBg": ["bg=slate-950/slate-950"],
  "shell-classes.ts › railBorder": ["border=slate-800/slate-800"],
  "shell-classes.ts › railDangerText": ["text=rose-300/rose-300"],
  "shell-classes.ts › railFocusOverlayBg": ["focus:bg=slate-950/slate-950"],
  "shell-classes.ts › railFocusOverlayText": ["focus:text=slate-100/slate-100"],
  "shell-classes.ts › railHoverBg": ["hover:bg=slate-800/slate-800"],
  "shell-classes.ts › railHoverText": ["hover:text=slate-100/slate-100"],
  "shell-classes.ts › railMutedText": ["text=slate-400/slate-400"],
  "shell-classes.ts › railNeedsYouBadgeBg": ["bg=amber-500/amber-500"],
  "shell-classes.ts › railNeedsYouBadgeText": ["text=slate-950/slate-950"],
  "shell-classes.ts › railSecondaryText": ["text=slate-300/slate-300"],
  "shell-classes.ts › railText": ["text=slate-100/slate-100"],
  "shell-classes.ts › secondaryButton": [
    "border=slate-300/slate-700",
    "not-refused:hover:border=sky-500/sky-400",
    "refused:text=slate-400/slate-600",
    "text=slate-700/slate-300",
  ],
  "shell-classes.ts › secondaryButtonBorder": ["border=slate-300/slate-700"],
  "shell-classes.ts › secondaryButtonCompact": [
    "border=slate-300/slate-700",
    "not-refused:hover:border=sky-500/sky-400",
    "refused:text=slate-400/slate-600",
    "text=slate-700/slate-300",
  ],
  "shell-classes.ts › secondaryButtonDisabledText": ["refused:text=slate-400/slate-600"],
  "shell-classes.ts › secondaryButtonHoverBorder": ["not-refused:hover:border=sky-500/sky-400"],
  "shell-classes.ts › secondaryButtonText": ["text=slate-700/slate-300"],
  "shell-classes.ts › skeletonBg": ["bg=slate-100/slate-800"],
  "shell-classes.ts › stalledDotBorder": ["border=amber-500/amber-400"],
  "shell-classes.ts › statusConnecting.bg": ["bg=amber-100/amber-950"],
  "shell-classes.ts › statusConnecting.text": ["text=amber-800/amber-300"],
  "shell-classes.ts › surfaceBg": ["bg=white/slate-900"],
  "shell-classes.ts › surfaceMutedBg": ["bg=slate-100/slate-800"],
  "shell-classes.ts › textMutedHoverToSecondary": [
    "hover:text=slate-700/slate-300",
    "text=slate-500/slate-400",
  ],
  "shell-classes.ts › textMutedOnSurface": ["text=slate-500/slate-400"],
  "shell-classes.ts › textMutedOnSurfaceMuted": ["text=slate-600/slate-400"],
  "shell-classes.ts › textPrimaryOnCanvas": ["text=slate-900/slate-100"],
  "shell-classes.ts › textSecondaryOnCanvas": ["text=slate-700/slate-300"],
  "shell-classes.ts › textSecondaryOnSurface": ["text=slate-700/slate-300"],
  "shell-classes.ts › textTransparent": ["text=transparent/transparent"],
  "shell-classes.ts › unknownDotBorder": ["border=slate-400/slate-500"],
  "classes.ts › activeTabIndicatorBorder": ["border=sky-600/sky-400"],
  "classes.ts › activeTabIndicatorText": ["text=sky-700/sky-400"],
  "classes.ts › approvalPill.approved": [
    "border=emerald-700/emerald-400",
    "text=emerald-700/emerald-400",
  ],
  "classes.ts › approvalPill.awaiting": ["border=amber-700/amber-400", "text=amber-800/amber-300"],
  "classes.ts › approvalPill.changes_requested": [
    "border=rose-700/rose-400",
    "text=rose-700/rose-400",
  ],
  "classes.ts › approvalPill.draft": ["border=slate-300/slate-700", "text=slate-700/slate-300"],
  "classes.ts › approvalPill.stale": ["border=amber-700/amber-400", "text=amber-800/amber-300"],
  "classes.ts › askBlockPill.blocking.bg": ["bg=rose-100/rose-900"],
  "classes.ts › askBlockPill.blocking.text": ["text=rose-800/rose-300"],
  "classes.ts › askBlockPill.high.bg": ["bg=amber-100/amber-900"],
  "classes.ts › askBlockPill.high.text": ["text=amber-800/amber-300"],
  "classes.ts › askBlockPill.low.bg": ["bg=slate-100/slate-800"],
  "classes.ts › askBlockPill.low.text": ["text=slate-700/slate-300"],
  "classes.ts › askBlockPill.med.bg": ["bg=sky-100/sky-900"],
  "classes.ts › askBlockPill.med.text": ["text=sky-800/sky-300"],
  "classes.ts › askBlockTint.blocking": ["bg=rose-50/rose-950"],
  "classes.ts › askBlockTint.high": ["bg=amber-50/amber-950"],
  "classes.ts › askBlockTint.low": ["bg=white/slate-950"],
  "classes.ts › askBlockTint.med": ["bg=sky-50/sky-950"],
  "classes.ts › askUrgencyAccent.blocking": ["border-l=rose-500/rose-400"],
  "classes.ts › askUrgencyAccent.high": ["border-l=amber-500/amber-400"],
  "classes.ts › askUrgencyAccent.low": ["border-l=slate-400/slate-600"],
  "classes.ts › askUrgencyAccent.med": ["border-l=sky-500/sky-400"],
  "classes.ts › askUrgencyBlockingBorder": ["border-l=rose-500/rose-400"],
  "classes.ts › askUrgencyHighBorder": ["border-l=amber-500/amber-400"],
  "classes.ts › askUrgencyLowBorder": ["border-l=slate-400/slate-600"],
  "classes.ts › askUrgencyMedBorder": ["border-l=sky-500/sky-400"],
  "classes.ts › backdrop40": ["bg=slate-950/slate-950@40"],
  "classes.ts › backdrop80": ["bg=slate-950/slate-950@80"],
  "classes.ts › badgeHigh.bg": ["bg=amber-100/amber-950"],
  "classes.ts › badgeHigh.text": ["text=amber-800/amber-300"],
  "classes.ts › badgeLow.bg": ["bg=slate-100/slate-800"],
  "classes.ts › badgeLow.text": ["text=slate-700/slate-300"],
  "classes.ts › badgeMed.bg": ["bg=sky-100/sky-950"],
  "classes.ts › badgeMed.text": ["text=sky-800/sky-300"],
  "classes.ts › badgePrimary.bg": ["bg=sky-100/sky-950"],
  "classes.ts › badgePrimary.text": ["text=sky-800/sky-300"],
  "classes.ts › bgTransparent": ["bg=transparent/transparent"],
  "classes.ts › borderStrongHover": ["hover:border=slate-300/slate-700"],
  "classes.ts › brushBand": ["bg=sky-400/sky-400@15", "border=sky-400/sky-400@70"],
  "classes.ts › calloutInfoBg": ["bg=sky-50/sky-950"],
  "classes.ts › calloutInfoBorder": ["border=sky-200/sky-900"],
  "classes.ts › calloutInfoTitleText": ["text=sky-950/sky-300"],
  "classes.ts › calloutSuccessBg": ["bg=emerald-50/emerald-950"],
  "classes.ts › calloutSuccessBodyText": ["text=emerald-800/emerald-300"],
  "classes.ts › calloutSuccessBorder": ["border=emerald-200/emerald-900"],
  "classes.ts › calloutSuccessText": ["text=emerald-900/emerald-300"],
  "classes.ts › calloutSuccessTimestampText": ["text=emerald-700/emerald-400"],
  "classes.ts › cardHoverBorder": ["hover:border=sky-400/sky-300"],
  "classes.ts › changedSinceReadMark": ["bg=sky-50/sky-950"],
  "classes.ts › chartBar.neutral": ["fill=sky-500/sky-400"],
  "classes.ts › chartBar.met": ["fill=emerald-500/emerald-400"],
  "classes.ts › chartBar.missed": ["fill=rose-500/rose-400"],
  "classes.ts › chartBar.neutralFaint": ["fill=sky-200/sky-900"],
  "classes.ts › chartBar.metFaint": ["fill=emerald-200/emerald-900"],
  "classes.ts › chartBar.missedFaint": ["fill=rose-200/rose-900"],
  "classes.ts › chartBar.empty": ["fill=slate-300/slate-600"],
  "classes.ts › chartBar.targetLine": ["stroke=slate-500/slate-300"],
  "classes.ts › checkboxAccent": ["text=sky-600/sky-600"],
  "classes.ts › connectionDotConnected": ["bg=emerald-500/emerald-400"],
  "classes.ts › connectionDotConnecting": ["bg=amber-500/amber-400"],
  "classes.ts › connectionDotFailed": ["bg=rose-500/rose-400"],
  "classes.ts › connectionDotOffline": ["bg=slate-400/slate-500"],
  "classes.ts › controlHoverBorder": ["hover:border=sky-500/sky-400"],
  "classes.ts › dangerHoverBorder": ["hover:border=rose-300/rose-800"],
  "classes.ts › dangerHoverText": ["hover:text=rose-900/rose-300"],
  "classes.ts › decisionUnsureAccent": ["border-l=amber-700/amber-400", "text=amber-800/amber-300"],
  "classes.ts › decisionUnsureBorder": ["border-l=amber-700/amber-400"],
  "classes.ts › decisionUnsureText": ["text=amber-800/amber-300"],
  "classes.ts › detailsBackdrop25": ["bg=details-scrim/details-scrim"],
  "classes.ts › diffAddedBg": ["bg=emerald-100/emerald-900"],
  "classes.ts › diffAddedText": ["text=emerald-950/emerald-100"],
  "classes.ts › diffRemovedBg": ["bg=rose-100/rose-900"],
  "classes.ts › diffRemovedText": ["text=rose-950/rose-100"],
  "classes.ts › dragHandleBg": ["bg=slate-300/slate-700"],
  "classes.ts › enabledCardHoverBorder": ["not-refused:hover:border=sky-400/sky-300"],
  "classes.ts › errorCodeBlockBg": ["bg=white/rose-950"],
  "classes.ts › errorCodeBlockText": ["text=slate-900/rose-300"],
  "classes.ts › focusBorder": ["focus:border=sky-600/sky-400"],
  "classes.ts › focusRing": ["focus:ring=sky-600/sky-400"],
  "classes.ts › forcedColorsPressedOutline": [
    "forced-colors:aria-pressed:outline=CanvasText/CanvasText",
  ],
  "classes.ts › hasFocusVisibleRing": ["has-focus-visible:ring=sky-600/sky-400"],
  "classes.ts › highlightRing": ["ring=sky-400/sky-400"],
  "classes.ts › hoverToDangerText": ["hover:text=rose-700/rose-400"],
  "classes.ts › iconRailAccentBg": ["bg=icon-rail-accent/icon-rail-accent"],
  "classes.ts › iconRailActive": ["bg=icon-rail-active/icon-rail-active", "text=white/white"],
  "classes.ts › iconRailBg": ["bg=icon-rail/icon-rail"],
  "classes.ts › iconRailHoverBg": ["hover:bg=icon-rail-active/icon-rail-active"],
  "classes.ts › iconRailText": ["text=icon-rail-text/icon-rail-text"],
  "classes.ts › inlineWarningText": ["text=amber-800/amber-300"],
  "classes.ts › issueStatusScale.triage": ["bg=sky-100/sky-100", "text=sky-950/sky-950"],
  "classes.ts › issueStatusScale.icebox": ["bg=sky-200/sky-200", "text=sky-950/sky-950"],
  "classes.ts › issueStatusScale.backlog": ["bg=sky-300/sky-300", "text=sky-950/sky-950"],
  "classes.ts › issueStatusScale.todo": ["bg=sky-400/sky-400", "text=sky-950/sky-950"],
  "classes.ts › issueStatusScale.in_progress": ["bg=sky-500/sky-500", "text=sky-950/sky-950"],
  "classes.ts › issueStatusScale.testing": ["bg=sky-700/sky-700", "text=white/white"],
  "classes.ts › issueStatusScale.needs_review": ["bg=sky-800/sky-800", "text=white/white"],
  "classes.ts › issueStatusScale.retro": ["bg=sky-900/sky-900", "text=white/white"],
  "classes.ts › issueStatusScale.done": ["bg=sky-950/sky-950", "text=white/white"],
  "classes.ts › newDividerLine": ["bg=sky-200/sky-900"],
  "classes.ts › pageAvatar": ["bg=page-ink/slate-100", "text=page-paper/slate-950"],
  "classes.ts › pageComposer.answering": [
    "border=page-waiting/orange-400",
    "focus-within:border=page-waiting/orange-400",
  ],
  "classes.ts › pageComposer.box": [
    "bg=page-paper/slate-950",
    "border=page-hair/slate-700",
    "focus-within:border=page-ink/slate-100",
  ],
  "classes.ts › pageComposer.chipOff.ask": [
    "bg=page-paper/slate-950",
    "border=page-question/blue-400",
    "text=page-question/blue-400",
  ],
  "classes.ts › pageComposer.chipOff.comment": [
    "bg=page-paper/slate-950",
    "border=page-ink/slate-100",
    "text=page-ink/slate-100",
  ],
  "classes.ts › pageComposer.chipOn.ask": [
    "bg=page-question/blue-400",
    "border=page-question/blue-400",
    "text=page-paper/slate-950",
  ],
  "classes.ts › pageComposer.chipOn.comment": [
    "bg=page-ink/slate-100",
    "border=page-ink/slate-100",
    "text=page-paper/slate-950",
  ],
  "classes.ts › pageComposer.field": [
    "bg=transparent/transparent",
    "placeholder:text=page-quiet/slate-400",
    "text=page-ink/slate-100",
  ],
  "classes.ts › pageComposer.option": [
    "aria-pressed:bg=page-waiting-tint/orange-950",
    "aria-pressed:text=page-ink/slate-100",
    "border=page-waiting/orange-400",
    "text=page-waiting-text/orange-300",
  ],
  "classes.ts › pageComposer.target": ["bg=page-pane/slate-900", "text=page-muted/slate-300"],
  "classes.ts › pageComposer.targetAnswering": [
    "bg=page-waiting-tint/orange-950",
    "text=page-waiting-text/orange-300",
  ],
  "classes.ts › pageComposer.targetClear": ["text=page-quiet/slate-400"],
  "classes.ts › pageDecisionText": ["text=page-decision/violet-400"],
  "classes.ts › pageFailedText": ["text=page-failed/red-400"],
  "classes.ts › pageField": [
    "bg=page-paper/slate-950",
    "border=page-hair/slate-700",
    "focus:border=page-ink/slate-100",
    "placeholder:text=page-quiet/slate-400",
    "text=page-ink/slate-100",
  ],
  "classes.ts › pageFocusedRow": ["bg=page-pane/slate-900"],
  "classes.ts › pageGuideBg": ["bg=page-guide/slate-800"],
  "classes.ts › pageGuideLineBg": ["bg=page-line/slate-800"],
  "classes.ts › pageHairBg": ["bg=page-hair/slate-700"],
  "classes.ts › pageHairBorder": ["border=page-hair/slate-700"],
  "classes.ts › pageHeaderControl": [
    "bg=page-paper/slate-950",
    "border=page-line/slate-800",
    "focus-visible:ring=sky-600/sky-400",
    "text=page-muted/slate-300",
  ],
  "classes.ts › pageInkBg": ["bg=page-ink/slate-100"],
  "classes.ts › pageInkBorder": ["border=page-ink/slate-100"],
  "classes.ts › pageIssueBg": ["bg=page-issue/stone-300"],
  "classes.ts › pageKindBullet.agent": ["bg=page-bullet/slate-500"],
  "classes.ts › pageKindBullet.check": ["bg=page-check/indigo-400"],
  "classes.ts › pageKindBullet.child": ["bg=page-child/pink-400"],
  "classes.ts › pageKindBullet.context": ["bg=page-hair/slate-700"],
  "classes.ts › pageKindBullet.decision": ["bg=page-decision/violet-400"],
  "classes.ts › pageKindBullet.issue": ["bg=page-issue/stone-300"],
  "classes.ts › pageKindBullet.person": ["bg=page-ink/slate-100"],
  "classes.ts › pageKindBullet.question": ["bg=page-question/blue-400"],
  "classes.ts › pageKindBullet.statement": ["bg=page-statement/teal-400"],
  "classes.ts › pageKindBullet.step": ["bg=page-step/amber-400"],
  "classes.ts › pageKindTag.agent": ["text=page-quiet/slate-400"],
  "classes.ts › pageKindTag.check": ["text=page-check/indigo-400"],
  "classes.ts › pageKindTag.child": ["text=pink-700/pink-400"],
  "classes.ts › pageKindTag.context": ["text=page-quiet/slate-400"],
  "classes.ts › pageKindTag.decision": ["text=page-decision/violet-400"],
  "classes.ts › pageKindTag.issue": ["text=page-issue/stone-300"],
  "classes.ts › pageKindTag.person": ["text=page-ink/slate-100"],
  "classes.ts › pageKindTag.question": ["text=page-question/blue-400"],
  "classes.ts › pageKindTag.statement": ["text=page-statement/teal-400"],
  "classes.ts › pageKindTag.step": ["text=page-step/amber-400"],
  "classes.ts › pageLabelChip": [
    "bg=page-pane/slate-900",
    "border=page-hair/slate-700",
    "text=page-muted/slate-300",
  ],
  "classes.ts › pageMarkBg": ["bg=page-mark/slate-800"],
  "classes.ts › pageMenu": ["bg=page-paper/slate-950", "border=page-hair/slate-700"],
  "classes.ts › pageMenuItem": ["hover:bg=page-mark/slate-800", "text=page-ink/slate-100"],
  "classes.ts › pagePaneBg": ["bg=page-pane/slate-900"],
  "classes.ts › pagePaperBg": ["bg=page-paper/slate-950"],
  "classes.ts › pagePathRing": ["outline=page-bullet/slate-500"],
  "classes.ts › pagePathRingFolded": ["outline=page-bullet/slate-500"],
  "classes.ts › pagePersonBg": ["bg=page-ink/slate-100"],
  "classes.ts › pagePointRing": ["outline=page-quiet/slate-400"],
  "classes.ts › pagePointRingFolded": ["outline=page-quiet/slate-400"],
  "classes.ts › pageQuestionBg": ["bg=page-question/blue-400"],
  "classes.ts › pageRowAct": ["hover:text=page-ink/slate-100"],
  "classes.ts › pageRowActs": ["text=page-muted/slate-300"],
  "classes.ts › pageRowBorder": ["border=page-line/slate-800"],
  "classes.ts › pageRowHoverBg": ["hover:bg=page-mark/slate-800"],
  "classes.ts › pageRowOption": [
    "aria-pressed:bg=page-waiting-tint/orange-950",
    "aria-pressed:text=page-ink/slate-100",
    "hover:bg=page-waiting-tint/orange-950",
  ],
  "classes.ts › pageSegmentBg": ["bg=page-hair/slate-700"],
  "classes.ts › pageSegmentProgressBg": ["bg=page-in-progress/blue-400"],
  "classes.ts › pageSend": [
    "bg=page-ink/slate-100",
    "focus-visible:ring=sky-600/sky-400",
    "refused:bg=page-hair/slate-700",
    "refused:text=page-muted/slate-300",
    "text=page-paper/slate-950",
  ],
  "classes.ts › pageSendAnswer": [
    "bg=page-waiting-text/orange-300",
    "focus-visible:ring=sky-600/sky-400",
    "refused:bg=page-hair/slate-700",
    "refused:text=page-muted/slate-300",
    "text=page-paper/slate-950",
  ],
  "classes.ts › pageStateText.decision": ["text=page-decision/violet-400"],
  "classes.ts › pageStateText.failed": ["text=page-failed/red-400"],
  "classes.ts › pageStateText.notRun": ["text=page-not-run/gray-400"],
  "classes.ts › pageStateText.passed": ["text=page-passed/green-400"],
  "classes.ts › pageStateText.quiet": ["text=page-quiet/slate-400"],
  "classes.ts › pageStateText.waiting": ["text=page-waiting-text/orange-300"],
  "classes.ts › pageStatusDoneText": ["text=page-passed/green-400"],
  "classes.ts › pageStatusIdleText": ["text=page-not-run/gray-400"],
  "classes.ts › pageStatusProgressText": ["text=page-in-progress/blue-400"],
  "classes.ts › pageWaitingBg": ["bg=page-waiting/orange-400"],
  "classes.ts › pageWaitingChip": [
    "bg=page-waiting-tint/orange-950",
    "border=page-waiting/orange-400",
    "text=page-waiting-text/orange-300",
  ],
  "classes.ts › pageWordsText": ["text=page-words/slate-200"],
  "classes.ts › primaryButton": [
    "bg=sky-700/sky-700",
    "not-refused:hover:bg=sky-800/sky-800",
    "refused:bg=slate-300/slate-700",
    "refused:text=slate-700/slate-300",
    "text=white/white",
  ],
  "classes.ts › primaryButtonDisabled": [
    "refused:bg=slate-300/slate-700",
    "refused:text=slate-700/slate-300",
  ],
  "classes.ts › progressBarFill": ["bg=sky-600/sky-400"],
  "classes.ts › progressFill": ["bg=emerald-700/emerald-400"],
  "classes.ts › progressFillDone": ["bg=emerald-600/emerald-400"],
  "classes.ts › progressTrack": ["bg=slate-200/slate-700"],
  "classes.ts › quoteAccentBorder": ["border=sky-400/sky-400"],
  "classes.ts › quoteBodyText": ["text=slate-600/slate-400"],
  "classes.ts › referencePillBorder": ["border=sky-300/sky-300"],
  "classes.ts › searchHitBg": ["bg=amber-100/amber-950"],
  "classes.ts › searchHitText": ["text=amber-950/amber-100"],
  "classes.ts › secondaryButtonGroupDisabledText": ["group-refused:text=slate-400/slate-600"],
  "classes.ts › secondaryButtonGroupHoverBorder": [
    "group-not-refused:group-hover:border=sky-500/sky-400",
  ],
  "classes.ts › selectedCardBg": ["bg=sky-50/sky-950"],
  "classes.ts › selectedCardBorder": ["border=sky-500/sky-400"],
  "classes.ts › staleBlockMark": ["border-l=amber-700/amber-400"],
  "classes.ts › statusPill.bg": ["bg=slate-100/slate-800"],
  "classes.ts › statusPill.text": ["text=slate-800/slate-200"],
  "classes.ts › statusPillDot": ["bg=slate-500/slate-400"],
  "classes.ts › successHoverText": ["hover:text=emerald-900/emerald-300"],
  "classes.ts › successQuoteAccentBorder": ["border=emerald-400/emerald-400"],
  "classes.ts › successText": ["text=emerald-700/emerald-400"],
  "classes.ts › suggestionAddedBg": ["bg=emerald-50/emerald-950"],
  "classes.ts › suggestionAddedText": ["text=emerald-800/emerald-300"],
  "classes.ts › suggestionRemovedBg": ["bg=rose-50/rose-950"],
  "classes.ts › suggestionRemovedText": ["text=rose-800/rose-300"],
  "classes.ts › surfaceMutedDisabledBg": ["disabled:bg=slate-100/slate-800"],
  "classes.ts › surfaceMutedHoverBg": ["hover:bg=slate-100/slate-800"],
  "classes.ts › surfaceMutedStrongBg": ["bg=slate-200/slate-700"],
  "classes.ts › surfaceRecessedBg": ["bg=white/slate-950"],
  "classes.ts › switchOffBg": ["bg=slate-300/slate-700"],
  "classes.ts › switchOnBg": ["bg=sky-600/sky-500"],
  "classes.ts › switchThumbBg": ["bg=white/white"],
  "classes.ts › tableFilterActive": ["bg=sky-100/sky-900", "text=sky-700/sky-300"],
  "classes.ts › tableResizeActive": ["bg=sky-500/sky-400"],
  "classes.ts › tableResizeHover": ["hover:bg=sky-300/sky-700"],
  "classes.ts › textMutedOnCanvas": ["text=slate-500/slate-400"],
  "classes.ts › textMutedOnSelectedCard": ["text=slate-600/slate-400"],
  "classes.ts › textOptionDescription": ["text=slate-600/slate-400"],
  "classes.ts › textPrimaryOnSuccessCallout": ["text=slate-900/slate-100"],
  "classes.ts › textPrimaryOnSurface": ["text=slate-900/slate-100"],
  "classes.ts › textPrimaryOnSurfaceMuted": ["text=slate-900/slate-100"],
  "classes.ts › textSecondaryHoverToPrimary": [
    "hover:text=slate-900/slate-100",
    "text=slate-700/slate-300",
  ],
  "classes.ts › textSecondaryOnSurfaceMuted": ["text=slate-700/slate-300"],
  "classes.ts › trustWarningBorder": ["border=amber-700/amber-400"],
  "classes.ts › unreadDotBg": ["bg=sky-500/sky-400"],
};

// ------------------------------------------------------------------------------------------
// Reading `styles.css`'s token declarations and its rules.
// ------------------------------------------------------------------------------------------

const THEME_PRELUDE = /^@theme(?:\s+static)?$/;
const DARK_SCHEME_PRELUDE = /^@media\s*\(\s*prefers-color-scheme\s*:\s*dark\s*\)$/;
/** The issue page's tokens, which `page-colours.test.ts` holds. */
const PAGE_TOKEN = /^--color-(?:page-|icon-rail)/;

type TokenBlock = ThemeTokenDeclaration["block"];
type LightBlock = Exclude<TokenBlock, "dark :root">;

const TOP_LEVEL_BLOCKS = topLevelBlocks(withoutComments(stylesCss));

/** Each `--color-*` declaration of a top-level `@theme` or `@theme static` block, and of the
 *  `:root` of a top-level dark-scheme block, in the order written, its value collapsed. */
const TOKEN_DECLARATIONS: readonly ThemeTokenDeclaration[] = themeTokenDeclarations(stylesCss).map(
  (declaration) => ({ ...declaration, value: collapsed(declaration.value) })
);

/** The block `styles.css` declares the class-role token `token`'s light value in. */
function themeBlockOf(token: string): LightBlock {
  return STATIC_THEME_TOKENS.has(token) ? "@theme static" : "@theme";
}

/**
 * One line for each way `styles.css` differs from `--color-<token>: <light>` declared once in
 * `block`, and `--color-<token>: <dark>` declared once in the dark scheme's `:root`, or not there
 * at all for a token with no dark value.
 */
function tokenProblems(
  token: string,
  block: LightBlock,
  light: string,
  dark: string | undefined
): string[] {
  const name = `--color-${token}`;
  const problems: string[] = [];
  const lights = TOKEN_DECLARATIONS.filter(
    (one) => one.property === name && one.block !== "dark :root"
  );
  const darks = TOKEN_DECLARATIONS.filter(
    (one) => one.property === name && one.block === "dark :root"
  );
  const [first] = lights;
  if (first === undefined) {
    problems.push(`${name}: no light declaration, the table has ${light} in ${block}`);
  } else if (lights.length > 1) {
    problems.push(
      `${name}: declared ${lights.length} times (${lights.map((one) => `${one.value} in ${one.block}`).join(", ")}), the table has ${light} in ${block}`
    );
  } else if (first.block !== block || first.value !== light) {
    problems.push(`${name}: ${first.value} in ${first.block}, the table has ${light} in ${block}`);
  }
  if (dark === undefined) {
    if (darks.length > 0) {
      problems.push(
        `${name} (dark): ${darks.map(({ value }) => value).join(", ")}, the table has no dark value for it`
      );
    }
  } else if (darks.length !== 1 || darks[0]?.value !== dark) {
    const found = darks.length === 0 ? "missing" : darks.map(({ value }) => value).join(", ");
    problems.push(`${name} (dark): ${found}, the table has ${dark}`);
  }
  return problems;
}

/** A class-role token's problems: it names its Tailwind shade as `var(--color-<shade>)`. */
function themeTokenProblems([token, light, dark]: TokenRow): string[] {
  const block = themeBlockOf(token);
  const darkValue = dark === undefined ? undefined : `var(--color-${dark})`;
  return tokenProblems(token, block, `var(--color-${light})`, darkValue);
}

// ------------------------------------------------------------------------------------------
// Reading `classes.ts`'s colour tables.
// ------------------------------------------------------------------------------------------

interface SwatchNames {
  readonly dark: string;
  readonly light: string;
}

/** The swatch names of a `ColorPair`, or `undefined` for anything else. */
function swatchNames(value: unknown): SwatchNames | undefined {
  if (typeof value !== "object" || value === null || !("light" in value) || !("dark" in value)) {
    return undefined;
  }
  const name = (swatch: unknown): unknown =>
    typeof swatch === "object" && swatch !== null && "name" in swatch ? swatch.name : undefined;
  const light = name(value.light);
  const dark = name(value.dark);
  return typeof light === "string" && typeof dark === "string" ? { dark, light } : undefined;
}

/** `THEME_COLORS` of `classes.ts`: each class-role token's swatch names in each scheme. */
const THEME_COLOR_NAMES: ReadonlyMap<string, SwatchNames> = new Map(
  Object.entries(classes.THEME_COLORS).map(([token, pair]) => [
    token,
    { dark: pair.dark.name, light: pair.light.name },
  ])
);

/** `THEME_TINTS` of `classes.ts`: the tint tokens a class names, which no swatch renders. */
const THEME_TINT_NAMES: ReadonlySet<string> = new Set<string>(classes.THEME_TINTS);

const PAGE_COLOR_NAMES: ReadonlyMap<string, SwatchNames> = new Map(
  Object.entries(classes.PAGE_COLORS).map(([token, pair]) => [
    token,
    { dark: pair.dark.name, light: pair.light.name },
  ])
);

// ------------------------------------------------------------------------------------------
// Reading the colours of a class string.
// ------------------------------------------------------------------------------------------

/** The prefixes of Tailwind's colour utilities, the longer of two that share a start first. */
const COLOUR_PREFIXES: readonly string[] = [
  "border-x",
  "border-y",
  "border-s",
  "border-e",
  "border-t",
  "border-r",
  "border-b",
  "border-l",
  "border",
  "ring-offset",
  "inset-ring",
  "ring",
  "inset-shadow",
  "drop-shadow",
  "text-shadow",
  "shadow",
  "outline",
  "divide",
  "placeholder",
  "decoration",
  "caret",
  "accent",
  "fill",
  "stroke",
  "from",
  "via",
  "to",
  "bg",
  "text",
];

const SHADOW_PREFIXES: ReadonlySet<string> = new Set([
  "shadow",
  "inset-shadow",
  "drop-shadow",
  "text-shadow",
]);

/** The values a colour prefix takes that are no colour, by prefix: a width, a style, a size. */
const NON_COLOUR_VALUES: Readonly<Record<string, RegExp>> = {
  bg: /^(?:none|fixed|local|scroll|auto|cover|contain|center|top|bottom|left|right|(?:left|right)-(?:top|bottom)|repeat(?:-x|-y|-round|-space)?|no-repeat|clip-(?:border|padding|content|text)|origin-(?:border|padding|content)|blend-[a-z-]+|linear-.+|radial(?:-.+)?|conic(?:-.+)?)$/,
  border: /^(?:solid|dashed|dotted|double|hidden|none|collapse|separate|spacing-.+|[xysetrbl])$/,
  decoration: /^(?:solid|double|dotted|dashed|wavy|auto|from-font|clone|slice)$/,
  divide: /^(?:[xy](?:-reverse|-\d+)?|solid|dashed|dotted|double|none)$/,
  fill: /^none$/,
  from: /^\d+%$/,
  outline: /^(?:none|hidden|solid|dashed|dotted|double|offset-.+)$/,
  ring: /^inset$/,
  shadow: /^(?:2xs|xs|sm|md|lg|xl|2xl|none|inner)$/,
  stroke: /^none$/,
  text: /^(?:xs|sm|base|lg|xl|[2-9]xl|left|center|right|justify|start|end|wrap|nowrap|balance|pretty|ellipsis|clip)$/,
  to: /^\d+%$/,
  via: /^\d+%$/,
};

/** A bracketed value that names a colour: a hex value, a colour function or Tailwind's `color:`
 *  hint (`raw-color-pattern.ts`'s rule). */
const ARBITRARY_COLOUR =
  /^\[(?:#|color:|(?:rgba?|hsla?|hwb|lab|lch|oklab|oklch|color|color-mix|light-dark|device-cmyk|contrast-color)\()/i;

const PALETTE_SHADE = new RegExp(`^(?:(?:${COLOR_FAMILIES.join("|")})-\\d{2,3}|white|black)$`);

/** CSS Color 4's system colours, which name the colour the browser draws in forced colours. */
const SYSTEM_COLOURS: ReadonlySet<string> = new Set([
  "accentcolor",
  "accentcolortext",
  "activetext",
  "buttonborder",
  "buttonface",
  "buttontext",
  "canvas",
  "canvastext",
  "field",
  "fieldtext",
  "graytext",
  "highlight",
  "highlighttext",
  "linktext",
  "mark",
  "marktext",
  "selecteditem",
  "selecteditemtext",
  "visitedtext",
]);

/** How a colour value resolves: through a table of `classes.ts`, `token` naming its `THEME_COLORS`
 *  or `THEME_TINTS` key, or as a colour keyword the theme allows; or not, as a palette shade or a
 *  literal does. */
interface Resolution extends SwatchNames {
  readonly resolved: boolean;
  readonly token?: string;
}

interface ColourTables {
  readonly page: ReadonlyMap<string, SwatchNames>;
  readonly theme: ReadonlyMap<string, SwatchNames>;
  readonly tints: ReadonlySet<string>;
}

/** The colour `value` names after a colour prefix, or `undefined` where it names none. */
function resolveColour(
  prefix: string,
  value: string,
  tables: ColourTables
): Resolution | undefined {
  const theme = tables.theme.get(value);
  if (theme !== undefined) return { ...theme, resolved: true, token: value };
  const page = tables.page.get(value);
  if (page !== undefined) return { ...page, resolved: true };
  if (tables.tints.has(value)) return { dark: value, light: value, resolved: true, token: value };
  if (/^(?:transparent|current|inherit)$/.test(value)) {
    return { dark: value, light: value, resolved: true };
  }
  const keyword = /^\[([a-z][a-z-]*)\]$/i.exec(value)?.[1];
  if (keyword !== undefined && SYSTEM_COLOURS.has(keyword.toLowerCase())) {
    return { dark: keyword, light: keyword, resolved: true };
  }
  const literal =
    PALETTE_SHADE.test(value) ||
    ARBITRARY_COLOUR.test(value) ||
    value.startsWith("(color:") ||
    (keyword !== undefined && Bun.color(keyword, "hex") !== null) ||
    (!SHADOW_PREFIXES.has(prefix) && (value.startsWith("(--") || value.startsWith("[var(--")));
  return literal ? { dark: value, light: value, resolved: false } : undefined;
}

/** `token` split into its variants and its utility, at each `:` outside brackets and parentheses. */
function variantsOf(token: string): { utility: string; variants: string[] } {
  const parts: string[] = [];
  let depth = 0;
  let start = 0;
  for (let at = 0; at < token.length; at++) {
    const char = token[at];
    if (char === "[" || char === "(") depth++;
    else if (char === "]" || char === ")") depth--;
    else if (char === ":" && depth === 0) {
      parts.push(token.slice(start, at));
      start = at + 1;
    }
  }
  return { utility: token.slice(start), variants: parts };
}

/** A value and its alpha (`slate-950/50`), the alpha after a `/` outside brackets. */
function alphaOf(value: string): { alpha: string; value: string } {
  const opening = value[0];
  const close =
    opening === "[" ? value.lastIndexOf("]") : opening === "(" ? value.lastIndexOf(")") : -1;
  const slash = value.indexOf("/", close + 1);
  return slash === -1
    ? { alpha: "", value }
    : { alpha: value.slice(slash + 1), value: value.slice(0, slash) };
}

/** What a colour-prefixed utility is: a colour, a value that is none (a width, a style, a size,
 *  a bracketed length or image), or neither, which a check that must read every colour refuses
 *  rather than passes over. */
type UtilityReading =
  | {
      readonly alpha: string;
      readonly kind: "colour";
      readonly property: string;
      readonly resolution: Resolution;
    }
  | { readonly kind: "none" }
  | { readonly kind: "unknown" };

function readUtility(utility: string, tables: ColourTables): UtilityReading {
  const bare = utility.replace(/^!|!$/g, "").replace(/^-/, "");
  const candidates = COLOUR_PREFIXES.filter((prefix) => bare.startsWith(`${prefix}-`));
  for (const prefix of candidates) {
    const { alpha, value } = alphaOf(bare.slice(prefix.length + 1));
    const resolution = resolveColour(prefix, value, tables);
    if (resolution !== undefined) return { alpha, kind: "colour", property: prefix, resolution };
  }
  const isNone = (prefix: string): boolean => {
    const value = bare.slice(prefix.length + 1);
    const group = prefix.startsWith("border")
      ? "border"
      : SHADOW_PREFIXES.has(prefix)
        ? "shadow"
        : prefix.replace("-offset", "");
    return (
      /^\d+(?:\.\d+)?$/.test(value) ||
      value.startsWith("[") ||
      value.startsWith("(") ||
      (NON_COLOUR_VALUES[group]?.test(value) ?? false)
    );
  };
  return candidates.length === 0 || candidates.some(isNone)
    ? { kind: "none" }
    : { kind: "unknown" };
}

/**
 * The colours of one class string: one entry per variant chain (less `dark:`) and property, with
 * the swatch it draws in each scheme (a `dark:` utility's own, else the one a token carries for
 * the dark scheme) and its alpha; each utility that names no colour of the tables; and each
 * `THEME_COLORS` or `THEME_TINTS` token it reads.
 */
function colourEntries(
  classString: string,
  tables: ColourTables
): { entries: string[]; tokens: string[]; unresolved: string[] } {
  const groups = new Map<
    string,
    { alphas: Set<string>; dark: string[]; light: string[]; lightDark: string[] }
  >();
  const tokens: string[] = [];
  const unresolved: string[] = [];
  for (const token of classString.split(/\s+/).filter(Boolean)) {
    const { utility, variants } = variantsOf(token);
    const reading = readUtility(utility, tables);
    if (reading.kind === "none") continue;
    if (reading.kind === "unknown") {
      unresolved.push(token);
      continue;
    }
    const { alpha, property, resolution } = reading;
    if (!resolution.resolved) unresolved.push(token);
    if (resolution.token !== undefined) tokens.push(resolution.token);
    const important = /^!|!$/.test(utility) ? "!" : "";
    const chain = variants.filter((variant) => variant !== "dark");
    const key = `${[...chain, property].join(":")}${important}`;
    const group = groups.get(key) ?? { alphas: new Set(), dark: [], light: [], lightDark: [] };
    groups.set(key, group);
    if (alpha !== "") group.alphas.add(alpha);
    if (variants.includes("dark")) {
      group.dark.push(resolution.dark);
    } else {
      group.light.push(resolution.light);
      group.lightDark.push(resolution.dark);
    }
  }
  const entries = [...groups].map(([key, { alphas, dark, light, lightDark }]) => {
    const alpha = alphas.size === 0 ? "" : `@${[...alphas].join("|")}`;
    const darkNames = dark.length > 0 ? dark : lightDark;
    return `${key}=${light.join("+") || "(none)"}/${darkNames.join("+")}${alpha}`;
  });
  return { entries: entries.sort(), tokens, unresolved };
}

/** Each module of classes, and the branches its function exports are read with. */
const MODULES = [
  ["shell-classes.ts", shellClasses, SHELL_CLASS_FUNCTION_BRANCHES],
  ["classes.ts", classes, undefined],
] as const;

/** Every class string of every export of the two modules of classes, by its path
 *  (`classStringsOf`). */
function exportClassStrings(): [path: string, classes: string][] {
  return MODULES.flatMap(([file, module, branches]) =>
    classStringsOf(module, branches).map(([path, value]): [string, string] => [
      `${file} › ${path}`,
      value,
    ])
  );
}

/** A problem for each function export of the two modules of classes with no branches pinned to
 *  read it, whose class strings `exportClassStrings` cannot read. */
function unpinnedFunctionExports(): string[] {
  return MODULES.flatMap(([file, module, branches]) =>
    Object.entries(module)
      .filter(([name, value]) => typeof value === "function" && branches?.[name] === undefined)
      .map(([name]) => `${file} › ${name}: a function export with no branches pinned to read it`)
  );
}

// ------------------------------------------------------------------------------------------
// The export names of a module, read from its syntax tree.
// ------------------------------------------------------------------------------------------

function bindingNames(name: ts.BindingName): string[] {
  if (ts.isIdentifier(name)) return [name.text];
  return name.elements.flatMap((element) =>
    ts.isOmittedExpression(element) ? [] : bindingNames(element.name)
  );
}

/** Each name `fileName` exports: its exported variables, functions, classes, interfaces, types
 *  and enums, and each name an `export { … }` declaration names. */
function exportedNames(fileName: string): Set<string> {
  const file = ts.createSourceFile(
    fileName,
    readFileSync(join(THEME_DIR, fileName), "utf8"),
    ts.ScriptTarget.Latest
  );
  const names = new Set<string>();
  for (const statement of file.statements) {
    if (ts.isExportDeclaration(statement)) {
      const clause = statement.exportClause;
      if (clause !== undefined && ts.isNamedExports(clause)) {
        for (const element of clause.elements) names.add(element.name.text);
      } else if (clause !== undefined) {
        names.add(clause.name.text);
      }
      continue;
    }
    const exported =
      ts.canHaveModifiers(statement) &&
      (ts.getModifiers(statement) ?? []).some(({ kind }) => kind === ts.SyntaxKind.ExportKeyword);
    if (!exported) continue;
    if (ts.isVariableStatement(statement)) {
      for (const { name } of statement.declarationList.declarations) {
        for (const one of bindingNames(name)) names.add(one);
      }
    } else if (
      (ts.isFunctionDeclaration(statement) ||
        ts.isClassDeclaration(statement) ||
        ts.isInterfaceDeclaration(statement) ||
        ts.isTypeAliasDeclaration(statement) ||
        ts.isEnumDeclaration(statement)) &&
      statement.name !== undefined
    ) {
      names.add(statement.name.text);
    }
  }
  return names;
}

// ------------------------------------------------------------------------------------------
// The rows.
// ------------------------------------------------------------------------------------------

describe("the colour tokens of the web app's classes", () => {
  test("preserves every baseline export name of classes.ts and shell-classes.ts (values, functions, types, interfaces, and re-exports)", () => {
    const problems: string[] = [];
    for (const [file, base] of [
      ["shell-classes.ts", BASE_SHELL_CLASSES_EXPORTS],
      ["classes.ts", BASE_CLASSES_EXPORTS],
    ] as const) {
      const names = exportedNames(file);
      for (const name of base) {
        if (!names.has(name)) problems.push(`${file}: ${name} is no longer exported`);
      }
    }
    console.log(
      `baseline export names checked: ${BASE_SHELL_CLASSES_EXPORTS.length} of shell-classes.ts, ${BASE_CLASSES_EXPORTS.length} of classes.ts`
    );
    expect(problems).toEqual([]);
  });

  test("every THEME_COLORS token matches styles.css light and dark declarations", () => {
    // 67 class-role tokens that switch with the scheme, 31 fixed in both.
    expect(THEME_TOKENS.filter(([, , dark]) => dark !== undefined)).toHaveLength(67);
    expect(THEME_TOKENS).toHaveLength(98);
    const problems: string[] = [];
    for (const row of THEME_TOKENS) {
      const [token, light, dark = light] = row;
      const pair = THEME_COLOR_NAMES.get(token);
      if (pair === undefined) {
        problems.push(`THEME_COLORS has no "${token}", the table has ${light}/${dark}`);
      } else if (pair.light !== light || pair.dark !== dark) {
        problems.push(
          `THEME_COLORS["${token}"] is ${pair.light}/${pair.dark}, the table has ${light}/${dark}`
        );
      }
      problems.push(...themeTokenProblems(row));
    }
    const tokens = new Set(THEME_TOKENS.map(([token]) => token));
    for (const token of THEME_COLOR_NAMES.keys()) {
      if (!tokens.has(token))
        problems.push(`THEME_COLORS has "${token}", which the table has no row for`);
    }
    expect(problems).toEqual([]);
  });

  test("every exported ColorPair constant in classes.ts derives from THEME_COLORS and matches styles.css light and dark declarations", () => {
    const rows = new Map(THEME_TOKENS.map((row) => [row[0], row] as const));
    const problems: string[] = [];
    for (const [constant, token] of Object.entries(COLOR_PAIR_TOKENS)) {
      const row = rows.get(token);
      if (row === undefined) {
        problems.push(`${constant}: pinned to ${token}, which the class-role table has no row for`);
        continue;
      }
      const names = swatchNames(Reflect.get(classes, constant));
      if (names === undefined) {
        problems.push(`${constant}: classes.ts exports no colour pair of that name`);
        continue;
      }
      const [, light, dark = light] = row;
      if (names.light !== light || names.dark !== dark) {
        problems.push(
          `${constant} is ${names.light}/${names.dark}, its token ${token} is ${light}/${dark}`
        );
      }
      const pair = THEME_COLOR_NAMES.get(token);
      if (pair === undefined) {
        problems.push(`${constant}: THEME_COLORS has no "${token}"`);
      } else if (pair.light !== names.light || pair.dark !== names.dark) {
        problems.push(
          `${constant} is ${names.light}/${names.dark}, THEME_COLORS["${token}"] is ${pair.light}/${pair.dark}`
        );
      }
      problems.push(...themeTokenProblems(row).map((problem) => `${constant}: ${problem}`));
    }
    for (const [name, value] of Object.entries(classes)) {
      if (swatchNames(value) !== undefined && !Object.hasOwn(COLOR_PAIR_TOKENS, name)) {
        problems.push(`${name}: an exported colour pair no class-role token is pinned for`);
      }
    }
    expect(Object.keys(COLOR_PAIR_TOKENS)).toHaveLength(81);
    expect(problems).toEqual([]);
  });

  test("every script-read, tint, prose, and CSS-rule token matches styles.css light and dark declarations", () => {
    expect(
      [SCRIPT_READ_TOKENS, TINT_TOKENS, PROSE_TOKENS, RULE_TOKENS].map(({ length }) => length)
    ).toEqual([25, 9, 12, 18]);
    const problems = [
      ...SCRIPT_READ_TOKENS.flatMap(([token, light, dark]) =>
        tokenProblems(token, "@theme static", light, dark)
      ),
      ...[...TINT_TOKENS, ...PROSE_TOKENS, ...RULE_TOKENS].flatMap(([token, light, dark]) =>
        tokenProblems(token, "@theme", light, dark)
      ),
    ];
    expect(problems).toEqual([]);
  });

  test("no unmapped, duplicate, or extra non-page --color-* token exists in styles.css", () => {
    const expected = new Map<string, { block: LightBlock; dark: boolean }>();
    for (const [token, , dark] of THEME_TOKENS) {
      expected.set(`--color-${token}`, { block: themeBlockOf(token), dark: dark !== undefined });
    }
    for (const [token, , dark] of SCRIPT_READ_TOKENS) {
      expected.set(`--color-${token}`, { block: "@theme static", dark: dark !== undefined });
    }
    for (const [token, , dark] of [...TINT_TOKENS, ...PROSE_TOKENS, ...RULE_TOKENS]) {
      expected.set(`--color-${token}`, { block: "@theme", dark: dark !== undefined });
    }
    const problems: string[] = [];
    const seen = new Map<string, number>();
    for (const { block, property: name, value } of TOKEN_DECLARATIONS) {
      if (PAGE_TOKEN.test(name)) continue;
      const scheme = block === "dark :root" ? "dark" : "light";
      const key = `${name} (${scheme})`;
      seen.set(key, (seen.get(key) ?? 0) + 1);
      const row = expected.get(name);
      if (row === undefined) {
        problems.push(`${name}: ${value} in ${block}, which no table maps`);
      } else if (block === "dark :root" && !row.dark) {
        problems.push(
          `${name}: ${value} in ${block}, a token the table holds fixed in both schemes`
        );
      } else if (block !== "dark :root" && block !== row.block) {
        problems.push(`${name}: in ${block}, the table has it in ${row.block}`);
      }
    }
    for (const [key, count] of seen) {
      if (count > 1) problems.push(`${key}: declared ${count} times`);
    }
    expect(problems).toEqual([]);
  });

  test("each tint consumer draws its assigned tint token", () => {
    expect(TINT_CONSUMERS).toHaveLength(14);
    const problems: string[] = [];
    for (const [consumer, token, mark, exportClasses] of TINT_CONSUMERS) {
      const text =
        exportClasses ??
        stripComments(readFileSync(join(WEB_SRC_ROOT, consumer), "utf8"), consumer);
      if (!text.includes(mark)) problems.push(`${consumer}: names no ${mark}, its token ${token}`);
      for (const [other] of TINT_TOKENS) {
        if (other !== token && text.includes(other)) {
          problems.push(`${consumer}: names ${other}, its token is ${token}`);
        }
      }
    }
    expect(problems).toEqual([]);
  });

  test("every colour export of classes.ts and shell-classes.ts resolves every colour utility and matches styles.css light and dark declarations", () => {
    const tables: ColourTables = {
      page: PAGE_COLOR_NAMES,
      theme: THEME_COLOR_NAMES,
      tints: THEME_TINT_NAMES,
    };
    const problems = unpinnedFunctionExports();
    const read = new Set<string>();
    const tokens = new Set<string>();
    for (const [path, classString] of exportClassStrings()) {
      read.add(path);
      const reading = colourEntries(classString, tables);
      for (const token of reading.tokens) tokens.add(token);
      if (reading.unresolved.length > 0) {
        problems.push(
          `${path}: ${reading.unresolved.join(", ")} name no THEME_COLORS, PAGE_COLORS or THEME_TINTS token`
        );
      }
      const base = BASE_COLOUR_ENTRIES[path];
      if (base !== undefined && reading.entries.join(" ") !== [...base].sort().join(" ")) {
        problems.push(
          `${path}: draws ${reading.entries.join(" ") || "no colour"}, the baseline is ${base.join(" ")}`
        );
      }
    }
    for (const path of Object.keys(BASE_COLOUR_ENTRIES)) {
      if (!read.has(path))
        problems.push(`${path}: no longer exported, the baseline has colours there`);
    }
    for (const token of tokens) {
      const theme = THEME_TOKENS.find(([name]) => name === token);
      const tint = TINT_TOKENS.find(([name]) => name === token);
      if (theme !== undefined) problems.push(...themeTokenProblems(theme));
      else if (tint !== undefined)
        problems.push(...tokenProblems(token, "@theme", tint[1], tint[2]));
      else problems.push(`${token}: a token a class reads that no class-role or tint row holds`);
    }
    expect(problems).toEqual([]);
  });

  test("no stock Tailwind palette var() outside @theme and dark :root", () => {
    const stock = new RegExp(
      `var\\(\\s*--color-(?:(?:${COLOR_FAMILIES.join("|")})-\\d{2,3}|white|black)\\s*[,)]`,
      "g"
    );
    const problems: string[] = [];
    const scan = (blocks: readonly CssBlock[], around: readonly string[]): void => {
      for (const block of blocks) {
        const prelude = collapsed(block.prelude);
        const name = [...around, prelude].join(" { ") + " }".repeat(around.length);
        if (around.length === 0 && THEME_PRELUDE.test(prelude)) continue;
        if (
          around.length === 1 &&
          DARK_SCHEME_PRELUDE.test(around[0] ?? "") &&
          prelude === ":root"
        ) {
          continue;
        }
        const inner = topLevelBlocks(block.body);
        if (prelude.startsWith("@") && inner.length > 0) {
          scan(inner, [...around, prelude]);
          continue;
        }
        for (const [found] of block.body.matchAll(stock))
          problems.push(`${name}: ${found.slice(0, -1).trim()})`);
      }
    };
    scan(TOP_LEVEL_BLOCKS, []);
    expect(problems).toEqual([]);
  });

  test("each styles.css colour rule reads its token by selector and property", () => {
    expect(RULE_READINGS).toHaveLength(45);
    const rules = TOP_LEVEL_BLOCKS.filter(({ prelude }) => !prelude.startsWith("@"));
    const problems: string[] = [];
    for (const [selector, property, value] of RULE_READINGS) {
      const found = rules
        .filter((rule) => collapsed(rule.prelude) === selector)
        .flatMap((rule) => ruleDeclarations(rule.body))
        .filter((declaration) => declaration.property === property)
        .map((declaration) => collapsed(declaration.value));
      if (found.length !== 1 || found[0] !== value) {
        problems.push(
          `${selector} { ${property} }: ${found.length === 0 ? "missing" : found.join(", ")}, the table has ${value}`
        );
      }
    }
    expect(problems).toEqual([]);
  });

  test("no styles.css dark-scheme block holds a rule other than :root token declarations", () => {
    const problems: string[] = [];
    for (const media of TOP_LEVEL_BLOCKS) {
      const prelude = collapsed(media.prelude);
      if (!DARK_SCHEME_PRELUDE.test(prelude)) continue;
      for (const rule of topLevelBlocks(media.body)) {
        const selector = collapsed(rule.prelude);
        if (selector !== ":root") {
          problems.push(`${prelude} { ${selector} }: a rule of its own, not a token declaration`);
          continue;
        }
        for (const { property } of ruleDeclarations(rule.body)) {
          if (!property.startsWith("--color-")) {
            problems.push(`${prelude} { :root }: declares ${property}, not a --color-* token`);
          }
        }
      }
    }
    expect(problems).toEqual([]);
  });
});
