import { describe, expect, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import * as ts from "typescript";

import { themeTokenDeclarations } from "./built-css-tokens";
import * as classes from "./classes";
import { classStringsOf, SHELL_CLASS_FUNCTION_BRANCHES } from "./classes-in-build-css";
import type * as P from "./palette";
import { COLOR_FAMILIES } from "./raw-color-pattern";
import * as shellClasses from "./shell-classes";

/**
 * `palette.test.ts` verifies every *registered* foreground/background pair meets WCAG AA.
 * `no-raw-colors.test.ts` verifies every component uses a registered composite instead of a raw
 * literal. Neither one verifies that a composite is only ever *combined* with backgrounds its
 * registration actually covers — a text composite named `textSecondaryOnSurface` rendered
 * directly inside a `calloutInfoBg` container (a real bug this test caught: `Composer.tsx` did
 * exactly that with `textMutedOnSurface`, which measures 4.47:1 there, under AA) is invisible to
 * both of those tests.
 *
 * This test statically resolves, for every text-color composite used in a JSX element, the
 * nearest enclosing element *in the same file* that sets a background-color composite (its own
 * className counts too — the common case of a bg and text role on the same element), then
 * asserts that (foreground, background) swatch pair is registered in `classes.ts`'s
 * `CONTRAST_CHECKS`. `CONTRAST_CHECKS` is imported live, not hand-copied, so a check added there
 * is picked up automatically. Object-valued composites (such as `badgeMed` and `statusConnecting`)
 * are resolved too: a `badgeMed.text`/`badgeMed.bg` property access in a `className` is treated
 * the same as a plain identifier reference to a `"badgeMed.text"`/`"badgeMed.bg"` composite.
 *
 * Deliberately out of scope, and why:
 * - A text composite with no background-setting ancestor anywhere in its own file (e.g. a `<p>`
 *   rendered straight into whatever the *caller* wraps it in) inherits a background this test
 *   cannot see without full cross-file component-tree analysis. The scan skips these
 *   compositions. `palette.test.ts` verifies each composite against the background its name
 *   claims (`OnCanvas`, `OnSurface`, `OnSurfaceMuted`).
 * - `checkboxAccent` sets a checkbox's `accent-color`, not text color — WCAG contrast math for
 *   text doesn't apply to it, so it's excluded from the text-composite set entirely.
 * - `disclosureButtonText`'s resting state deliberately reuses `TEXT_DISABLED`'s WCAG-exempt
 *   shade (SC 1.4.11 doesn't apply to a non-active control) — same exemption `TEXT_DISABLED`
 *   itself already gets in `classes.ts`, so it's excluded too.
 * - `errorCodeBlockBg`/`errorCodeBlockText` is a single asymmetric pair whose light half equals
 *   an already-registered "primary text on surface" and whose dark half equals an
 *   already-registered "danger callout text" — `classes.ts` documents this reuse inline rather
 *   than registering a third, redundant check, so this pair is excluded by name.
 */

const EXEMPT_TEXT_IDENTIFIERS = new Set(["checkboxAccent", "disclosureButtonText"]);
const EXEMPT_PAIRS = new Set(["errorCodeBlockText|errorCodeBlockBg"]);

const THEME_DIR = import.meta.dir;
const WEB_SRC_ROOT = join(THEME_DIR, "..");

// ------------------------------------------------------------------------------------------
// Step 1: classify the literal strings and templates exported by the theme's two modules of
// classes (`classes.ts`, and `shell-classes.ts`, the strings of the shell) as background and/or
// text roles. Read their source, not the evaluated modules: Tailwind needs to see the tokens
// literally, so each interpolation must refer to a class string already written there.
// `shell-classes.ts` is read first, since templates of `classes.ts` interpolate its strings.
// ------------------------------------------------------------------------------------------

const classesSource = ["shell-classes.ts", "classes.ts"]
  .map((name) => readFileSync(join(THEME_DIR, name), "utf8"))
  .join("\n");
const classesFile = ts.createSourceFile("classes.ts", classesSource, ts.ScriptTarget.Latest);

interface SwatchPair {
  readonly light: string;
  readonly dark: string;
}

// A class token's colour: what this step reads each composite's resting roles by, and what Step 4
// holds to one for each property.

/** The colour names of the tokens Tailwind builds utilities for here: each `--color-*` token a
 *  top-level `@theme` or `@theme static` block of `styles.css` declares (the issue page's, and
 *  the theme's). */
const THEME_COLOUR_NAMES: ReadonlySet<string> = new Set(
  themeTokenDeclarations(readFileSync(join(WEB_SRC_ROOT, "styles.css"), "utf8"))
    .filter(({ block }) => block !== "dark :root")
    .map(({ property }) => property.slice("--color-".length))
);
/** The other colour names Tailwind builds utilities for: each shade of the installed palette,
 *  and the colour keywords. */
const PALETTE_COLOUR = new RegExp(
  `^(?:(?:${COLOR_FAMILIES.join("|")})-\\d{2,3}|white|black|transparent|current|inherit)$`
);
/** A bracketed value that names a colour (`raw-color-pattern.ts`'s rule): a hex value, a colour
 *  function or Tailwind's `color:` hint. A length, an image or a shadow is no colour. */
const ARBITRARY_COLOUR_VALUE =
  /^\[(?:#|color:|(?:rgba?|hsla?|hwb|lab|lch|oklab|oklch|color|color-mix|light-dark|device-cmyk|contrast-color)\()/i;

/** Each prefix of a Tailwind colour utility and the property it sets; of two prefixes that share
 *  a start, the longer comes first. A side's border (`border-l-`) is its own property, so a
 *  card's border and an ask's urgency stripe at its left edge are two colours of two properties. */
const COLOUR_PROPERTIES: readonly (readonly [prefix: string, property: string])[] = [
  ["border-x", "border-inline-color"],
  ["border-y", "border-block-color"],
  ["border-s", "border-inline-start-color"],
  ["border-e", "border-inline-end-color"],
  ["border-t", "border-top-color"],
  ["border-r", "border-right-color"],
  ["border-b", "border-bottom-color"],
  ["border-l", "border-left-color"],
  ["border", "border-color"],
  ["ring-offset", "--tw-ring-offset-color"],
  ["inset-ring", "--tw-inset-ring-color"],
  ["ring", "--tw-ring-color"],
  ["inset-shadow", "--tw-inset-shadow-color"],
  ["drop-shadow", "--tw-drop-shadow-color"],
  ["text-shadow", "--tw-text-shadow-color"],
  ["shadow", "--tw-shadow-color"],
  ["outline", "outline-color"],
  ["divide", "border-color of the children (divide)"],
  ["placeholder", "color of the placeholder"],
  ["decoration", "text-decoration-color"],
  ["caret", "caret-color"],
  ["accent", "accent-color"],
  ["fill", "fill"],
  ["stroke", "stroke"],
  ["from", "--tw-gradient-from"],
  ["via", "--tw-gradient-via"],
  ["to", "--tw-gradient-to"],
  ["bg", "background-color"],
  ["text", "color"],
];

/** `token` split at each `:` outside brackets and parentheses into its variants and utility. */
function splitVariants(token: string): { utility: string; variants: string[] } {
  const variants: string[] = [];
  let depth = 0;
  let start = 0;
  for (let at = 0; at < token.length; at++) {
    const char = token[at];
    if (char === "[" || char === "(") depth++;
    else if (char === "]" || char === ")") depth--;
    else if (char === ":" && depth === 0) {
      variants.push(token.slice(start, at));
      start = at + 1;
    }
  }
  return { utility: token.slice(start), variants };
}

/** Whether `value`, after the colour prefix `prefix` and less its alpha, names a colour. */
function namesColour(prefix: string, value: string): boolean {
  const opening = value[0];
  const close =
    opening === "[" ? value.lastIndexOf("]") : opening === "(" ? value.lastIndexOf(")") : -1;
  const slash = value.indexOf("/", close + 1);
  const bare = slash === -1 ? value : value.slice(0, slash);
  if (THEME_COLOUR_NAMES.has(bare) || PALETTE_COLOUR.test(bare)) return true;
  if (ARBITRARY_COLOUR_VALUE.test(bare) || bare.startsWith("(color:")) return true;
  const keyword = /^\[([a-z][a-z-]*)\]$/i.exec(bare)?.[1];
  if (keyword !== undefined) return Bun.color(keyword, "hex") !== null;
  // A custom property with no `color:` hint is a colour, but a shadow's is the whole shadow.
  return !prefix.endsWith("shadow") && (bare.startsWith("(--") || bare.startsWith("[var(--"));
}

/** The colour utility a class token is: the property it sets, its variant chain as written,
 *  and the utility itself; `undefined` for a token that sets no colour (`border-2`, `text-sm`). */
function colourUtility(
  token: string
): { chain: string; property: string; utility: string } | undefined {
  const { utility, variants } = splitVariants(token);
  const bare = utility.replace(/^!|!$/g, "").replace(/^-/, "");
  for (const [prefix, property] of COLOUR_PROPERTIES) {
    if (bare.startsWith(`${prefix}-`) && namesColour(prefix, bare.slice(prefix.length + 1))) {
      return { chain: variants.join(":"), property, utility };
    }
  }
  return undefined;
}

/** The colour pair each `bg-`/`text-` token renders, by its name: a role of the theme
 * (`THEME_COLORS`) or of the issue page's palette (`PAGE_COLORS`). Each carries both schemes in
 * its one name, since `styles.css` swaps the value behind it in the dark scheme, so a composite
 * is read through the swatch pair its table says the name renders. */
const TOKEN_COLORS: Readonly<Partial<Record<string, classes.ColorPair>>> = {
  ...classes.THEME_COLORS,
  ...classes.PAGE_COLORS,
};
/** The tints a class names (`THEME_TINTS`) and the colour keywords: no
 * swatch to read, and nothing a text is measured on. */
const SWATCHLESS_COLOURS: ReadonlySet<string> = new Set([
  ...classes.THEME_TINTS,
  "transparent",
  "current",
  "inherit",
]);

/**
 * The resting (variant-free, opaque) `bg-` and `text-` colours of the class string `value`, each
 * the swatch pair `TOKEN_COLORS` gives its token. A `bg-`/`text-` colour utility under any variant
 * that names no token of that table, nor a tint or a keyword, throws: a Tailwind shade
 * (`bg-slate-50`) or a literal colour is a colour no swatch pair says, which the contrast checks
 * would otherwise skip without a word.
 */
function classifyComposite(value: string): { bg?: SwatchPair; text?: SwatchPair } {
  const result: { bg?: SwatchPair; text?: SwatchPair } = {};
  for (const token of value.split(/\s+/).filter(Boolean)) {
    const colour = colourUtility(token);
    const prop =
      colour?.property === "background-color" ? "bg" : colour?.property === "color" ? "text" : null;
    if (colour === undefined || prop === null) continue;
    const [name, alpha] = colour.utility.replace(/^!|!$/g, "").slice(`${prop}-`.length).split("/");
    if (SWATCHLESS_COLOURS.has(name)) continue;
    const colors = TOKEN_COLORS[name];
    if (colors === undefined) {
      throw new Error(
        `"${token}" of the theme's class string "${value}" names no token of THEME_COLORS or PAGE_COLORS, so no contrast check can read its colour`
      );
    }
    if (colour.chain === "" && alpha === undefined) {
      result[prop] = { dark: colors.dark.name, light: colors.light.name };
    }
  }
  return result;
}

const bgComposites = new Map<string, SwatchPair>();
const textComposites = new Map<string, SwatchPair>();
const classStrings = new Map<string, string>();
for (const statement of classesFile.statements) {
  if (
    !ts.isVariableStatement(statement) ||
    !(statement.declarationList.flags & ts.NodeFlags.Const)
  ) {
    continue;
  }
  const exported = statement.modifiers?.some(({ kind }) => kind === ts.SyntaxKind.ExportKeyword);
  for (const { name, initializer } of statement.declarationList.declarations) {
    if (!ts.isIdentifier(name) || initializer === undefined) continue;
    let value: string;
    if (ts.isStringLiteralLike(initializer)) {
      value = initializer.text;
    } else if (ts.isTemplateExpression(initializer)) {
      value = initializer.head.text;
      for (const { expression, literal } of initializer.templateSpans) {
        const part = ts.isIdentifier(expression) ? classStrings.get(expression.text) : undefined;
        if (part === undefined) {
          throw new Error(`Could not resolve ${expression.getText(classesFile)} in ${name.text}`);
        }
        value += part + literal.text;
      }
    } else {
      continue;
    }
    classStrings.set(name.text, value);
    if (!exported || EXEMPT_TEXT_IDENTIFIERS.has(name.text)) continue;
    const { bg, text } = classifyComposite(value);
    if (bg !== undefined) bgComposites.set(name.text, bg);
    if (text !== undefined) textComposites.set(name.text, text);
  }
}
/** `export const badgeMed = { bg: "...", text: "..." };` — an object-valued composite whose
 * `.bg`/`.text` properties are each classified exactly like a standalone string export, then
 * registered under a qualified `"name.bg"`/`"name.text"` key so a `badgeMed.text` property
 * access in a component resolves to the same swatch pair a plain identifier would. */
const OBJECT_EXPORT_PATTERN = /export const ([A-Za-z_][A-Za-z0-9_]*)\s*=\s*\{([^}]*)\};/g;
for (const match of classesSource.matchAll(OBJECT_EXPORT_PATTERN)) {
  const [, name, body] = match;
  const bgValue = /\bbg:\s*"([^"]*)"/.exec(body)?.[1];
  const textValue = /\btext:\s*"([^"]*)"/.exec(body)?.[1];
  if (bgValue !== undefined) {
    const { bg } = classifyComposite(bgValue);
    if (bg !== undefined) bgComposites.set(`${name}.bg`, bg);
  }
  if (textValue !== undefined) {
    const { text } = classifyComposite(textValue);
    if (text !== undefined) textComposites.set(`${name}.text`, text);
  }
}

test("classifies a non-trivial number of background and text composites", () => {
  // A regression guard on the classification itself.
  expect(bgComposites.size).toBeGreaterThan(15);
  expect(textComposites.size).toBeGreaterThan(30);
});

test("reads a page token through the swatch pair PAGE_COLORS says it renders", () => {
  // `pageInkFill` is `bg-page-ink text-page-paper`: each token is a name of `PAGE_COLORS`, whose
  // light swatch is the prototype's own and whose dark swatch is a Tailwind shade.
  expect(shellClasses.pageInkFill).toBe("bg-page-ink text-page-paper");
  const expected = {
    bg: { dark: "slate-100", light: "page-ink" },
    text: { dark: "slate-950", light: "page-paper" },
  };
  expect(classifyComposite(shellClasses.pageInkFill)).toEqual(expected);
  expect(bgComposites.get("pageInkFill")).toEqual(expected.bg);
  expect(textComposites.get("pageInkFill")).toEqual(expected.text);
});

test("refuses a bg-/text- colour utility that names no token of THEME_COLORS or PAGE_COLORS", () => {
  // A Tailwind shade, at rest and under a variant, is a colour no swatch pair of the tables says;
  // so is a token of `styles.css` that neither table holds (`root-ink` is a rule's own).
  expect(() => classifyComposite("bg-slate-50 text-ink-primary")).toThrow(
    `"bg-slate-50" of the theme's class string "bg-slate-50 text-ink-primary" names no token`
  );
  expect(() => classifyComposite("text-ink-primary hover:text-sky-700")).toThrow(
    `"hover:text-sky-700" of the theme's class string`
  );
  expect(() => classifyComposite("text-root-ink")).toThrow(`"text-root-ink" of the theme's`);
  // A tint, a keyword, an opacity, a variant and a utility that sets no colour give no resting
  // colour, and no error.
  expect(
    classifyComposite(
      "bg-details-scrim text-transparent bg-backdrop/40 hover:bg-surface-muted text-sm bg-[linear-gradient(transparent,var(--color-page-paper)_8px)]"
    )
  ).toEqual({});
});

// ------------------------------------------------------------------------------------------
// Step 2: the set of (foreground, background) swatch-name pairs `classes.ts` has actually
// registered, read live from `CONTRAST_CHECKS` — not hand-copied.
// ------------------------------------------------------------------------------------------

function swatchName(swatch: P.Swatch): string {
  return swatch.name;
}

const registeredPairs = new Set(
  classes.CONTRAST_CHECKS.map(
    (check) =>
      `${swatchName(check.foreground.light)}|${swatchName(check.foreground.dark)}|${swatchName(check.background.light)}|${swatchName(check.background.dark)}`
  )
);

test("registers a non-trivial number of contrast checks", () => {
  expect(registeredPairs.size).toBeGreaterThan(20);
});

// ------------------------------------------------------------------------------------------
// Step 3: walk every component's JSX, tracking the nearest enclosing element (in the same
// file) that sets a background composite, and record every text composite's effective
// background(s).
// ------------------------------------------------------------------------------------------

interface Finding {
  readonly bgIdentifiers: readonly string[];
  readonly line: number;
  readonly textIdentifier: string;
}

/** Collects both plain identifiers (`surfaceMutedBg`) and `name.bg`/`name.text` property
 * accesses (`badgeMed.text`) as composite references, using the same `"name"` /
 * `"name.bg"`/`"name.text"` keys the classification step above registers them under. A matched
 * property access is not descended into further, so `badgeMed` alone (not itself a registered
 * composite) isn't also added as a spurious identifier. */
function findCompositeReferences(node: ts.Node, out: Set<string>): void {
  if (
    ts.isPropertyAccessExpression(node) &&
    ts.isIdentifier(node.expression) &&
    (node.name.text === "bg" || node.name.text === "text")
  ) {
    out.add(`${node.expression.text}.${node.name.text}`);
    return;
  }
  if (ts.isIdentifier(node)) out.add(node.text);
  ts.forEachChild(node, (child) => findCompositeReferences(child, out));
}

/** Resolves an expression into every mutually exclusive set of composite identifiers it could
 * produce at runtime. A `cond ? a : b` ternary contributes two alternative branches rather than
 * one flattened union — only the active branch appears in a rendered component, so treating both
 * as simultaneously present would fabricate a pairing that can never render. A template literal's
 * `${...}` spans, by contrast, are all present together, so their branch sets combine
 * multiplicatively (cross product). Anything else (a function call, a plain string) collapses to
 * a single branch via `findCompositeReferences`, which is the best this static analysis can do.
 */
function resolveBranches(node: ts.Node): Set<string>[] {
  if (ts.isConditionalExpression(node)) {
    return [...resolveBranches(node.whenTrue), ...resolveBranches(node.whenFalse)];
  }
  if (ts.isParenthesizedExpression(node)) {
    return resolveBranches(node.expression);
  }
  if (ts.isTemplateExpression(node)) {
    let branches: Set<string>[] = [new Set<string>()];
    for (const span of node.templateSpans) {
      const spanBranches = resolveBranches(span.expression);
      branches = branches.flatMap((existing) =>
        spanBranches.map((spanBranch) => new Set([...existing, ...spanBranch]))
      );
    }
    return branches;
  }
  const identifiers = new Set<string>();
  findCompositeReferences(node, identifiers);
  return [identifiers];
}

function classNameBranches(openingElement: ts.JsxOpeningLikeElement): Set<string>[] {
  let branches: Set<string>[] = [new Set<string>()];
  for (const attr of openingElement.attributes.properties) {
    if (
      !ts.isJsxAttribute(attr) ||
      attr.name.getText() !== "className" ||
      attr.initializer === undefined
    ) {
      continue;
    }
    const expr = ts.isJsxExpression(attr.initializer)
      ? attr.initializer.expression
      : attr.initializer;
    if (expr === undefined) continue;
    const exprBranches = resolveBranches(expr);
    branches = branches.flatMap((existing) =>
      exprBranches.map((exprBranch) => new Set([...existing, ...exprBranch]))
    );
  }
  return branches;
}

function scanFile(filePath: string, source: string): Finding[] {
  const sourceFile = ts.createSourceFile(
    filePath,
    source,
    ts.ScriptTarget.Latest,
    true,
    ts.ScriptKind.TSX
  );
  const findings: Finding[] = [];

  function visit(node: ts.Node, enclosingBg: readonly string[]): void {
    const openingElement = ts.isJsxElement(node)
      ? node.openingElement
      : ts.isJsxSelfClosingElement(node)
        ? node
        : undefined;

    let nextEnclosingBg = enclosingBg;
    if (openingElement !== undefined) {
      const branches = classNameBranches(openingElement);
      const bgAcrossBranches: string[] = [];
      for (const branch of branches) {
        const bgHere = [...branch].filter((name) => bgComposites.has(name));
        const textHere = [...branch].filter((name) => textComposites.has(name));
        const effectiveBg = bgHere.length > 0 ? bgHere : enclosingBg;
        for (const textIdentifier of textHere) {
          const { line } = sourceFile.getLineAndCharacterOfPosition(node.getStart());
          findings.push({ bgIdentifiers: effectiveBg, line: line + 1, textIdentifier });
        }
        bgAcrossBranches.push(...bgHere);
      }
      if (bgAcrossBranches.length > 0) nextEnclosingBg = [...new Set(bgAcrossBranches)];
    }
    ts.forEachChild(node, (child) => visit(child, nextEnclosingBg));
  }
  visit(sourceFile, []);
  return findings;
}

function collectComponentFiles(dir: string): string[] {
  const files: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (dir === WEB_SRC_ROOT && entry.name === "theme") continue;
    const entryPath = join(dir, entry.name);
    if (entry.isDirectory()) {
      files.push(...collectComponentFiles(entryPath));
      continue;
    }
    if (entry.name.endsWith(".tsx") && !entry.name.endsWith(".test.tsx")) files.push(entryPath);
  }
  return files;
}

const componentFiles = collectComponentFiles(WEB_SRC_ROOT);

interface Offender {
  readonly bgIdentifier: string;
  readonly file: string;
  readonly line: number;
  readonly textIdentifier: string;
}

function findOffenders(file: string, findings: readonly Finding[]): Offender[] {
  const offenders: Offender[] = [];
  for (const finding of findings) {
    const text = textComposites.get(finding.textIdentifier);
    if (text === undefined) continue;
    for (const bgIdentifier of finding.bgIdentifiers) {
      if (EXEMPT_PAIRS.has(`${finding.textIdentifier}|${bgIdentifier}`)) continue;
      const bg = bgComposites.get(bgIdentifier);
      if (bg === undefined) continue;
      const key = `${text.light}|${text.dark}|${bg.light}|${bg.dark}`;
      if (!registeredPairs.has(key)) {
        offenders.push({
          bgIdentifier,
          file,
          line: finding.line,
          textIdentifier: finding.textIdentifier,
        });
      }
    }
  }
  return offenders;
}

const offenders: Offender[] = [];

for (const file of componentFiles) {
  const relativePath = file.slice(WEB_SRC_ROOT.length + 1);
  const source = readFileSync(file, "utf8");
  const findings = scanFile(file, source);
  offenders.push(...findOffenders(relativePath, findings));
}

describe("every text-on-background composition with a statically resolvable background is registered", () => {
  test("scans a non-trivial number of components", () => {
    expect(componentFiles.length).toBeGreaterThan(20);
  });
  test("no component composes a text role onto a background role the contrast table doesn't cover", () => {
    expect(offenders).toEqual([]);
  });
});

test("a template-literal export of the theme's modules of classes is classified and its pairs are checked", () => {
  // `kbdHint` interpolates two theme roles, which `THEME_COLORS` reads; `pageHeaderControl` writes
  // page tokens, which `PAGE_COLORS` reads, and interpolates a focus ring, which is no resting
  // colour.
  expect(shellClasses.kbdHint).toBe("bg-surface-muted text-ink-muted-strong");
  expect(classes.pageHeaderControl).toContain("border-page-line bg-page-paper text-page-muted");
  expect(classes.pageHeaderControl).toEndWith(shellClasses.focusVisibleRing);
  expect(bgComposites.get("kbdHint")).toEqual({ dark: "slate-800", light: "slate-100" });
  expect(textComposites.get("kbdHint")).toEqual({ dark: "slate-400", light: "slate-600" });
  expect(bgComposites.get("pageHeaderControl")).toEqual({ dark: "slate-950", light: "page-paper" });
  expect(textComposites.get("pageHeaderControl")).toEqual({
    dark: "slate-300",
    light: "page-muted",
  });

  // Each resting pair is registered. The inherited muted text of a different surface is not.
  const file = "controls.tsx";
  const findings = scanFile(
    file,
    [
      "<>",
      "  <kbd className={kbdHint}><span className={textMutedOnSurface} /></kbd>",
      "  <button className={pageHeaderControl}><span className={textMutedOnSurface} /></button>",
      "  <div className={surfaceMutedBg}><span className={textMutedOnSurface} /></div>",
      "</>",
    ].join("\n")
  );
  expect(findings).toContainEqual({
    bgIdentifiers: ["kbdHint"],
    line: 2,
    textIdentifier: "kbdHint",
  });
  expect(findings).toContainEqual({
    bgIdentifiers: ["pageHeaderControl"],
    line: 3,
    textIdentifier: "pageHeaderControl",
  });
  expect(findOffenders(file, findings)).toEqual([
    { bgIdentifier: "kbdHint", file, line: 2, textIdentifier: "textMutedOnSurface" },
    { bgIdentifier: "pageHeaderControl", file, line: 3, textIdentifier: "textMutedOnSurface" },
    { bgIdentifier: "surfaceMutedBg", file, line: 4, textIdentifier: "textMutedOnSurface" },
  ]);
});

// ------------------------------------------------------------------------------------------
// Step 4: one colour for each property. An element whose classes hold two different colour
// utilities of one property under one variant chain (`card`'s border beside `borderStrong`'s)
// draws whichever Tailwind's sheet happens to order last, which the source does not say. Each
// `className` of each component is read as the set of class strings it can hold at once: theme
// exports (strings, nested records, `inputClasses`), local strings, templates, tables and helper
// functions, ternaries, `&&`, `||`, `??` and `[...].filter(Boolean).join(" ")`. A ternary's two
// sides are never present together, and two ternaries on one condition take the same side; a
// table read at a key it is not given (`const tones = TONES[palette]`) holds the fields of one
// key at a time, so `tones.label` and `tones.description` are read from one key and never joined
// across two. Two utilities that are the same text (`card` and `borderDefault`, which draw one
// border) are one colour.
// ------------------------------------------------------------------------------------------

/** One class token an element may hold, and where it was written: the theme export that holds
 *  it, or the token itself where the component writes it; `via` names the local table, string or
 *  helper it came through, with the line it is written on. */
interface Piece {
  readonly source: string;
  readonly utility: string;
  readonly via?: string;
}

/** One set of class tokens an element can hold at once, and the side of each condition and the
 *  key of each table it was read at (`keys`), so that the parts of one `className` read from one
 *  condition or one table agree. */
interface Alternative {
  readonly keys: ReadonlyMap<string, string>;
  readonly pieces: readonly Piece[];
}

interface Property {
  readonly line?: number;
  readonly read: () => ClassValue;
}

/** What an expression holds, as far as its classes go. */
type ClassValue =
  | { readonly kind: "alternatives"; readonly alternatives: readonly Alternative[] }
  | { readonly kind: "array"; readonly items: readonly ClassValue[] }
  | { readonly kind: "function"; readonly call: (args: readonly ClassValue[]) => ClassValue }
  | {
      readonly kind: "keyed";
      readonly options: ReadonlyMap<string, ClassValue>;
      readonly origin: string;
    }
  | { readonly kind: "literal"; readonly value: boolean }
  | { readonly kind: "object"; readonly properties: ReadonlyMap<string, Property> }
  | { readonly kind: "unknown" };

const UNKNOWN: ClassValue = { kind: "unknown" };
const NOTHING: Alternative = { keys: new Map(), pieces: [] };
/** More alternatives than this in one `className` is a resolution gone wrong, not a component. */
const MOST_ALTERNATIVES = 4096;

function classValue(pieces: readonly Piece[]): ClassValue {
  return { alternatives: [{ keys: new Map(), pieces }], kind: "alternatives" };
}

function tokensOf(text: string, source?: string): Piece[] {
  return text
    .split(/\s+/)
    .filter(Boolean)
    .map((utility) => ({ source: source ?? utility, utility }));
}

function signatureOf({ keys, pieces }: Alternative): string {
  const parts = pieces.map(({ source, utility, via }) => `${utility}|${source}|${via ?? ""}`);
  return `${[...keys].sort().join(",")}#${parts.sort().join(" ")}`;
}

/** Every alternative of `left` beside every alternative of `right` whose conditions and table
 *  keys agree with it. */
function joinAlternatives(
  left: readonly Alternative[],
  right: readonly Alternative[]
): Alternative[] {
  const joined: Alternative[] = [];
  const seen = new Set<string>();
  for (const one of left) {
    for (const other of right) {
      const keys = new Map(one.keys);
      let agree = true;
      for (const [origin, key] of other.keys) {
        const held = keys.get(origin);
        if (held !== undefined && held !== key) agree = false;
        keys.set(origin, key);
      }
      if (!agree) continue;
      const alternative = { keys, pieces: [...one.pieces, ...other.pieces] };
      const signature = signatureOf(alternative);
      if (seen.has(signature)) continue;
      seen.add(signature);
      joined.push(alternative);
      if (joined.length > MOST_ALTERNATIVES) {
        throw new Error(`a className reads as more than ${MOST_ALTERNATIVES} sets of classes`);
      }
    }
  }
  return joined;
}

/** The sets of classes `value` can stand for in a `className`. */
function alternativesOf(value: ClassValue): readonly Alternative[] {
  switch (value.kind) {
    case "alternatives":
      return value.alternatives;
    case "keyed":
      return [...value.options].flatMap(([key, option]) =>
        alternativesOf(option)
          .filter((alternative) => (alternative.keys.get(value.origin) ?? key) === key)
          .map((alternative) => ({
            keys: new Map([...alternative.keys, [value.origin, key]]),
            pieces: alternative.pieces,
          }))
      );
    case "array":
      return value.items.reduce<readonly Alternative[]>(
        (joined, item) => joinAlternatives(joined, alternativesOf(item)),
        [NOTHING]
      );
    default:
      return [NOTHING];
  }
}

function unionOf(values: readonly ClassValue[]): ClassValue {
  return { alternatives: values.flatMap(alternativesOf), kind: "alternatives" };
}

function joinedOf(values: readonly ClassValue[]): ClassValue {
  return { alternatives: alternativesOf({ items: values, kind: "array" }), kind: "alternatives" };
}

/** `value`'s field `name`: of an object, or of each option of a table read at an unknown key. */
function memberOf(value: ClassValue, name: string): ClassValue {
  if (value.kind === "object") return value.properties.get(name)?.read() ?? UNKNOWN;
  if (value.kind === "keyed") {
    const options = new Map(
      [...value.options].map(([key, option]) => [key, memberOf(option, name)])
    );
    return { kind: "keyed", options, origin: value.origin };
  }
  return UNKNOWN;
}

/** `value` read at a key the source does not give: one of its fields, which one by `origin`. */
function keyedOf(value: ClassValue, origin: string): ClassValue {
  if (value.kind === "object") {
    const options = new Map([...value.properties].map(([key, { read }]) => [key, read()]));
    return { kind: "keyed", options, origin };
  }
  if (value.kind === "keyed") {
    const options = new Map(
      [...value.options].map(([key, option]) => [key, keyedOf(option, origin)])
    );
    return { kind: "keyed", options, origin: value.origin };
  }
  return UNKNOWN;
}

/** `value` with each class token that came through no local name yet marked as coming through
 *  `name`, written on `line`; an object's fields are marked with their own path and line. */
function namedOf(value: ClassValue, name: string, line: number): ClassValue {
  const via = `${name} :${line}`;
  switch (value.kind) {
    case "alternatives":
      return {
        alternatives: value.alternatives.map(({ keys, pieces }) => ({
          keys,
          pieces: pieces.map((piece) => (piece.via === undefined ? { ...piece, via } : piece)),
        })),
        kind: "alternatives",
      };
    case "array":
      return { items: value.items.map((item) => namedOf(item, name, line)), kind: "array" };
    case "function":
      return { call: (args) => namedOf(value.call(args), name, line), kind: "function" };
    case "keyed": {
      const options = new Map(
        [...value.options].map(([key, option]) => [key, namedOf(option, name, line)])
      );
      return { kind: "keyed", options, origin: value.origin };
    }
    case "object": {
      const properties = new Map(
        [...value.properties].map(([key, property]): [string, Property] => [
          key,
          {
            ...property,
            read: () => namedOf(property.read(), `${name}.${key}`, property.line ?? line),
          },
        ])
      );
      return { kind: "object", properties };
    }
    default:
      return value;
  }
}

function lazily(read: () => ClassValue): () => ClassValue {
  let value: ClassValue | undefined;
  return () => {
    value ??= read();
    return value;
  };
}

/** An export of a module of classes, read as the component does, each token named by the
 *  export's path (`badgeMed.text`). A function export reads as the branch its literal argument
 *  gives (`SHELL_CLASS_FUNCTION_BRANCHES`), or as any of its branches for another argument. A
 *  colour pair or a swatch holds no class. */
function themeValue(value: unknown, path: string): ClassValue {
  if (typeof value === "string") return classValue(tokensOf(value, path));
  if (typeof value === "function") {
    const branches = SHELL_CLASS_FUNCTION_BRANCHES[path.slice(path.lastIndexOf(".") + 1)];
    if (branches === undefined) return { call: () => UNKNOWN, kind: "function" };
    const branch = ([label, classString]: readonly [string, string]): ClassValue =>
      themeValue(classString, `${path}(${label})`);
    return {
      call: ([first]) => {
        if (first?.kind !== "literal") return unionOf(branches.map(branch));
        const chosen = branches.find(([label]) => label === String(first.value));
        return chosen === undefined ? UNKNOWN : branch(chosen);
      },
      kind: "function",
    };
  }
  if (typeof value !== "object" || value === null || "oklch" in value || "light" in value) {
    return UNKNOWN;
  }
  const properties = new Map(
    Object.entries(value).map(([key, inner]): [string, Property] => [
      key,
      { read: lazily(() => themeValue(inner, `${path}.${key}`)) },
    ])
  );
  return { kind: "object", properties };
}

const THEME_MODULE = /(?:^|\/)theme\/(shell-classes|classes)$/;

function themeModule(specifier: string): Readonly<Record<string, unknown>> | undefined {
  const name = THEME_MODULE.exec(specifier)?.[1];
  return name === "classes" ? classes : name === "shell-classes" ? shellClasses : undefined;
}

/** Whether the binding `name` (a parameter's or a declaration's) declares `identifier`. */
function bindsName(name: ts.BindingName, identifier: string): boolean {
  if (ts.isIdentifier(name)) return name.text === identifier;
  return name.elements.some(
    (element) => !ts.isOmittedExpression(element) && bindsName(element.name, identifier)
  );
}

interface ResolveContext {
  readonly depth: number;
  /** What each parameter of a helper being called holds, by its declaration. */
  readonly env: ReadonlyMap<ts.Node, ClassValue>;
  readonly resolving: ReadonlySet<ts.Node>;
}

/** Reads the classes of the expressions of one source file. */
function classResolver(sourceFile: ts.SourceFile) {
  const declared = new Map<ts.Node, ClassValue>();
  const lineOf = (node: ts.Node): number =>
    sourceFile.getLineAndCharacterOfPosition(node.getStart(sourceFile)).line + 1;

  function functionValue(fn: ts.SignatureDeclaration, context: ResolveContext): ClassValue {
    return {
      call: (args) => {
        if (context.depth > 8 || context.resolving.has(fn)) return UNKNOWN;
        const env = new Map(context.env);
        fn.parameters.forEach((parameter, index) => {
          if (parameter.dotDotDotToken !== undefined) {
            env.set(parameter, { items: args.slice(index), kind: "array" });
          } else if (args[index] !== undefined) {
            env.set(parameter, args[index]);
          } else if (parameter.initializer !== undefined) {
            env.set(parameter, resolve(parameter.initializer, context));
          }
        });
        const inner = {
          depth: context.depth + 1,
          env,
          resolving: new Set([...context.resolving, fn]),
        };
        const body = "body" in fn ? fn.body : undefined;
        if (body === undefined) return UNKNOWN;
        if (!ts.isBlock(body)) return resolve(body, inner);
        const returns: ts.Expression[] = [];
        const collect = (node: ts.Node): void => {
          if (ts.isFunctionLike(node)) return;
          if (ts.isReturnStatement(node) && node.expression !== undefined)
            returns.push(node.expression);
          ts.forEachChild(node, collect);
        };
        ts.forEachChild(body, collect);
        const [only] = returns;
        if (returns.length === 1 && only !== undefined) return resolve(only, inner);
        return unionOf(returns.map((expression) => resolve(expression, inner)));
      },
      kind: "function",
    };
  }

  function declarationValue(
    declaration: ts.VariableDeclaration,
    context: ResolveContext
  ): ClassValue {
    const { initializer, name } = declaration;
    if (initializer === undefined || !ts.isIdentifier(name) || context.resolving.has(declaration)) {
      return UNKNOWN;
    }
    const cacheable = context.env.size === 0;
    const cached = cacheable ? declared.get(declaration) : undefined;
    if (cached !== undefined) return cached;
    const inner = { ...context, resolving: new Set([...context.resolving, declaration]) };
    const value = namedOf(resolve(initializer, inner), name.text, lineOf(declaration));
    if (cacheable) declared.set(declaration, value);
    return value;
  }

  function importValue(statement: ts.ImportDeclaration, name: string): ClassValue | undefined {
    const bindings = statement.importClause?.namedBindings;
    if (bindings === undefined || !ts.isStringLiteral(statement.moduleSpecifier)) return undefined;
    const module = themeModule(statement.moduleSpecifier.text);
    if (ts.isNamespaceImport(bindings)) {
      if (bindings.name.text !== name) return undefined;
      return module === undefined ? UNKNOWN : themeValue(module, name);
    }
    const element = bindings.elements.find((one) => one.name.text === name);
    if (element === undefined) return undefined;
    const exported = element.propertyName?.text ?? name;
    return module === undefined ? UNKNOWN : themeValue(module[exported], exported);
  }

  /** What `identifier` holds: the nearest declaration of its name around it, a parameter of a
   *  helper being called, or an import from a module of classes. */
  function lookup(identifier: ts.Identifier, context: ResolveContext): ClassValue {
    const name = identifier.text;
    for (
      let node: ts.Node | undefined = identifier.parent;
      node !== undefined;
      node = node.parent
    ) {
      if (ts.isFunctionLike(node)) {
        const parameter = node.parameters.find((one) => bindsName(one.name, name));
        if (parameter !== undefined) return context.env.get(parameter) ?? UNKNOWN;
      }
      if (
        (ts.isForOfStatement(node) || ts.isForInStatement(node) || ts.isForStatement(node)) &&
        node.initializer !== undefined &&
        ts.isVariableDeclarationList(node.initializer) &&
        node.initializer.declarations.some((one) => bindsName(one.name, name))
      ) {
        return UNKNOWN;
      }
      const statements =
        ts.isBlock(node) ||
        ts.isSourceFile(node) ||
        ts.isModuleBlock(node) ||
        ts.isCaseOrDefaultClause(node)
          ? node.statements
          : undefined;
      for (const statement of statements ?? []) {
        if (ts.isVariableStatement(statement)) {
          for (const declaration of statement.declarationList.declarations) {
            if (bindsName(declaration.name, name)) return declarationValue(declaration, context);
          }
        } else if (ts.isFunctionDeclaration(statement) && statement.name?.text === name) {
          return namedOf(functionValue(statement, context), name, lineOf(statement));
        } else if (ts.isImportDeclaration(statement)) {
          const imported = importValue(statement, name);
          if (imported !== undefined) return imported;
        }
      }
    }
    return UNKNOWN;
  }

  function objectValue(literal: ts.ObjectLiteralExpression, context: ResolveContext): ClassValue {
    const properties = new Map<string, Property>();
    for (const property of literal.properties) {
      if (ts.isSpreadAssignment(property)) {
        const spread = resolve(property.expression, context);
        if (spread.kind === "object")
          for (const [key, value] of spread.properties) properties.set(key, value);
        continue;
      }
      const name = property.name;
      if (
        name === undefined ||
        !(ts.isIdentifier(name) || ts.isStringLiteral(name) || ts.isNumericLiteral(name))
      ) {
        continue;
      }
      const line = lineOf(property);
      if (ts.isPropertyAssignment(property)) {
        properties.set(name.text, {
          line,
          read: lazily(() => resolve(property.initializer, context)),
        });
      } else if (ts.isShorthandPropertyAssignment(property)) {
        properties.set(name.text, { line, read: lazily(() => lookup(property.name, context)) });
      }
    }
    return { kind: "object", properties };
  }

  function callValue(call: ts.CallExpression, context: ResolveContext): ClassValue {
    const callee = call.expression;
    if (ts.isPropertyAccessExpression(callee)) {
      const method = callee.name.text;
      // `[...].filter(Boolean).join(" ")`: the parts that are there, side by side.
      if (method === "join") return joinedOf([resolve(callee.expression, context)]);
      if (method === "filter" || method === "trim") return resolve(callee.expression, context);
    }
    const fn = resolve(callee, context);
    if (fn.kind !== "function") return UNKNOWN;
    return fn.call(call.arguments.map((argument) => resolve(argument, context)));
  }

  function resolve(node: ts.Node, context: ResolveContext): ClassValue {
    if (ts.isStringLiteral(node) || ts.isNoSubstitutionTemplateLiteral(node)) {
      return classValue(tokensOf(node.text));
    }
    if (ts.isTemplateExpression(node)) {
      const parts: ClassValue[] = [classValue(tokensOf(node.head.text))];
      for (const { expression, literal } of node.templateSpans) {
        parts.push(resolve(expression, context), classValue(tokensOf(literal.text)));
      }
      return joinedOf(parts);
    }
    if (
      ts.isParenthesizedExpression(node) ||
      ts.isAsExpression(node) ||
      ts.isNonNullExpression(node) ||
      ts.isSatisfiesExpression(node) ||
      ts.isTypeAssertionExpression(node)
    ) {
      return resolve(node.expression, context);
    }
    if (node.kind === ts.SyntaxKind.TrueKeyword) return { kind: "literal", value: true };
    if (node.kind === ts.SyntaxKind.FalseKeyword) return { kind: "literal", value: false };
    if (ts.isConditionalExpression(node)) {
      const options = new Map([
        ["then", resolve(node.whenTrue, context)],
        ["else", resolve(node.whenFalse, context)],
      ]);
      return { kind: "keyed", options, origin: `?${node.condition.getText(sourceFile)}` };
    }
    if (ts.isBinaryExpression(node)) {
      const operator = node.operatorToken.kind;
      if (operator === ts.SyntaxKind.AmpersandAmpersandToken) {
        const options = new Map([
          ["then", resolve(node.right, context)],
          ["else", classValue([])],
        ]);
        return { kind: "keyed", options, origin: `?${node.left.getText(sourceFile)}` };
      }
      if (
        operator === ts.SyntaxKind.BarBarToken ||
        operator === ts.SyntaxKind.QuestionQuestionToken
      ) {
        return unionOf([resolve(node.left, context), resolve(node.right, context)]);
      }
      if (operator === ts.SyntaxKind.PlusToken) {
        return joinedOf([resolve(node.left, context), resolve(node.right, context)]);
      }
      return UNKNOWN;
    }
    if (ts.isIdentifier(node)) return lookup(node, context);
    if (ts.isPropertyAccessExpression(node)) {
      return memberOf(resolve(node.expression, context), node.name.text);
    }
    if (ts.isElementAccessExpression(node)) {
      const table = resolve(node.expression, context);
      const key = node.argumentExpression;
      if (ts.isStringLiteralLike(key) || ts.isNumericLiteral(key)) return memberOf(table, key.text);
      return keyedOf(table, `${node.expression.getText(sourceFile)}[${key.getText(sourceFile)}]`);
    }
    if (ts.isCallExpression(node)) return callValue(node, context);
    if (ts.isArrayLiteralExpression(node)) {
      const items = node.elements.flatMap((element): ClassValue[] => {
        if (!ts.isSpreadElement(element)) return [resolve(element, context)];
        const spread = resolve(element.expression, context);
        return spread.kind === "array" ? [...spread.items] : [spread];
      });
      return { items, kind: "array" };
    }
    if (ts.isObjectLiteralExpression(node)) return objectValue(node, context);
    if (ts.isArrowFunction(node) || ts.isFunctionExpression(node))
      return functionValue(node, context);
    return UNKNOWN;
  }

  return (node: ts.Node): readonly Alternative[] =>
    alternativesOf(resolve(node, { depth: 0, env: new Map(), resolving: new Set() }));
}

/** Two or more colour utilities of one property under one variant chain, each with the names it
 *  came from. */
interface ColourConflict {
  readonly chain: string;
  readonly property: string;
  readonly uses: readonly { readonly sources: readonly string[]; readonly utility: string }[];
}

/** Each property one set of classes gives two or more different colour utilities. */
function conflictsOf({ pieces }: Alternative): ColourConflict[] {
  const groups = new Map<string, Map<string, Set<string>>>();
  for (const { source, utility, via } of pieces) {
    const colour = colourUtility(utility);
    if (colour === undefined) continue;
    const key = `${colour.chain}\n${colour.property}`;
    const uses = groups.get(key) ?? new Map<string, Set<string>>();
    groups.set(key, uses);
    const sources = uses.get(colour.utility) ?? new Set<string>();
    uses.set(colour.utility, sources);
    sources.add(via === undefined ? source : `${source} (via ${via})`);
  }
  return [...groups]
    .filter(([, uses]) => uses.size > 1)
    .map(([key, uses]) => {
      const [chain = "", property = ""] = key.split("\n");
      return {
        chain,
        property,
        uses: [...uses].map(([utility, sources]) => ({ sources: [...sources].sort(), utility })),
      };
    });
}

function describeConflict({ chain, property, uses }: ColourConflict): string {
  const where = chain === "" ? "no variant" : `the variant chain ${chain}`;
  const drawn = uses.map(({ sources, utility }) => `${sources.join(" and ")} gives ${utility}`);
  return `${property} under ${where}: ${drawn.join(", ")}`;
}

/** An element whose `className` can hold two colours of one property: its file, under
 *  `web/src`, the line its `className` starts on, and each such property. */
interface ConflictingElement {
  readonly conflicts: readonly ColourConflict[];
  readonly file: string;
  readonly line: number;
}

function describeElement({ conflicts, file, line }: ConflictingElement): string {
  return `${file}:${line}: ${conflicts.map(describeConflict).join("; ")}`;
}

/** Each conflict of the alternatives of one `className`, once. */
function distinctConflicts(alternatives: readonly Alternative[]): ColourConflict[] {
  const conflicts = new Map<string, ColourConflict>();
  for (const alternative of alternatives) {
    for (const conflict of conflictsOf(alternative)) {
      conflicts.set(describeConflict(conflict), conflict);
    }
  }
  return [...conflicts.values()];
}

/** Each element of the component source `source`, read as `file`, whose `className` can hold two
 *  colours of one property, and how many `className` values it read. */
function oneColourScan(
  file: string,
  source: string
): { classNames: number; elements: ConflictingElement[] } {
  const sourceFile = ts.createSourceFile(
    file,
    source,
    ts.ScriptTarget.Latest,
    true,
    ts.ScriptKind.TSX
  );
  const alternativesOfNode = classResolver(sourceFile);
  const elements: ConflictingElement[] = [];
  let classNames = 0;
  const visit = (node: ts.Node): void => {
    if (
      ts.isJsxAttribute(node) &&
      node.name.getText(sourceFile) === "className" &&
      node.initializer !== undefined
    ) {
      const expression = ts.isJsxExpression(node.initializer)
        ? node.initializer.expression
        : node.initializer;
      if (expression !== undefined) {
        classNames++;
        const conflicts = distinctConflicts(alternativesOfNode(expression));
        if (conflicts.length > 0) {
          const { line } = sourceFile.getLineAndCharacterOfPosition(node.getStart(sourceFile));
          elements.push({ conflicts, file, line: line + 1 });
        }
      }
    }
    ts.forEachChild(node, visit);
  };
  visit(sourceFile);
  return { classNames, elements };
}

/** Every non-test `.tsx` file under `web/src`: no `.test.` in its name, outside `__tests__`. */
function componentSources(dir: string): string[] {
  const files: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) {
      if (entry.name !== "__tests__") files.push(...componentSources(path));
    } else if (entry.name.endsWith(".tsx") && !entry.name.includes(".test.")) {
      files.push(path);
    }
  }
  return files.sort();
}

test("no element composes two distinct colour utilities of one property under one variant chain", () => {
  const files = componentSources(WEB_SRC_ROOT);
  let classNames = 0;
  const elements: ConflictingElement[] = [];
  for (const path of files) {
    const scan = oneColourScan(path.slice(WEB_SRC_ROOT.length + 1), readFileSync(path, "utf8"));
    classNames += scan.classNames;
    elements.push(...scan.elements);
  }
  const themeStrings = [
    ...classStringsOf(shellClasses, SHELL_CLASS_FUNCTION_BRANCHES).map(
      ([path, value]): [string, string] => [`theme/shell-classes.ts ${path}`, value]
    ),
    ...classStringsOf(classes).map(([path, value]): [string, string] => [
      `theme/classes.ts ${path}`,
      value,
    ]),
  ];
  const themeConflicts = themeStrings.flatMap(([path, classString]) =>
    conflictsOf({ keys: new Map(), pieces: tokensOf(classString) }).map(
      (conflict) => `${path}: ${describeConflict(conflict)}`
    )
  );
  console.log(
    `one colour per property: read ${files.length} .tsx files and ${classNames} className values, and ${themeStrings.length} class strings of the modules of classes`
  );
  expect(files.length).toBeGreaterThan(0);
  expect(classNames).toBeGreaterThan(0);
  expect(themeStrings.length).toBeGreaterThan(0);
  expect([...elements.map(describeElement), ...themeConflicts]).toEqual([]);
});

describe("the one-colour-per-property scan", () => {
  const imports = [
    'import { controlHoverBorder, selectedCardBorder } from "../../theme/classes";',
    'import { borderDefault, borderStrong, card, surfaceMutedBg, textMutedOnSurface } from "../../theme/shell-classes";',
  ].join("\n");
  const scanOf = (body: string) =>
    oneColourScan("features/fixture/Planted.tsx", `${imports}\n${body}\n`);

  test("reads the two sides of a ternary as two elements, never as one", () => {
    const scan = scanOf(
      // biome-ignore lint/suspicious/noTemplateCurlyInString: the fixture is source text, whose template literals these are.
      "export const Row = ({ active }) => <div className={`border ${active ? selectedCardBorder : borderDefault}`} />;"
    );
    expect(scan.classNames).toBe(1);
    expect(scan.elements).toEqual([]);
  });

  test("reads a border width and style beside a border colour as one colour", () => {
    const scan = scanOf(
      // biome-ignore lint/suspicious/noTemplateCurlyInString: the fixture is source text, whose template literals these are.
      "export const Box = () => <div className={`border border-dashed ${borderDefault}`} />;"
    );
    expect(scan.elements).toEqual([]);
  });

  test("reads a resting colour and a hover colour as two variant chains", () => {
    const scan = scanOf(
      // biome-ignore lint/suspicious/noTemplateCurlyInString: the fixture is source text, whose template literals these are.
      "export const Box = () => <div className={`border ${borderDefault} ${controlHoverBorder}`} />;"
    );
    expect(scan.elements).toEqual([]);
  });

  test("reads the same utility from two exports as one colour", () => {
    // `card` and `borderDefault` give the same border utility, whatever its name.
    const borderOf = (classString: string) =>
      classString
        .split(/\s+/)
        .map(colourUtility)
        .find((colour) => colour?.property === "border-color" && colour.chain === "");
    expect(borderOf(shellClasses.card)).toBeDefined();
    expect(borderOf(shellClasses.card)).toEqual(borderOf(shellClasses.borderDefault));
    const scan = scanOf(
      // biome-ignore lint/suspicious/noTemplateCurlyInString: the fixture is source text, whose template literals these are.
      "export const Box = () => <div className={`border ${card} ${borderDefault}`} />;"
    );
    expect(scan.elements).toEqual([]);
  });

  test("refuses two exports that give one property two colours, naming both", () => {
    const scan = scanOf(
      // biome-ignore lint/suspicious/noTemplateCurlyInString: the fixture is source text, whose template literals these are.
      "export function PlantedConflict() { return <div className={`${card} ${borderStrong}`} />; }"
    );
    expect(scan.elements.map(({ file, line }) => `${file}:${line}`)).toEqual([
      "features/fixture/Planted.tsx:3",
    ]);
    const [element] = scan.elements.map(describeElement);
    expect(element).toContain("border-color under no variant");
    expect(element).toContain("card gives");
    expect(element).toContain("borderStrong gives");
  });

  test("refuses two utilities written inline for one property, naming both", () => {
    const scan = scanOf(
      'export function PlantedPair() { return <div className="border-page-line border-page-hair" />; }'
    );
    expect(scan.elements.map(describeElement)).toEqual([
      "features/fixture/Planted.tsx:3: border-color under no variant: border-page-line gives border-page-line, border-page-hair gives border-page-hair",
    ]);
  });

  test("refuses two colours of one property composed in a local table, naming both exports", () => {
    const scan = scanOf(
      [
        // biome-ignore lint/suspicious/noTemplateCurlyInString: the fixture is source text, whose template literals these are.
        "const PLANTED_ROWS = { row: `${borderDefault} ${selectedCardBorder}` };",
        "export function PlantedTable() { return <div className={PLANTED_ROWS.row} />; }",
      ].join("\n")
    );
    expect(scan.elements.map(({ line }) => line)).toEqual([4]);
    const [element] = scan.elements.map(describeElement);
    expect(element).toContain("borderDefault (via PLANTED_ROWS.row :3) gives");
    expect(element).toContain("selectedCardBorder (via PLANTED_ROWS.row :3) gives");
  });

  test("reads the fields of a table read at an unknown key from one key at a time", () => {
    const scan = scanOf(
      [
        "const RECIPE = {",
        // biome-ignore lint/suspicious/noTemplateCurlyInString: the fixture is source text, whose template literals these are.
        "  compact: { head: textMutedOnSurface, sticky: `sticky top-0 ${card}` },",
        // biome-ignore lint/suspicious/noTemplateCurlyInString: the fixture is source text, whose template literals these are.
        "  roomy: { head: `border-b ${surfaceMutedBg} ${borderDefault}`, sticky: 'sticky top-0' },",
        "};",
        "export function Head({ size }) {",
        "  const recipe = RECIPE[size];",
        // biome-ignore lint/suspicious/noTemplateCurlyInString: the fixture is source text, whose template literals these are.
        "  return <thead className={`${recipe.sticky} ${RECIPE[size].head}`} />;",
        "}",
        "export function Crossed({ size, other }) {",
        // biome-ignore lint/suspicious/noTemplateCurlyInString: the fixture is source text, whose template literals these are.
        "  return <thead className={`${RECIPE[size].sticky} ${RECIPE[other].head}`} />;",
        "}",
      ].join("\n")
    );
    // `recipe` and `RECIPE[size]` read one key; `RECIPE[size]` and `RECIPE[other]` may not.
    expect(scan.elements.map(({ line }) => line)).toEqual([12]);
  });

  test("reads a local helper's classes where an element calls it", () => {
    const scan = scanOf(
      [
        "export function List({ rows }) {",
        "  const rowClassName = (active) =>",
        // biome-ignore lint/suspicious/noTemplateCurlyInString: the fixture is source text, whose template literals these are.
        "    `border-b ${borderDefault} ${active ? `${surfaceMutedBg} ${selectedCardBorder}` : ''}`;",
        "  return rows.map((row) => <button className={rowClassName(row.active)} />);",
        "}",
      ].join("\n")
    );
    expect(scan.elements.map(({ line }) => line)).toEqual([6]);
    const [element] = scan.elements.map(describeElement);
    expect(element).toContain("borderDefault (via rowClassName :4) gives");
    expect(element).toContain("selectedCardBorder (via rowClassName :4) gives");
  });

  test('reads [...].filter(Boolean).join(" ") as the parts side by side', () => {
    const scan = scanOf(
      "export const Box = ({ on }) => <div className={[borderDefault, on && selectedCardBorder].filter(Boolean).join(' ')} />;"
    );
    expect(scan.elements.map(({ line }) => line)).toEqual([3]);
  });
});
