import { describe, expect, test } from "bun:test";
import { readdirSync, readFileSync } from "node:fs";
import { join } from "node:path";
import * as ts from "typescript";

import { stripComments } from "../__tests__/strip-comments";
import { findColors } from "./css-colors";
import { topLevelBlocks } from "./css-source";
import { isColorUtilityMatch, RAW_COLOR_PATTERN } from "./raw-color-pattern";

/**
 * Each colour the web app draws comes from a `@theme` token of `styles.css`:
 * a token carries its light value, and its dark value in the dark scheme's `:root`, so no source
 * writes a `dark:` variant or a literal colour. This guard reads the web app's source as text and
 * refuses four things:
 *
 * - a `dark:` variant (`not-dark:` too) in a non-test `.ts` or `.tsx` file of `web/src`;
 * - a literal colour value (a hex colour, an `rgb()`-family function, a `%23`-escaped hex) in one,
 *   outside `theme/palette.ts`, which defines the swatches, and `theme/css-colors.ts`, which
 *   parses them;
 * - a literal colour on a declaration of `styles.css` other than a `--color-*` token declared
 *   directly inside a top-level `@theme` or `@theme static` block, or inside the `:root` of a
 *   top-level `@media (prefers-color-scheme: dark)` block;
 * - a Tailwind palette or literal colour utility in `theme/classes.ts` or
 *   `theme/shell-classes.ts`, which compose their classes from token utilities. `transparent`,
 *   a system colour such as `CanvasText` and `currentColor` name no colour of the palette.
 *
 * Every offence of `theme/classes.ts` and `theme/shell-classes.ts` is named by its top-level
 * declaration, the export a reader looks for, or the declaration marked `(not exported)`. Each row
 * prints its counts before it asserts, so a passing run states them as well as a failing one.
 *
 * Comments are taken out first (`stripComments`), so prose may name what the guard refuses, and so
 * is the text of every regular expression, whose `#` and `rgba?\(` describe colours rather than
 * draw them.
 */

const WEB_SRC_ROOT = join(import.meta.dir, "..");
const STYLES_CSS_PATH = join(WEB_SRC_ROOT, "styles.css");

/** The two modules of classes, whose offences are named by the declaration holding them. */
const THEME_FILES: ReadonlySet<string> = new Set(["theme/classes.ts", "theme/shell-classes.ts"]);
/** The swatches and the stylesheet colour parser, which write colours by definition. */
const LITERAL_EXEMPT_FILES: ReadonlySet<string> = new Set([
  "theme/palette.ts",
  "theme/css-colors.ts",
]);

/** A `dark:` variant: not part of a longer word (`not-dark:` is a variant too) or of a CSS custom
 *  property (`--code-dark:`), and not a TypeScript key or parameter (`dark: Swatch`), which a
 *  space follows. */
const DARK_VARIANT = /(?<!\w|--[\w-]*)dark:(?!\s)/g;

/** A literal colour value: a 3-, 4-, 6- or 8-digit hex colour that no word, `#`, `&`, `.`, `$` or
 *  backslash goes before (an issue reference `legion#2519`, a private field `this.#x`, an entity)
 *  and no word or `-` goes on from (an anchor `#b-shared-ui`); a colour function's opening; or a
 *  `%23`-escaped hex colour of a data URI. */
const LITERAL_COLOUR =
  /(?<![a-z\d#&.$\\])#(?:[\da-f]{8}|[\da-f]{6}|[\da-f]{3,4})(?![\da-z(-])|(?<![a-z\d.$])(?:rgba?|hsla?|hwb|lab|lch|oklab|oklch)\(|%23(?:[\da-f]{8}|[\da-f]{6}|[\da-f]{3,4})(?![\da-z(-])/gi;

const PALETTE_UTILITY = new RegExp(RAW_COLOR_PATTERN.source, `${RAW_COLOR_PATTERN.flags}g`);

/** CSS Color 4's system colours, and `currentColor`: a bracketed one names the colour the
 *  browser or the element already has, never a colour of the palette. */
const SYSTEM_COLOURS: ReadonlySet<string> = new Set([
  "accentcolor",
  "accentcolortext",
  "activetext",
  "buttonborder",
  "buttonface",
  "buttontext",
  "canvas",
  "canvastext",
  "currentcolor",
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

type Kind = "dark" | "literal" | "palette";

/** One offence: the file it is in (relative to `web/src`), its line, the class or the colour,
 *  and, in a module of classes, the top-level declaration that holds it. */
interface Hit {
  readonly declaration?: string;
  readonly file: string;
  readonly line: number;
  readonly text: string;
}

type Scan = Readonly<Record<Kind, readonly Hit[]>>;

const KIND_WORDS: Readonly<Record<Kind, readonly [singular: string, plural: string]>> = {
  dark: ["dark: variant", "dark: variants"],
  literal: ["literal colour value", "literal colour values"],
  palette: ["palette colour utility", "palette colour utilities"],
};

function counted(count: number, [singular, plural]: readonly [string, string]): string {
  return `${count} ${count === 1 ? singular : plural}`;
}

/** The offset of the first character of each line of `text`. */
function lineStarts(text: string): number[] {
  const starts = [0];
  for (let at = text.indexOf("\n"); at !== -1; at = text.indexOf("\n", at + 1)) {
    starts.push(at + 1);
  }
  return starts;
}

/** The 1-based line that `offset` is on, given the line starts of its text. */
function lineOf(starts: readonly number[], offset: number): number {
  let low = 0;
  let high = starts.length - 1;
  while (low < high) {
    const middle = Math.ceil((low + high) / 2);
    if ((starts[middle] ?? 0) <= offset) low = middle;
    else high = middle - 1;
  }
  return low + 1;
}

/**
 * `source` with its comments and the text of its regular expressions blanked to spaces, every
 * line break kept so a line read off it is the line of the file, and the syntax tree of that text.
 */
function codeOf(source: string, fileName: string): { code: string; file: ts.SourceFile } {
  const stripped = stripComments(source, fileName);
  const file = ts.createSourceFile(fileName, stripped, ts.ScriptTarget.Latest, true);
  const blanks: { start: number; end: number }[] = [];
  const visit = (node: ts.Node): void => {
    if (node.kind === ts.SyntaxKind.RegularExpressionLiteral) {
      blanks.push({ end: node.end, start: node.getStart(file) });
      return;
    }
    ts.forEachChild(node, visit);
  };
  visit(file);
  let code = "";
  let kept = 0;
  for (const { start, end } of blanks) {
    code += stripped.slice(kept, start) + stripped.slice(start, end).replace(/[^\n]/g, " ");
    kept = end;
  }
  return { code: code + stripped.slice(kept), file };
}

function isExported(statement: ts.Statement): boolean {
  return (
    ts.canHaveModifiers(statement) &&
    (ts.getModifiers(statement) ?? []).some(({ kind }) => kind === ts.SyntaxKind.ExportKeyword)
  );
}

/** The name of the top-level declaration of `file` that holds `offset`, marked `(not exported)`
 *  where no export holds it: a private table that an export reads is still where the class is. */
function declarationAt(file: ts.SourceFile, offset: number): string {
  for (const statement of file.statements) {
    if (offset < statement.getStart(file) || offset >= statement.end) continue;
    let name: string | undefined;
    if (ts.isVariableStatement(statement)) {
      const declaration =
        statement.declarationList.declarations.find(
          (one) => offset >= one.getStart(file) && offset < one.end
        ) ?? statement.declarationList.declarations[0];
      name = declaration?.name.getText(file);
    } else if (
      (ts.isFunctionDeclaration(statement) ||
        ts.isClassDeclaration(statement) ||
        ts.isInterfaceDeclaration(statement) ||
        ts.isTypeAliasDeclaration(statement) ||
        ts.isEnumDeclaration(statement)) &&
      statement.name !== undefined
    ) {
      name = statement.name.text;
    }
    if (name === undefined) {
      const { line } = file.getLineAndCharacterOfPosition(statement.getStart(file));
      return `the statement at line ${line + 1} (not exported)`;
    }
    return isExported(statement) ? name : `${name} (not exported)`;
  }
  return "no declaration (not exported)";
}

/** The class token around `index`: the run of characters no white space, quote or brace ends. */
function tokenAround(code: string, index: number): string {
  const boundary = /[\s"'`{}]/;
  let start = index;
  while (start > 0 && !boundary.test(code[start - 1] ?? " ")) start--;
  let end = index;
  while (end < code.length && !boundary.test(code[end] ?? " ")) end++;
  return code.slice(start, end);
}

/** A literal colour as written: a colour function up to its closing parenthesis. */
function literalAt(code: string, match: RegExpExecArray): string {
  const { index } = match;
  const text = match[0];
  if (!text.endsWith("(")) return text;
  let depth = 0;
  for (let at = index + text.length - 1; at < code.length; at++) {
    if (code[at] === "(") depth++;
    else if (code[at] === ")" && --depth === 0) return code.slice(index, at + 1);
    else if (code[at] === "\n") break;
  }
  return text;
}

/** Each palette or literal colour utility `RAW_COLOR_PATTERN` reads in `code`, less those that
 *  name `transparent` or a system colour. */
function* paletteUtilities(code: string): Iterable<RegExpExecArray> {
  for (const match of code.matchAll(PALETTE_UTILITY)) {
    if (!isColorUtilityMatch(match)) continue;
    const keyword = match.groups?.keyword?.toLowerCase();
    if (keyword === "transparent" || (keyword !== undefined && SYSTEM_COLOURS.has(keyword))) {
      continue;
    }
    if (/-transparent$/i.test(match[0])) continue;
    yield match;
  }
}

/**
 * The offences of one source file, read as `file` (its path under `web/src`, which decides
 * whether it is a module of classes and whether it may write literal colours).
 */
function scanSource(file: string, source: string): Scan {
  const { code, file: tree } = codeOf(source, file);
  const starts = lineStarts(code);
  const theme = THEME_FILES.has(file);
  const hit = (offset: number, text: string): Hit => ({
    ...(theme ? { declaration: declarationAt(tree, offset) } : {}),
    file,
    line: lineOf(starts, offset),
    text,
  });
  return {
    dark: Array.from(code.matchAll(DARK_VARIANT), (match) =>
      hit(match.index, tokenAround(code, match.index))
    ),
    literal: LITERAL_EXEMPT_FILES.has(file)
      ? []
      : Array.from(code.matchAll(LITERAL_COLOUR), (match) =>
          hit(match.index, literalAt(code, match))
        ),
    palette: theme
      ? Array.from(paletteUtilities(code), (match) =>
          hit(match.index, tokenAround(code, match.index))
        )
      : [],
  };
}

function groupBy<T>(items: readonly T[], keyOf: (item: T) => string): Map<string, T[]> {
  const groups = new Map<string, T[]>();
  for (const item of items) {
    const key = keyOf(item);
    groups.set(key, [...(groups.get(key) ?? []), item]);
  }
  return groups;
}

/**
 * One line per file that holds an offence of `kind`, with its count, and in a module of classes
 * one line more per declaration that holds one, with its count and each class and its line.
 * Elsewhere the file's line lists each offence and its line.
 */
function report(kind: Kind, hits: readonly Hit[]): string[] {
  const lines: string[] = [];
  for (const [file, inFile] of groupBy(hits, ({ file }) => file)) {
    const listed = (some: readonly Hit[]): string =>
      some.map(({ line, text }) => `${line}:${text}`).join(" ");
    if (!THEME_FILES.has(file)) {
      lines.push(`${file}: ${counted(inFile.length, KIND_WORDS[kind])}: ${listed(inFile)}`);
      continue;
    }
    lines.push(`${file}: ${counted(inFile.length, KIND_WORDS[kind])}`);
    for (const [declaration, inDeclaration] of groupBy(inFile, (hit) => hit.declaration ?? "")) {
      lines.push(`${file} › ${declaration}: ${inDeclaration.length}: ${listed(inDeclaration)}`);
    }
  }
  return lines;
}

/** Each non-test `.ts` and `.tsx` file under `dir`: a name with no `.test.` in it, outside every
 *  `__tests__` directory. */
function sourceFiles(dir: string): string[] {
  const files: string[] = [];
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) {
      if (entry.name !== "__tests__") files.push(...sourceFiles(path));
      continue;
    }
    if (/\.tsx?$/.test(entry.name) && !entry.name.includes(".test.")) files.push(path);
  }
  return files.sort();
}

const SCANNED_FILES = sourceFiles(WEB_SRC_ROOT);
const SCANS = SCANNED_FILES.map((path) =>
  scanSource(path.slice(WEB_SRC_ROOT.length + 1), readFileSync(path, "utf8"))
);
const ALL_HITS: Scan = {
  dark: SCANS.flatMap(({ dark }) => dark),
  literal: SCANS.flatMap(({ literal }) => literal),
  palette: SCANS.flatMap(({ palette }) => palette),
};

/** Prints the count of `kind` and each file's, which a passing run prints as 0. */
function printCount(kind: Kind, scope: string, hits: readonly Hit[]): void {
  const files = [...groupBy(hits, ({ file }) => file)].map(
    ([file, inFile]) => `\n  ${file}: ${inFile.length}`
  );
  console.log(`${KIND_WORDS[kind][1]} ${scope}: ${hits.length}${files.join("")}`);
}

// ------------------------------------------------------------------------------------------
// `styles.css`: a colour belongs to a token declaration.
// ------------------------------------------------------------------------------------------

const THEME_PRELUDE = /^@theme(?:\s+static)?$/;
const DARK_SCHEME_PRELUDE = /^@media\s*\(\s*prefers-color-scheme\s*:\s*dark\s*\)$/;

/** A literal colour of `styles.css` outside a token: the rule that holds it (its selector, and
 *  the at-rules around it), its line, its property and the colour. */
interface CssHit {
  readonly line: number;
  readonly literal: string;
  readonly property: string;
  readonly selector: string;
}

function collapsed(text: string): string {
  return text.replace(/\s+/g, " ").trim();
}

/** The top-level blocks of `css`, each with the offset of its body in the whole sheet, which
 *  starts `offset` characters before `css`. */
function locatedBlocks(css: string, offset: number) {
  let cursor = 0;
  return topLevelBlocks(css).map((block) => {
    const at = css.indexOf(block.body, cursor);
    cursor = at + block.body.length;
    return { ...block, offset: offset + at, prelude: collapsed(block.prelude) };
  });
}

/**
 * Each literal colour of the style sheet `css` that is not on a `--color-*` declaration directly
 * inside a top-level `@theme` or `@theme static` block, or directly inside the `:root` of a
 * top-level `@media (prefers-color-scheme: dark)` block. `findColors` reads each colour, so a data
 * URI under `mask` or `mask-image`, which paints alpha, is no colour here either.
 */
function cssColourHits(css: string): CssHit[] {
  const starts = lineStarts(css);
  const hits: CssHit[] = [];
  const read = (
    selector: string,
    prelude: string,
    body: string,
    offset: number,
    isToken: (property: string) => boolean
  ): void => {
    const first = lineOf(starts, offset);
    for (const { line, literal, property } of findColors(`${prelude}{${body}}`)) {
      if (!isToken(property)) hits.push({ line: first + line - 1, literal, property, selector });
    }
  };
  const isColourToken = (property: string): boolean => property.startsWith("--color-");
  const isNone = (): boolean => false;
  const walk = (sheet: string, offset: number, around: readonly string[]): void => {
    for (const block of locatedBlocks(sheet, offset)) {
      const name = [...around, block.prelude].join(" { ") + " }".repeat(around.length);
      if (around.length === 0 && THEME_PRELUDE.test(block.prelude)) {
        read(name, block.prelude, block.body, block.offset, isColourToken);
      } else if (around.length === 0 && DARK_SCHEME_PRELUDE.test(block.prelude)) {
        for (const rule of locatedBlocks(block.body, block.offset)) {
          const ruleName = `${block.prelude} { ${rule.prelude} }`;
          const isToken = rule.prelude === ":root" ? isColourToken : isNone;
          read(ruleName, rule.prelude, rule.body, rule.offset, isToken);
        }
      } else if (block.prelude.startsWith("@") && topLevelBlocks(block.body).length > 0) {
        walk(block.body, block.offset, [...around, block.prelude]);
      } else {
        read(name, block.prelude, block.body, block.offset, isNone);
      }
    }
  };
  walk(css, 0, []);
  return hits;
}

function cssReport(hits: readonly CssHit[]): string[] {
  return hits.map(
    ({ line, literal, property, selector }) =>
      `styles.css:${line} ${selector}: ${property} ${literal}`
  );
}

// ------------------------------------------------------------------------------------------
// The inventory rows.
// ------------------------------------------------------------------------------------------

describe("the web app's source holds no dark: variant and no literal colour", () => {
  test("scans every non-test .ts and .tsx file under web/src", () => {
    console.log(`non-test .ts and .tsx files scanned under web/src: ${SCANNED_FILES.length}`);
    // A collapsed scan would let every row below pass while covering nothing.
    expect(SCANNED_FILES.length).toBeGreaterThan(500);
    expect(SCANNED_FILES.map((path) => path.slice(WEB_SRC_ROOT.length + 1))).toContain(
      "theme/classes.ts"
    );
  });

  test("no dark: variant in any non-test web/src file", () => {
    printCount("dark", "in non-test web/src files", ALL_HITS.dark);
    expect(report("dark", ALL_HITS.dark)).toEqual([]);
  });

  test("no literal colour value in any non-test web/src file outside palette.ts and css-colors.ts", () => {
    printCount(
      "literal",
      "in non-test web/src files outside theme/palette.ts and theme/css-colors.ts",
      ALL_HITS.literal
    );
    expect(report("literal", ALL_HITS.literal)).toEqual([]);
  });

  test("no literal colour in styles.css outside @theme and dark :root token declarations", () => {
    const hits = cssColourHits(readFileSync(STYLES_CSS_PATH, "utf8"));
    const selectors = [...groupBy(hits, ({ selector }) => selector)].map(
      ([selector, inRule]) => `\n  ${selector}: ${inRule.length}`
    );
    console.log(
      `literal colour values on styles.css declarations that are no token: ${hits.length}${selectors.join("")}`
    );
    expect(cssReport(hits)).toEqual([]);
  });

  test("no Tailwind palette or literal colour utility in classes.ts or shell-classes.ts", () => {
    printCount("palette", "in theme/classes.ts and theme/shell-classes.ts", ALL_HITS.palette);
    expect(report("palette", ALL_HITS.palette)).toEqual([]);
  });
});

// ------------------------------------------------------------------------------------------
// What each matcher reads, on sources of the shapes the web app writes.
// ------------------------------------------------------------------------------------------

/** The texts of the hits of `kind` in `source`, read as the file `file`. */
function found(kind: Kind, source: string, file = "features/fixture.tsx"): string[] {
  return scanSource(file, source)[kind].map(({ text }) => text);
}

describe("the dark: matcher", () => {
  test.each([
    ['const surface = "bg-white dark:bg-slate-950";', ["dark:bg-slate-950"]],
    ['const markdown = "prose prose-sm dark:prose-invert";', ["dark:prose-invert"]],
    [
      'const hover = "not-refused:hover:border-sky-500 dark:not-refused:hover:border-sky-400";',
      ["dark:not-refused:hover:border-sky-400"],
    ],
    ['const wide = "md:dark:text-slate-100";', ["md:dark:text-slate-100"]],
    ['const light = "not-dark:bg-white";', ["not-dark:bg-white"]],
  ])("refuses the variant in %s", (source, expected) => {
    expect(found("dark", source)).toEqual(expected);
  });

  test.each([
    "export interface ColorPair { readonly dark: Swatch; }",
    "function pair(light: Swatch, dark: Swatch): ColorPair { return { dark, light }; }",
    'registerText("primary", { dark: P.WHITE, light: P.WHITE }, SURFACE);',
    "const CHART_COLORS = { dark: { axis: axisColour } };",
    'const comment = "bg-white"; // dark:bg-slate-900',
    // biome-ignore lint/suspicious/noTemplateCurlyInString: the fixture is source text, whose template literal this is.
    "const style = `--code-light:${a};--code-dark:${b}`;",
  ])("reads no variant in %s", (source) => {
    expect(found("dark", source)).toEqual([]);
  });
});

describe("the literal colour matcher", () => {
  test.each([
    ["const axis = { axisLine: '#334155' };", ["#334155"]],
    ['const COLOR_PALETTE = ["#38bdf8"];', ["#38bdf8"]],
    ['const presence = ["#0284c7"];', ["#0284c7"]],
    ['const box = "shadow-[0_2px_12px_rgba(28,25,23,0.07)]";', ["rgba(28,25,23,0.07)"]],
    ['const scrim = "bg-[rgba(28,25,23,0.25)]";', ["rgba(28,25,23,0.25)"]],
    [
      'const fade = "[mask-image:linear-gradient(to_right,#000_calc(100%-32px),#0000)]";',
      ["#000", "#0000"],
    ],
    ['const four = "#abcd";', ["#abcd"]],
    ['const eight = "#12345678";', ["#12345678"]],
    ['const rgb = "rgb(15 23 43)";', ["rgb(15 23 43)"]],
    ['const hsl = "hsl(222 47% 11%)";', ["hsl(222 47% 11%)"]],
    ['const oklch = "oklch(0.7 0.1 240)";', ["oklch(0.7 0.1 240)"]],
    [
      `const tick = "url(\\"data:image/svg+xml,%3Csvg%3E%3Cpath fill='%230f172b'/%3E%3C/svg%3E\\")";`,
      ["%230f172b"],
    ],
  ])("refuses the colour in %s", (source, expected) => {
    expect(found("literal", source)).toEqual(expected);
  });

  test.each([
    'const queue = "https://github.com/sjawhar/legion#2519";',
    'const anchor = "dispatch://INFRA-7105/spec#b-shared-ui";',
    "class Cache { #refetch = 0; read() { return this.#refetch; } }",
    "const COLOUR_VALUE = /^\\[(?:#|rgba?\\(|hsla?\\(|oklch\\()/;",
    "const colors = pageColor(name);",
    "const known = Bun.color(keyword, 'hex') !== null;",
    "const issue = 1; // #1234 (#4189)",
  ])("reads no colour in %s", (source) => {
    expect(found("literal", source)).toEqual([]);
  });

  test("palette.ts and css-colors.ts may write colours", () => {
    const source = 'export const WHITE = "#ffffff";';
    expect(found("literal", source, "theme/palette.ts")).toEqual([]);
    expect(found("literal", source, "theme/css-colors.ts")).toEqual([]);
    expect(found("literal", source, "theme/contrast.ts")).toEqual(["#ffffff"]);
  });
});

describe("the palette utility matcher of the modules of classes", () => {
  test.each([
    "bg-white",
    "text-sky-600",
    "bg-slate-950/50",
    "hover:border-sky-400!",
    "bg-[#fff]",
    "bg-[rgba(28,25,23,0.25)]",
    "bg-[var(--color-surface)]",
    "bg-(--color-surface)",
    "text-black",
  ])("refuses %s", (utility) => {
    expect(found("palette", `export const planted = "${utility}";`, "theme/classes.ts")).toEqual([
      utility,
    ]);
  });

  test.each([
    "bg-surface",
    "text-ink-primary",
    "bg-backdrop/50",
    "border-transparent",
    "text-transparent",
    "bg-transparent",
    "text-current",
    "forced-colors:aria-pressed:outline-[CanvasText]",
    "shadow-[0_2px_12px_var(--color-composer-shadow)]",
    "[mask-image:linear-gradient(to_right,black_calc(100%-32px),transparent)]",
  ])("allows %s", (utility) => {
    expect(
      found("palette", `export const allowed = "${utility}";`, "theme/shell-classes.ts")
    ).toEqual([]);
  });

  test("reads a module of classes only", () => {
    expect(found("palette", 'const label = "text-sky-600";', "features/fixture.tsx")).toEqual([]);
  });
});

describe("the styles.css token guard", () => {
  test.each([
    [".planted-rule { color: #0f172b; }", [".planted-rule"]],
    [":root { color: #0f172b; }", [":root"]],
    [
      "@media (prefers-color-scheme: dark) { :root { color: #f1f5f9; } }",
      ["@media (prefers-color-scheme: dark) { :root }"],
    ],
    [
      "@media (prefers-color-scheme: dark) { .dispatch-doc .milkdown th { background-color: #1d293d; } }",
      ["@media (prefers-color-scheme: dark) { .dispatch-doc .milkdown th }"],
    ],
    ["@theme { --not-a-color-token: #0f172b; }", ["@theme"]],
    [
      "@media (width < 80rem) { .wide :is(a, b) { border-color: rgb(15 23 42 / 0.08); } }",
      ["@media (width < 80rem) { .wide :is(a, b) }"],
    ],
    [
      `.box { background-image: url("data:image/svg+xml,%3Csvg%3E%3Cpath fill='%230f172b'/%3E%3C/svg%3E"); }`,
      [".box"],
    ],
  ])("refuses %s", (css, selectors) => {
    expect(cssColourHits(css).map(({ selector }) => selector)).toEqual(selectors);
  });

  test.each([
    "@theme { --color-surface: #ffffff; /* page-paper */ }",
    "@theme static { --color-chart-axis: #cbd5e1; /* slate-300-v3 */ }",
    "@media (prefers-color-scheme: dark) { :root { --color-surface: #020618; /* slate-950 */ } }",
    `.box { mask-image: url("data:image/svg+xml,%3Csvg%3E%3Cpath fill='white'/%3E%3C/svg%3E"); }`,
    ":root { color: var(--color-root-ink); background: var(--color-root-canvas); }",
  ])("allows %s", (css) => {
    expect(cssColourHits(css)).toEqual([]);
  });

  test("names the line of each colour", () => {
    const css = [
      "@theme {",
      "  --color-surface: #ffffff;",
      "}",
      "",
      ".planted-rule {",
      "  color: #0f172b;",
      "}",
    ].join("\n");
    expect(cssReport(cssColourHits(css))).toEqual(["styles.css:6 .planted-rule: color #0f172b"]);
  });
});

// ------------------------------------------------------------------------------------------
// Each offence of a module of classes is named by the declaration that holds it.
// ------------------------------------------------------------------------------------------

function kindCounts(scan: Scan): Readonly<Record<Kind, number>> {
  return { dark: scan.dark.length, literal: scan.literal.length, palette: scan.palette.length };
}

describe("an offence of a module of classes is named by its declaration", () => {
  test("names the theme export of a dark: variant", () => {
    const scan = scanSource("theme/classes.ts", 'export const onlyDark = "dark:hidden";\n');
    expect(kindCounts(scan)).toEqual({ dark: 1, literal: 0, palette: 0 });
    expect(scan.dark.map(({ declaration }) => declaration)).toEqual(["onlyDark"]);
    expect(report("dark", scan.dark)).toEqual([
      "theme/classes.ts: 1 dark: variant",
      "theme/classes.ts › onlyDark: 1: 1:dark:hidden",
    ]);
  });

  test("names the theme export of a literal colour", () => {
    const scan = scanSource("theme/shell-classes.ts", 'export const onlyHex = "#0284c7";\n');
    expect(kindCounts(scan)).toEqual({ dark: 0, literal: 1, palette: 0 });
    expect(scan.literal.map(({ declaration }) => declaration)).toEqual(["onlyHex"]);
    expect(report("literal", scan.literal)).toEqual([
      "theme/shell-classes.ts: 1 literal colour value",
      "theme/shell-classes.ts › onlyHex: 1: 1:#0284c7",
    ]);
  });

  test("names the theme export of a palette utility", () => {
    const scan = scanSource("theme/shell-classes.ts", 'export const onlyShade = "text-sky-600";\n');
    expect(kindCounts(scan)).toEqual({ dark: 0, literal: 0, palette: 1 });
    expect(scan.palette.map(({ declaration }) => declaration)).toEqual(["onlyShade"]);
    expect(report("palette", scan.palette)).toEqual([
      "theme/shell-classes.ts: 1 palette colour utility",
      "theme/shell-classes.ts › onlyShade: 1: 1:text-sky-600",
    ]);
  });

  test("counts an offence in a private table and names its declaration", () => {
    const scan = scanSource(
      "theme/classes.ts",
      'const privateTable = { a: "dark:hidden" };\nexport const reader = privateTable.a;\n'
    );
    expect(kindCounts(scan)).toEqual({ dark: 1, literal: 0, palette: 0 });
    expect(scan.dark.map(({ declaration }) => declaration)).toEqual([
      "privateTable (not exported)",
    ]);
    expect(report("dark", scan.dark)).toEqual([
      "theme/classes.ts: 1 dark: variant",
      "theme/classes.ts › privateTable (not exported): 1: 1:dark:hidden",
    ]);
  });
});
