import { describe, expect, test } from "bun:test";
import {
  chmodSync,
  copyFileSync,
  existsSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  statSync,
  writeFileSync,
} from "node:fs";
import { join } from "node:path";
import { hostGate, hostTool } from "@legion/test-fixtures/host-tools";
import { temporaryDirectories } from "@legion/test-fixtures/temporary-directories";
import { scriptFunctions } from "./script-functions";

// The worker image's tar sources (packages/daemon/docker/tar/): apply-patches.sh's header check
// and its application of Ubuntu's series, and the inventory of tar options that tar-options.sh
// checks against every call of tar in this repository.
const root = join(import.meta.dir, "..", "..", "..");
const tarTree = join(root, "packages", "daemon", "docker", "tar");
const applyPatches = join(tarTree, "apply-patches.sh");
const tarCheck = join(tarTree, "tar-check.sh");
const tarOptions = join(tarTree, "tar-options.sh");
const addedPatches = join(tarTree, "patches");
const workerDockerfile = join(root, "packages", "daemon", "docker", "worker.Dockerfile");
const testdata = join(import.meta.dir, "testdata", "worker-tar");
const fn = scriptFunctions(applyPatches);
const scratch = temporaryDirectories("worker-tar");

type Run = { code: number; stdout: string; stderr: string };

function run(argv: string[], env: Record<string, string> = {}): Run {
  const result = Bun.spawnSync(argv, { env: { PATH: process.env.PATH ?? "", ...env } });
  return {
    code: result.exitCode,
    stdout: result.stdout.toString(),
    stderr: result.stderr.toString(),
  };
}

// check_header FILE, as apply-patches.sh defines it, under sh.
function checkHeader(file: string): Run {
  return run([
    "sh",
    "-c",
    `${fn("patch_header")}\n${fn("check_header")}\ncheck_header "$1"`,
    "sh",
    file,
  ]);
}

describe("apply-patches.sh's header check", () => {
  test("passes every file under packages/daemon/docker/tar/patches/, each a .patch the build applies", () => {
    const names = readdirSync(addedPatches)
      .filter((name) => statSync(join(addedPatches, name)).isFile())
      .sort();
    expect(names).toEqual(
      expect.arrayContaining([
        "0001-openat2-declaration.patch",
        "0002-tests-delete06-strerror.patch",
        "0003-tests-extrac31-strerror.patch",
        "0004-openat2-eagain-retry.patch",
      ])
    );
    for (const name of names) {
      expect({
        name,
        endsInPatch: name.endsWith(".patch"),
        ...checkHeader(join(addedPatches, name)),
      }).toEqual({
        name,
        endsInPatch: true,
        code: 0,
        stdout: "",
        stderr: "",
      });
    }
  });

  test("passes a header with an Origin: upstream, https://… line", () => {
    expect(checkHeader(join(testdata, "origin-upstream.patch"))).toEqual({
      code: 0,
      stdout: "",
      stderr: "",
    });
  });

  test("passes a header with a CVE- id", () => {
    expect(checkHeader(join(testdata, "cve.patch"))).toEqual({ code: 0, stdout: "", stderr: "" });
  });

  test("passes a header with a Bug-Ubuntu: https://… line", () => {
    expect(checkHeader(join(testdata, "bug-ubuntu.patch"))).toEqual({
      code: 0,
      stdout: "",
      stderr: "",
    });
  });

  test("refuses a patch with no header, naming the file and the rule", () => {
    const file = join(testdata, "no-header.patch");
    const got = checkHeader(file);
    expect(got.code).toBe(1);
    expect(got.stderr).toContain(
      `apply-patches: ${file}: the header has no Description: or Subject: line with text`
    );
    expect(got.stderr).toContain(
      "a header needs a Description: or Subject: line with text, and an 'Origin: upstream"
    );
  });

  test("refuses a header with a source line and no Description: text", () => {
    const got = checkHeader(join(testdata, "no-description.patch"));
    expect(got.code).toBe(1);
    expect(got.stderr).toContain("the header has no Description: or Subject: line with text");
  });

  test("refuses a header with a Description: and no source line above the diff", () => {
    const got = checkHeader(join(testdata, "no-source.patch"));
    expect(got.code).toBe(1);
    expect(got.stderr).toContain("the header names no upstream commit, CVE or upstream report");
  });
});

// Ubuntu's debian/patches/series at the pin, the 28 lines that tar_1.35+dfsg-4ubuntu0.4.debian.tar.xz
// (SHA-256 25d8e50e31629e85baef5da32b3030e5ad0c9148ab3ee6b1428212a10e307e4d) holds, copied byte for
// byte (SHA-256 7bd5f6a223aacd698ed1ac6f71a4c8c7f1cdf809c76629bc622693b8c3805f47).
const series = readFileSync(join(testdata, "series"), "utf8");
const seriesNames = series.split("\n").filter((line) => line !== "");

// The first line of each of the build's added patches, in name order.
const addedFirstLines = readdirSync(addedPatches)
  .filter((name) => name.endsWith(".patch"))
  .sort()
  .map((name) => readFileSync(join(addedPatches, name), "utf8").split("\n")[0]);

// A source tree whose debian/patches holds seriesText and one small patch for each name of the
// pinned series, and a stand-in for GNU patch first on PATH that records, one line a call, its
// arguments and the first line of the patch it read.
function patchRun(seriesText: string, added: string, env: Record<string, string> = {}) {
  const dir = scratch();
  const src = join(dir, "src");
  const patches = join(src, "debian", "patches");
  mkdirSync(patches, { recursive: true });
  writeFileSync(join(patches, "series"), seriesText);
  for (const name of seriesNames) {
    writeFileSync(
      join(patches, name),
      `Description: Ubuntu's ${name}\n--- a/${name}\n+++ b/${name}\n`
    );
  }
  const bin = join(dir, "bin");
  mkdirSync(bin);
  writeFileSync(
    join(bin, "patch"),
    `#!/bin/sh
first=$(sed -n 1p)
printf '%s|%s\\n' "$*" "$first" >> "$PATCH_LOG"
[ "$first" != "\${PATCH_FAIL:-}" ]
`
  );
  chmodSync(join(bin, "patch"), 0o755);
  const log = join(dir, "patch.log");
  const got = run(["sh", applyPatches, src, added], {
    PATH: `${bin}:${process.env.PATH ?? ""}`,
    PATCH_LOG: log,
    ...env,
  });
  const calls = existsSync(log)
    ? readFileSync(log, "utf8")
        .split("\n")
        .filter((line) => line !== "")
    : [];
  return { ...got, src, calls };
}

const seriesCall = (src: string, name: string, level = 1) =>
  `-d ${src} -s -t -F 0 -N -p${level}|Description: Ubuntu's ${name}`;
const addedCall = (src: string, firstLine: string) => `-d ${src} -s -t -F 0 -N -p1|${firstLine}`;

describe("apply-patches.sh applies Ubuntu's series", () => {
  test("the fixture is the pinned series: 28 entries, with no option and no comment", () => {
    expect(seriesNames).toHaveLength(28);
    expect(seriesNames[0]).toBe("pristine-tar.diff");
    expect(seriesNames.at(-1)).toBe("CVE-2026-5704-5.patch");
    expect(seriesNames.filter((line) => /\s|#/.test(line))).toEqual([]);
  });

  test("applies the series whole and in its order with -p1, then the added patches in name order", () => {
    const got = patchRun(series, addedPatches);
    expect({ code: got.code, stderr: got.stderr }).toEqual({ code: 0, stderr: "" });
    expect(got.calls).toEqual([
      ...seriesNames.map((name) => seriesCall(got.src, name)),
      ...addedFirstLines.map((line) => addedCall(got.src, line)),
    ]);
    const lines = got.stdout.split("\n");
    expect(lines.filter((line) => line.startsWith("apply-patches: series patch "))).toEqual(
      seriesNames.map((name, index) => `apply-patches: series patch ${index + 1}: ${name} (-p1)`)
    );
    expect(lines).toContain(`    Description: Ubuntu's ${seriesNames[0]}`);
    expect(lines).toContain("apply-patches: applied Ubuntu's series whole: 28 of 28 entries");
    expect(lines).toContain(`apply-patches: applied ${addedFirstLines.length} added patches`);
  });

  test("honours a line's -p0, and skips a blank line and a comment", () => {
    const changed = seriesNames.map((name) =>
      name === "exclude17.patch"
        ? `${name} -p0`
        : name === "exclude18.patch"
          ? `${name} -p1 # a comment after the entry`
          : name
    );
    const got = patchRun(`# a comment line\n\n${changed.join("\n")}\n\n`, addedPatches);
    expect({ code: got.code, stderr: got.stderr }).toEqual({ code: 0, stderr: "" });
    expect(got.calls.slice(0, 28)).toEqual(
      seriesNames.map((name) => seriesCall(got.src, name, name === "exclude17.patch" ? 0 : 1))
    );
    expect(got.stdout).toContain("apply-patches: series patch 5: exclude17.patch (-p0)");
    expect(got.stdout).toContain("apply-patches: applied Ubuntu's series whole: 28 of 28 entries");
  });

  test("refuses a series line with any option other than -pN, naming it", () => {
    const at = seriesNames.indexOf("exclude18.patch");
    const changed = seriesNames.map((name, index) => (index === at ? `${name} -R` : name));
    const got = patchRun(`${changed.join("\n")}\n`, addedPatches);
    expect(got.code).toBe(1);
    expect(got.stderr).toContain(
      `line ${at + 1}: exclude18.patch carries the option -R, and only -pN is applied`
    );
    expect(got.calls).toEqual(seriesNames.slice(0, at).map((name) => seriesCall(got.src, name)));
  });

  test("stops at a series patch that does not apply, naming it", () => {
    const at = seriesNames.indexOf("CVE-2025-45582-1.patch");
    const got = patchRun(series, addedPatches, {
      PATCH_FAIL: "Description: Ubuntu's CVE-2025-45582-1.patch",
    });
    expect(got.code).toBe(1);
    expect(got.stderr).toContain("CVE-2025-45582-1.patch did not apply (patch -p1 -F 0)");
    expect(got.calls).toHaveLength(at + 1);
  });

  test("refuses a headerless added patch before applying it, naming the file and the rule", () => {
    const added = join(scratch(), "added");
    mkdirSync(added);
    for (const name of readdirSync(addedPatches)) {
      copyFileSync(join(addedPatches, name), join(added, name));
    }
    copyFileSync(join(testdata, "no-header.patch"), join(added, "9999-headerless.patch"));
    const got = patchRun(series, added);
    expect(got.code).toBe(1);
    expect(got.stderr).toContain(
      `apply-patches: ${added}/9999-headerless.patch: the header has no Description: or Subject: line with text (a header needs`
    );
    expect(got.stdout).toContain(
      `apply-patches: added patch ${addedFirstLines.length + 1}: 9999-headerless.patch`
    );
    expect(got.calls).toEqual([
      ...seriesNames.map((name) => seriesCall(got.src, name)),
      ...addedFirstLines.map((line) => addedCall(got.src, line)),
    ]);
  });
});

const readelfHost = hostGate({ programs: ["readelf"] });
const tarHost = hostGate({ programs: ["tar"] });
const systemTar = hostTool("tar");

describe("tar-check.sh", () => {
  function stub(dir: string, name: string, body: string): string {
    const path = join(dir, name);
    writeFileSync(path, `#!/bin/sh\n${body}\n`, { mode: 0o755 });
    return path;
  }

  test("--imports exits without a verdict when readelf fails", () => {
    const dir = scratch();
    stub(dir, "readelf", "echo 'readelf: cannot read program headers' >&2\nexit 1");
    stub(dir, "nm", "exit 99");
    const got = run(["sh", tarCheck, "--imports", "/bin/sh"], {
      PATH: `${dir}:${process.env.PATH ?? ""}`,
    });
    expect(got.stdout + got.stderr).toContain("readelf: cannot read program headers");
    expect(got.stdout + got.stderr).not.toMatch(/^tar-check: imports (PASS|FAIL)$/m);
    expect(got.code).toBe(2);
  });

  readelfHost.test("--imports exits without a verdict when nm fails on a dynamic ELF", () => {
    const dir = scratch();
    stub(dir, "nm", "echo 'nm: cannot read undefined symbols' >&2\nexit 1");
    const got = run(["sh", tarCheck, "--imports", "/bin/sh"], {
      PATH: `${dir}:${process.env.PATH ?? ""}`,
    });
    expect(got.stdout).toContain("PT_INTERP:");
    expect(got.stdout + got.stderr).not.toMatch(/^tar-check: imports (PASS|FAIL)$/m);
    expect(got.stdout + got.stderr).toContain("nm: cannot read undefined symbols");
    expect(got.code).toBe(2);
  });

  tarHost.describe("jail cases", () => {
    test.each([
      { status: 1, verdict: "fail", code: 1 },
      { status: 2, verdict: "pass", code: 0 },
    ])("second extraction exit $status makes both cases $verdict", ({ status, verdict, code }) => {
      if (systemTar === null) throw new Error("tar is not on PATH");
      const dir = scratch();
      const probe = stub(
        dir,
        "openat2-enosys",
        `[ "$1" = probe ] || exit 1
echo 'openat2(AT_FDCWD, ".", O_RDONLY|O_DIRECTORY) = a file descriptor'`
      );
      const tar = stub(
        dir,
        "tar",
        `case "$1 \${2-}" in
  "-xf "*/a2.tar) exit "$SECOND_STATUS" ;;
esac
exec "$SYSTEM_TAR" "$@"`
      );
      const got = run(["sh", tarCheck, tar, "any", "L"], {
        PATH: `${dir}:${process.env.PATH ?? ""}`,
        TMPDIR: dir,
        OPENAT2_ENOSYS: probe,
        SYSTEM_TAR: systemTar,
        SECOND_STATUS: String(status),
      });
      for (const kind of ["rel", "abs"]) {
        expect(got.stdout).toContain(`-xf ${kind}/a2.tar -C ${kind}/ext -> exit ${status}`);
        expect(got.stdout).toContain(`tar-check: L jail-${kind} ${verdict}\n`);
      }
      expect(got.code).toBe(code);
    });
  });
});

// The R3 inventory. The first command finds every line that can call tar; the second, the
// programs that run the image's tar for their caller (kubectl cp, dpkg-deb -x). Both leave out
// the harness itself: this directory's tar files and the tar-pin report's.
const harness = [
  ":!packages/daemon/docker/tar/**",
  ":!scripts/e2e/lib/worker-tar.test.ts",
  ":!scripts/e2e/lib/testdata/worker-tar/**",
  ":!scripts/e2e/tar-pin.sh",
  ":!scripts/e2e/lib/tar-pin-verdict.*",
  ":!scripts/e2e/lib/testdata/tar-pin/**",
];
const tarCallLines = [
  "-n",
  "-I",
  "-E",
  `(^|[^A-Za-z0-9_./-])tar +-{0,2}[a-zA-Z]|"tar"|\`tar `,
  "--",
  ".",
  ":!**/CHANGELOG.md",
  ":!docs/plans/**",
  ":!docs/solutions/**",
  ...harness,
];
// Each program a `caller` line may name, by the part of the second command that finds its call.
const programs: Record<string, RegExp> = {
  "kubectl cp": /kubectl[^|;]* cp |kubectl\("cp"/,
  "dpkg-deb -x": /dpkg-deb +-(x|X|-extract|-vextract)/,
};
const programCallLines = [
  "-n",
  "-I",
  "-E",
  [...Object.values(programs).map((pattern) => pattern.source), "dpkg-source +-x"].join("|"),
  "--",
  ".",
  ":!docs/plans/**",
  ":!docs/solutions/**",
  ":!**/CHANGELOG.md",
  ...harness,
];

type Match = { file: string; line: number; text: string };

async function gitGrep(args: string[]): Promise<Match[]> {
  const child = Bun.spawn(["git", "-C", root, "grep", ...args], { stdout: "pipe", stderr: "pipe" });
  const [out, err, code] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  if (code > 1) throw new Error(`git grep ${args.join(" ")} exited ${code}: ${err}`);
  return out
    .split("\n")
    .filter((line) => line !== "")
    .map((line) => {
      const found = /^([^:]+):(\d+):(.*)$/.exec(line);
      if (found === null) throw new Error(`git grep printed a line that is no match: ${line}`);
      return { file: found[1], line: Number(found[2]), text: found[3] };
    });
}

// A comment line never counts: its first characters past the indent are #, //, /* or *.
const comment = /^\s*(#|\/\/|\/\*|\*)/;
// An old-style first argument of tar: its letters are options (xzf, tvzf, czf, xzOf).
const oldStyle = /^[ctxru][A-Za-z]*f$/;
// The short options of GNU tar that take an argument: in a cluster, what follows one is that
// argument, not more options.
const takesArgument = new Set([..."bCfFgHIKLNTVX"]);
// The word tar where a shell line or a document can run it: after a blank, an operator or an
// opening quote, never inside a longer word such as --format=tar or .tar.gz.
const tarWord = /(?:^|[\s|;&(!{`"'])tar +/g;
// The files whose "tar" string literal can name the program.
const codeFile = /\.(ts|tsx|mts|cts|js|mjs|cjs|go)$/;

// The words of a shell command line, as far as the command goes: quotes join, `$(…)` and `${…}`
// stay one word, and a pipe, a list operator, a redirection, a closing parenthesis, a backtick
// (a document's code span ends there), a comment or a quote that nothing closes ends the command.
function shellWords(text: string): string[] {
  const words: string[] = [];
  const ends = "|;&)<>`";
  let i = 0;
  for (;;) {
    while (i < text.length && (text[i] === " " || text[i] === "\t")) i++;
    if (i >= text.length || ends.includes(text[i]) || text[i] === "#") return words;
    let word = "";
    while (i < text.length && text[i] !== " " && text[i] !== "\t") {
      const c = text[i];
      if (ends.includes(c)) {
        words.push(word);
        return words;
      }
      if (c === "'" || c === '"') {
        let end = i + 1;
        while (end < text.length && text[end] !== c) end += c === '"' && text[end] === "\\" ? 2 : 1;
        if (end >= text.length) {
          if (word !== "") words.push(word);
          return words;
        }
        word += text.slice(i + 1, end);
        i = end + 1;
      } else if (c === "$" && (text[i + 1] === "(" || text[i + 1] === "{")) {
        const open = text[i + 1];
        const close = open === "(" ? ")" : "}";
        let depth = 0;
        let end = i + 1;
        for (; end < text.length; end++) {
          if (text[end] === open) depth++;
          else if (text[end] === close && --depth === 0) break;
        }
        word += text.slice(i, end + 1);
        i = end + 1;
      } else if (c === "\\") {
        word += text[i + 1] ?? "";
        i += 2;
      } else {
        word += c;
        i++;
      }
    }
    words.push(word);
  }
}

// The options of one call of tar, from its arguments: a long option is its name before `=`, a
// short cluster such as -xzpf gives its letters, an old-style first word such as xzf gives its
// letters, and a lone `-` is the archive on stdin, not an option.
function optionsOf(args: string[]): string[] {
  const options: string[] = [];
  args.forEach((arg, index) => {
    if (index === 0 && oldStyle.test(arg)) {
      for (const letter of arg) options.push(`-${letter}`);
    } else if (arg.startsWith("--") && arg !== "--") {
      options.push(arg.split("=")[0]);
    } else if (arg.startsWith("-") && arg !== "-" && arg !== "--") {
      for (const letter of arg.slice(1)) {
        options.push(`-${letter}`);
        if (takesArgument.has(letter)) break;
      }
    }
  });
  return options;
}

// The index of the quote that ends the string or template literal opening at start.
function literalEnd(source: string, start: number): number {
  const quote = source[start];
  let depth = 0;
  for (let i = start + 1; i < source.length; i++) {
    const c = source[i];
    if (c === "\\") i++;
    else if (quote !== "`") {
      if (c === quote || c === "\n") return i;
    } else if (c === "$" && source[i + 1] === "{") {
      depth++;
      i++;
    } else if (c === "}" && depth > 0) depth--;
    else if (c === "`" && depth === 0) return i;
  }
  return source.length;
}

// Where the literal "tar" at offset names the program: as the first element of an array, or as
// an argument of a call. Anything else (a later element of an array, an object) is no call.
function programPlace(source: string, offset: number): "array" | "call" | null {
  let i = offset - 1;
  while (i >= 0 && /\s/.test(source[i])) i--;
  if (source[i] === "[") return "array";
  if (source[i] === "(") return "call";
  if (source[i] !== ",") return null;
  let depth = 0;
  for (i--; i >= 0; i--) {
    const c = source[i];
    if (c === '"' || c === "'" || c === "`") {
      let start = i - 1;
      while (start >= 0 && (source[start] !== c || source[start - 1] === "\\")) start--;
      i = start;
    } else if (c === ")" || c === "]" || c === "}") depth++;
    else if (c === "(" || c === "[" || c === "{") {
      if (depth === 0) return c === "(" ? "call" : null;
      depth--;
    } else if (c === ";" && depth === 0) return null;
  }
  return null;
}

// The string and template literals after the program's name, in its array or argument list, and
// in an array that is one of the call's arguments, across lines.
function literalsAfter(source: string, from: number, place: "array" | "call"): string[] {
  const literals: string[] = [];
  const open: string[] = [];
  for (let i = from; i < source.length; i++) {
    const c = source[i];
    if (c === '"' || c === "'" || c === "`") {
      const end = literalEnd(source, i);
      if (open.length === 0 || (place === "call" && open.length === 1 && open[0] === "[")) {
        literals.push(source.slice(i + 1, end));
      }
      i = end;
    } else if (c === "/" && source[i + 1] === "/") {
      const end = source.indexOf("\n", i);
      if (end < 0) break;
      i = end;
    } else if (c === "(" || c === "[" || c === "{") open.push(c);
    else if (c === ")" || c === "]" || c === "}") {
      if (open.length === 0) break;
      open.pop();
    }
  }
  return literals;
}

// The quote that is open at `end` of a line, or null: in a document only a backtick (a code
// span) opens one, since an apostrophe of prose is no quote.
function quoteAt(text: string, end: number, document: boolean): string | null {
  let open: string | null = null;
  for (let i = 0; i < end; i++) {
    const c = text[i];
    if (open === null) {
      if (c === "`" || (!document && (c === "'" || c === '"'))) open = c;
      else if (c === "\\" && !document) i++;
    } else if (c === open) open = null;
    else if (c === "\\" && open !== "'") i++;
  }
  return open;
}

// A file the inventory reads: its text, its lines and the offset at which each line starts.
type SourceFile = { path: string; text: string; lines: string[]; starts: number[] };

function sourceFile(path: string, text: string): SourceFile {
  const lines = text.split("\n");
  const starts: number[] = [];
  let offset = 0;
  for (const line of lines) {
    starts.push(offset);
    offset += line.length + 1;
  }
  return { path, text, lines, starts };
}

// The tar calls that line `index` (from 0) of a file holds, each as its arguments: a shell or
// document line's `tar -…` or `tar xzf`, its backslash continuations joined, and in a code file a
// "tar" literal that names the program. A call inside a quote ends where that quote closes.
function callsIn(file: SourceFile, index: number): string[][] {
  const { lines } = file;
  if (comment.test(lines[index])) return [];
  let text = lines[index];
  for (let next = index + 1; text.endsWith("\\") && next < lines.length; next++) {
    text = `${text.slice(0, -1)} ${lines[next]}`;
  }
  const document = file.path.endsWith(".md");
  const calls: string[][] = [];
  for (const found of text.matchAll(tarWord)) {
    const start = found.index + found[0].length;
    const quote = quoteAt(text, found.index + (found[0].startsWith("tar") ? 0 : 1), document);
    let rest = text.slice(start);
    if (quote !== null && rest.includes(quote)) rest = rest.slice(0, rest.indexOf(quote));
    const words = shellWords(rest);
    if (words.length > 0 && (words[0].startsWith("-") || oldStyle.test(words[0])))
      calls.push(words);
  }
  if (codeFile.test(file.path)) {
    for (
      let at = lines[index].indexOf('"tar"');
      at >= 0;
      at = lines[index].indexOf('"tar"', at + 1)
    ) {
      const offset = file.starts[index] + at;
      const place = programPlace(file.text, offset);
      if (place !== null) calls.push(literalsAfter(file.text, offset + 5, place));
    }
  }
  return calls;
}

// The packages that the runtime-base stage of worker.Dockerfile installs with apt-get.
function runtimeBasePackages(): Set<string> {
  const dockerfile = readFileSync(workerDockerfile, "utf8");
  const stage = /^FROM \S+ AS runtime-base\n([\s\S]*?)^FROM /m.exec(dockerfile);
  if (stage === null) throw new Error("worker.Dockerfile has no runtime-base stage");
  const text = stage[1]
    .split("\n")
    .filter((line) => !/^\s*#/.test(line))
    .join("\n")
    .replace(/\\\n/g, " ");
  const packages = new Set<string>();
  for (const found of text.matchAll(/apt-get install([^&|;\n]*)/g)) {
    for (const word of found[1].trim().split(/\s+/)) {
      if (word !== "" && !word.startsWith("-")) packages.add(word);
    }
  }
  return packages;
}

function optionsOfCalls(path: string, text: string): string[][] {
  const file = sourceFile(path, text);
  return file.lines.flatMap((_, index) => callsIn(file, index)).map(optionsOf);
}

describe("the inventory's counting rule", () => {
  test("counts the call forms of shell, documents, TypeScript and Go, and no prose or comment", () => {
    expect(
      optionsOf(["-xzOf", "archive", "-C", "dir", "--strip-components=1", "-", "xzf"])
    ).toEqual(["-x", "-z", "-O", "-f", "-C", "--strip-components"]);
    expect(optionsOf(["tvzf", "archive"])).toEqual(["-t", "-v", "-z", "-f"]);
    expect(
      optionsOfCalls(
        "rig.sh",
        [
          `  if ! tar -czf "$pack" -C "$work/runs" --no-recursion --hard-dereference --null -T "$list"; then`,
          `  run "unpacking $1" tar -xzf "$src/$1" -C "$build"`,
          `git archive "$sha" | tar -x -C "$tree" || ! tar -x -f a.tar`,
          `  tar --hard-dereference --ignore-case --exclude=.git \\`,
          `  -cf - .' sh "$ws" > "$K-tree.tar"`,
          `  printf x | tar --use-compress-program='gzip -1' -t`,
          "[[ $(tar --help 2>/dev/null) == *--zstd* ]] || fail",
          `      "tar -C /work -xf -") cat >/dev/null ;;`,
          `guarded_by_lock_read 'exec -i runner -c runner -- tar -C /work -xf -' || fail`,
          `git -C "$CP" archive --format=tar -o "$RUN/skills.tar" "$COMMIT"`,
          "# tar -J in a comment",
          "for tool in curl tar python3; do",
          "the tar holds a member, and a tar that supports --zstd",
        ].join("\n")
      )
    ).toEqual([
      ["-c", "-z", "-f", "-C", "--no-recursion", "--hard-dereference", "--null", "-T"],
      ["-x", "-z", "-f", "-C"],
      ["-x", "-C"],
      ["-x", "-f"],
      ["--hard-dereference", "--ignore-case", "--exclude", "-c", "-f"],
      ["--use-compress-program", "-t"],
      ["--help"],
      ["-C", "-x", "-f"],
      ["-C", "-x", "-f"],
    ]);
    expect(
      optionsOfCalls("notes.md", "the image's tar reads `tar -xzO`, and you can `tar xzf` it")
    ).toEqual([
      ["-x", "-z", "-O"],
      ["-x", "-z", "-f"],
    ]);
    expect(
      optionsOfCalls(
        "build.ts",
        [
          "  run(",
          '    "tar",',
          "    [",
          '      "--create",',
          // biome-ignore-start lint/suspicious/noTemplateCurlyInString: these strings are the TypeScript source that the counting rule reads, template literals included.
          "      `--file=${tarPath}`,",
          "      `--mtime=${mtime}`,",
          "    ],",
          '    `${names.join("\\n")}\\n`',
          // biome-ignore-end lint/suspicious/noTemplateCurlyInString: the TypeScript source's template literals end here.
          "  );",
          'Bun.spawnSync(["tar", "xzOf", join(dir, "-x"), "package/package.json"]);',
          'const bin = textToolPath(scratch, ["bun", "git", "tar", "gzip"]);',
          "/** as `tar -tv` lists them */",
        ].join("\n")
      )
    ).toEqual([
      ["--create", "--file", "--mtime"],
      ["-x", "-z", "-O", "-f"],
    ]);
    expect(
      optionsOfCalls(
        "live_test.go",
        [
          '\tl.run(tree, "tar", "-xf", archive)',
          '\tcmd := exec.Command("tar", "xzf", strings.TrimSpace(string(b)), "-C", dest)',
          '\t// exec.Command("tar", "-J")',
        ].join("\n")
      )
    ).toEqual([
      ["-x", "-f"],
      ["-x", "-z", "-f", "-C"],
    ]);
  });
});

describe("tar-options.sh's inventory", () => {
  test("has an option case for each option a call of tar uses, and a call for each case", async () => {
    const [tarMatches, programMatches] = await Promise.all([
      gitGrep(tarCallLines),
      gitGrep(programCallLines),
    ]);
    const used = new Map<string, string>();
    const use = (option: string, site: string) => {
      if (!used.has(option)) used.set(option, site);
    };
    const files = new Map<string, SourceFile>();
    for (const match of tarMatches) {
      let file = files.get(match.file);
      if (file === undefined) {
        file = sourceFile(match.file, readFileSync(join(root, match.file), "utf8"));
        files.set(match.file, file);
      }
      for (const call of callsIn(file, match.line - 1)) {
        for (const option of optionsOf(call)) use(option, `${match.file}:${match.line}`);
      }
    }

    const script = readFileSync(tarOptions, "utf8");
    const cases = new Set([...script.matchAll(/^option '([^']+)'$/gm)].map((found) => found[1]));
    const callers = [...script.matchAll(/^caller '([^']+)' '([^']*)' '([^']+)'$/gm)].map(
      ([, program, args, file]) => ({ program, args, file })
    );
    const elsewhere = [...script.matchAll(/^elsewhere '([^']+)' '([^']+)'$/gm)].map(
      ([, file]) => file
    );
    const packages = [...script.matchAll(/^package '([^']+)' '([^']+)'$/gm)].map(
      ([, option, name]) => ({ option, name })
    );

    const problems: string[] = [];
    const programFiles = new Map<string, string[]>();
    for (const match of programMatches) {
      programFiles.set(match.file, [...(programFiles.get(match.file) ?? []), match.text]);
    }
    for (const [file, texts] of programFiles) {
      if (!callers.some((caller) => caller.file === file) && !elsewhere.includes(file)) {
        problems.push(
          `${file} runs a program that runs tar (${texts[0].trim()}), and tar-options.sh has no caller or elsewhere line for it`
        );
      }
    }
    for (const caller of callers) {
      const pattern = programs[caller.program];
      if (pattern === undefined) {
        problems.push(
          `tar-options.sh's caller line names ${caller.program}, a program this test does not know`
        );
      } else if (!(programFiles.get(caller.file) ?? []).some((text) => pattern.test(text))) {
        problems.push(
          `tar-options.sh's caller line names ${caller.file}, which holds no ${caller.program} call`
        );
      } else {
        for (const option of optionsOf(shellWords(caller.args))) {
          use(option, `${caller.file} (${caller.program})`);
        }
      }
    }
    for (const file of elsewhere) {
      if (!programFiles.has(file)) {
        problems.push(
          `tar-options.sh's elsewhere line names ${file}, which holds no call of those programs`
        );
      }
    }
    const installed = runtimeBasePackages();
    for (const { option, name } of packages) {
      if (installed.has(name)) use(option, `the package ${name}, which runtime-base installs`);
      else {
        problems.push(
          `tar-options.sh's package line names ${name}, which worker.Dockerfile's runtime-base no longer installs`
        );
      }
    }
    for (const [option, site] of used) {
      if (!cases.has(option)) {
        problems.push(
          `${site} calls tar with ${option}, and tar-options.sh has no option '${option}' case`
        );
      }
    }
    for (const option of cases) {
      if (!used.has(option)) {
        problems.push(`tar-options.sh's option '${option}' case names an option that no call uses`);
      }
    }
    expect(problems).toEqual([]);
  }, 120_000);
});
