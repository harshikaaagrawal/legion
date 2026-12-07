import { afterEach, expect, test } from "bun:test";
import {
  chmod,
  lstat,
  mkdir,
  mkdtemp,
  readFile,
  readlink,
  rename,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import * as os from "node:os";
import * as path from "node:path";
import { fillNativesCache, linkTree } from "./omp-natives";

const cleanup: (() => Promise<void>)[] = [];
afterEach(async () => {
  for (const undo of cleanup.splice(0).reverse()) await undo();
});

async function scratch(): Promise<string> {
  const dir = await mkdtemp(path.join(os.tmpdir(), "test-omp-natives-"));
  cleanup.push(() => rm(dir, { recursive: true, force: true }));
  return dir;
}

/** A stand-in binary under `dir`: a script carrying the embedded natives list, in the format the
 * real binary carries it, that runs `body`. */
async function standIn(dir: string, list: readonly string[], body: string): Promise<string> {
  const binary = path.join(dir, "omp");
  const header = list.map((line) => `# ${line}\n`).join("");
  await writeFile(binary, `#!/bin/sh\n${header}${body}`, { mode: 0o755 });
  return binary;
}

/** A stand-in for a Legion pod's omp under `dir`: as omp, a script that appends "wrapper" to
 * `runs` and execs omp.real beside it, as the agent-session wrapper does when no session id is
 * set, carrying the wrapper's marker where `marked` is true; as omp.real, a stand-in binary that
 * lists one native, appends "run" to `runs` and extracts that native. Both are 0o755, so neither
 * is group- or world-writable, and the test's own user owns both. */
async function wrapperBeside(
  dir: string,
  runs: string,
  marked: boolean
): Promise<{ omp: string; real: string }> {
  const real = path.join(dir, "omp.real");
  await rename(
    await standIn(
      dir,
      ['{ variant: "default", filename: "pi_natives.test.node", size: 6 },'],
      `echo run >>${runs}\nmkdir -p "$HOME/.omp/natives/9.9.9"\nprintf native >"$HOME/.omp/natives/9.9.9/pi_natives.test.node"\n`
    ),
    real
  );
  const omp = path.join(dir, "omp");
  const marker = marked ? "# agent-session omp wrapper: a stand-in for /opt/omp/bin/omp\n" : "";
  await writeFile(
    omp,
    `#!/bin/sh\n${marker}echo wrapper >>${runs}\nexec "$(dirname -- "$(readlink -f -- "$0")")/omp.real" "$@"\n`
  );
  for (const file of [omp, real]) await chmod(file, 0o755);
  return { omp, real };
}

/** The cache's name for `binary`, as the daemon's tests name it (`testbin.OMPHome`). */
async function cacheDigest(binary: string): Promise<string> {
  const hasher = new Bun.CryptoHasher("sha256").update(await readFile(binary));
  return hasher.digest("hex").slice(0, 32);
}

async function missing(file: string): Promise<boolean> {
  return stat(file).then(
    () => false,
    (error: NodeJS.ErrnoException) => error.code === "ENOENT"
  );
}

// Of eight fills that race for one binary's cache, as the six real-binary cases and a Go test
// binary may, one runs the binary and the rest find its copy, under the name the Go tests give it;
// each HOME on the cache's filesystem then holds that copy's inode, as a hardlink and not a
// symlink, rather than bytes of its own, and the copy takes no write through a link. The staging
// directory of a filler that died is gone once the cache is filled.
test("fills racing for one binary's natives cache run it once, and each HOME links the one read-only copy", async () => {
  const dir = await scratch();
  const runs = path.join(dir, "runs");
  const binary = await standIn(
    dir,
    ['{ variant: "default", filename: "pi_natives.test.node", size: 6 },'],
    `echo run >>${runs}\nmkdir -p "$HOME/.omp/natives/9.9.9"\nprintf native >"$HOME/.omp/natives/9.9.9/pi_natives.test.node"\n`
  );
  const root = path.join(dir, "cache");
  const cache = path.join(root, await cacheDigest(binary));
  const dead = `${cache}.fill-dead`;
  await mkdir(path.join(dead, "home"), { recursive: true });

  const caches = await Promise.all(Array.from({ length: 8 }, () => fillNativesCache(root, binary)));

  expect(new Set(caches)).toEqual(new Set([cache]));
  expect(await readFile(runs, "utf8")).toBe("run\n");
  expect(await missing(dead)).toBe(true);
  const cached = await stat(path.join(cache, "9.9.9", "pi_natives.test.node"));
  expect(cached.mode & 0o222).toBe(0);
  for (const home of [path.join(dir, "a"), path.join(dir, "b")]) {
    await linkTree(cache, path.join(home, ".omp", "natives"));
    const linked = await lstat(path.join(home, ".omp", "natives", "9.9.9", "pi_natives.test.node"));
    expect([linked.dev, linked.ino]).toEqual([cached.dev, cached.ino]);
  }
});

// A HOME on another filesystem than the cache (a TMPDIR on a data disk, the cache under $HOME)
// cannot take a hardlink: link(2) fails with EXDEV. Its native is then a symlink to the cached
// file, which the HOME reads whole with no byte of its own. The case makes link(2) fail as it does
// across filesystems, so it holds that branch on any machine; a link that fails for another reason
// still fails the HOME.
test("a HOME on another filesystem than the cache holds a symlink to the cached native", async () => {
  const dir = await scratch();
  const cache = path.join(dir, "cache");
  const cached = path.join(cache, "9.9.9", "pi_natives.test.node");
  await mkdir(path.dirname(cached), { recursive: true });
  await writeFile(cached, "native", { mode: 0o500 });
  const failing = (code: string) => async () => {
    throw Object.assign(new Error(`${code}: link`), { code });
  };

  const natives = path.join(dir, "home", ".omp", "natives");
  await linkTree(cache, natives, failing("EXDEV"));
  const home = path.join(natives, "9.9.9", "pi_natives.test.node");
  expect((await lstat(home)).isSymbolicLink()).toBe(true);
  expect(await readlink(home)).toBe(cached);
  expect(await readFile(home, "utf8")).toBe("native");

  await expect(
    linkTree(cache, path.join(dir, "other", ".omp", "natives"), failing("EACCES"))
  ).rejects.toThrow("EACCES: link");
});

// A binary that writes only one of the variants it embeds, which the pin does, is a whole fill. A
// file that is not what the binary embeds at its embedded size is not, however it got there. The
// stand-in writes its native short on the first run and whole after.
test("a fill holding a file short of its embedded size caches nothing, and the next whole one is cached", async () => {
  const dir = await scratch();
  const runs = path.join(dir, "runs");
  const binary = await standIn(
    dir,
    [
      '{ variant: "modern", filename: "pi_natives.test-modern.node", size: 6 },',
      '{ variant: "baseline", filename: "pi_natives.test-baseline.node", size: 8 },',
    ],
    `natives="$HOME/.omp/natives/9.9.9"\nmkdir -p "$natives"\n` +
      `if [ -e ${runs} ]; then printf modern >"$natives/pi_natives.test-modern.node"; ` +
      `else printf mod >"$natives/pi_natives.test-modern.node"; fi\necho run >>${runs}\n`
  );
  const root = path.join(dir, "cache");
  const cache = path.join(root, await cacheDigest(binary));

  await expect(fillNativesCache(root, binary)).rejects.toThrow(
    "embeds pi_natives.test-modern.node at 6 bytes, but extracted it at 3"
  );
  expect(await missing(cache)).toBe(true);
  expect(await fillNativesCache(root, binary)).toBe(cache);
  expect(await missing(path.join(cache, "9.9.9", "pi_natives.test-modern.node"))).toBe(false);
});

// A file under natives that is not a native the binary embeds is refused by its name. Oh My Pi
// writes each native to a `.tmp.<pid>.<uuid>` file and renames it once whole, so a write that failed
// and whose cleanup failed too leaves that file in place of its native.
test("a fill holding a leftover temporary file caches nothing", async () => {
  const dir = await scratch();
  const binary = await standIn(
    dir,
    ['{ variant: "default", filename: "pi_natives.test.node", size: 6 },'],
    `natives="$HOME/.omp/natives/9.9.9"\nmkdir -p "$natives"\n` +
      `printf nat >"$natives/pi_natives.test.node.tmp.1.2"\n`
  );
  const root = path.join(dir, "cache");

  await expect(fillNativesCache(root, binary)).rejects.toThrow(
    "extracted pi_natives.test.node.tmp.1.2 under"
  );
  expect(await missing(path.join(root, await cacheDigest(binary)))).toBe(true);
});

// A fill that writes nothing at all, as a failed write and its cleanup leave it.
test("a fill whose extraction writes no native caches nothing", async () => {
  const dir = await scratch();
  const binary = await standIn(
    dir,
    ['{ variant: "default", filename: "pi_natives.test.node", size: 6 },'],
    `mkdir -p "$HOME/.omp/natives/9.9.9"\n`
  );
  const root = path.join(dir, "cache");

  await expect(fillNativesCache(root, binary)).rejects.toThrow("extracted no native under");
  expect(await missing(path.join(root, await cacheDigest(binary)))).toBe(true);
});

// With no embedded list, every file an extraction holds would be refused by name anyway, so
// refusing first fails with a precise message and never runs the binary to extract about 125 MiB.
test("a binary that lists no embedded natives is refused before it runs", async () => {
  const dir = await scratch();
  const runs = path.join(dir, "runs");
  const binary = await standIn(dir, [], `echo run >>${runs}\n`);

  await expect(fillNativesCache(path.join(dir, "cache"), binary)).rejects.toThrow(
    "lists no embedded natives"
  );
  expect(await missing(runs)).toBe(true);
});

// A Legion pod's omp is the agent-session wrapper, a script that execs omp.real beside it, so the
// wrapper itself lists no natives. It is marked by its first bytes: the `#!/bin/sh` line and then
// the `# agent-session omp wrapper:` line. The natives are read from omp.real, by the launcher's
// rule (lookpath.ResolveSessionAgent), and the cache is named for omp.real's bytes, while the fill
// still runs the wrapper, which runs omp.real once.
test("a marked omp wrapper is read through omp.real beside it and run as given", async () => {
  const dir = await scratch();
  const runs = path.join(dir, "runs");
  const { omp, real } = await wrapperBeside(dir, runs, true);
  const root = path.join(dir, "cache");
  const cache = path.join(root, await cacheDigest(real));

  expect(await fillNativesCache(root, omp)).toBe(cache);
  expect(await readFile(runs, "utf8")).toBe("wrapper\nrun\n");
  expect(await readFile(path.join(cache, "9.9.9", "pi_natives.test.node"), "utf8")).toBe("native");
});

// The launcher admits a marked wrapper only beside an omp.real that is a regular executable of the
// wrapper's owner, neither file group- or world-writable, and the fill reads it by the same rule:
// a marked wrapper beside a group-writable omp.real, or beside none, is refused before anything
// runs.
test("a marked omp wrapper beside a group-writable or missing omp.real is refused before it runs", async () => {
  for (const spoil of [(real: string) => chmod(real, 0o775), (real: string) => rm(real)]) {
    const dir = await scratch();
    const runs = path.join(dir, "runs");
    const { omp, real } = await wrapperBeside(dir, runs, true);
    await spoil(real);

    await expect(fillNativesCache(path.join(dir, "cache"), omp)).rejects.toThrow(
      "installed OMP wrapper"
    );
    expect(await missing(runs)).toBe(true);
  }
});

// A script named omp that execs omp.real as the wrapper does but lacks its marker is no
// agent-session wrapper: it is read as itself, which lists no natives, and refused before it runs,
// though omp.real beside it lists some.
test("an unmarked omp script beside omp.real is refused before it runs", async () => {
  const dir = await scratch();
  const runs = path.join(dir, "runs");
  const { omp } = await wrapperBeside(dir, runs, false);

  await expect(fillNativesCache(path.join(dir, "cache"), omp)).rejects.toThrow(
    "lists no embedded natives"
  );
  expect(await missing(runs)).toBe(true);
});
