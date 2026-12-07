// Oh My Pi's native modules for the tests that run the real binary under a fresh HOME
// (omp-harness.ts's ompRoot). Oh My Pi extracts the one its CPU needs from its own binary into
// .omp/natives/<version>-<digest prefix> (the version and the first 12 hexadecimal digits of the
// embedded addons' digest) under any HOME that lacks it, about 125 MiB at the pin. It reads that
// directory from elsewhere only under a variable a test would have to set (getNativesDir,
// @oh-my-pi/pi-natives native/natives-dir.js, in this order): PI_NATIVES_DIR or
// OMP_DOWNLOAD_ROOT, which no pod or pane sets, then $XDG_CACHE_HOME/omp/natives when
// $XDG_CACHE_HOME/omp exists, then natives under OMP_CONFIG_ROOT, which moves its whole config
// root, else under ~/$PI_CONFIG_DIR, which is .omp unless set. Each HOME's natives are instead
// hardlinks to one copy per binary under the user's cache directory, or symlinks to it where the
// HOME is on another filesystem than the cache (`linkTree`).
//
// The copy is the one the Go tests keep (packages/daemon/internal/testbin/natives.go,
// testbin.OMPHome): the same directory, name, layout, lock, fill and links, so a machine holds one
// copy per pin for both languages and either fills it for the other. A change to one is a change to
// both.
import {
  chmod,
  link,
  lstat,
  mkdir,
  mkdtemp,
  readdir,
  realpath,
  rename,
  rm,
  stat,
  symlink,
  writeFile,
} from "node:fs/promises";
import * as path from "node:path";
import { bunCacheOff } from "@legion/test-fixtures/bun-child-environment";

/** Each binary's one lookup in this process, since naming its cache reads the whole binary. */
const caches = new Map<string, Promise<string>>();

/**
 * Links `binary`'s natives into `home`'s .omp/natives from the shared copy, filling the copy first
 * if no process has. The environment the binary runs under must name no XDG_CACHE_HOME, as
 * omp-harness.ts's ompEnv names none: Oh My Pi keeps its natives under $XDG_CACHE_HOME/omp when
 * that directory exists.
 */
export async function linkOmpNatives(binary: string, home: string): Promise<void> {
  let cache = caches.get(binary);
  if (cache === undefined) {
    cache = fillNativesCache(nativesCacheRoot(), binary);
    caches.set(binary, cache);
  }
  await linkTree(await cache, path.join(home, ".omp", "natives"));
}

/** Where the Go tests' os.UserCacheDir puts the cache on Linux, with its refusals. */
function nativesCacheRoot(): string {
  const xdg = process.env.XDG_CACHE_HOME;
  if (xdg) {
    if (!path.isAbsolute(xdg)) throw new Error(`XDG_CACHE_HOME ${xdg} is relative`);
    return path.join(xdg, "legion", "test-omp-natives");
  }
  const home = process.env.HOME;
  if (!home)
    throw new Error("neither XDG_CACHE_HOME nor HOME is set, so the natives have no cache");
  return path.join(home, ".cache", "legion", "test-omp-natives");
}

/**
 * Returns the directory under `root` holding the natives `binary` extracts, named for the binary's
 * content. The first process to ask fills it under an exclusive lock on its own lock file, so of
 * the processes that ask at once, Go test binaries included, one runs the binary and the rest wait
 * and find it filled. The binary extracts into a staging HOME, and its natives directory is renamed
 * into place whole once every file in it is one the binary embeds, at its embedded size, so a
 * directory that exists is complete. A staging directory the lock's holder finds is a dead
 * filler's, which it removes.
 *
 * Which natives a binary writes is its own choice: the pin writes only the variant its CPU
 * selects, and earlier binaries wrote every variant they embed. So the check reads what was
 * extracted rather than demanding each embedded name. What it refuses is a file that is not a
 * whole native of this binary: the binary writes each native to a `.tmp.<pid>.<uuid>` file and
 * renames it only once it is whole, so a failed write leaves nothing (refused as an empty
 * extraction), or a leftover temporary file when the cleanup fails too (refused by its name), and
 * anything that is not a regular file, or not at its embedded size, is refused as well. Among the
 * fills a failed write can leave, one is accepted: a failed write of the selected variant whose
 * fallback variant was then written whole. That set loads, so it is a usable cache.
 */
export async function fillNativesCache(root: string, binary: string): Promise<string> {
  const { digest, embedded } = await readBinary(binary);
  await mkdir(root, { recursive: true, mode: 0o700 });
  const cache = path.join(root, digest);
  const lockFile = `${cache}.lock`;
  await writeFile(lockFile, "", { flag: "a", mode: 0o600 });
  const release = await holdLock(lockFile);
  try {
    if (await exists(cache)) return cache;
    for (const name of await readdir(root)) {
      if (name.startsWith(`${digest}.fill-`)) await rm(path.join(root, name), { recursive: true });
    }
    const staging = await mkdtemp(path.join(root, `${digest}.fill-`));
    try {
      const home = path.join(staging, "home");
      // Any command that loads the natives extracts them; this one reads a setting and calls nothing.
      const extract = Bun.spawn([binary, "config", "get", "compaction.remoteEndpoint", "--json"], {
        cwd: staging,
        env: { ...bunCacheOff, HOME: home, PATH: "/usr/bin:/bin" },
        stdout: "pipe",
        stderr: "pipe",
      });
      const [out, err, code] = await Promise.all([
        new Response(extract.stdout).text(),
        new Response(extract.stderr).text(),
        extract.exited,
      ]);
      if (code !== 0) {
        throw new Error(
          `${binary} config get under the fresh HOME ${home} exited ${code}\n${out}${err}`
        );
      }
      const natives = path.join(home, ".omp", "natives");
      const extracted = new Map<string, number>();
      for (const relative of await readdir(natives, { recursive: true })) {
        const file = path.join(natives, relative);
        const info = await lstat(file);
        if (info.isDirectory()) continue;
        if (!info.isFile()) {
          throw new Error(`${file} is not a regular file, so nothing is cached`);
        }
        extracted.set(path.basename(file), info.size);
        await chmod(file, 0o500);
      }
      if (extracted.size === 0) {
        throw new Error(
          `${binary} extracted no native under ${natives} (its write failed), so nothing is cached`
        );
      }
      for (const name of [...extracted.keys()].sort()) {
        const size = embedded.get(name);
        if (size === undefined) {
          throw new Error(
            `${binary} extracted ${name} under ${natives}, which it embeds no native of that name for, so nothing is cached`
          );
        }
        if (size !== extracted.get(name)) {
          throw new Error(
            `${binary} embeds ${name} at ${size} bytes, but extracted it at ${extracted.get(name)} under ${natives}, so nothing is cached`
          );
        }
      }
      await rename(natives, cache);
      return cache;
    } finally {
      await rm(staging, { recursive: true, force: true });
    }
  } finally {
    await release();
  }
}

/**
 * One native file the binary embeds, as pi-natives' scripts/embed-native.ts writes each into the
 * compiled binary: `{ variant: "modern", filename: "pi_natives.linux-x64-modern.node", size:
 * 185671184 },`. The scan finds each by its marker, since a regular expression over the whole
 * binary takes seconds.
 */
const embeddedMarker = Buffer.from('filename: "pi_natives.');
const embeddedNative = /^filename: "(pi_natives\.[^"/]+)", size: ([0-9]+)/;

/**
 * The digest that names the binary's cache (the first 16 bytes of its sha256, in hex, as the Go
 * tests name it) and the native files it embeds, each with its size, which every extracted file
 * must match, both read from the file `resolveBinary` returns. A binary that lists none is
 * refused, since then no file it extracted could be checked. The binary is read, not mapped: while
 * a Bun.mmap of it is live, spawning it fails with ETXTBSY.
 */
async function readBinary(
  binary: string
): Promise<{ digest: string; embedded: Map<string, number> }> {
  const file = await resolveBinary(binary);
  const named = file === binary ? binary : `${binary} (read at ${file})`;
  const buffer = Buffer.from(await Bun.file(file).arrayBuffer());
  const embedded = new Map<string, number>();
  for (
    let at = buffer.indexOf(embeddedMarker);
    at !== -1;
    at = buffer.indexOf(embeddedMarker, at + 1)
  ) {
    const match = embeddedNative.exec(
      buffer.toString("latin1", at, Math.min(buffer.length, at + 256))
    );
    if (match === null) continue;
    const [, name = "", listed = ""] = match;
    const size = Number(listed);
    const earlier = embedded.get(name);
    if (earlier !== undefined && earlier !== size) {
      throw new Error(`${named} lists ${name} at ${earlier} bytes and at ${size}`);
    }
    embedded.set(name, size);
  }
  if (embedded.size === 0) {
    throw new Error(
      `${named} lists no embedded natives (${embeddedNative.source}), so no file it extracted could be checked`
    );
  }
  const digest = new Bun.CryptoHasher("sha256").update(buffer).digest("hex").slice(0, 32);
  return { digest, embedded };
}

/** The agent-session omp wrapper's first bytes, as lookpath.ResolveSessionAgent reads them. */
const wrapperMarker = Buffer.from("#!/bin/sh\n# agent-session omp wrapper:");

/**
 * The file whose natives list and digest name `binary`'s cache: a marked agent-session wrapper (a
 * Legion pod's /opt/omp/bin/omp) is read through its sibling omp.real, by the rule the launcher
 * applies, lookpath.ResolveSessionAgent (packages/daemon/internal/lookpath/lookpath.go), while the
 * harness still runs the given path, which execs omp.real when no session id is set. Any other
 * file is read where its symlinks resolve. This is lookpath.ResolveSessionAgent's copy in
 * TypeScript: the two decide which file names the natives cache that this file and the Go tests'
 * testbin.OMPHome share, so a change to one is a change to both.
 */
async function resolveBinary(binary: string): Promise<string> {
  const resolved = await realpath(binary);
  if (path.basename(resolved) !== "omp") return resolved;
  const wrapper = await stat(resolved);
  if (!wrapper.isFile()) throw new Error(`OMP entry ${resolved} is not a regular file`);
  const header = Buffer.from(await Bun.file(resolved).slice(0, wrapperMarker.length).arrayBuffer());
  if (!header.equals(wrapperMarker)) return resolved;
  const backing = `${resolved}.real`;
  const refusal = `installed OMP wrapper ${resolved} must name a regular executable of the same owner at ${backing}`;
  const real = await lstat(backing).catch((error: Error) => {
    throw new Error(`${refusal}: ${error.message}`, { cause: error });
  });
  if (
    wrapper.uid !== real.uid ||
    (wrapper.mode & 0o022) !== 0 ||
    (real.mode & 0o022) !== 0 ||
    !real.isFile() ||
    (real.mode & 0o111) === 0
  ) {
    throw new Error(`${refusal}; neither file may be group- or world-writable`);
  }
  return backing;
}

/**
 * Holds the exclusive flock(2) lock the Go fill takes on `lockFile`, through util-linux `flock`:
 * the shell prints a line once flock holds the lock and blocks on its stdin, so the lock lasts
 * until the returned release closes that stdin, or until this process dies and the pipe closes.
 */
async function holdLock(lockFile: string): Promise<() => Promise<void>> {
  const holder = Bun.spawn(["flock", "--exclusive", lockFile, "sh", "-c", "echo && read _"], {
    stdin: "pipe",
    stdout: "pipe",
    stderr: "inherit",
  });
  const { done } = await holder.stdout.getReader().read();
  if (done)
    throw new Error(`flock --exclusive ${lockFile} exited ${await holder.exited} without the lock`);
  return async () => {
    holder.stdin.end();
    await holder.exited;
  };
}

async function exists(file: string): Promise<boolean> {
  try {
    await stat(file);
    return true;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") return false;
    throw error;
  }
}

/**
 * Makes each directory under `source` at `destination` and hardlinks each file into it. A file
 * whose hardlink fails with EXDEV, since `destination` is on another filesystem than `source` (a
 * TMPDIR on a data disk, the cache under $HOME), is a symlink to the cached file instead, so the
 * HOME works wherever the machine puts the two. Oh My Pi stats a native through the link, finds it
 * at its embedded size and loads it, and writes none. A symlink costs the HOME no bytes, where a
 * copy would cost each HOME the whole native and a second copy on the HOME's filesystem would be
 * one more cache that no hook of `bun test` or `go test` can remove. The cached files are
 * read-only, so neither kind of link lets a write reach the copy, and Oh My Pi replaces a native
 * only by renaming a file over it, which replaces the link. `hardLink` is `link(2)`, which a test
 * replaces to fail with EXDEV on one filesystem.
 */
export async function linkTree(
  source: string,
  destination: string,
  hardLink: (from: string, to: string) => Promise<void> = link
): Promise<void> {
  await mkdir(destination, { recursive: true, mode: 0o755 });
  for (const relative of await readdir(source, { recursive: true })) {
    const from = path.resolve(source, relative);
    const to = path.join(destination, relative);
    if ((await stat(from)).isDirectory()) {
      await mkdir(to, { recursive: true, mode: 0o755 });
      continue;
    }
    await mkdir(path.dirname(to), { recursive: true, mode: 0o755 });
    try {
      await hardLink(from, to);
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code !== "EXDEV") throw error;
      await symlink(from, to);
    }
  }
}
