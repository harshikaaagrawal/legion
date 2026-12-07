import { describe, expect, test } from "bun:test";
import { copyFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { temporaryDirectories } from "@legion/test-fixtures/temporary-directories";

// scripts/e2e/tar-pin.sh's verdict, lib/tar-pin-verdict.sh: one test for each row of the report's
// state table, on fixtures of the reads the script makes (testdata/tar-pin/, each with a header
// line that says how it was made). Each row writes the files the script would leave in its
// evidence directory and runs tar_pin_verdict on them, sourced as the script sources it. No row
// runs docker or dpkg: the newest version of a pocket is the answer dpkg --compare-versions
// printed in the Ubuntu container (newest-*.txt). The tests of the shared shapes read the real
// worker.Dockerfile's pin, and read the lines a newer version prints back as a pin.

const root = join(import.meta.dir, "..", "..", "..");
const lib = join(import.meta.dir, "tar-pin-verdict.sh");
const testdata = join(import.meta.dir, "testdata", "tar-pin");
const workerDockerfile = join(root, "packages", "daemon", "docker", "worker.Dockerfile");
const scratch = temporaryDirectories("tar-pin-verdict");

type Run = { code: number; stdout: string; stderr: string };

/** The lib's function FN, sourced as tar-pin.sh sources it, called with ARGS. */
function call(fn: string, ...args: string[]): Run {
  const result = Bun.spawnSync(
    ["bash", "-c", `set -euo pipefail\n. ${JSON.stringify(lib)}\n${fn} "$@"`, "bash", ...args],
    { env: { PATH: process.env.PATH ?? "" } }
  );
  return {
    code: result.exitCode,
    stdout: result.stdout.toString(),
    stderr: result.stderr.toString(),
  };
}

type Pin = { version: string; orig: string; debian: string };

const orig = "9ae57e981c1e73c0eebc2b26c9b0c4497fe310ef1d516ea430efb5470b71f7a8";
// The pin the fixtures were read against.
const pinned: Pin = {
  version: "1.35+dfsg-4ubuntu0.4",
  orig,
  debian: "25d8e50e31629e85baef5da32b3030e5ad0c9148ab3ee6b1428212a10e307e4d",
};
// The pin before it: Ubuntu's 1.35+dfsg-4ubuntu0.3, whose debian.tar.xz Launchpad serves with this
// SHA-256.
const older: Pin = {
  version: "1.35+dfsg-4ubuntu0.3",
  orig,
  debian: "b6ec2e049b1babb3b12c8e923e6dcb68107be8032a4607e3fc6b374e9bd75cb1",
};
// The made-up 1.35+dfsg-4ubuntu0.5 of sources-tar-two.txt.
const newer: Pin = {
  version: "1.35+dfsg-4ubuntu0.5",
  orig,
  debian: "f248dac2f4414d9dbaa8477e060e6ff5a36fdf63cf75b63b073c5d28edf8a481",
};

/** PIN's three ARG lines, as worker.Dockerfile holds them. */
const argLines = (pin: Pin) =>
  `ARG TAR_VERSION=${pin.version}\nARG TAR_ORIG_SHA256=${pin.orig}\nARG TAR_DEBIAN_SHA256=${pin.debian}\n`;

/** tar_pin_parse's answer for PIN. */
const parsed = (pin: Pin): Run => ({
  code: 0,
  stdout: `${pin.version} ${pin.orig} ${pin.debian}\n`,
  stderr: "",
});

/** tar_pin_parse on a file holding TEXT. */
function parse(text: string): Run {
  const file = join(scratch(), "pin");
  writeFileSync(file, text);
  return call("tar_pin_parse", file);
}

type RunName =
  | "ubuntu-imports"
  | "ubuntu-kernel"
  | "ubuntu-enosys"
  | "debian-kernel"
  | "debian-enosys";

/**
 * What one verdict reads: the pin, and, for each file of the evidence directory, the fixture it
 * is a copy of, a run's with the run's exit status. A file left out is absent; `written` writes a
 * file of the given text.
 */
type Inputs = {
  pin: Pin;
  indextargets?: string;
  sources?: string;
  newest?: string;
  updates?: string;
  runs: Record<RunName, readonly [fixture: string, status: number]>;
  written?: Record<string, string>;
};

// The controls in the shapes that make the custom tar needed.
const expectedRuns: Inputs["runs"] = {
  "ubuntu-imports": ["ubuntu-imports.txt", 1],
  "ubuntu-kernel": ["ubuntu-kernel.txt", 0],
  "ubuntu-enosys": ["ubuntu-enosys.txt", 1],
  "debian-kernel": ["debian-kernel.txt", 1],
  "debian-enosys": ["debian-enosys.txt", 1],
};
// Debian 13's or Ubuntu 26.04's stock tar passing as the tar stage's tar does.
const passingDebian = {
  "debian-kernel": ["tar-stage-kernel.txt", 0],
  "debian-enosys": ["tar-stage-enosys.txt", 0],
} as const;
const passingUbuntu = {
  "ubuntu-imports": ["tar-stage-imports.txt", 0],
  "ubuntu-kernel": ["tar-stage-kernel.txt", 0],
  "ubuntu-enosys": ["tar-stage-enosys.txt", 0],
} as const;

// The reads at the fixtures' pin. resolute-updates held 1.35+dfsg-4ubuntu0.4 too
// (apt-cache madison in the same container), so its answer is the security pocket's.
const current: Inputs = {
  pin: pinned,
  indextargets: "indextargets.txt",
  sources: "sources-tar.txt",
  newest: "newest-equal.txt",
  updates: "newest-equal.txt",
  runs: expectedRuns,
};
// The same reads at the older pin, as the dpkg answer gives them for it.
const behind: Inputs = {
  ...current,
  pin: older,
  newest: "newest-newer.txt",
  updates: "newest-newer.txt",
};

/** tar_pin_verdict on the evidence directory INPUTS make. */
function verdict(inputs: Inputs): Run {
  const pinFile = join(scratch(), "worker.Dockerfile");
  writeFileSync(pinFile, argLines(inputs.pin));
  const dir = scratch();
  const copy = (fixture: string | undefined, name: string) => {
    if (fixture !== undefined) copyFileSync(join(testdata, fixture), join(dir, name));
  };
  copy(inputs.indextargets, "indextargets.txt");
  copy(inputs.sources, "sources-tar.txt");
  copy(inputs.newest, "newest.txt");
  copy(inputs.updates, "newest-updates.txt");
  const statuses: string[] = [];
  for (const [run, [fixture, status]] of Object.entries(inputs.runs)) {
    copy(fixture, `${run}.txt`);
    statuses.push(`${run} ${status}\n`);
  }
  writeFileSync(join(dir, "statuses.txt"), statuses.join(""));
  for (const [name, text] of Object.entries(inputs.written ?? {})) {
    writeFileSync(join(dir, name), text);
  }
  return call("tar_pin_verdict", pinFile, dir);
}

const annotation = "::error title=tar pin::";

/**
 * The message of each `::error title=tar pin::` annotation a run printed, its escapes undone,
 * once each is seen printed as plain lines right before its annotation.
 */
function failures(run: Run): string[] {
  const messages = run.stdout
    .split("\n")
    .filter((line) => line.startsWith(annotation))
    .map((line) =>
      line
        .slice(annotation.length)
        .replaceAll("%0A", "\n")
        .replaceAll("%0D", "\r")
        .replaceAll("%25", "%")
    );
  for (const message of messages) expect(run.stdout).toContain(`${message}\n${annotation}`);
  return messages;
}

const securityIndex =
  "/var/lib/apt/lists/security.ubuntu.com_ubuntu_dists_resolute-security_main_source_Sources.lz4";
const debianHolds =
  "tar pin: Debian's control holds: debian-kernel and debian-enosys pass every case but jail-rel and jail-abs, which escape, so Debian 13's stock tar still needs the custom tar";
const ubuntuHolds =
  "tar pin: Ubuntu's control holds: --imports refuses Ubuntu's tar, ubuntu-kernel passes every case, and ubuntu-enosys passes create and create-gzip and fails every other case, so Ubuntu 26.04's stock tar still needs the custom tar";
const newerPin = (pin: Pin, from: Pin) =>
  `resolute-security main holds tar ${pin.version}, newer than the pin ${from.version}. Move the pin to it: paste these three lines over the ARG TAR_ lines of packages/daemon/docker/worker.Dockerfile, and set its ARG UBUNTU_SNAPSHOT to the UTC time of that commit in the form YYYYMMDDTHHMMSSZ, in one commit:\n${argLines(pin).trimEnd()}`;
const debianCanGo =
  "Debian 13's stock tar passes every case with openat2 answering (debian-kernel) and under openat2-enosys (debian-enosys), both jail cases refused: the custom tar can go for the Debian images";

describe("the pin, worker.Dockerfile's three ARG TAR_ lines", () => {
  test("is read from the real worker.Dockerfile", () => {
    const got = call("tar_pin_parse", workerDockerfile);
    expect({ code: got.code, stderr: got.stderr }).toEqual({ code: 0, stderr: "" });
    expect(got.stdout).toMatch(
      /^[0-9][A-Za-z0-9.+~-]*-[A-Za-z0-9.+~]+ [0-9a-f]{64} [0-9a-f]{64}\n$/
    );
  });

  test("is refused when a line is missing or twice, or a value has another form", () => {
    const file = join(scratch(), "pin");
    writeFileSync(
      file,
      `ARG TAR_VERSION=1:1.35-1\nARG TAR_ORIG_SHA256=${orig}\nARG TAR_ORIG_SHA256=${orig}\nARG TAR_DEBIAN_SHA256=25D8\n`
    );
    expect(call("tar_pin_parse", file)).toEqual({
      code: 1,
      stdout: `${file}: ARG TAR_VERSION is '1:1.35-1', which is no <upstream>-<revision> version of [A-Za-z0-9.+~-] without an epoch; it holds 2 ARG TAR_ORIG_SHA256= lines, where a pin holds one; ARG TAR_DEBIAN_SHA256 is '25D8', which is no SHA-256 of 64 lowercase hex characters\n`,
      stderr: "",
    });
    writeFileSync(file, argLines(pinned).replace(/^ARG TAR_VERSION=.*\n/, ""));
    expect(call("tar_pin_parse", file)).toEqual({
      code: 1,
      stdout: `${file}: it holds 0 ARG TAR_VERSION= lines, where a pin holds one\n`,
      stderr: "",
    });
  });
});

describe("the fixtures of the controls", () => {
  // When a new run's lines replace a fixture, these say whether its shape moved.
  test.each([
    ["debian-kernel.txt", "1", "escapes"],
    ["debian-enosys.txt", "1", "escapes"],
    ["ubuntu-kernel.txt", "0", "pass"],
    ["ubuntu-enosys.txt", "1", "no-fallback"],
    ["tar-stage-kernel.txt", "0", "pass"],
    ["tar-stage-enosys.txt", "0", "pass"],
    ["debian-kernel-void.txt", "3", "void"],
    ["debian-kernel.txt", "0", "other"],
    ["tar-stage-kernel.txt", "2", "other"],
  ])("%s, exit %s, has the shape %s", (fixture, status, shape) => {
    expect(call("tar_pin_shape", join(testdata, fixture), status)).toEqual({
      code: 0,
      stdout: `${shape}\n`,
      stderr: "",
    });
  });

  test.each([
    ["ubuntu-imports.txt", "1", "refused"],
    ["tar-stage-imports.txt", "0", "pass"],
    ["ubuntu-imports.txt", "2", "other"],
  ])("%s, exit %s, is the --imports answer %s", (fixture, status, answer) => {
    expect(call("tar_pin_imports", join(testdata, fixture), status)).toEqual({
      code: 0,
      stdout: `${answer}\n`,
      stderr: "",
    });
  });
});

describe("the report's verdict, one test for each row of its state table", () => {
  test("row 1: the pin is the newest, its SHA-256s are the index's, both controls hold: exit 0", () => {
    const got = verdict(current);
    expect({ code: got.code, stderr: got.stderr }).toEqual({ code: 0, stderr: "" });
    expect(failures(got)).toEqual([]);
    expect(got.stdout.split("\n").filter((line) => line.startsWith("tar pin: "))).toEqual([
      "tar pin: resolute-updates main holds tar 1.35+dfsg-4ubuntu0.4, the pin's version (a fact: only resolute-security moves the pin)",
      `tar pin: the pin, tar 1.35+dfsg-4ubuntu0.4, is the newest tar of resolute-security main (${securityIndex}), whose stanza gives the pin's two SHA-256s: ${orig} for tar_1.35+dfsg.orig.tar.xz and ${pinned.debian} for tar_1.35+dfsg-4ubuntu0.4.debian.tar.xz`,
      debianHolds,
      ubuntuHolds,
    ]);
  });

  test("row 2: a newer version prints its three ARG lines, which read back as a pin", () => {
    const got = verdict(behind);
    expect(got.code).toBe(1);
    expect(failures(got)).toEqual([newerPin(pinned, older)]);
    // The parts that hold are judged and printed too.
    expect(got.stdout.split("\n").filter((line) => line.startsWith("tar pin: "))).toEqual([
      "tar pin: resolute-updates main holds tar 1.35+dfsg-4ubuntu0.4, newer than the pin 1.35+dfsg-4ubuntu0.3 (a fact: only resolute-security moves the pin)",
      debianHolds,
      ubuntuHolds,
    ]);
    expect(parse(got.stdout)).toEqual(parsed(pinned));
  });

  test("row 3: the pocket does not hold the pinned version", () => {
    const got = verdict({
      ...current,
      pin: newer,
      newest: "newest-older.txt",
      updates: "newest-older.txt",
    });
    expect(got.code).toBe(1);
    expect(failures(got)).toEqual([
      "resolute-security main does not hold the pinned tar 1.35+dfsg-4ubuntu0.5: its newest tar is 1.35+dfsg-4ubuntu0.4, older than the pin; pin a version that pocket publishes",
    ]);
  });

  test("row 4: a SHA-256 of the pin differs from the index's, naming the file", () => {
    const other = "0".repeat(64);
    const got = verdict({ ...current, pin: { ...pinned, orig: other } });
    expect(got.code).toBe(1);
    expect(failures(got)).toEqual([
      `the pin's SHA-256s differ from the resolute-security main stanza of tar 1.35+dfsg-4ubuntu0.4: tar_1.35+dfsg.orig.tar.xz is ${other} in the pin and ${orig} in the index; read both before moving either`,
    ]);
  });

  test("row 5: Debian 13's stock tar passes on both paths: the custom tar can go for the Debian images", () => {
    const got = verdict({ ...current, runs: { ...expectedRuns, ...passingDebian } });
    expect(got.code).toBe(1);
    expect(failures(got)).toEqual([debianCanGo]);
  });

  test("row 6: Ubuntu 26.04's stock tar passes on both paths and --imports: the custom tar can go for the Ubuntu images", () => {
    const got = verdict({ ...current, runs: { ...expectedRuns, ...passingUbuntu } });
    expect(got.code).toBe(1);
    expect(failures(got)).toEqual([
      "Ubuntu 26.04's stock tar passes every case with openat2 answering (ubuntu-kernel) and under openat2-enosys (ubuntu-enosys), and --imports passes it: the custom tar can go for the Ubuntu images",
    ]);
  });

  test("row 7: a failed read of the index names the read: no resolute-security main line, no tar stanza, no SHA-256 line", () => {
    const failed = "the read of resolute-security main failed";
    const noLine = verdict({
      ...current,
      indextargets: "indextargets-no-security.txt",
      sources: undefined,
      newest: undefined,
    });
    expect(noLine.code).toBe(1);
    expect(failures(noLine)).toEqual([
      `${failed}: apt-get indextargets names no resolute-security main Sources file, or more than one (indextargets.txt)`,
    ]);
    const noStanza = verdict({
      ...current,
      sources: undefined,
      newest: undefined,
      written: { "sources-tar.txt": "" },
    });
    expect(noStanza.code).toBe(1);
    expect(failures(noStanza)).toEqual([
      `${failed}: its Sources index ${securityIndex} holds no Package: tar stanza (sources-tar.txt)`,
    ]);
    const noSha = verdict({ ...current, sources: "sources-tar-no-sha256.txt" });
    expect(noSha.code).toBe(1);
    expect(failures(noSha)).toEqual([
      `${failed}: the stanza of tar 1.35+dfsg-4ubuntu0.4 holds no SHA-256 line for tar_1.35+dfsg.orig.tar.xz and tar_1.35+dfsg-4ubuntu0.4.debian.tar.xz (sources-tar.txt)`,
    ]);
  });

  test("row 8: a newer version and a passing Debian tar print both messages", () => {
    const got = verdict({ ...behind, runs: { ...expectedRuns, ...passingDebian } });
    expect(got.code).toBe(1);
    expect(failures(got)).toEqual([newerPin(pinned, older), debianCanGo]);
    expect(parse(got.stdout)).toEqual(parsed(pinned));
  });

  test("row 9: a control run that exited 3 proves nothing, and the probe's answer is printed", () => {
    const got = verdict({
      ...current,
      runs: { ...expectedRuns, "debian-kernel": ["debian-kernel-void.txt", 3] },
    });
    expect(got.code).toBe(1);
    expect(failures(got)).toEqual([
      `Debian's control proves nothing: debian-kernel exited 3, which tar-check.sh does when its probe does not answer as the run's path needs: the probe answered openat2(AT_FDCWD, ".", O_RDONLY|O_DIRECTORY) = -1 errno 38 (Function not implemented)`,
    ]);
  });

  test("row 10: of two stanzas, the lines printed are those of the newest, which read back as a pin", () => {
    const got = verdict({ ...current, sources: "sources-tar-two.txt", newest: "newest-two.txt" });
    expect(got.code).toBe(1);
    expect(failures(got)).toEqual([newerPin(newer, pinned)]);
    expect(parse(got.stdout)).toEqual(parsed(newer));
  });

  test("row 11: another shape of Debian's control fails as a changed control", () => {
    const got = verdict({
      ...current,
      runs: { ...expectedRuns, "debian-kernel": passingDebian["debian-kernel"] },
    });
    expect(got.code).toBe(1);
    expect(failures(got)).toEqual([
      "Debian's control changed: debian-kernel passes every case, and debian-enosys passes every case but jail-rel and jail-abs, which escape, where each should pass every case but jail-rel and jail-abs, which escape; read debian-kernel.txt and debian-enosys.txt in the evidence directory",
    ]);
  });

  test("row 12: another shape of Ubuntu's control fails as a changed control", () => {
    // Ubuntu's tar with a fallback for ENOSYS, whose --imports is still refused: R2 passes, and
    // the control is no longer the one the report knows.
    const got = verdict({
      ...current,
      runs: { ...expectedRuns, "ubuntu-enosys": passingUbuntu["ubuntu-enosys"] },
    });
    expect(got.code).toBe(1);
    expect(failures(got)).toEqual([
      "Ubuntu's control changed: --imports refuses Ubuntu's tar, ubuntu-kernel passes every case, and ubuntu-enosys passes every case, where --imports should refuse it, ubuntu-kernel pass every case, and ubuntu-enosys pass create and create-gzip and fail every other case; read ubuntu-imports.txt, ubuntu-kernel.txt and ubuntu-enosys.txt in the evidence directory",
    ]);
  });
});

describe("tar_pin_error", () => {
  test("prints the message, then the annotation with the workflow command's escapes", () => {
    expect(call("tar_pin_error", "100% read\nARG TAR_VERSION=1.35-1")).toEqual({
      code: 0,
      stdout: `100% read\nARG TAR_VERSION=1.35-1\n${annotation}100%25 read%0AARG TAR_VERSION=1.35-1\n`,
      stderr: "",
    });
  });
});
