# tar-pin.sh

- `tar-pin.sh`

  run as a GitHub-hosted proof on a branch and each night on `main`, the GNU tar pin of `worker.Dockerfile` is the newest tar of Ubuntu 26.04's `resolute-security main`, read through apt from the archive's signed Sources index, whose stanza gives the pin's two SHA-256s, else the run prints the three `ARG` lines of the newer version to paste;
  and the stock tars of Debian 13 and Ubuntu 26.04 still fail the image's tar checks, with `openat2` answering and under `openat2-enosys`, each in the one shape that makes the custom tar needed, while a stock tar that passes them fails the run, saying that the custom tar can go for its family

```sh
bash scripts/e2e/tar-pin.sh     # → "tar pin e2e: PASS in <n>s (evidence: <dir>)", exit 0
gh workflow run e2e.yaml --repo cybermonklabs/legion --ref <branch> -f script=tar-pin     # the same, on a GitHub-hosted runner, at the branch's head
```

The report that keeps the worker image's GNU tar on Ubuntu's newest security fix, and says when the custom tar can go.
`packages/daemon/docker/worker.Dockerfile` builds the image's `/usr/bin/tar` from Ubuntu's tar source package at the version its three lines `ARG TAR_VERSION`, `ARG TAR_ORIG_SHA256` and `ARG TAR_DEBIAN_SHA256` pin, and a tar this repository builds takes no security update by itself.
So `e2e.yaml`'s nightly runs this proof on `main`, and a failed run is the report: `.github/e2e-scripts.json` lists it as a hosted proof, and not `dispatch_only`, so the nightly and the `e2e` label run it as well as a dispatch.
It runs on an amd64 (x86_64) Linux host with `docker`, the GitHub-hosted `ubuntu-24.04` runner among them, and needs no Go, no PostgreSQL, no secret and no image of the checkout's own commit.

Its three containers are copies `.github/ci-images.yaml` makes, named by digest, each with `--cpus` and `--memory` inline and `--rm`, and each mounts the checkout read-only:
alpine 3.24.4, the tar stage's base, compiles `packages/daemon/docker/tar/openat2-enosys.c` statically into the run's work directory, the one mount a container may write;
ubuntu 26.04 and debian trixie-slim mount that directory read-only, and run every check but `--imports` as uid 1000 through `setpriv`.

|check|what it holds|
|:---|:---|
|`prerequisites`|an amd64 host and `docker`; an evidence directory that holds no file the verdict reads; the pin, the three `ARG TAR_` lines of `worker.Dockerfile`, each once, read by `lib/tar-pin-verdict.sh`'s `tar_pin_parse`|
|`wrapper`|alpine 3.24.4 compiles `openat2-enosys` with `gcc -static`, the ENOSYS profile every check of the image's tar runs under|
|`ubuntu-apt`|ubuntu 26.04 turns `deb-src` on and runs `apt-get update -o Acquire::Retries=3`, which checks each `InRelease` against the image's archive keyring, then prints `apt-get indextargets --format '$(SUITE) $(COMPONENT) $(FILENAME)' 'Identifier: Sources'`|
|`index`|the `Package: tar` stanzas of the `resolute-security main` and `resolute-updates main` Sources files those lines name, printed with `/usr/lib/apt/apt-helper cat-file`, and, for each pocket, the answer of the container's `dpkg --compare-versions`: the newest version, and how it stands to the pin|
|`ubuntu-tar`|ubuntu 26.04 upgrades its stock tar from the archive and installs `binutils`, and prints both versions and `apt-cache policy tar`; then `tar-check.sh --imports /usr/bin/tar` (`ubuntu-imports`), and `tar-check.sh` with `openat2` answering (`ubuntu-kernel`) and under `openat2-enosys` (`ubuntu-enosys`)|
|`debian-tar`|debian trixie-slim upgrades its stock tar from trixie, trixie-updates and trixie-security, and prints `dpkg-query -W tar` and `apt-cache policy tar`; then `tar-check.sh` with `openat2` answering (`debian-kernel`) and under `openat2-enosys` (`debian-enosys`)|
|`verdict`|`lib/tar-pin-verdict.sh`'s `tar_pin_verdict`, on the files the steps above wrote to the evidence directory: the pin against the `resolute-security main` stanzas, and both controls|

A control's exit status fails no step: the verdict reads each run's `tar-check:` lines and status, and judges each by its whole shape, so that a broken harness, such as a lost compressor, a filter that did not apply or an apt failure, fails the run rather than passing it.
Debian's control holds when `debian-kernel` and `debian-enosys` pass every case but `jail-rel` and `jail-abs`, which escape.
Ubuntu's holds when `--imports` refuses Ubuntu's tar, which calls glibc's `openat2`, `ubuntu-kernel` passes every case, and `ubuntu-enosys` makes both archives and fails every other case.
The verdict judges every part, and a run prints each failure it finds:

|the run finds|it prints, and exits|
|:---|:---|
|the pin is the newest tar of `resolute-security main`, whose stanza gives the pin's two SHA-256s, and both controls hold|a `tar pin:` line for each part, and the version `resolute-updates main` holds as a fact, which moves no pin; exit 0|
|a newer tar in `resolute-security main`|the three `ARG` lines of the newest version, with the SHA-256s its stanza gives, to paste; exit 1|
|the pocket's newest tar is older than the pin|that the pocket does not hold the pinned version; exit 1|
|the pin's SHA-256 of a file differs from the stanza's|which file, with both values; exit 1|
|no `resolute-security main` line, no `Package: tar` stanza, or no SHA-256 line for a file|which read failed; exit 1|
|Debian's or Ubuntu's stock tar passes every case on both paths, and, for Ubuntu's, `--imports` too|that the custom tar can go for the Debian or the Ubuntu images; exit 1|
|a control run exited 3, since its probe did not answer as its path needs|that the control proves nothing, with the probe's answer; exit 1|
|any other shape of a control|that the control changed, with each run's lines, and which evidence files to read; exit 1|

Each failure is printed as its message, then as the annotation `::error title=tar pin::<message>`, so the job's failure names its cause in the run's summary among the nightly's other failures.
A step that fails before the verdict, such as an `apt-get update` that fails, prints its own message and annotation the same way.

The pin moves in one commit: paste the three lines a failed run prints over the three `ARG TAR_` lines of `worker.Dockerfile`, and a run of this proof at that branch then passes.
The same commit sets `ARG UBUNTU_SNAPSHOT` to that commit's UTC time, the Snapshot ID at which the tar stage's second address fetches the two files of the new version.
The tar stage's `sha256sum --check --strict` fails a commit that moves one of the three `ARG TAR_` lines without the other two.
`gh workflow run e2e.yaml --repo cybermonklabs/legion --ref main -f script=tar-pin` reads the pocket again at any time.

`lib/tar-pin-verdict.test.ts` holds the verdict to each of those rows, and holds `tar_pin_parse` to the real `worker.Dockerfile` and to the three lines a newer version prints, on fixtures of the script's reads under `lib/testdata/tar-pin/`, each with a header line that says how it was made;
it runs no container and no `dpkg`.
`TAR_PIN_EVIDENCE_DIR` (default a fresh directory under `TMPDIR`, or `/tmp`, kept and printed) keeps the transcript, the compile and apt logs, and every file the verdict reads, as the header of `lib/tar-pin-verdict.sh` names them.
