#!/usr/bin/env bash
# The tar pin report. packages/daemon/docker/worker.Dockerfile builds the worker image's
# /usr/bin/tar from Ubuntu's tar source package at the version its three ARG TAR_ lines pin
# (TAR_VERSION, TAR_ORIG_SHA256 and TAR_DEBIAN_SHA256). A tar this repository builds takes no
# security update by itself, and the custom tar is needed only while the stock tars fail, so this
# proof reports two things each night, which then need no person to remember them:
#
#   * whether the pin is the newest tar of Ubuntu 26.04's security pocket, resolute-security main,
#     read through apt from the archive's signed Sources index, and whether that index gives the
#     pin's two SHA-256s. For a newer version it prints the three ARG lines to paste and says to
#     set ARG UBUNTU_SNAPSHOT to that commit's UTC time, so that the bump is one commit. The tar of
#     resolute-updates main is printed as a fact, and moves no pin.
#   * whether the stock tars of Debian 13 and of Ubuntu 26.04 still fail the image's tar checks
#     (packages/daemon/docker/tar/tar-check.sh), with openat2 answering and under openat2-enosys,
#     each in the one shape that makes the custom tar needed. Debian's passes every case but the
#     two jail cases, in which it writes outside the extraction folder. Ubuntu's calls glibc's
#     openat2, so tar-check.sh --imports refuses it; it passes every case with openat2 answering,
#     and under openat2-enosys it makes the archives and fails every other case. A stock tar that
#     passes every case on both paths fails the run, saying that the custom tar can go for that
#     family. Any other answer, a broken harness among them, fails it as a changed control, so a
#     lost compressor or a filter that did not apply never reads as a pass.
#
# The verdict is lib/tar-pin-verdict.sh's, which lib/tar-pin-verdict.test.ts holds to the
# report's state table on fixtures of these reads (lib/testdata/tar-pin/). Each failure prints its
# message, and the annotation `::error title=tar pin::<message>`.
#
# Run it from a checkout on an amd64 (x86_64) Linux host with docker, as
#   bash scripts/e2e/tar-pin.sh
# or on a GitHub-hosted runner as
#   gh workflow run e2e.yaml --repo cybermonklabs/legion --ref <branch> -f script=tar-pin
# and e2e.yaml's nightly runs it on main. Its three containers are copies that
# .github/ci-images.yaml makes, named by digest: alpine 3.24.4 compiles
# packages/daemon/docker/tar/openat2-enosys.c statically into the run's work directory;
# ubuntu 26.04 turns deb-src on, runs apt-get update, which checks each InRelease against the
# image's archive keyring, reads the Sources stanzas of tar that apt-get indextargets names,
# upgrades the stock tar and installs binutils (readelf and nm, for --imports), and runs the
# checks; debian trixie-slim upgrades the stock tar from trixie, trixie-updates and
# trixie-security, and runs the checks. dpkg --compare-versions in the Ubuntu container decides
# the newest version of a pocket, and the verdict reads its answer. Each container mounts the
# checkout read-only; the alpine one mounts the work directory read-write for the wrapper it
# compiles, and the two others mount it read-only. Each run of tar-check.sh but --imports runs as
# uid 1000 through setpriv. The run reaches ghcr.io and the Alpine, Ubuntu and Debian archives,
# and needs no secret.
#
# TAR_PIN_EVIDENCE_DIR (default a fresh directory under TMPDIR, or /tmp, kept and printed) keeps
# the transcript, the compile and apt logs, and every file the verdict reads, as the header of
# lib/tar-pin-verdict.sh names them; the run refuses a directory that already holds one of those.
# Each step prints `== <name>`, what it read and `ok <name> (<s>s)`, and the run's last line is
# `tar pin e2e: PASS in <n>s` or `tar pin e2e: FAIL at <step> after <n>s`, with the evidence
# directory.
set -euo pipefail

root=$(cd "$(dirname "$0")/../.." && pwd)
evidence=${TAR_PIN_EVIDENCE_DIR:-$(mktemp -d "${TMPDIR:-/tmp}/legion-e2e-tar-pin-evidence.XXXXXXXX")}
mkdir -p "$evidence"
# shellcheck source-path=SCRIPTDIR source=lib/transcript.sh
. "$root/scripts/e2e/lib/transcript.sh"
transcript_to "$evidence/transcript.log"
# shellcheck source-path=SCRIPTDIR source=lib/run-verdict.sh
. "$root/scripts/e2e/lib/run-verdict.sh"
# shellcheck source-path=SCRIPTDIR source=lib/tar-pin-verdict.sh
. "$root/scripts/e2e/lib/tar-pin-verdict.sh"

# The three ci copies of .github/ci-images.yaml: alpine 3.24.4, the base of the tar stage, which
# compiles the wrapper; ubuntu 26.04; debian trixie-slim, the worker image's runtime-base.
alpine_image=ghcr.io/cybermonklabs/legion/ci@sha256:f59abe656b692d901e184be3445e084786602108599d2a51d229c0f5a48c71bf
ubuntu_image=ghcr.io/cybermonklabs/legion/ci@sha256:d66b366dac61b575bee2aef07e9c26e8070096fbe84a3d4d3eb0da069b5d76db
debian_image=ghcr.io/cybermonklabs/legion/ci@sha256:f6b08b09a05725f9431502d3b5714f5c4576e82c1a84fa1debe0c24a7e0c3ec4

dockerfile=$root/packages/daemon/docker/worker.Dockerfile
# tar-check.sh and the wrapper, as the Ubuntu and Debian containers see them.
tar_check=/repo/packages/daemon/docker/tar/tar-check.sh
wrapper=/work/openat2-enosys
work=$(mktemp -d "${TMPDIR:-/tmp}/legion-e2e-tar-pin.$$.XXXXXXXX")
# uid 1000 in the Ubuntu and Debian containers runs the wrapper from this directory.
chmod 0755 "$work"
ubuntu=legion-tar-pin-ubuntu-$$
debian=legion-tar-pin-debian-$$
check=setup
started=$SECONDS
check_started=$SECONDS

begin() { check=$1; check_started=$SECONDS; echo "== $check"; }
note() { echo "   $*"; }
pass() { echo "ok $check ($((SECONDS - check_started))s)"; }
fail() {
  tar_pin_error "$check: $*" >&2
  exit 1
}
# indent FILE prints FILE under the step's notes.
indent() { sed 's/^/   | /' "$1"; }

# cleanup removes the two long-lived containers and the work directory, and prints the run's last
# line through lib/run-verdict.sh: PASS only for a run that reached run_end, the script's last
# statement.
cleanup() {
  local status=$?
  docker rm -f -v "$ubuntu" "$debian" >/dev/null 2>&1 || true
  rm -rf "$work"
  run_verdict "$status" \
    "tar pin e2e: PASS in $((SECONDS - started))s (evidence: $evidence)" \
    "tar pin e2e: FAIL at $check after $((SECONDS - started))s (evidence: $evidence)"
}
trap cleanup EXIT

# dpkg_answer is the script that dpkg --compare-versions answers in the Ubuntu container with, run
# as `sh -c "$dpkg_answer" sh PIN VERSION...`: it prints `newest <the newest VERSION>`, then
# `against-pin newer`, `equal` or `older`, which is how that version stands to PIN. The verdict
# reads that answer (lib/tar-pin-verdict.sh's tar_pin_answer), and orders no version itself.
# shellcheck disable=SC2016 # expanded by the container's shell
dpkg_answer='pin=$1; shift; newest=$1; shift; for version in "$@"; do if dpkg --compare-versions "$version" gt "$newest"; then newest=$version; fi; done; echo "newest $newest"; if dpkg --compare-versions "$newest" gt "$pin"; then echo "against-pin newer"; elif dpkg --compare-versions "$newest" eq "$pin"; then echo "against-pin equal"; else echo "against-pin older"; fi'

in_ubuntu() { docker exec -e DEBIAN_FRONTEND=noninteractive "$ubuntu" "$@"; }
in_debian() { docker exec -e DEBIAN_FRONTEND=noninteractive "$debian" "$@"; }

# stanzas POCKET FILE ANSWER writes the Package: tar stanzas of POCKET's main Sources index, as
# apt-get indextargets names it, to FILE, and dpkg's answer for their versions to ANSWER. A pocket
# the read does not find leaves FILE or ANSWER unwritten: the verdict names the read that failed.
stanzas() {
  local pocket=$1 file=$2 answer=$3 index versions
  if ! index=$(tar_pin_index_file "$evidence/indextargets.txt" "$pocket" main); then
    note "apt-get indextargets names no $pocket main Sources file, or more than one"
    return 0
  fi
  note "$pocket main: $index"
  in_ubuntu /usr/lib/apt/apt-helper cat-file "$index" | awk 'BEGIN{RS="";ORS="\n\n"} /^Package: tar\n/' > "$file" ||
    fail "/usr/lib/apt/apt-helper cat-file $index failed"
  indent "$file"
  mapfile -t versions < <(tar_pin_versions "$file")
  if [ "${#versions[@]}" -eq 0 ]; then
    note "$pocket main holds no Package: tar stanza"
    return 0
  fi
  in_ubuntu sh -c "$dpkg_answer" sh "$pin_version" "${versions[@]}" > "$answer" ||
    fail "dpkg --compare-versions failed on $pocket's tar versions ${versions[*]}"
  note "dpkg --compare-versions of ${versions[*]} against the pin $pin_version:"
  indent "$answer"
}

# control RUN CONTAINER COMMAND... runs COMMAND in CONTAINER, with OPENAT2_ENOSYS naming the
# wrapper, keeps its output as RUN.txt and its exit status in statuses.txt, and prints both. A
# status other than 0 fails nothing here: it is evidence the verdict reads.
control() {
  local run=$1 container=$2 status=0
  shift 2
  docker exec -e OPENAT2_ENOSYS="$wrapper" "$container" "$@" > "$evidence/$run.txt" 2>&1 || status=$?
  indent "$evidence/$run.txt"
  echo "$run $status" >> "$evidence/statuses.txt"
  note "$run: exit $status"
}

begin prerequisites
[ "$(uname -m)" = x86_64 ] || fail "the report runs on amd64 (x86_64) only, since openat2-enosys filters the x86_64 system call table; this host is $(uname -m)"
command -v docker >/dev/null || fail "docker is not on PATH"
mapfile -t inputs < <(tar_pin_inputs)
for input in "${inputs[@]}"; do
  [ ! -e "$evidence/$input" ] ||
    fail "$evidence/$input is there from an earlier run, and the verdict would read it: name an evidence directory that holds none of ${inputs[*]}"
done
pin=$(tar_pin_parse "$dockerfile") || fail "the pin cannot be read: $pin"
read -r pin_version pin_orig pin_debian <<<"$pin"
note "the pin of packages/daemon/docker/worker.Dockerfile: tar $pin_version, orig SHA-256 $pin_orig, debian SHA-256 $pin_debian"
pass

begin wrapper
docker run --rm --cpus 1 --memory 1g -v "$root:/repo:ro" -v "$work:/work" "$alpine_image" \
  sh -c 'apk add --no-cache gcc musl-dev linux-headers && gcc --version | sed -n 1p && gcc -static -O2 -Wall -Wextra -Werror -o /work/openat2-enosys /repo/packages/daemon/docker/tar/openat2-enosys.c && chown "$1:$2" /work/openat2-enosys' \
  sh "$(id -u)" "$(id -g)" > "$evidence/wrapper.log" 2>&1 || {
  indent "$evidence/wrapper.log"
  fail "alpine 3.24.4 did not compile packages/daemon/docker/tar/openat2-enosys.c; its log is above"
}
indent "$evidence/wrapper.log"
pass

begin ubuntu-apt
docker run -d --rm --cpus 2 --memory 2g --name "$ubuntu" -v "$root:/repo:ro" -v "$work:/work:ro" "$ubuntu_image" sleep infinity >/dev/null ||
  fail "docker run of ubuntu 26.04 failed"
# shellcheck disable=SC2016 # expanded by the container's shell
note "$(in_ubuntu sh -c '. /etc/os-release && echo "$PRETTY_NAME"')"
in_ubuntu sed -i 's/^Types: deb$/Types: deb deb-src/' /etc/apt/sources.list.d/ubuntu.sources ||
  fail "the sed that turns deb-src on failed in ubuntu 26.04"
in_ubuntu cat /etc/apt/sources.list.d/ubuntu.sources > "$evidence/ubuntu.sources" ||
  fail "ubuntu 26.04 holds no /etc/apt/sources.list.d/ubuntu.sources"
indent "$evidence/ubuntu.sources"
in_ubuntu apt-get update --error-on=any -o Acquire::Retries=3 > "$evidence/ubuntu-apt.log" 2>&1 || {
  indent "$evidence/ubuntu-apt.log"
  fail "apt-get update failed in ubuntu 26.04; its log is above"
}
# shellcheck disable=SC2016 # apt's own format fields, not the shell's
in_ubuntu apt-get indextargets --format '$(SUITE) $(COMPONENT) $(FILENAME)' 'Identifier: Sources' > "$evidence/indextargets.txt" ||
  fail "apt-get indextargets failed in ubuntu 26.04"
indent "$evidence/indextargets.txt"
pass

begin index
stanzas resolute-security "$evidence/sources-tar.txt" "$evidence/newest.txt"
stanzas resolute-updates "$evidence/sources-tar-updates.txt" "$evidence/newest-updates.txt"
pass

begin ubuntu-tar
in_ubuntu apt-get install -y --no-install-recommends binutils >> "$evidence/ubuntu-apt.log" 2>&1 ||
  fail "apt-get install binutils failed in ubuntu 26.04; read ubuntu-apt.log"
in_ubuntu apt-get install -y --only-upgrade tar >> "$evidence/ubuntu-apt.log" 2>&1 ||
  fail "apt-get install --only-upgrade tar failed in ubuntu 26.04; read ubuntu-apt.log"
# shellcheck disable=SC2016 # dpkg-query's own format field, not the shell's
note "installed for tar-check.sh --imports: binutils $(in_ubuntu dpkg-query -W -f '${Version}' binutils)"
note "dpkg-query -W tar: $(in_ubuntu dpkg-query -W tar)"
in_ubuntu apt-cache policy tar > "$evidence/ubuntu-policy.txt" || fail "apt-cache policy tar failed in ubuntu 26.04"
indent "$evidence/ubuntu-policy.txt"
control ubuntu-imports "$ubuntu" sh "$tar_check" --imports /usr/bin/tar
control ubuntu-kernel "$ubuntu" setpriv --reuid=1000 --regid=1000 --clear-groups sh "$tar_check" /usr/bin/tar kernel ubuntu-kernel
control ubuntu-enosys "$ubuntu" setpriv --reuid=1000 --regid=1000 --clear-groups "$wrapper" run sh "$tar_check" /usr/bin/tar enosys ubuntu-enosys
pass

begin debian-tar
docker run -d --rm --cpus 2 --memory 2g --name "$debian" -v "$root:/repo:ro" -v "$work:/work:ro" "$debian_image" sleep infinity >/dev/null ||
  fail "docker run of debian trixie-slim failed"
# shellcheck disable=SC2016 # expanded by the container's shell
note "$(in_debian sh -c '. /etc/os-release && echo "$PRETTY_NAME"')"
{ in_debian apt-get update --error-on=any -o Acquire::Retries=3 && in_debian apt-get install -y --only-upgrade tar; } > "$evidence/debian-apt.log" 2>&1 || {
  indent "$evidence/debian-apt.log"
  fail "apt-get update or the upgrade of tar failed in debian trixie-slim; its log is above"
}
note "installed: nothing beyond the upgrade of tar, since tar-check.sh's runs need no program trixie-slim lacks"
note "dpkg-query -W tar: $(in_debian dpkg-query -W tar)"
in_debian apt-cache policy tar > "$evidence/debian-policy.txt" || fail "apt-cache policy tar failed in debian trixie-slim"
indent "$evidence/debian-policy.txt"
control debian-kernel "$debian" setpriv --reuid=1000 --regid=1000 --clear-groups sh "$tar_check" /usr/bin/tar kernel debian-kernel
control debian-enosys "$debian" setpriv --reuid=1000 --regid=1000 --clear-groups "$wrapper" run sh "$tar_check" /usr/bin/tar enosys debian-enosys
pass

begin verdict
tar_pin_verdict "$dockerfile" "$evidence" || exit 1
pass
run_end
