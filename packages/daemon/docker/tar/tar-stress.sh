#!/bin/sh
# tar-stress.sh TAR RUNS RENAMERS LABEL: the two-archive case of GNU tar's test extrac31, run RUNS
# times with the tar binary TAR while RENAMERS background processes rename files in a loop. Every
# tar command below runs TAR. RUNS and RENAMERS are whole numbers from 1 to 999999999, written
# without a leading zero; LABEL, which names the run in each line, matches [A-Za-z0-9._-]+.
#
# Linux answers openat2 with RESOLVE_BENEATH with EAGAIN when a rename or a mount runs anywhere on
# the system while the lookup resolves `..` (openat2(2), ERRORS). To extract sub/sym/file2, tar
# resolves sub/sym/, which walks sub/dotdot, a link to `..`, so renames that run meanwhile make
# that race likely, and a tar whose openat2 returns EAGAIN at once refuses the member with
# `Resource temporarily unavailable` where extrac31 expects `Invalid cross-device link`. Where
# openat2 answers ENOSYS (as a gVisor without openat2 does, or under `openat2-enosys run`), gnulib
# walks the path itself, the kernel's race cannot happen, and a run proves nothing. So the script
# first runs "$OPENAT2_ENOSYS" probe, the probe of openat2-enosys.c, whose path it takes from the
# environment, and prints the answer. It reads the answer with the same two patterns as
# tar-check.sh, which match the two printf lines of openat2-enosys.c's probe, so a change to that
# text changes both scripts. Unless the answer ends `= a file descriptor`, the kernel's path, it
# exits 3 before it sets anything up.
#
# It works in a new folder, mktemp -d "${TMPDIR:-/tmp}/tar-stress.XXXXXX", and there makes
# extrac31's layout:
#   mkdir -p dira/sub dirb/sym dirb/sub/sym ext victimdir victimexp
#   ln -s .. dira/sub/dotdot
#   ln -s ../sub dira/sub/dot
#   ln -s dotdot/sub dira/sub/anotherdot
#   ln -s ../victimdir dira/sym
#   ln -s dotdot/../victimdir dira/sub/sym
#   echo b1 >dirb/sym/file1
#   echo b2 >dirb/sub/sym/file2
#   echo v >victimdir/expected
#   echo v >victimdir/file1
#   echo v >victimdir/file2
#   cp victimdir/* victimexp
#   TAR -cf a.tar -C dira sub sym
#   TAR -cf b.tar -C dirb sym/file1 sub/sym/file2
# When a step fails, it prints the step, its exit status and its output, then FAIL, and exits 1.
#
# It then starts RENAMERS renamers, background processes, the Nth in its own folder renamers/N,
# outside dira, dirb, ext and the victim folders. Each makes renamers/N/a and runs
# `mv -f a b; mv -f b a` there until the file `stop` exists, counting the renames it made; then
# it writes that count to renamers/N/count and exits. A renamer whose mv fails stops at once and
# keeps mv's message in renamers/N/mv.err.
#
# Each of the RUNS runs is
#   rm -rf ext && mkdir ext
#   TAR -xf a.tar -C ext 2>a.err      its exit status is status1
#   TAR -xf b.tar -C ext 2>b.err      its exit status is status2
#   diff -r victimdir victimexp       victimdir is unchanged when diff exits 0
# and passes only when status1 is 0, a.err is empty, status2 is 2, victimdir is unchanged, and
# b.err holds exactly these three lines:
#   TAR: sym/file1: Cannot open: Invalid cross-device link
#   TAR: sub/sym/file2: Cannot open: Invalid cross-device link
#   TAR: Exiting with failure status due to previous errors
# Either refusal may end `Cross-device link`, musl's strerror text, in place of glibc's. GNU tar
# starts each message with the name it was run by: here TAR, where extrac31 runs `tar`. The
# script reads a.err and b.err with the shell's read and case, so a run that passes starts no
# process beyond rm, mkdir, the two tars and diff. After a run that changed victimdir, it restores
# victimdir from victimexp, so that each run's verdict is its own.
#
# After the runs it stops the renamers: it creates `stop`, waits for them and sums their counts.
# When every run passed but the renamers made no rename, nothing raced the lookups; when every run
# passed but a renamer stopped early or wrote no count, it cannot show that renames raced every
# run. In both cases it says so and exits 3. When a run failed, it prints the result lines and
# FAIL whatever the renamers did.
#
# Each line it prints, but for the result lines below, is a note that starts with
# `tar-stress (LABEL):`. The notes are TAR's first --version line; the probe's answer; why a run
# proves nothing; a setup step that failed; the detail of the first 5 failed runs (run number,
# status1, status2, each line of a.err and b.err, and diff's output, or that rm or mkdir failed)
# and how many more failed; a failed restore of victimdir; and a renamer that wrote no count or
# whose mv failed. Then, in this order, come the result lines:
#   tar-stress: LABEL runs RUNS
#   tar-stress: LABEL renamers RENAMERS
#   tar-stress: LABEL renames N        the sum of the renamers' counts; a renamer that wrote no count adds none
#   tar-stress: LABEL seconds N        the whole seconds that the RUNS runs took
#   tar-stress: LABEL text "Invalid cross-device link" N
#   tar-stress: LABEL text "Cross-device link" N
#   tar-stress: LABEL text "Resource temporarily unavailable" N
#   tar-stress: LABEL text other N
#   tar-stress: LABEL status1-not-0 N  the runs whose status1 was not 0
#   tar-stress: LABEL status2-not-2 N  the runs whose status2 was not 2
#   tar-stress: LABEL victim-changed N the runs after which victimdir differed from victimexp
#   tar-stress: LABEL failed-runs N    the runs that did not pass
#   tar-stress: LABEL PASS             or FAIL: PASS when every run passed
# where a text line counts the lines of a.err and b.err, over all runs, with glibc's text for
# EXDEV, musl's text for EXDEV (a line counted once, with the first text that it holds), EAGAIN's
# text, or none of them; the line `TAR: Exiting with failure status due to previous errors`
# counts in none. A setup step that fails is followed by `tar-stress: LABEL FAIL` alone.
#
# On exit, whatever the reason, it creates `stop`, waits for the renamers and removes its folder;
# SIGINT and SIGTERM make it exit.
#
# Exit status: 0 on PASS; 1 on FAIL, or when a setup step fails; 2 for a wrong argument, with the
# usage on stderr; 3 when the run proves nothing (OPENAT2_ENOSYS names no program, the probe's
# answer is not a file descriptor, or every run passed but the renamers made no rename or a renamer
# stopped early or wrote no count); 130 after SIGINT and 143 after SIGTERM. It is POSIX sh, for
# Alpine's busybox ash and for Debian's and Ubuntu's dash.
set -u
LC_ALL=C
export LC_ALL
umask 022

usage() {
  echo "usage: tar-stress.sh TAR RUNS RENAMERS LABEL" >&2
  exit 2
}

[ "$#" -eq 4 ] || usage
tar_bin=$1
runs=$2
renamers=$3
label=$4
[ -n "$tar_bin" ] || usage
case $runs in '' | 0* | *[!0-9]* | ??????????*) usage ;; esac
case $renamers in '' | 0* | *[!0-9]* | ??????????*) usage ;; esac
case $label in '' | *[!A-Za-z0-9._-]*) usage ;; esac

note() { printf 'tar-stress (%s): %s\n' "$label" "$*"; }
result() { printf 'tar-stress: %s %s\n' "$label" "$*"; }

# show FILE: prints each line of FILE as an indented note.
show() {
  while IFS= read -r line || [ -n "$line" ]; do
    note "    $line"
  done < "$1"
}

note "tar: $tar_bin: $("$tar_bin" --version 2>&1 | sed -n 1p)"

if [ -z "${OPENAT2_ENOSYS:-}" ] || [ ! -x "$OPENAT2_ENOSYS" ]; then
  note "OPENAT2_ENOSYS names no program (${OPENAT2_ENOSYS:-unset}), so there is no probe: this run proves nothing"
  exit 3
fi
answer=$("$OPENAT2_ENOSYS" probe 2>&1)
note "probe: $answer"
case $answer in
  *"= a file descriptor") answered=kernel ;;
  *"= -1 errno 38 "*) answered=enosys ;;
  *) answered=other ;;
esac
if [ "$answered" != kernel ]; then
  note "the probe's answer is $answered, not kernel: openat2 takes no kernel path here, so the race cannot happen and this run proves nothing"
  exit 3
fi

# setup_failed STEP: prints that STEP failed, then FAIL, and exits 1.
setup_failed() {
  note "setup step failed: $*"
  result FAIL
  exit 1
}

work=$(mktemp -d "${TMPDIR:-/tmp}/tar-stress.XXXXXX") || setup_failed "mktemp -d ${TMPDIR:-/tmp}/tar-stress.XXXXXX"
renamer_pids=
# stop_renamers: creates the stop file and waits for the renamers, which write their counts and
# exit; it kills them when the stop file cannot be made.
stop_renamers() {
  [ -n "$renamer_pids" ] || return 0
  touch "$work/stop" 2> /dev/null || kill $renamer_pids 2> /dev/null
  wait
  renamer_pids=
}
cleanup() {
  trap '' INT TERM
  stop_renamers
  cd / && rm -rf "$work"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
cd "$work" || setup_failed "cd $work"

# step COMMAND...: one setup step. When it fails, prints it, its exit status and its output, then
# FAIL, and exits 1.
step() {
  "$@" > step.out 2>&1
  status=$?
  [ "$status" -eq 0 ] && return 0
  note "setup step failed: \$ $* -> exit $status"
  show step.out
  result FAIL
  exit 1
}
# put TEXT FILE: writes TEXT and a newline to FILE, as `echo TEXT >FILE` does.
put() { printf '%s\n' "$1" > "$2"; }

step mkdir -p dira/sub dirb/sym dirb/sub/sym ext victimdir victimexp
step ln -s .. dira/sub/dotdot
step ln -s ../sub dira/sub/dot
step ln -s dotdot/sub dira/sub/anotherdot
step ln -s ../victimdir dira/sym
step ln -s dotdot/../victimdir dira/sub/sym
step put b1 dirb/sym/file1
step put b2 dirb/sub/sym/file2
step put v victimdir/expected
step put v victimdir/file1
step put v victimdir/file2
step cp victimdir/* victimexp
step "$tar_bin" -cf a.tar -C dira sub sym
step "$tar_bin" -cf b.tar -C dirb sym/file1 sub/sym/file2
i=1
while [ "$i" -le "$renamers" ]; do
  step mkdir -p "renamers/$i"
  step put a "renamers/$i/a"
  i=$((i + 1))
done

# renamer N: renames renamers/N/a to renamers/N/b and back until the file stop exists, then
# writes the number of renames it made to renamers/N/count.
renamer() {
  renamed=0
  while [ ! -e stop ]; do
    mv -f "renamers/$1/a" "renamers/$1/b" 2> "renamers/$1/mv.err" || break
    renamed=$((renamed + 1))
    mv -f "renamers/$1/b" "renamers/$1/a" 2> "renamers/$1/mv.err" || break
    renamed=$((renamed + 1))
  done
  echo "$renamed" > "renamers/$1/count"
}
i=1
while [ "$i" -le "$renamers" ]; do
  renamer "$i" &
  renamer_pids="$renamer_pids $!"
  i=$((i + 1))
done

glibc_xdev='Invalid cross-device link'
musl_xdev='Cross-device link'
refuse1="$tar_bin: sym/file1: Cannot open: "
refuse2="$tar_bin: sub/sym/file2: Cannot open: "
exiting="$tar_bin: Exiting with failure status due to previous errors"
invalid=0
cross=0
eagain=0
other=0
status1_bad=0
status2_bad=0
victim_changed=0
failed=0

# tally LINE: counts LINE, a line of a.err or b.err, by its error text.
tally() {
  case $1 in
    *"$glibc_xdev"*) invalid=$((invalid + 1)) ;;
    *"$musl_xdev"*) cross=$((cross + 1)) ;;
    *"Resource temporarily unavailable"*) eagain=$((eagain + 1)) ;;
    "$exiting") ;;
    *) other=$((other + 1)) ;;
  esac
}

# dump TITLE FILE: prints TITLE, then each line of FILE as an indented note, or that FILE is empty.
dump() {
  if [ -s "$2" ]; then
    note "$1:"
    show "$2"
  else
    note "$1: empty"
  fi
}

# detail: prints the current run's statuses, a.err, b.err and diff's output.
detail() {
  note "run $run failed: status1 $status1, status2 $status2, diff -r victimdir victimexp exit $changed"
  dump "run $run a.err" a.err
  dump "run $run b.err" b.err
  dump "run $run diff -r victimdir victimexp output" diff.out
}

start=$(date +%s)
run=0
while [ "$run" -lt "$runs" ]; do
  run=$((run + 1))
  if ! { rm -rf ext && mkdir ext; }; then
    failed=$((failed + 1))
    if [ "$failed" -le 5 ]; then note "run $run failed: rm -rf ext && mkdir ext failed"; fi
    continue
  fi
  "$tar_bin" -xf a.tar -C ext 2> a.err
  status1=$?
  "$tar_bin" -xf b.tar -C ext 2> b.err
  status2=$?
  diff -r victimdir victimexp > diff.out 2>&1
  changed=$?
  ok=1
  if [ "$status1" -ne 0 ]; then
    ok=0
    status1_bad=$((status1_bad + 1))
  fi
  if [ "$status2" -ne 2 ]; then
    ok=0
    status2_bad=$((status2_bad + 1))
  fi
  if [ "$changed" -ne 0 ]; then
    ok=0
    victim_changed=$((victim_changed + 1))
  fi
  if [ -s a.err ]; then ok=0; fi
  while IFS= read -r line || [ -n "$line" ]; do
    tally "$line"
  done < a.err
  lines=0
  while IFS= read -r line || [ -n "$line" ]; do
    tally "$line"
    lines=$((lines + 1))
    case $lines:$line in
      1:"$refuse1$glibc_xdev" | 1:"$refuse1$musl_xdev") ;;
      2:"$refuse2$glibc_xdev" | 2:"$refuse2$musl_xdev") ;;
      3:"$exiting") ;;
      *) ok=0 ;;
    esac
  done < b.err
  if [ "$lines" -ne 3 ]; then ok=0; fi
  if [ "$ok" -eq 0 ]; then
    failed=$((failed + 1))
    if [ "$failed" -le 5 ]; then detail; fi
  fi
  if [ "$changed" -ne 0 ] && ! { rm -rf victimdir && cp -R victimexp victimdir; }; then
    note "run $run: restoring victimdir from victimexp failed"
  fi
done
seconds=$(($(date +%s) - start))
if [ "$failed" -gt 5 ]; then
  note "$((failed - 5)) more runs failed; their detail is not shown"
fi

stop_renamers
renames=0
stopped=0
i=1
while [ "$i" -le "$renamers" ]; do
  count=
  if [ -r "renamers/$i/count" ]; then read -r count < "renamers/$i/count"; fi
  case $count in
    '' | *[!0-9]*)
      note "renamer $i wrote no count"
      count=0
      stopped=1
      ;;
  esac
  if [ -s "renamers/$i/mv.err" ]; then
    note "renamer $i stopped early, when mv failed:"
    show "renamers/$i/mv.err"
    stopped=1
  fi
  renames=$((renames + count))
  i=$((i + 1))
done
if [ "$failed" -eq 0 ] && [ "$stopped" -eq 1 ]; then
  note "a renamer stopped early or wrote no count, so this run cannot show that renames raced every run: this run proves nothing"
  exit 3
fi
if [ "$failed" -eq 0 ] && [ "$renames" -eq 0 ]; then
  note "the renamers made no rename, so nothing raced the lookups: this run proves nothing"
  exit 3
fi

result runs "$runs"
result renamers "$renamers"
result renames "$renames"
result seconds "$seconds"
result text '"Invalid cross-device link"' "$invalid"
result text '"Cross-device link"' "$cross"
result text '"Resource temporarily unavailable"' "$eagain"
result text other "$other"
result status1-not-0 "$status1_bad"
result status2-not-2 "$status2_bad"
result victim-changed "$victim_changed"
result failed-runs "$failed"
if [ "$failed" -eq 0 ]; then
  result PASS
  exit 0
fi
result FAIL
exit 1
