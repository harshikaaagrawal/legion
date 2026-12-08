# lib/rig.sh

The host-side helpers a stage proof sources for its rig: bounded waits, ports, the processes the run starts, and their teardown.
Stage 1 and the Claude Code backend proof source it, as do the docs site's broker and operator-walkthrough recorders and pi-legion's skill-scenario rig.
Eight of the fifteen call sites [`lib/loopback-dsn.py`](./loopback-dsn.md#libloopback-dsnpy) counts source it too, for [`lib/loopback-dsn.sh`](./loopback-dsn.md#libloopback-dsnsh)'s two helpers, which this file sources for them: six of the first seven, the eighth ([`lib/two-builds.sh`](./two-builds.md#libtwo-buildssh)) and the twelfth, pi-legion's skill-scenario rig.
`envoy-session-delivery.sh` is the sixth: it sources `lib/loopback-dsn.sh` and [`lib/port-file.sh`](./port-file.md#libport-filesh) on its own, and keeps an `await_port_file` and a `keep_port` of its own.
[`lib/live-daemon-proof.sh`](./live-daemon-proof.md#liblive-daemon-proofsh) is the ninth: it sources `lib/loopback-dsn.sh` on its own, and sources no rig.
`busy-relaunch-delivery.sh` is the tenth and `approved-version-news.sh` the eleventh: each has those helpers through `lib/live-daemon-proof.sh`, which it sources, and sources no rig.
`hook-prompt-two-builds.sh` is the thirteenth: it sources `lib/loopback-dsn.sh` on its own, and sources no rig.
`left-session-claims.sh` is the fourteenth: it has those helpers through `lib/live-daemon-proof.sh`, which it sources, and sources no rig.
`merger-queued-conflict.sh` is the fifteenth: it has those helpers through `lib/live-daemon-proof.sh`, which it sources, and sources no rig.

```sh
. "$root/scripts/e2e/lib/rig.sh"     # sourced, never run
```

The caller sets `root` (the checkout), `work` (the run's scratch directory), `evidence` (each service started by `start_process` logs to `$evidence/logs/<name>.log`) and `timeout_hook` (empty, or a function a timed-out wait runs before it fails), and defines `note` and `fail`, which exits.
A caller that sweeps, or checks that no process of its run remains, also exports `LEGION_E2E_RUN=$work` once its transcript runs, and names it in every start that clears its environment: the processes that carry that mark, or a daemon pane's `XDG_CONFIG_HOME` under `$work`, are the run's ([`marked_processes`](./process-tree.md#libprocess-treesh)), and no process that only works under `$work` or names it on its command line is.
Stage 1 calls `real_bin_path`, `keep_port`, `start_kept` and `held_only_by`.

Each item below names a function, then what it does.

- `until_true SECONDS WHAT CMD…`

  runs CMD every half second until it succeeds.
  After SECONDS of wall time, each poll's own run included, it runs `timeout_hook` and fails naming WHAT.
  A caller that sets `until_true_deadline`, a value of `$SECONDS`, bounds every wait by the time left until it instead of by SECONDS, and still polls once at that bound: a test row's shell sets it 20 s before the row's own bound ([`lib/row-waits.ts`](./row-waits.md#librow-waitsts)), since how soon the kernel delivers an exit or a zombie is a loaded host's; no proof sets it.
  It says what it waits for on entry and every 60 s.
  A poll that never returns would hold the wait, so callers bound their remote calls.
  A guard that writes `$evidence/pane-endpoint-violation.txt` makes the next wait abort, naming the violation

- `start_process NAME CMD…`

  starts CMD in the background, appending to NAME's log, and sets `NAME_pid`, the leader of a process group of its own (monitor mode), with its start recorded (`record_start`).
  A service that has already exited when its start is read, or is a zombie, is recorded `gone`, so `stop_pid` and `signal_group` send it nothing and say nothing, and `start_process` still succeeds, so a driver's `set -e` never ends the run there with no line saying why: `await_start` names the service's log.
  A `setsid` in front of CMD would fork, since the job already leads its group, and leave `NAME_pid` a `setsid` that exits at once; `lib/unread-proc.test.ts` holds both, and that the broker walkthrough rig (`docs/site/media/broker/rig.sh`) starts no service through one

- `start_held NAME PORT_VAR FD_ENV [--env K=V]… -- CMD…`

  starts CMD as the service NAME through [`lib/held-port.py`](./held-port.md#libheld-portpy) `exec`:
  a socket listening on a port the kernel chose, held from that choice until CMD serves on it, handed over as descriptor 3 with `FD_ENV=3`;
  `{port}` in an `--env` value or in CMD is its port.
  It waits, bounded, for the helper's port file and sets PORT_VAR before CMD runs; `NAME_pid` is CMD's own pid.
  A CMD that clears its environment (`env -i`) names `FD_ENV=3` itself

- `keep_port NAME PORT_VAR`

  starts the keeper NAME (`held-port.py keep`, its socket `$work/NAME.sock`), which holds one socket on a port the kernel chose for the whole run, and sets PORT_VAR once it hands out copies.
  The caller's cleanup stops it (`NAME_pid`).
  A configuration can name the port before its service starts, and a restart cannot lose it.
  Between two servers the port listens unanswered, so every poll of it carries a timeout

- `start_kept NAME KEEPER FD_ENV [--env K=V]… -- CMD…`

  starts CMD as `start_held` does, on a copy of the socket the keeper KEEPER holds (`exec --from`)

- `report_port LOG PATTERN`

  prints the port a process that bound port 0 itself reported:
  the digits right after the first match of the extended regex PATTERN in LOG (`'Listening for client connections on [^ ]*:'` for `nats-server -p -1`).
  It fails while no line matches, so it is also the poll that waits for one

- `port_answers PORT`

  succeeds when something accepts a connection on `127.0.0.1:PORT`, through bash's own `/dev/tcp`.
  It is how a proof refuses a port of its own that is already answering, before it starts anything.
  It asks a different question from `listening_holders` below, which reads who holds a socket that is already listening

- `listening_holders PORT`

  prints the pid of every process holding the one socket listening on `127.0.0.1:PORT`, where every service of a rig listens (`held-port.py`'s default host, `port_answers`' address):
  its inode from the `LISTEN` row of `/proc/net/tcp` whose local address is `127.0.0.1:PORT`, its holders from `/proc/*/fd`.
  A socket on the same port of another address is none of it:
  the kernel's bind of port 0 on `127.0.0.1` hands out a port that another process already listens on at another loopback address, as a Go test on a devbox did on `127.162.56.110`, and a count of every `LISTEN` row with that port read two sockets and failed.
  The table writes an address in the host's byte order, so `127.0.0.1` is `0100007F` on a little-endian host, where `7F000001` is `1.0.0.127`, an address a socket can hold too (`IP_FREEBIND`): each call reads the byte order with `od` and takes the one spelling, and exits 2 when `od` does not tell it.
  The shell's glob hands every `/proc/<pid>/fd` to `find` on stdin, never as its arguments, which past ARG_MAX (about 80,000 processes) could not start, and the empty answer read as no holder.
  An fd directory this user may not read, or whose process ended during the walk, is none of the answer; any other complaint of the walk's prints and fails with 2.
  It fails when no socket, or more than one, listens on `127.0.0.1:PORT`

- `held_only_by PORT PID…`

  succeeds when the holders of the socket listening on `127.0.0.1:PORT` are exactly the PIDs given; otherwise it prints each holder's pid and command line and fails.
  Stage 1 runs it after each daemon start with the daemon and its keeper

- `await_start NAME PID SECONDS WHAT CMD…`

  waits, bounded, for CMD to succeed while PID lives, and fails naming NAME's log the moment PID exits

- `stop_pid PID` (in [`lib/process-tree.sh`](./process-tree.md#libprocess-treesh), which this rig sources)

  TERM, then KILL after 10 s, each sent through `freeze_if` held to the start time recorded for PID when the run learned it (`record_start`; `start_process` records each service, and a script records each `$!` and pid file it reads), so a pid whose process ended and passed to another process since, another user's or another run's, gets no signal; best effort, so a failed cleanup never hides the check that failed.
  An empty PID does nothing, a PID with no recorded start is named and left alone, and a PID that cannot name one process of the run (0 however spelled, so any value with a leading zero, 1, a negative or non-numeric value, the calling shell or its process group's leader) is refused with a printed line ([`signalable`](./process-tree.md#libprocess-treesh)), since `kill 0` signals the caller's whole process group

- `real_bin_path DEST NAME…`

  symlinks `DEST/NAME` to the real `NAME` binary `mise which NAME` resolves in the caller's own environment, for every `NAME`, and prints `DEST`:
  a devbox's own `jj` resolves through a shim chain that a pane's relocated `HOME` (`make_omp_home`) breaks, since mise has no pin for a directory whose global config a relocated `HOME` hides
  — `jj`'s own shim hands the call straight back to itself, exit 127.
  tmux also breaks for the daemon itself, which runs it with the pane environment's allow-list alone:
  under the daemon's tmux environment, which moves the XDG directories under the state directory (a relocated `HOME` has the same effect), a shimmed tmux run from a directory under the operator's real `HOME` finds that `HOME`'s mise config as a parent directory's config with no trust record, and exits 1, which the daemon's boot reads as a failed scrub of its private server's environment, not as no server, so boot refuses.
  Where mise pins no `NAME`, as on a host whose mise pins none of these tools, such as a Legion issue pod, `DEST/NAME` links to the first `NAME` on `PATH` that is the program itself ([`first_native`](./process-tree.md#libprocess-treesh)), past the wrapper scripts such a host puts first (a pod's `/opt/legion/bin/gh` and `jj`), since the daemon's boot refuses a first `gh` that is a script;
  it refuses, naming both reasons, where no `NAME` on `PATH` is the program itself either.
  mise pins no `NAME` where `mise which NAME` fails saying `NAME is not a mise bin` and `mise ls --current --missing` names no pin mise has not installed, since mise says the same words for a pin it has not installed.
  Every other failure of `mise which NAME`, as under a config mise does not trust or cannot read, and a pin not installed each stop the run, naming `NAME` and mise's own words, with no link made, so a host whose mise pins `NAME` never takes another `NAME`; mise's stderr never reaches a link, whose target is what mise prints on stdout.
  Stage 1 prepends `real_bin_path "$work/realbin" tmux` to its daemon's PATH when its first tmux is a script or mise itself, and keeps a real tmux binary, such as CI's apt tmux, otherwise.
  The Claude Code backend proof prepends the directory returned by `real_bin_path "$work/realbin" gh jj tmux bun` to its daemon's PATH.

`lib/run-processes.test.ts` (`bun test scripts/e2e/lib`) runs `marked_processes` over a `/proc` root of its own processes, under an `ERR` trap that prints, with a `readlink` on `PATH` that records every call and answers nothing and a `grep` that counts its calls:
it names a process that carries the run's mark and a pane-shaped one whose `XDG_CONFIG_HOME` is under the run's state, leaves a process working in the run's directory, a `tail -f` of its transcript and an unrelated one alone, runs a handful of greps and no `readlink`, and trips no trap.
It names a marked process double-forked to pid 1, which no tree the run started holds, once the process's exec of `sleep` is done (`untilExecDone`): inside the exec its `/proc/<pid>/environ` reads empty while its exe link, and then its command line, already name `sleep`, so a walk then names nothing, and the sweep row waits on its escaped process the same way.
Every row of the file has the directory's row bound (`rowWaits(libRowBoundMs)`, [`lib/row-waits.ts`](./row-waits.md#librow-waitsts)), whatever the runner's command line, and its waits on the kernel, `untilExecDone` among them, run until 20 s before it, then fail naming what they waited for; no shorter span decides a wait, since a loaded devbox held an escaped process inside its exec for more than the 3 s a fixed wait gave it.
`listening_holders` names only this test process, the holder of the socket on `127.0.0.1:PORT`, while another process listens on `127.0.0.2` with the same port, and while one listens on `1.0.0.127` with it, where `IP_FREEBIND` lets a socket bind there (a host that refuses it skips that row by name).
Each of those two rows has the other process take a port the kernel chooses first and listens on `127.0.0.1` at that port after, so the collision it is about cannot stop its setup.
A port the kernel gives the other address can already be listening on `127.0.0.1`, which no order removes, since the box's processes share one network namespace: the row then takes a fresh port until its waits end, and past that fails naming each port `127.0.0.1` refused (`no port free on both … by the end of the row's waits`), with `listening_holders` not run.
Under a 512 KiB stack (ARG_MAX 128 KiB) and an environment measured to fill it ([`lib/arg-max-force.sh`](./arg-max-force.md#libarg-max-forcesh)), where `find /proc/[0-9]*/cwd` fails with E2BIG, it still names the run's process, and `listening_holders` still names the test process holding a listening socket; the forms they replaced name none.
Where the kernel does not hold an exec to ARG_MAX, as gVisor does not, those two rows are skipped by that name (`argMaxForceHolds`, [`lib/arg-max-force.sh`](./arg-max-force.md#libarg-max-forcesh)).
A `find` or a `grep` that a signal ends after part of its output makes `listening_holders` and `marked_processes` exit 2, also in an `EXIT` trap after `exit 0`, a run that has not marked itself has no processes to read, and an empty run directory names none (`marked_processes`, `procs_naming` and `names_dir` exit 2).
A marked process whose name holds a newline and a `) ` is still named and ended.
`stop_marked_processes` ends the marked processes, an escaped one too, and leaves a shell and a `tail -f` under the run's directory running, not stopped;
it signals no pid whose start time is not the one its walk read, which the row reads from a record of every signal the sweep sends (`kill` shadowed), and a sweep given the pid's own start fills that record;
and it ends a child a marked process started under `env -i`, which carries no mark.
It still ends them from an `EXIT` trap that runs after a command exited 1, over a proc root that also holds an environment `grep` cannot read, as a walk of a machine with another user's processes does.
Every process a row signals, and every harness shell, runs in a process group of its own ([`lib/own-group.ts`](./own-group.md#libown-groupts)).
