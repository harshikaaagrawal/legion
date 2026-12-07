# Getting the tool your work needs

Read it before you run a build or tests in your pod or reach for a tool the image may not carry, and when a test fails in your pod.

## What runs in your pod, and what runs on the pull request

- The issue's roles share one pod memory limit.
  In a gVisor pod, where the deployment runs the launcher's memory guard (it is on by default), the guard SIGKILLs near that limit the largest process that is not Legion's or an agent's, usually your command, and tells your role why; where it would otherwise stop nothing, it stops a role's agent that grew by its floor (a tenth of the limit by default) or more, which ends that role's turn and starts its session again with its task; a faster fill ends every role's turn.
  In a microVM pod the pod's own kernel stops such a command instead (an agent too, where the pod requests less than its limit), and your role is told the same way.

- In the pod: compile what you touched, run the tests you added or changed by name (`go test -run '<TestName>' ./internal/<package>/`, `bun test <files>`), build the program a check drives, and vet only the packages you touched (`go vet ./internal/<package>/`).
  For the race detector prefix `CGO_ENABLED=1`; the image sets it to 0.

- In the pod, one compile, test run or build runs at a time across your role and its subagents, and a role that runs subagents at the same time gives a compile, test run or build to at most one of them at a time: the agents of an issue share one pod's memory, and a few compiles at once fill it.

- No command starts many processes at once, such as a loop that ends each step with `&`: the agents of an issue share one pod's memory, and many processes at once fill it.

- A whole module's test run (`go test ./...`), vet (`go vet ./...`) and build (`go build ./...`), a whole Postgres-backed package, a browser suite run whole, and `make -j` or `lake build` go to CI on the pull request.
  Every other heavy run goes where your deployment's instructions say.

## The disk your pod works on

- One volume at `/legion` holds the clone, every workspace, `$TMPDIR` and the caches, shared by the issue's roles.
  Your home and `/tmp` are on the node's small disk, whose limit evicts the pod.
  Read free space with `df -h /legion`.

- A cache trimmer sweeps at 85 per cent used toward 70 (the defaults), oldest first.
  It deletes only `$TMPDIR/go-build<digits>` directories, `-a` and `-d` entries of `/legion/go/build`, directories directly under `/legion/scratch/cache` but `ms-playwright` and `legion-claude-code`, and directories directly under `/legion/scratch/bun/install/cache`.
  It skips anything open or changed in the last fifteen minutes, and deletes nothing a role put anywhere else.

- `$TMPDIR` is yours to clean while the pod lives: it fills the volume for every role.
  A pod's release or replacement deletes all of `$TMPDIR`, unless the deployment keeps the volume, so keep nothing there that must outlive the pod.

- Chain a command that enters a scratch directory with `&&`: after a failed `cd`, `;` runs the command where the shell last stood, often the shared workspace.

## The database your tests use

- Never give a test, a migration or anything that creates or drops a database the URL in `OMP_SESSION_SQL_DSN_FILE`: it is the live sessions database every pod shares.

- Give a test's database URL the value of `$LEGION_TEST_PG_DSN`, your pod's own server.
  Give a test that migrates the database its URL names a database of your own: make one with `createdb -h 127.0.0.1 -p 5433 -U legion_test "e2e_$(date +%s)"`.

- Empty a database by dropping your own schemas and objects, never `public`, which takes `vector` with it.

- Connection refused: the launcher runs `legion-testpg ensure` every 15 seconds, so wait and retry, and never start a second server.
  Still refused: report the error, the port and `tail -n 200 "$LEGION_TEST_PG_LOG"` as a fault of the pod.
  A connect with no `connection received` log line never reached the server: open fewer connections at once.

- `LEGION_TEST_PG_DSN` unset, with `legion-testpg` on `PATH`: `export LEGION_TESTPG_DIR=$XDG_DATA_HOME/testpg LEGION_TEST_PG_DSN='postgres://legion_test@127.0.0.1:5433/legion_test?sslmode=disable'`, then `legion-testpg ensure`.

## What the image carries

- `command -v psql redis-cli sqlite3 nc dig unzip xz bzip2 pigz zstd yq legion-testpg` shows which your digest has.
  `yq` is mikefarah's v4, not Debian's Python `yq`.

- `command -v gcloud bq az mise tmux busybox` shows the cloud CLIs and rig tools.
  `gsutil` is not on `PATH`; `az` is a wrapper that defaults `REQUESTS_CA_BUNDLE` to Debian's roots;
  run `busybox <applet>`, and download nothing with `busybox wget`, which checks no certificate.

## A tool the image lacks

1. Run it pinned through a runner the image carries: `uvx --from <package>@<version> <command>`, `bunx --package <name>@<version> <binary>`, `go run <module>@<version>`, or for a library `uv run --with <package>==<version> --no-project <program>`.

2. Take the package's name from the project's own documentation, never from a registry search: `bunx biome@0.3.3` runs a different package than `bunx --package @biomejs/biome@2.6.3 biome`.

3. Never vendor a binary, write a substitute or put an extraction on your own `PATH`.
   A tool no runner reaches is an image change: tell the architect the tool, why you need it and the runner forms you ruled out.

## The tests your pod cannot run

Cite CI's run at the head for these and name each package the pod could not run.
A failure not listed is yours to explain.

- Read what your work wrote, never a Kubernetes Job's phase:
  `Succeeded` means the container exited 0, and `Running` can mean zero pods under a full quota (`kubectl get pods -l batch.kubernetes.io/job-name=<job>`).
  A Job's harness detects the failure in the text its tool prints and exits non-zero itself, rather than passing a wrapper's exit code on, and writes a verdict that matters to durable storage as it is produced, not at the end:
  a node can vanish soon after its pod ends.

- gVisor lacks `SO_PEERPIDFD` and some terminal ioctls, so a test that uses them fails in a gVisor pod.

- Before you walk a path with `openat`, trust a tool's binary, set a stack limit, or report a duration measured in the pod: read `skill://legion-worker/references/gvisor.md`.

- No Docker: testcontainers panic.
  Start a server a test needs on ports no other role of the issue holds.
