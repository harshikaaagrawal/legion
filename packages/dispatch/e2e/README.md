# The Dispatch browser suite

In this file, "this package" is `packages/dispatch`, a path is from `packages/dispatch` where that directory holds it and from the repository root otherwise, and each command runs where its own text says.

## End-to-end tests

`bun run e2e` builds `@legion/contracts` and the SPA and drives Playwright
against the real Go Dispatch
server and Postgres. Playwright starts the harness itself: `e2e/global-setup.ts`,
its `globalSetup`, starts one stack per worker (`e2e/harness-pool.ts`:
the fakes, then `e2e/run-server.sh`, then the
plain-HTTP proxy) unless `PLAYWRIGHT_BASE_URL` selects a deployed server, and
`e2e/global-teardown.ts` stops them. It keeps the stacks' logs unless the run
showed that it passed. A run of one stack writes none, since that stack's
servers write to the run's own stderr.

Playwright runs under Node, which reads `@legion/contracts` from that package's
built `dist/`, and a fresh checkout has no `dist/`: `bun install` makes none.
The hook does not build it and cannot. Playwright loads
`e2e/playwright.config.ts` before it runs any hook, and that config imports the
package, so a run that has not built it is already dead when the hook is
reached. Whoever starts Playwright builds it instead: `bun run e2e` and the
package's other e2e scripts run `build:contracts` first, every CI job that runs
the suite carries a `Build contracts for dispatch e2e` step
(`.github/workflows/dispatch-browser.yaml`), and a Playwright command you type
yourself needs `bun run build:contracts` once.
The hook refuses the run before it starts a
harness or a Postgres when Playwright has not downloaded a browser the run
needs, naming `bun run e2e:install` and how large that download is.
`e2e/run-server.sh` builds the server
with the caller's `go` into `packages/envoy/dispatch-e2e` and execs it, so a
SIGTERM to the pid it hands its caller stops the server. It pins every server
setting: cookie identity, the production mode, with `alice` and `bob` signed in through the
server's dev sign-in route (`DISPATCH_DEV_SIGNIN=1`, fenced to a loopback
origin, listener and database, with a signing key the server generates for its
process, or one key per run in two-process mode, below),
`DISPATCH_NATS_DISABLED=1`, the fake GitHub origin, a throwaway App
key, a loopback listen host and the suite's dashboard origin. Address the
harness as `127.0.0.1:<port>`, never `localhost`: under that flag the router
refuses any other `Host`. The server process has no caller Home or XDG
directory and receives no inherited `DISPATCH_*`, `ENVOY_*` or `NATS_*`
variable, so neither a shell setting nor `~/.config/legion/envoy.json` /
`~/.local/share/dispatch` can redirect it. There are two ways in from outside.
One is the broker switch below: a URL in `DISPATCH_E2E_AGENT_SECRETS_URL`, with the token
of a ServiceAccount that broker lists in
`DISPATCH_E2E_AGENT_SECRETS_ACCOUNT_TOKEN_FILE`, points the server's credential
requests at a broker the caller runs, as the secrets broker's docs rig
(`docs/site/media/broker/rig.sh`) does with the token its local issuer
(`packages/envoy/cmd/dev-oidc-issuer`) keeps. The other is
`DISPATCH_E2E_NATS_URLS`: a NATS address there reaches the server as its
`NATS_URLS` in place of `DISPATCH_NATS_DISABLED=1`, which turns the events
publisher on for a driver that proves what a delivery writes. It is the rig's
own variable because a shell's `NATS_URLS` is the Envoy listener's, and a server
that took it would publish test notifications where real sessions receive them.

`DATABASE_URL` is a one-stack run's input unless it names a Postgres of its own
(stacks, below), and must name an isolated
loopback database: `e2e/seed.ts` empties it before every row and never selects a shared
default, and the dev sign-in flag refuses a non-loopback host. psql runs without
`PGHOSTADDR` (`e2e/psql.ts`), which would otherwise send it somewhere the server
never checked. The harness ports `DISPATCH_E2E_PORT`, `FAKE_ENVOY_PORT`,
`FAKE_GITHUB_PORT`, `FAKE_MODEL_PORT`, `PLAIN_HTTP_PORT` and `FAKE_BROKER_PORT` are its other
inputs, resolved for the whole suite by `e2e/harness-ports.ts`. Unset, each
server serves on a port the OS chooses and holds until it serves: the Dispatch
server on a socket `scripts/e2e/lib/held-port.py` hands it, each Bun listener by
binding port 0. Each reports its port on its listening line, and
`e2e/global-setup.ts` writes them into the `DISPATCH_E2E_STACKS` manifest every
worker inherits, which is the only variable that hook writes, so
no run shares a port with another and
none empties the database behind a server it did not start. Set, a port is
used as given, and an occupied one fails with `address already in use`.
`DISPATCH_E2E_REUSE_SERVERS=1` says the ports name a harness you started
yourself, and the hook then starts nothing. `e2e/harness-ports.ts` states that
rule in full — the accepted values and what a bad or duplicated port does. The
harness starts `e2e/fake-envoy.ts` and that listener is the only Envoy the
server ever talks to; tests seed its
live sessions with `setLiveSessions` from `e2e/agents.ts`, stop one of them with
`setSessionStopped` (the listener still knows it, so a send to it is stored and
Dispatch records the attempt `queued`), and say what a send answers it was with
`setSessionSendState`. It starts
`e2e/fake-broker.ts` as the secrets broker, so the
credential-request feature is on, and tests seed its pending requests with
`setPendingCredentialRequests` from `e2e/fake-broker-helpers.ts`; an empty
`DISPATCH_E2E_AGENT_SECRETS_URL` runs the suite with no broker instead, as a
deployment that configures none (`e2e/run-server.sh` and `e2e/harness-broker.ts` have the
switch).
It starts `e2e/fake-model.ts`, the stand-in model, which the server's model groups call through `DISPATCH_TEST_MODEL_URL`, and tests script its answers and read the requests it got with `setModelRules` and `modelRequests` from `e2e/fake-model-helpers.ts`.
The server sets one group, Rewrite and Define's (deployment `stand-in-rewrite-define`), so a person's Rewrite and Define answer.
It also starts `e2e/plain-http-proxy.ts` for the plain-HTTP project.

`DISPATCH_E2E_EMBEDDER=fake` starts one listener more, `e2e/fake-embedder.ts`, and points the
server's meaning search at it: the server calls it as it calls Bedrock, and it counts the calls
it was asked for, so a row reads back how many embeddings a stretch of typing cost. The rows of
`e2e/search-tiers.e2e.ts` need it and are skipped without it, since a suite whose assertions
count search hits counts the keyword answers Dispatch gives a deployment with no embedder:

```bash
cd packages/dispatch
DISPATCH_E2E_EMBEDDER=fake bun run e2e -- --project=chromium --project=iphone search-tiers
```

The package script `bun run e2e:embedder` builds `@legion/contracts` and the SPA, and then runs `bun run e2e:embedder:run`.
`e2e:embedder:run` sets `DISPATCH_E2E_EMBEDDER=fake` and runs the `search-tiers` rows in the `chromium` project.

The reset before each row (`resetDatabase`, `e2e/seed.ts`) accounts for every table of the
schema in one of four groups: the tables its list names and every table whose foreign key
reaches one of those, directly or through another such table; the store's tables it deletes a
scenario's rows from; the rows it writes back; and the tables it keeps, each with its reason
beside its name (`kept`). A migration that adds a table puts it in one of them: the row of
`e2e/reset.e2e.ts` reads the schema the server migrated and fails naming each table in none, an
empty table included.

Run the local harness with its isolated database available:

```bash
cd packages/dispatch
DATABASE_URL='postgres://127.0.0.1:55432/dispatch_<issue>?user=postgres&password=dispatch&sslmode=disable' \
  bun run e2e
```

One spec is `bun run e2e -- e2e/claim.e2e.ts --project=chromium`, which builds the contracts and
the SPA first, or the Playwright command itself, as in
`bunx playwright test --config e2e/playwright.config.ts --project=chromium e2e/broadcast.e2e.ts`,
which builds nothing. Playwright stops the harness
when the run ends, a Ctrl-C included, and exits with its own status.

For a spec you add or change, the applicable [browser CI checks](../../../.github/ci-notes/ci.md#the-browser-suites-two-outputs-one-per-lane)
must pass at the head to prove the change.

A SIGTERM stops the stacks this suite starts and no more. A run that holds a stubbed row also
starts Playwright's own `webServer` (`e2e/stub/static-server.ts`), which Playwright stops on a
SIGINT and leaves running on a SIGTERM: measured on playwright 1.64.1, a signalled mixed run
exited 143 with every stack of this suite gone and that static server still serving its fixed
port, so the
next run holding a stubbed row was refused with
`http://127.0.0.1:4319/index.html is already used`. It is Playwright's own leak, not this
suite's - a run of the stubbed layer alone, which installs no signal handler here, leaks the
same server - so `kill` that process, or use a Ctrl-C, which stops everything.

Playwright's UI mode starts the stacks itself. The UI server runs `globalSetup`
when a client connects rather than when it begins listening, so a session
opened on the listening URL starts its own stacks, runs rows against them, and
stops them when the session ends: measured on playwright 1.64.1,
a second Run all in
the one session left no second set of stacks, and closing it left nothing
behind. Every project is in play in such a session, whatever `--project` the
command line held, so it needs all three engines downloaded
(`bun run e2e:install`); with only Chromium, it stops at its `global-setup.ts`
node while the same command line without `--ui` runs green.

To point a session at a stack that is already up instead, start one, apply the
variables it prints, and start the UI in that environment. The file holds the
stack's `DATABASE_URL` with any password it carries, so it is made for you
alone: the subshell creates it under `umask 077` and then runs the harness in
its place, so `$!` is the harness, and a file an earlier run left is removed
first, since an existing file keeps its mode:

```bash
cd packages/dispatch
rm -f exports.sh
(umask 077 && exec bun e2e/harness-up.ts > exports.sh) &
# wait for its last line, `export DISPATCH_E2E_REUSE_SERVERS=1`, then
. ./exports.sh
bunx playwright test --config e2e/playwright.config.ts --ui
```

`kill` that harness when the session ends. `e2e/visual-run.sh` is the same
recipe written as a script, for the container it runs Playwright in. A session
of the stubbed layer alone needs no stack at all, since it addresses none:
`--project=stub --ui` opens as it is.

`bun run e2e:ask-card` builds the contracts and the web app, then runs the Rewrite, Define,
menu and Quote reply specs in Chromium and the iPhone project against the real stack.

The ask card's 25 pictures (check e9277b51) are one row of
`e2e/ask-card-pictures.e2e.ts`, which runs only where the command names its
project: `bun run e2e -- --project=ask-card-pictures`. It seeds the demo's
fixture text (`e2e/ask-card-fixtures.ts`) through the stack's server, with the
stand-in model, and writes each picture under the row's output directory. With
`DISPATCH_E2E_ASK_CARD_DEMO` naming a directory of the demo's pictures it lays
each beside the demo's with its share of changed pixels
(`bunx pixelmatch@5.3.0`), and
`bun e2e/tools/ask-card-pictures-diff.ts <built> <demo> <out>` does the same for
pictures taken elsewhere. The pictures are drawn in Inter, as the demo's were,
and the app asks for the family `Inter`. On a machine that lacks it, point
Chromium's fontconfig (`FONTCONFIG_FILE`) at a file that adds Inter 4.1's
`InterVariable.ttf` (from `Inter-4.1.zip`, the release
`web/src/fonts/inter/subset.sh` pins) and maps the family `Inter` onto
`Inter Variable`, the name that file gives itself; without that mapping
Chromium draws every screen in a fallback, and each picture differs from the
demo's in every line of text.

Playwright's own `--workers <n>` runs the suite in parallel, and the config's
default is 1. `e2e/global-setup.ts` starts one stack
per worker before the first row. A stack is a whole harness of its own — a
Dispatch server, the three fakes, the plain-HTTP proxy, a file-store bucket and
ports the OS chose — and a Postgres of its own, because `e2e/seed.ts` empties
its stack's database before every row. A worker finds its stack by
`TEST_PARALLEL_INDEX`, which Playwright gives it and a restarted worker keeps;
`e2e/harness-ports.ts` resolves it against the `DISPATCH_E2E_STACKS` manifest
the hook wrote, for the ports and for psql's database alike.

A stack's Postgres comes from one of two variables, and a run of more than one
stack that sets neither is refused. On a machine with Docker and no Postgres
binaries, `DISPATCH_E2E_PG_IMAGE` is a `docker run` of the image digest you
name; CI's visual, multiprocess and embedder jobs and the two-build job's
browser half use it too, since they run on the runner. On a machine with a
Postgres installation and no Docker, such as an issue pod or CI's shard and
alone jobs, which run in a container carrying PostgreSQL 18 with `vector`,
`DISPATCH_E2E_PG_BIN` is a directory holding `initdb` and `pg_ctl`.
Each stack's data lives in its own `worker-<i>` directory under the run's own
temporary directory and goes with the run. Either way the server runs with
crash safety off (`fsync`, `full_page_writes`, `synchronous_commit`), so no
commit waits for the disk: a database you name in `DATABASE_URL` keeps its
own settings, and where its commits wait for a disk that stalls, a write a
closed page left in flight can hold a table past the reset's 5 s.

```bash
cd packages/dispatch
DISPATCH_E2E_PG_BIN=/usr/lib/postgresql/18/bin \
  bun run e2e -- --workers 4
```

`DISPATCH_E2E_PG_STALL_DIR`, an absolute directory that is empty or does not
exist yet, makes either provider build `e2e/fsync-stall.c` into it with `cc`
and start the server with that library preloaded: while `stalled` exists in the
directory, every `fsync` and `fdatasync` of the server waits, as on a disk that
has stopped answering. The harness makes the directory readable by every user
and mounts all of it into a container, so it refuses one that holds anything
but an earlier build's files, and one whose path holds any whitespace or a
colon: the loader's `LD_PRELOAD` splits on a space and a colon.
`e2e/read-marker-disk-stall.multiprocess.e2e.ts` stalls it so. Without the
variable it is skipped, in an agent's shell too, which sets `CI`; on GitHub
Actions (`GITHUB_ACTIONS=true`) it fails naming the variable
(`e2e/disk-stall.ts`). A server you start yourself, one a run reaches
through `DATABASE_URL`, takes part once you build the library for it, since
the harness builds it only for a server it starts:

```bash
cd packages/dispatch
cc -shared -fPIC -O2 -o <dir>/fsync-stall.so e2e/fsync-stall.c
```

Start that server with `LD_PRELOAD=<dir>/fsync-stall.so` and
`PG_STALL_FILE=<dir>/stalled` in its environment, where it sees `<dir>` at the
same path, and make the directory and the library readable by the user the
server runs as (a container's `postgres`, for instance), or its loader skips
the library with a warning. The run then sets `DISPATCH_E2E_PG_STALL_DIR=<dir>`
beside `DATABASE_URL`, so the row stalls the disk through the same file. As it
stalls the disk, the row reads on the server, as the superuser the suite
connects as, that the stall holds it: a `wal_sync_method` of `fsync` or
`fdatasync`, that very call made by the server (`COPY ... TO PROGRAM` of
`timeout 1 sync --data /dev/null` for `fdatasync`, `sync /dev/null` for
`fsync`, so `timeout` and coreutils `sync` must be on the server's `PATH`)
going through before the stall and waiting during it, and `<dir>`'s library in
its memory map. A server short of any of them fails the row, naming what it
lacks.

A run of more than one worker is one stack per worker, each with a Postgres, a
file-store bucket, ports and, in a bus run, a bus of its own, so six variables
that name one of those are refused before anything starts:

- `DATABASE_URL`, because each stack runs its own Postgres, whose URL the
  harness hands its servers and its psql,
- `DISPATCH_E2E_NATS_URLS`, because each stack of a bus run runs its own
  JetStream server, whose stream and buckets that stack's server and fake
  listener read, so one bus would hand every stack's listener the other
  stacks' frames,
- `PLAYWRIGHT_BASE_URL`, because a deployed run has one server every stack
  would share,
- `DISPATCH_E2E_REUSE_SERVERS`, because the servers a person started are one
  set,
- `DISPATCH_E2E_PROCESSES=2`, because two-process mode is two servers on one
  stack's database,
- any harness port you set yourself, because a port is one listener's.

Run instead a Postgres provider with those six unset: `DISPATCH_E2E_PG_BIN`, a
directory holding `initdb` and `pg_ctl`, or `DISPATCH_E2E_PG_IMAGE`, each of
which is a Postgres per stack. The other way is one worker, which the config
defaults to and the one case that takes a `DATABASE_URL`.
`e2e/global-setup.ts` refuses the run before it starts anything, naming the
variable and the reason, so you meet a sentence rather than an `EADDRINUSE`.
The refusal is the harness's own rule, not one caller's habit: a run of more
than one worker meets it however you started it, because one stack owns each of
the six. CI's shard leg sets `DISPATCH_E2E_PG_BIN` and none of the six, so
the rule reaches no job of this repository and only a run by hand.

Every other mode runs on the default one worker, and so one stack: the deployed
run, two-process mode,
a run against servers you started (`DISPATCH_E2E_REUSE_SERVERS=1`) and
`bun run dispatch:local`. `e2e/harness-pool.ts` and `e2e/harness-ports.ts` hold the whole model.

`e2e/run-server.sh` on its own is the server for a shell caller: with
`DATABASE_URL`, `FAKE_ENVOY_PORT`, `FAKE_GITHUB_PORT` and the broker switch's
input (`FAKE_BROKER_PORT`, or an empty `DISPATCH_E2E_AGENT_SECRETS_URL`) set and
`DISPATCH_E2E_PORT` unset, it writes
`msg="dispatch: listening" addr=127.0.0.1:<port>` to stderr once the server
serves; read the port from that line. `$!` of a backgrounded run is the server's
pid. A caller that needs the port before the server starts (the broker docs rig
names it in the broker's settings) starts `scripts/e2e/lib/held-port.py keep`
first and sets `DISPATCH_E2E_LISTEN_FROM` to the keeper's unix socket: the
server serves on the keeper's port.

Two-process mode runs two Dispatch servers against the one database, behind a round-robin proxy, the way a rolling release serves a browser from two builds at once:

```bash
cd packages/dispatch
DATABASE_URL='postgres://127.0.0.1:55432/dispatch_<issue>?user=postgres&password=dispatch&sslmode=disable' \
  bun run e2e:multiprocess
```

CI's multiprocess job runs it on the harness's own Postgres instead, with the disk stall the read-mark row needs, which a run by hand can do the same way:

```bash
cd packages/dispatch
DISPATCH_E2E_PG_IMAGE=ghcr.io/cybermonklabs/legion/ci@sha256:f3132e7720936689d36686dec48fda7c61e39e159391d729b5f3bd314caba3e2 \
  DISPATCH_E2E_PG_STALL_DIR="$(mktemp -d)" bun run e2e:multiprocess
```

It builds the contracts and the dashboard (`web/dist`), then runs Playwright with `DISPATCH_E2E_PROCESSES=2`.
`bun run e2e:multiprocess:run` is that last part alone, over a dashboard that is already built, which CI runs after building `web/dist` (`dispatch-two-builds`) or downloading the `dashboard` job's artifact (`dispatch-browser.yaml`'s multiprocess job).
The run is: Dispatch A on `DISPATCH_E2E_PORT_A` serving `web/dist`, Dispatch B on `DISPATCH_E2E_PORT_B` serving `DISPATCH_E2E_WEB_DIST_B` (A's dist where it is unset), and `e2e/round-robin-proxy.ts` on `DISPATCH_E2E_PORT`, which alternates requests and websockets between them.
As every harness port, each is used as given when set and chosen by the OS when unset.
The proxy starts before the servers, since both serve its origin, so A's and B's ports are held first (a `held-port.py keep` each) and each server serves on its keeper's port.
Both servers sign cookies with one key the run generates, so a person stays signed in whichever answers.
`DISPATCH_E2E_SERVER_BIN` runs a prebuilt `envoy-dispatch` instead of the one `run-server.sh` builds from this checkout, and `DISPATCH_E2E_BINARY_B` gives Dispatch B one of its own (the harness hands it on as B's `DISPATCH_E2E_SERVER_BIN`), so a run can put two builds of the server against the one database.
`scripts/e2e/dispatch-two-builds.sh` and the cross-build spec below are the proofs that use it.
It runs the `*.multiprocess.e2e.ts` specs but the sign-in spec below, in Chromium, which the default run leaves out; arguments after `--` reach Playwright (`bun run e2e:multiprocess -- <name>.multiprocess.e2e.ts`).
Of those, `e2e/two-builds.multiprocess.e2e.ts` runs only in a run that names a B of its own, with `DISPATCH_E2E_WEB_DIST_B` or `DISPATCH_E2E_BINARY_B`, the way the sign-in spec runs only under `oidc`: without one, B serves A's dist, and there is no pair to test.
A spec pins a request to one process with the `X-Dispatch-E2E-Process: a|b` header or a whole browser context with the `dispatch-e2e-process` cookie, or splits a context with the `dispatch-e2e-page` and `dispatch-e2e-api` cookies (its page from one process, its API, sockets and `/auth` from the other).
It reads which process served what from the proxy's `/_proxy/requests` and `/_proxy/sockets`; `e2e/harness-processes.ts` and `e2e/round-robin-proxy.ts` hold the whole contract.
A row stops and starts one process through its stack's control: `stopProcess`, `startProcess` and `restoreProcesses` (`e2e/process-control.ts`) call the control server the harness pool runs beside each stack (`e2e/harness-pool.ts`).
While a process is stopped, the proxy sends every request and websocket meant for it to the one still serving, as a load balancer does for a pod that has gone.
`startProcess` can start a process on another web dist, and the reset before each row (`resetDatabase`, `e2e/seed.ts`) restores both processes with the builds the run gave them, so a row that failed leaves the next row the run's own pair.
Any `DISPATCH_E2E_PROCESSES` other than `1`, `2` or unset is refused.

A B of its own comes from `packages/envoy/scripts/build-dispatch-build.sh`, which builds a release of this repository into one directory: the server as `envoy-dispatch`, its web dist as `web/`, and the commit it built as `COMMIT`.
`--previous-release` builds the newest `legion-envoy-v*` release in the history of `git merge-base HEAD origin/main`, which is CI's B, and `--commit <sha|tag>` builds any release from `legion-envoy-v30.11.0` on.
It reads `origin/main` and the release tags, which a clone may have to fetch first, from the repository root:

```bash
git fetch origin '+refs/heads/main:refs/remotes/origin/main' '+refs/tags/legion-envoy-v*:refs/tags/legion-envoy-v*'
packages/envoy/scripts/build-dispatch-build.sh --previous-release --out "$TMPDIR/dispatch-previous"
```

To run one build's page against another build's server, give B the whole build, as CI's `dispatch-two-builds` job does:

```bash
DISPATCH_E2E_BINARY_B=<dir>/envoy-dispatch DISPATCH_E2E_WEB_DIST_B=<dir>/web \
  bun run e2e:multiprocess -- cross-build.multiprocess
```

B then runs that envoy-dispatch and serves that web dist (both paths absolute or from `packages/envoy`).
That build must be `legion-envoy-v30.11.0` or later, which `build-dispatch-build.sh` refuses to go below: it writes the default assignee every project needs since migration `20261111210103`, it serves on the port the harness holds for it, as A does, and signs cookies with the run's shared key, so no run names a port for B and the run's global setup checks it like any other B.
`e2e/cross-build.multiprocess.e2e.ts` splits each browser context, its page from one build and its API, sockets and `/auth` from the other.
It refuses a `DISPATCH_E2E_WEB_DIST_B` other than A's dist without `DISPATCH_E2E_BINARY_B`, since it reads a page of B only from the build beside that binary.

The two-builds rows take B's web dist alone, served by this tree's server, as CI's multiprocess job gives them the previous release's:

```bash
DISPATCH_E2E_WEB_DIST_B=<dir>/web bun run e2e:multiprocess -- two-builds.multiprocess
```

Before any row, the spec reads the pair file by file (`e2e/two-builds-pair.ts`) and says what it is, in the log and in an annotation of each row.
It is one build where B's web dist holds the same files with the same bytes as A's, and two builds otherwise, with each direction's witnesses: the lazily loaded files only the outgoing build of a roll holds.
The walk and focus rows run either kind.
The roll rows stop every process of one build under a tab of that build, and the tab then loads each of its lazy files from the process left.
A direction with no witness cannot show that the survivor answered the outgoing build's own files, so where the pair lacks one either way, the retention rows run the roll again with B serving the newest earlier release that holds witnesses both ways with A.
`bun e2e/tools/retention-pair.ts --a <A's web dist> --b <B's web dist> --out <dir>` finds that release.
It prints the pair's verdict, and where a retention pair is needed it builds the release tags newest first with `build-dispatch-build.sh` until one qualifies.
Its last line is that build's directory, or empty where none is needed, and its header holds the rest of its contract.
`DISPATCH_E2E_RETENTION_BUILD` names a directory the tool took, as CI's multiprocess job sets it; where it is unset, the retention rows run the tool themselves, into a directory of the run's own.

The walk rows also check browser RUM where the run serves it.
While B runs this tree's server (no `DISPATCH_E2E_BINARY_B`), the harness gives both servers fixture RUM settings that forward to the loopback round-robin proxy's `POST /api/v2/rum` receiver, never Datadog.
On each walk whose page build loads the RUM SDK (A's always, B's once its release holds the SDK's chunk), the walk waits for the real SDK to start the Inbox view, triggers a flush while the page is still open, and checks that its own Dispatch returned the receiver's acknowledgement for that view.
The receiver refuses a direct browser POST.
The harness does not enable RUM for the OIDC sign-in test or when B runs a release's server binary.

`DISPATCH_E2E_SIGNIN=oidc` signs people in as a deployment does instead of through dev sign-in:
the harness also starts `packages/envoy/cmd/dev-oidc-issuer` (`e2e/run-signin-issuer.sh`), and
both servers take it as their sign-in issuer, under one `DISPATCH_SIGNING_KEY` per run. Only
`e2e/signin.multiprocess.e2e.ts` runs then, which starts a sign-in at `/auth/start` on Dispatch A
and completes it at `/auth/callback` on B:

```bash
DATABASE_URL='postgres://127.0.0.1:55432/dispatch_<issue>?user=postgres&password=dispatch&sslmode=disable' \
  DISPATCH_E2E_SIGNIN=oidc bun run e2e:multiprocess
```

It needs `DISPATCH_E2E_PROCESSES=2`, which `e2e:multiprocess:run` sets and `e2e:multiprocess`
reaches through it; any value other than `oidc` or unset is refused.

`e2e/tools/forced-bounded-diagnostic.sh` forces the two timeout diagnostics that INFRA-3904's checks record.
Run it from the repository root: `bash packages/dispatch/e2e/tools/forced-bounded-diagnostic.sh`.
At the head, it runs the checked-in tests of the two diagnostics, in `e2e/__tests__/bounded-subprocess.test.ts` and `e2e/__tests__/outside-agent-public.test.ts`, with `bun run test:harness`.
At the merge base, set `BASE_DIR` to the directory you run it from, and set `FORCED_HEAD_DIR` to the root of a checkout of the head.
The script then copies the head's two test files into the base before it runs them, so that each test reaches the old bounded-subprocess implementation.
It exits 0 when both tests pass with their forced timeout fired, 1 when both fail with it fired, and 2 otherwise.

## Projects

`e2e/playwright.config.ts` declares the projects. `chromium` runs every spec except the two plain-HTTP specs,
the wall-clock specs (`aloneProjects` in `e2e/playwright.config.ts`), the one `chromium-bus`
takes (below) and the stubbed layer's own (packages/dispatch/e2e/stub/README.md, "The stubbed layer"), which the
last two projects of the list run.
`iphone` runs, from those same specs, only the tests tagged `@phone` (written at the end of the
test's or its `test.describe`'s title). A phone width is one under 768 px. A test takes the tag
only where the phone can change what it asserts: its layout, touch (`e2e/touch.ts`), a surface
only a phone has, a row only a phone runs, or a request count `iphone` got wrong; not where it
only reaches the same control by another route. `iphone` does not replace the check on a real
phone (packages/dispatch/README.md, "Phone check"). `iphone`, `webkit` and `firefox` pick rows by title tag, so a test
that loses its tag drops out of them with no failure: read a project's rows with
`bunx playwright test --config e2e/playwright.config.ts --project=<name> --list`. And
`e2e/__tests__/row-configurations.test.ts` refuses a row that runs twice in one
engine, viewport, origin and server-process count. The iPhone project uses Chromium with iPhone
13 viewport, touch, and user-agent emulation. A deployed run (`bun run e2e:deployed`) uses the
same projects but the two stubbed ones, the three `-alone` ones and `chromium-bus`, so its
`iphone` project also runs only the `@phone` tests, and it holds no wall-clock row: that command
names no project, and the three wall-clock projects are out of the default selection. A deployed
run holds every row of its projects but the wall-clock ones, which are a run of their own, under
the same base URL:
`bun run build:contracts && PLAYWRIGHT_BASE_URL=… bunx playwright test --config e2e/playwright.config.ts --project=chromium-alone --project=firefox-alone --project=webkit-alone --workers=1`,
which is `bun run e2e:clock` less the SPA build that script runs first and a deployed run has
no use for. `bunx` and not a bare `playwright`, which is on no PATH here (`command -v
playwright` in this package exits 1), and `build:contracts` because a fresh checkout has no
`@legion/contracts` build for the configuration to load - the same build `bun run e2e:deployed`
runs before its own Playwright command. The stubbed layer is left out of a deployed run because
it replays a recording
against a build this checkout made, which says nothing about a deployed image, and because that
command builds no `web/dist` for its server to serve. `webkit` and `firefox` select by tag as
well, `@webkit` and `@firefox`: each tagged row exercises one engine behaviour the comment above
the project in `e2e/playwright.config.ts` names, and a comment beside the tag names which.
`webkit` covers where a caret lands beside a collaborator's cursor, and `firefox` covers text
typed over what follows a block's last line break, which that engine's own editing mishandles.
Both run `e2e/download-names.e2e.ts`, which reads how the engine names a download from the
`filename*` and `filename` of its `Content-Disposition`, and whether it asks the server again
for a download address it holds. WebKit writes each space of the name it reads from `filename*`
as `_`, which that file's row of a name with spaces expects.
`firefox-download-navigation` runs the one row of
`e2e/shell.e2e.ts` that follows a Download link before a chunk fails. `webkit-iphone` runs the
phone-layout rows of `e2e/agent-view.e2e.ts`, `e2e/agent-view-settings.e2e.ts`,
`e2e/delivery-live.e2e.ts` and `e2e/decision-card-first-line.e2e.ts`, the rows of
`e2e/phone-conversation.e2e.ts` that check what the Conversation's floating pills cover, the
row of `e2e/live-socket.e2e.ts` that checks a tab holds one live socket for every live view,
`e2e/ask-header-at-width.e2e.ts`'s row on the empty reason box and answer box, the phone
layout and interaction rows of `e2e/inbox-phone.e2e.ts`, `e2e/inbox-reading-pane.e2e.ts` and
`e2e/inbox.e2e.ts`, and the touch chooser row of `e2e/agent-attach-file.e2e.ts`, selected by
title, in WebKit with the iPhone 13 profile, since iOS Safari is the engine a phone opens those
pages in.
`chromium-plain-http` runs `e2e/plain-http-origin.e2e.ts` and `e2e/plain-http-proxy.e2e.ts`, with
the page opened at `http://dispatch-e2e.test:<PLAIN_HTTP_PORT>` (Chromium maps that name to the
local proxy), a plain-HTTP origin that is not loopback and so not a secure context. The proxy
forwards to the dev sign-in server at its loopback origin. The project proves a document takes a
new paragraph and a comment renders formatted there, where `crypto.randomUUID` does not exist, and
that the proxy refuses any other `Host` as the server's own fence does and keeps no request open
upstream once a page has closed. `chromium-plain-http-sign-out` runs the sign-out rows of
`e2e/keyed-writes.e2e.ts` on that same origin, where the browser has no `navigator.locks`, so a
tab holds the person's writes for another tab's sign-out on a renewed lease rather than on that
tab's lock.
The last three projects run the rows whose claim is a wall-clock time, with the machine to
themselves: `chromium-alone` runs `e2e/heavy-bodies.e2e.ts` and `e2e/nested-directive.e2e.ts`
(a card draws without holding the main thread for a second)
and `e2e/agent-workspace-timing.e2e.ts` (a sleeping live view of an ordinary conversation comes
back inside half a second on the fastest of up to five fresh wakes, a sleeping view at the
stream's worst case comes back inside 1.2 seconds on the fastest of up to eight fresh wakes, and
the Agents page paints six hundred sessions inside 100 milliseconds while holding the main
thread under 150 ms, the first load inside both of those bounds of up to twenty taken).
`chromium-alone` also runs `e2e/agent-workspace-budget.e2e.ts`, which checks the pane and
subscription budget and times a sleeping conversation's wake.
`e2e/inbox-dismissed-timing.e2e.ts` measures the median time to the first drawn row with 5,000 dismissed
threads: at most 1.25 times the median with 250, from eleven loads of each.
`firefox-alone` and `webkit-alone` run `e2e/heavy-bodies.e2e.ts` in the other two engines.
Each sets `default: false`, so a run that names no project runs none of their rows. Each caps
its own workers at one.
Run wall-clock tests with one worker so that other rows do not affect the readings.
`e2e/main-thread-hold.ts` fails a measuring row of `e2e/heavy-bodies.e2e.ts` or
`e2e/nested-directive.e2e.ts` if the run uses more than one worker. The two workspace specs and
`e2e/inbox-dismissed-timing.e2e.ts` read their own clocks and take the one worker from the command.
Run `bun run e2e:clock` to select all three projects with `--workers=1`. To run just the
workspace budget check, use
`bun run e2e -- --project=chromium-alone e2e/agent-workspace-budget.e2e.ts --workers=1`.
Use `--project=<name>` because the option takes multiple values and would read the file after
a space as a second project name.
The Dismissed focus and row-count proof reads no clock.
Run it on Chromium with `bun run e2e -- --project=chromium e2e/inbox-dismissed-window.e2e.ts --workers=1` and a real Dispatch stack.
`chromium-bus` runs `e2e/answer-parties.bus.e2e.ts`, the rows whose claim is a delivery the
server's outbox makes, which runs only for a server that has NATS: an answer reaching each agent
its text names, an agent the answer named getting the next reply in the ask's thread, and the
writing list's answer box (`BUS_BOXES`, `e2e/writing-boxes.ts`), whose answer is held to the copy
its party gets and which `e2e/writing-surfaces.e2e.ts` therefore leaves out. A run of that
project is a bus run: `globalSetup` gives each stack a natsd of its own before its harness
(`e2e/harness-bus.ts`; `natsd` of `DISPATCH_E2E_BROKER_BIN_DIR` where that is set, otherwise one
it builds into `packages/envoy/out/dispatch-e2e-bus`), whose address the stack carries as
`DISPATCH_E2E_NATS_URLS` for its server and its fake Envoy, which reads the frames the outbox
publishes (`GET /__fixture/bus-frames`, 409 on a listener started with no bus). A bus changes the
server for every row of its stack, so the project sets `default: false`, `workers: 1` and
`retries: 0`, and a run that names it beside another project is refused before anything starts.
`bun run e2e:bus` runs it; CI runs it as a leg of the alone job.
`ask-card-pictures` runs `e2e/ask-card-pictures.e2e.ts`, the ask card's 25 pictures, and only
where the command names it (above, after the harness inputs).
`bun run e2e:install` installs all three browsers.

## The Playwright configuration

Each paragraph below holds the record of one setting of `e2e/playwright.config.ts`, named by the setting.

`plainHttpSpecs`:
The plain-HTTP project's origin is a proxy on PLAIN_HTTP_PORT, reached by a host name Chromium
maps to loopback. The page is a non-loopback plain-HTTP origin, while the proxy forwards to the
dev sign-in server under its own loopback origin. `plainHttpSpecs` are the files that project
runs, the origin's own rows and the proxy's; `chromium` and `iphone` ignore them, since they
open the plain-HTTP name, which only that project maps, and the origin rows' first assertion
fails on loopback by design.

`phoneTagged`:
The `iphone`, `webkit` and `firefox` projects run only the rows tagged `@phone` (or the
`@phone-only` in the paragraph of `phoneOnlyTagged`), `@webkit` and `@firefox`, written at the end of the test's title.
Which tests take `@phone` is in `e2e/README.md`, "Projects"; an engine
tag names a row for one of two reasons, and a comment above the row says which. Either the
row exercises one engine behaviour the paragraphs of `webkit` and `firefox` list - the usual reason - or every measured failure of that row was in that engine, so the row is kept where its
cause lives: a row green only on an engine its defect was never seen on proves nothing about
that defect. Two rows carry a tag for the second reason today: `keyed-writes.e2e.ts`'s ask
answer whose answer is lost (two timeouts in 213 CI runs, both in WebKit) and
`keyboard-agents-picker.e2e.ts`'s row back after the reader left mid-send (six failures on six
branches, every one in WebKit). A row that only
repeats an assertion Chromium already made, and whose failures are not an engine's, carries
no tag. An untagged test drops out with no failure. The pattern is anchored so a tag matches
only as a whole whitespace-separated token, never inside a longer one such as `@phones`,
`x@phone`, `@webkit-iphone` or `@firefox-alone`.

`phoneOnlyTagged`:
A row of the phone projects alone, which `@phone` does not say: `@phone` means "runs on the
phone AS WELL", and `chromium`, `stub` and `visual` run those rows at their own width. A row
whose claim exists only below the phone breakpoint carries ` @phone-only` BESIDE its `@phone`,
and the desktop half of each pair inverts that second tag alone. `@phone` is never inverted:
a review of the stubbed layer read the three rows that cost when `stub` inverted it, and the
paragraph of `stub-phone` holds that reading.
The pair is a selector, not a skip. Each of these rows used to be scheduled in the desktop
project and call `test.skip` against `testInfo.project.name` in its own body, so the report
named a row that was never going to run; the tag lets the project that owns the row select it.
Playwright reads an array of patterns as OR, so a phone project names both tags and takes a row
carrying either.

`webkitPhoneDeliveryRow`:
`delivery-live.e2e.ts`'s one phone row, which `webkit-iphone` owns by itself: it carries no
`@phone`, since the Chromium phone project never ran it, and no `@phone-only` would say that
either - that tag would hand it to `iphone`. `chromium` is the only other project the file
reaches. Both projects name this constant: `webkit-iphone`'s `grep` selects the row by it,
and `chromium`'s `grepInvert` drops the row by it. The fragment is written here once, so a
title edit changes both projects together. A second copy of it could miss such an edit and
leave the row in `chromium`, where its phone assertions fail at the desktop width rather
than passing unseen.

`signInSpecs`:
The one spec of DISPATCH_E2E_SIGNIN=oidc (e2e/harness-signin.ts), whose servers sign people in
through the dev OIDC issuer alone: it runs only then, and every other multiprocess spec, which
signs in through dev sign-in, runs only without it.

`refuseUnknownReuseServers`:
`DISPATCH_E2E_REUSE_SERVERS=1` says the harness ports name servers that are already running:
a harness a person started and left listening, or the one `e2e/harness-up.ts` printed for
another process to read. Any other value is refused rather than quietly read as "no".
The refusal is made here, rather than in the hook, because this evaluates for every run, a
listing included, where `globalSetup` does not. What the value MEANS - that this run starts
no stack - is the hook's, and it reads the variable itself, by then knowing that it holds
"1" or nothing.

`stub`:
THE PORTS ARE UNSET WHEN THIS EVALUATES, AND THAT IS THE DESIGN. Playwright loads `e2e/playwright.config.ts`
before it runs `globalSetup`, which is what starts the stacks (e2e/global-setup.ts), so in this
process every harness port is unset and `harnessPorts()` answers 0 for each of them - no
refusal, no listener addressed, nothing read from them here. Every worker process re-evaluates
`e2e/playwright.config.ts` AFTER `globalSetup`, with the manifest that hook wrote in its environment, and it is
that evaluation which decides the worker's `use.baseURL` and every import-time origin beside it
(e2e/api.ts, e2e/plain-http-origin.ts). The four refusals `e2e/playwright.config.ts` used to make - the unset
ports, the missing `DISPATCH_E2E_REUSE_SERVERS`, a `--workers` that disagreed with the number
of harnesses the wrapper had started and a worker count it had started none for - were all
about a harness that had to be up before Playwright started, which is no longer how a run
works.
What this run wants of the stubbed layer, read once (e2e/stub/selection.ts): whether it is
recording, whether it holds a stubbed row at all - which is what decides the static file
server (`webServer` in `e2e/playwright.config.ts`) - and whether it is the stubbed layer alone, which is what tells `globalSetup` to
start nothing. That module says why each question is asked and why the third travels to the
workers in an environment variable.

`clockFile`:
A command that names a wall-clock spec file as a filter while naming no project
(`clockFileOnCommandLine`, e2e/configurations.ts). The three wall-clock projects
(`clockProjectNames`, e2e/configurations.ts) are out of the default selection, so no run that
names no project holds a row of the file such a command named, whatever Playwright then does
with the rest of the line - for example, answer "No tests found", or run the whole default
selection, which is what a filter dropped after a `--` leaves (e2e/configurations.ts). No such
answer names a cure; this says the command that does run the file. Throwing as this module
evaluates is what puts the message on standard error and the run's status above zero, and
Playwright prints a config error with a stack after it, so the first line is the command and
nothing else.
That line names its own worker count. The measurement a wall-clock row makes is a reading
only in a run one worker wide, and `refuseASharedRun` (e2e/main-thread-hold.ts) fails a
measuring row in any wider run, so the command printed here says `--workers=1` rather than
resting on `e2e/playwright.config.ts`'s default (`workers: 1`), which a `--workers` of the reader's
own would override without changing a word of this line.
It stands under no guard at all, where `refuseUnknownReuseServers` in `e2e/playwright.config.ts` is the only other one
`e2e/playwright.config.ts` makes: a command line that would list nothing is as wrong in a run of the stubbed
layer alone as in any other.

`testTimeout`:
The per-test budget, measured rather than inherited. Playwright's own default is 30 s, chosen
when this suite ran one row at a time; it now runs four workers on a four-core runner. Read from
the report.json artifact of 201 ci.yaml runs between 2026-11-05T08:56:19Z and
2026-11-05T20:32:13Z (78 merge_group, 119 pull_request, 4 push), at base b7866f96d7fe.
The population is the one this number governs, and the filter is the point of it: the results
that passed, in that window, on rows of the spec files this tree has that ran under the
inherited budget rather than one of their own. The filter is per row, not per file, because
29 of the tree's 32 `test.setTimeout`/`test.slow()` calls sit inside a single row: a file is
not out of the population, a row is, and the other rows of `keyed-writes`, `live-socket`,
`phone`, `refetch-budget`, `claim-refilling`, `composer-body-cap`, `machine-login` and
`threads-order` are governed by this budget whatever their one slow neighbour asks for. Only
`prefix-links`, `reference-cards` and `reference-titles` set a timeout for every row they hold.
Derive it from the measurement rather than from the sources: a report carries, per row, the
timeout that row ran under, so a result taken at its project's own timeout is one this budget
governed, and the filter cannot age. A source-level filter cannot be written as one line - a
call inside a row's body is the row's and a call at module scope is the file's, which is an AST
question, and `--list` reads module scope only, so it misses all 29.
  jq -r '(.config.projects|map({key:.name,value:.timeout})|from_entries) as $c
    | [..|objects|select(has("specs"))|.specs[]][] | . as $s | $s.tests[]
    | select(.timeout == $c[.projectName]) | .results[] | select(.status=="passed")
    | [($s.file|sub(".*/";"")), .projectName, .duration] | @tsv' <report.json…>
then keep the rows of files `ls e2e/*.e2e.ts` lists, which drops the window's results of files
this tree does not have - 1,560 of them in 12 files, other branches' rows. Compare `passed`
results alone: a skipped row reports the static timeout, never the one its body would have set.
Over that population: 320,101 results, median 2,543 ms, 95th percentile 6,773 ms, 99th
9,886 ms, 99.9th about 15,097 ms (15,056 by floor, 15,101 by nearest rank), maximum 29,856 ms,
in deep-links.e2e.ts's "emitted document item hrefs select and scroll their anchored thread" on
WebKit. Over the whole of what this tree has, rows with their own timeout included, the
maximum is 126,560 ms, and the 21 results above this budget are all in three rows of
agent-list-refilling.e2e.ts, whose rows ask for 150 s to 300 s themselves.
What the window bounds, and what it does not. The population is passing results, and every
governed row of the window ran under Playwright's 30 s default, so a row that wanted longer was
killed rather than measured: 27 governed results timed out at that cap and are not in the
population at all - 19 in pictures.e2e.ts on chromium, 5 in deep-links.e2e.ts on firefox and
one on WebKit, which is the very row that set the figure below, and 2 in keyed-writes.e2e.ts on
WebKit, each ending between 30,000 and 30,006 ms. So 29,856 ms is the slowest result that
survived the cap, not the distribution's maximum, and the tail above 30 s is unknown.
The budget does not rest on that figure being a maximum. It is sized to let a healthy row
finish, and the distribution of rows that did finish says what healthy costs: 60 s is 2.01
times the slowest survivor, 4.0 times the 99.9th percentile and 24 times the median, no
governed result of the window reaches it, and nothing in the window shows a row finishing its
work and needing more. A censored tail changes what the maximum means, not what the budget has
to cover; a row that hangs still fails inside a minute.
It lengthens no row's work; a row that needs it has already lost whatever it was waiting for.
Raise it only from a measurement of the same shape, over the same population.

`actionTimeout`:
The per-action deadline, and the one timeout Playwright leaves at 0 by default - no deadline at
all, so an action whose target has gone runs until the row's budget ends and is reported at
whatever line the row's `finally` holds rather than at the call that hung. A 60 ms product race
cost 120 s twice that way, at `await context.close()`. It bounds one
action - a click, a fill, a press - and not a row: an `expect` carries `expectTimeout`, a whole
row `testTimeout` in `e2e/playwright.config.ts`, and a navigation its own `navigationTimeout`, which is set apart from
this one and stays 0 (node_modules/.bun/playwright@1.64.1/node_modules/playwright-core/lib/
coreBundle.js:64256-64257). It is the context's default timeout as well (`actionTimeout || 0`,
node_modules/.bun/playwright@1.64.1/node_modules/playwright/lib/index.js:360), so a
`waitForResponse` or `waitForFunction` that names no timeout of its own takes it too. The
longest such wait this change read is `replayed()` (e2e/keyed-writes.ts), which answers the
18 s server hold of keyed-send.e2e.ts:411, well inside this.
Derived from the population the paragraph of `testTimeout` measures, not asserted: over those 320,101
passing results of 201 ci.yaml runs the slowest WHOLE row is 29,856 ms, so no single action in
any of them reached 30 s. An action a governed row can afford at all is under that row's 60 s,
since the row pays for everything else it does out of the same budget. That leaves the band
between, and 45 s sits in it: above every passing result the window measured, and below the
budget that would otherwise swallow the failure.
The same limit applies as to `testTimeout` (the paragraph of `testTimeout`), rather than being papered over: the population
is censored at Playwright's old 30 s default, where 27 governed results were killed (19 in
pictures.e2e.ts, 6 in deep-links.e2e.ts, 2 in keyed-writes.e2e.ts), so the tail above 30 s is
unknown and a governed row's single action between 30 s and 45 s has been measured by nobody.
Move it only on a measurement of the same shape.

`multiprocessProjects`:
Two-process mode's one project: the multiprocess specs, in Chromium, the sign-in spec alone under
DISPATCH_E2E_SIGNIN=oidc and every other one without it, the two-builds spec among them only
where the run names a B (`namesBuildB` in `e2e/playwright.config.ts`).
`retries: 0`, against the one retry the run takes on CI, and for a reason of its own: the
`-alone` projects (`aloneProjects` in `e2e/playwright.config.ts`) also set it, but their argument is about the wall clock and does not
reach here. This project's argument is that nothing publishes its flaky rows. The job that
runs it (.github/workflows/dispatch-browser.yaml's multiprocess job) writes no blob report,
and the merge job that reports the run's flake rate reads the shard and alone legs' blobs
alone, so a row that failed and passed on a retry here would appear in no rate and no list.
Its test-results upload is `if: failure()`, so a retried row would leave no trace either. With
no retry the job stays what it has always been: a failed row fails it, the upload runs, and
the trace of that one attempt is kept (`trace: 'retain-on-first-failure'` in `e2e/playwright.config.ts`). A blob leg
for this job would end the argument, and there is none.

`readersPlaceRows`:
The three rows of `heavy-bodies.e2e.ts` that read where a reader's place ends up once a long
body fills under them. The compensation they measure is layout Chromium and WebKit anchor
differently, and those are the two engines it was ever measured on, so `firefox-alone` in `e2e/playwright.config.ts`
inverts them. Each fragment names one row of that file and no other.

`visualSpecs`:
The one spec of the containerised visual review (`visual.e2e.ts`), which runs in the `visual`
and `visual-phone` projects of `visualProjects` in `e2e/playwright.config.ts` and in no other project: a project
whose configuration key equals one of theirs - the same engine, viewport, origin and
server-process count - would run the same row twice, which
e2e/__tests__/row-configurations.test.ts refuses. `iphone` is that project for `visual-phone`,
which spreads the same device, and the three other projects that name a `testIgnore` name
this one too for the reason given in the paragraph of `webkit`: without a `testMatch` a project sees every
spec in this directory, so the ignore is what keeps this file to its own two projects.

`parallelProjects`:
Every project that runs as wide as the run's own workers.

`chromium`:
The desktop half of the pair: every row of the suite except the three kinds this project is
not the one for. A `@phone-only` row has no desktop case to make, the one row of
`delivery-live.e2e.ts` that `webkit-iphone` owns has none either, and a row whose claim is a
delivery the outbox makes over a bus is in a file of its own that this project's
`testIgnore` holds (`busSpecPattern`, e2e/configurations.ts), which `chromium-bus` runs.

`webkit`:
WebKit runs the rows a WebKit decision can change, and nothing else: it selects by the
`@webkit` tag, so each row it runs carries that tag and a comment naming the clause below it
exercises. Every clause here names one engine behaviour and the rows that exercise it.
Intrinsic widths of capped paragraphs in auto table layout: `markdown-table-width`'s wide row.
Collapsed borders and cell alignment: `markdown-table-width`'s looks row.
Scroll containment in each host: `markdown-table-width`'s each-place rows.
Caret placement after a click in a cell: `markdown-table-width`'s edits row.
Where a caret lands beside a collaborator's own caret: `collab-cursor`'s three rows.
A closed select's `change` dispatched inside the key's own task, which the live header
pickers' keyboard-step rule rests on: all five rows of `keyboard-session-pickers`.
The keys a text box takes, and how the engine takes the focus out of one on Tab, which the
Agents composer's Issue list is driven by: the five rows of `keyboard-agents-picker` that
drive that list from the keyboard, and the row of `table-controls-interactions` that Tab
and Escape never leave a panel for the page behind it. It leaves a list's text box by Tab
on a page and by Shift+Tab in a dialog, and reads the focus on the list's trigger.
A press opens Hand on's shared listbox and a person can be picked: the Inbox move rows in
`asked-of` and `issue-page-m`. Where the shared list focuses its text box, which options
typing leaves, and which keys close the list or pick a person: the list sweep in
`table-controls-interactions`.
Focus at the phone Inbox options panel and the chips beside it: four
`table-controls-interactions` rows walk the chips by Tab, open the overflow panel and pick
a chip by pointer, press Escape on the closed Inbox options trigger with selection active,
and recover focus inside Inbox options when Mark all read goes.
A send held open across two in-app navigations, with the row's draft, its picker and its
Reply held until the server answers: `keyboard-agents-picker`'s row back after the reader
left mid-send, which carries `@webkit` alone because each of its six measured failures was
in WebKit.
The engine's cancellation of a chunk the navigation away from it left downloading, and the
margin hold's frame and scroll order: seven `deep-links` rows - the held chunk's, the press
raced against the landing's own frames, the two hidden-editor rows that run with the page's
animation frames held, the per-frame scroll of a past version's landing, the placement the
margin's own scroll must not move, and the composer opened from the document after a comment
link, whose selection bar the landing's frames can carry off screen.
IndexedDB-backed recovery of an edit the server has not taken: three `offline-edits` rows -
the edit restored across a reload, the acknowledged one cleared, and two tabs holding two
connections to one store.
The SVG parser, the shadow DOM and the ELK layout a diagram draws through: `mermaid`'s one
row.
A Web Worker's chunk, its deadline and a paint that arrives after it: `heavy-streamed-turn`'s
row, where the body grows under its own paint as a turn streams. The body a reader opens is
`heavy-bodies`, which runs in `webkit-alone` in `e2e/playwright.config.ts`, since its rows are read from the clock.
The one-socket invariant: `live-socket`'s row that a tab holds one live socket for every live
view, since WebKit is the engine iOS Safari opens every subscription in.
The keyed write path's request failure, its abort, a tab's storage across a reload and the
ask before a tab unloads: nine `keyed-writes` rows and two `keyed-send` rows, one of which
asks whether the engine's IndexedDB gives a kept upload its `File` back, which WebKit's does
not. One of those nine, the ask answer whose answer is lost, carries `@webkit` alone: both of
its measured failures were in WebKit.
The reload line a read-only admission names: `doc-reload-line`'s one row, which reads the
socket the engine reconnects and the paint after it.
A focused control taken away, itself or with a parent, which the HTML spec's focus fixup
does with no `focusout`, is read by rows of `table-controls` and
`table-controls-interactions`: the page-own focus row, the row whose focused row a
live update takes away, the row that Edit priorities opens its list in view with the focus in
its text box and Escape gives the focus back, whose Escape takes the focused text box away,
its row that Change answer opens the answer form with its first choice whole in the window,
whose button takes itself away, its row that an ask withdrawn
while the reader types its answer in the Inbox's list takes none of their next keys as text,
whose answer box the record takes away, its row that a Conversation turn resolved
elsewhere while its Reply holds the focus hands the focus into no other turn, whose turn the
Open filter takes away, its row that a pinned card unpinned on another device while its
Unpin holds the focus hands the focus into no other card, whose card the Pinned tab takes
away, its row that a date the reader gives the search bar's Updated since is their press,
whose box the date takes away, its row that a Snooze pick in the reading column's head
takes none of the reader's next keys as text, whose Snooze the snoozed row takes away, its
row that clear brush window pressed with the Window control scrolled out of sight scrolls
the Delivery page nothing, whose button the cleared brush takes away and whose landing each
engine scrolls into view its own way, its row that a bulk Dismiss deep in the Inbox's list
hands the focus to the row now at the marked row's place in sight, whose bar and rows the
Dismiss takes away, its row that a bulk action that takes the marked rows out of the project
List's view hands the focus to the row now at their place, whose bar and rows the action
takes away, its row that Unpin on a pinned agent keeps the keyboard focus on a control in
sight, whose row the unpin moves to its new place, its row that a thread's Dismiss in the
Inbox's list scrolls nothing, and its row that the same Dismiss at 1440 leaves a reading
column that can scroll where it stood, whose row the Dismiss takes away, its five rows that a control
held under the reader's press keeps the keyboard focus - the Inbox's Decline dialog, a
references Retry on the Artifacts tab, the Inbox card's Referenced by Retry, Unfollow and
Unsubscribe on an Inbox card's recipients, and a group card's Rename in the Session groups
dialog - which a native `disabled` takes the focus from, its row that offline, Take out
of epic hands the focus to the marked row's checkbox in the render the bar goes, whose bar
and rows the action takes away and whose frames each engine paces its own way, and its row
that an epic group's Merge hands the focus to the Epic actions of the heading line now at
their place, whose heading line the merge takes away with the focused Epic actions.
Measured in WebKit as well as Firefox:
neither fires a `focusout` for it. And a table scrolled while one of its rows holds the
focus, whose row the virtual list takes away out of sight: `table-controls`'s
scrolling-table row.
The order in which the engine fires a text box's blur and lets React commit the save the
blur made, which takes the box away: `issue`'s row that Enter in the title's editor, and a
click outside it, close it and leave the next key to the page: Enter blurs the box
(`saveTitleOnEnter` in `IssueHeader.tsx`) and a click on the page's text blurs it too, so the
box no longer holds the focus when the save takes it away.
The engine's own Tab order - a stop for each field of a date box, one for a radio group -
which decides when a Tab leaves a panel's last control, where the panel puts the focus on its
trigger: the row of `table-controls-interactions` that Tab and Escape never leave a panel
for the page behind it.
How the engine lays out a scroll box, lands a wheel step's scroll and clamps a scroll, which
a panel cut to a short window is scrolled by: the row of `table-controls-interactions` that
such a panel scrolls to its last control, by the wheel and by Tab.
How the engine names a download from the `filename*` and `filename` of its
`Content-Disposition`, and whether it asks the server again for a download address it holds,
where an older version's name changes once a newer one exists: `download-names`'s six rows.
WebKit writes each space of the name it read from `filename*` as `_`, which the row of a name
with spaces reads.
The following tester rows are in `table-controls` and `table-controls-interactions`.
The rows the round-25 tester pinned, each measured in this engine: the
rows that the issue header's Status list keeps the option its arrows mark active inside its
box, that a second Enter on the held Snooze selected asks leaves the focus where the pick
alone puts it, that the Delivery page's Filter panel and the Inbox's Type list draw no count
before the read they count answers, that a Move with only closed issues marked keeps no
press live, that each chip Tab reaches in the Inbox's Filter panel stands wholly inside it,
and that taking off the Inbox's only narrowing at 390 leaves the focus on a control in sight.
The rows the round-26 tester pinned, each measured in this engine: the
rows that the shared list keeps the option it marks active inside its box when a typed word
narrows it and when Enter ticks a value, that the Delivery page's session-groups editor, the
project List's Claimed by and header filters and an Inbox card's Reaches draw no count before
the read they count answers, that a double click on a marked row's held control and the List
bar's partly cut landing leave the focus where it belongs, and that a Board move whose dry run
is out leaves the focus where the reader's click put it.
The rows the round-27 tester pinned, each measured in this engine: the
rows that with the agent list refused the project List's header filters draw each count the
list does not decide, that a Tab onto the moving card's link while a Board move's dry run is
out leaves the focus on the moved card, and that the selection bar's return shows its landing
whole by the least scroll: to a row the table has not drawn, to a row at the place cut by 70%,
and at 390 to a checkbox cut by the window's bottom edge.
The rows the round-28 tester pinned, each measured in this engine: the
rows that with the agent list refused the project List's header filters keep each count the
list does not decide while a later poll of the list is out, and that the selection bar's
return shows its landing whole by the least scroll: on the Inbox after Dismiss with the row
marked last cut by 30%, after Dismiss with it cut by 70% and after Snooze with it cut by 70%,
and at 390 on the List after Take out of epic with the rows marked last far below the view.
The rows the round-29 tester pinned, each measured in this engine: the
rows that with the agent list refilling from the start the project List still says the list is
refilling while a poll is out five minutes on; that a `j` while the selection bar's landing is
owed leaves the focus on a control of the Inbox list once the rows the bar took have gone; that
after the Inbox bar's Snooze lands with the pointer travelling the list's box scrolls by
nothing; that the project List's box keeps its frame after Take out of epic lands; and that with
Take out of epic's writes held and both marks unticked the List keeps the focus on the list.
The Inbox's reading view (INFRA-5200): `table-controls-interactions` covers Clear selection at
390 with one row marked and another row's reading view open. Focus lands on the view's scroller.
HTML drag and drop, which the engine dispatches to the element under the pointer by its own
rule and which the target must take with `preventDefault` for a drop to land: `priorities`'
one drag row, which drags a row of the priorities table by its grip and reads the order back.
The events the engine fires for a socket the server closes right after the handshake, where
an `error` before the `close` would hide the close code the page stops on: `live-socket`'s
retired-build row, whose socket Dispatch closes with 4002 as it opens.
The CSP report the engine sends for a script from an origin the report-only policy does not
allow: `csp`'s delivery row, which adds such a script element to the page and reads the
server's count of the report the engine sends to the policy's `report-uri`.
CSS custom highlight inheritance (`::highlight()`): `search`'s highlight-paint row checks that
`dispatch-search` paints its light and dark background on text inside a document.
The view chooser's rows in `issue-page-d`, each closing its menu with the focus on the control
it belongs to: Space on its checked choice, for which this engine sends no click; a second
press on its control, whose press and click this engine orders by its own focus rule for a
pressed button; and Outline pressed while its menu is open, the press taking no focus as
Safari's takes none, so the sheet's Escape reads where this engine leaves the focus.
Without a `testMatch` the project would see every spec in this directory, so it names the
same `testIgnore` as `chromium`: no tagged row may sit in a plain-HTTP, multiprocess,
clock-read or bus spec, and `heavy-bodies.e2e.ts` belongs to `webkit-alone` alone. That ignore
keeps the clock-read files in `aloneProjects` in `e2e/playwright.config.ts`. The other
parallel projects that name the ignore also leave these files out.

`webkit-iphone`:
The live view's phone layout (its keyboard cap, gutter and scroll locks), its model
pill's ellipsis (the two engines lay out a flex child's min-width differently), the
header's model and thinking pickers on a phone, what the Conversation's floating pills
cover on a phone, the decision card's phone layout on Dashboard
(`decision-card-first-line.e2e.ts`'s phone row), which WebKit lays out from its own flex and
container-query engine, and the one-socket invariant also run in WebKit, the engine iOS
Safari uses. So does an empty box that grows with its text, which WebKit sizes without its
placeholder and the touch floor holds to one line: `ask-header-at-width`'s row on the empty
reason box and answer box.
So do the nine phone Inbox rows (bar and chips, reading strip, keyboard and navigation),
the two Snooze refusals that must wrap without widening the page, the phone reading view
row that answers, reviews and hands on a question, and the three rows in which a dialog meets
More (the search bar opened over it, Request changes and Reviews opened in it), as on an
iPhone.
The saved-file chooser row also runs in WebKit at phone width, in addition to both
Chromium projects.
This project keeps its file `testMatch` and its title `grep` rather than an engine tag. The
titles select only those rows. Playwright reads an array of regexes as OR
(`createTitleMatcher` answers on the first that matches), so adding a tag beside the titles
in `webkit-iphone`'s `grep` (`e2e/playwright.config.ts`) would widen the project rather than narrow it.
One of those rows, `delivery-live.e2e.ts`'s phone row, is this project's alone, and
`chromium` inverts it. Both name `webkitPhoneDeliveryRow`, the one place that title
fragment is written, and the paragraph of `webkitPhoneDeliveryRow` says why the row is this project's.

`firefox`:
Firefox runs the rows a Firefox decision can change, and nothing else: it selects by the
`@firefox` tag, so each row it runs carries that tag and a comment naming the clause below it
exercises. Every clause here names one engine behaviour and the rows that exercise it.
Intrinsic widths of capped paragraphs in auto table layout: `markdown-table-width`'s wide row.
Collapsed borders and cell alignment: `markdown-table-width`'s looks row.
Scroll containment in each host: `markdown-table-width`'s each-place rows.
Caret placement after a click in a cell: `markdown-table-width`'s edits row.
Native editing over what follows a block's last line break, which this engine mishandles:
`code-line-replace`'s two rows.
The engine's focus rule for a click on a link inside the editor, where Firefox focuses the
editing host rather than the link: `picture-link-click`'s one row.
A closed select's `change` dispatched inside the key's own task, which the live header
pickers' keyboard-step rule rests on: all five rows of `keyboard-session-pickers`.
The keys a text box takes, and how the engine takes the focus out of one on Tab, which the
Agents composer's Issue list is driven by: the five rows of `keyboard-agents-picker` that
drive that list from the keyboard, and the row of `table-controls-interactions` that Tab
and Escape never leave a panel for the page behind it. It leaves a list's text box by Tab
on a page and by Shift+Tab in a dialog, and reads the focus on the list's trigger.
The engine's cancellation of a chunk the navigation away from it left downloading, and the
margin hold's frame and scroll order: seven `deep-links` rows - the held chunk's, the press
raced against the landing's own frames, the two hidden-editor rows that run with the page's
animation frames held, the per-frame scroll of a past version's landing, the placement the
margin's own scroll must not move, and the composer opened from the document after a comment
link, whose selection bar the landing's frames can carry off screen.
IndexedDB-backed recovery of an edit the server has not taken: three `offline-edits` rows -
the edit restored across a reload, the acknowledged one cleared, and two tabs holding two
connections to one store.
The SVG parser, the shadow DOM and the ELK layout a diagram draws through: `mermaid`'s one
row.
A Web Worker's chunk, its deadline and a paint that arrives after it: `heavy-streamed-turn`'s
row, where the body grows under its own paint as a turn streams. The body a reader opens is
`heavy-bodies`, which runs in `firefox-alone` in `e2e/playwright.config.ts`, since its rows are read from the clock.
The one-socket invariant: `live-socket`'s row that a tab holds one live socket for every live
view, which must hold in every engine people read in.
The socket rotation the engine makes a page spend, and the reads the page makes around it:
`live-socket`'s rotation row, which this engine failed with an extra read of the issue, and
a row is kept in the project that failed it so that failure cannot come back unseen.
The keyed write path's request failure, its abort, a tab's storage across a reload and the
ask before a tab unloads: eight `keyed-writes` rows and two `keyed-send` rows, whose upload
row carries the kept-file question with it.
The reload line a read-only admission names: `doc-reload-line`'s one row.
A focused control taken away, itself or with a parent, for which this engine fires no
`focusout`, as measured in the paragraph of `webkit`: the rows of `table-controls` and
`table-controls-interactions` that the `webkit` clause names
for it, from its page-own focus row to its row that offline, Take out of epic hands the focus
to the marked row's checkbox, and its scrolling-table row, whose focused row a scroll takes
away. Each of those rows carries `@firefox` as well as `@webkit`, and its own comment names
this clause.
The order in which the engine fires a text box's blur and lets React commit the save the blur
made, which takes the box away: `issue`'s row that Enter in the title's editor, and a click
outside it, close it and leave the next key to the page, as in the paragraph of `webkit`.
The engine's own Tab order - a stop for each field of a date box, one for a radio group -
which decides when a Tab leaves a panel's last control, where the panel puts the focus on its
trigger: the row of `table-controls-interactions` that Tab and Escape never leave a panel
for the page behind it.
How the engine lays out a scroll box, lands a wheel step's scroll and clamps a scroll, which
a panel cut to a short window is scrolled by: the row of `table-controls-interactions` that
such a panel scrolls to its last control, by the wheel and by Tab.
How the engine names a download from the `filename*` and `filename` of its
`Content-Disposition`, and whether it asks the server again for a download address it holds,
where an older version's name changes once a newer one exists: `download-names`'s six rows.
The following tester rows are in `table-controls` and `table-controls-interactions`.
The rows the round-25 tester pinned, each measured in this engine: the
rows that the issue header's Status list keeps the option its arrows mark active inside its
box, that a second Enter on the held Snooze selected asks leaves the focus where the pick
alone puts it, that the Delivery page's Filter panel and the Inbox's Type list draw no count
before the read they count answers, that a Move with only closed issues marked keeps no
press live, that each chip Tab reaches in the Inbox's Filter panel stands wholly inside it,
and that taking off the Inbox's only narrowing at 390 leaves the focus on a control in sight.
The rows the round-26 tester pinned, each measured in this engine: the
rows that the shared list keeps the option it marks active inside its box when a typed word
narrows it and when Enter ticks a value, that the Delivery page's session-groups editor, the
project List's Claimed by and header filters and an Inbox card's Reaches draw no count before
the read they count answers, and that a double click on a marked row's held control and the
List bar's partly cut landing leave the focus where it belongs.
The rows the round-27 tester pinned, each measured in this engine: the
rows that with the agent list refused the project List's header filters draw each count the
list does not decide, that a Tab onto the moving card's link while a Board move's dry run is
out leaves the focus on the moved card, and that the selection bar's return shows its landing
whole by the least scroll: to a row the table has not drawn, to a row at the place cut by 70%,
and at 390 to a checkbox cut by the window's bottom edge.
The rows the round-28 tester pinned, each measured in this engine: the
rows that with the agent list refused the project List's header filters keep each count the
list does not decide while a later poll of the list is out, and that the selection bar's
return shows its landing whole by the least scroll: on the Inbox after Dismiss with the row
marked last cut by 30%, after Dismiss with it cut by 70% and after Snooze with it cut by 70%,
and at 390 on the List after Take out of epic with the rows marked last far below the view.
The rows the round-29 tester pinned, each measured in this engine: the
rows that with the agent list refilling from the start the project List still says the list is
refilling while a poll is out five minutes on; that a `j` while the selection bar's landing is
owed leaves the focus on a control of the Inbox list once the rows the bar took have gone; that
after the Inbox bar's Snooze lands with the pointer travelling the list's box scrolls by
nothing; that the project List's box keeps its frame after Take out of epic lands; and that with
Take out of epic's writes held and both marks unticked the List keeps the focus on the list.
The Inbox's reading view (INFRA-5200): `table-controls-interactions` covers Clear selection at
390 with one row marked and another row's reading view open. Focus lands on the view's scroller.
HTML drag and drop, where Firefox starts no drag whose `dragstart` carries no data, so the
grip writes the id it moves into the drag: `priorities`' one drag row, which drags a row of the
priorities table by its grip and reads the order back.
The CSP report the engine sends for a script from an origin the report-only policy does not
allow: `csp`'s delivery row, which adds such a script element to the page and reads the
server's count of the report the engine sends to the policy's `report-uri`.
CSS custom highlight inheritance (`::highlight()`), which Firefox does not inherit from `:root`
to descendants: `search`'s highlight-paint row checks that `dispatch-search` paints its light
and dark background on text inside a document.
The view chooser's rows in `issue-page-d`, each closing its menu with the focus on its control:
Space on its checked choice, for which this engine sends the press's click where Chromium and
WebKit send none, and a second press on its control, whose press and click this engine orders
by its own focus rule for a pressed button.
The `testIgnore` is `chromium`'s, for the reason given in the paragraph of `webkit`.

`firefox-download-navigation`:
The one row of `shell.e2e.ts` that follows a Download link before a chunk fails. It keeps its
file `testMatch` and its title `grep` rather than an engine tag, for the reason given in the paragraph of
`webkit-iphone`: one row is as narrow as a tag would make it, and a tag added beside the
title in `firefox-download-navigation`'s `grep` (`e2e/playwright.config.ts`) would be read as OR and widen the project.

`chromium-plain-http-sign-out`:
The keyed write path's sign-out rows on that same plain-HTTP origin, which is no secure
context, so the browser has no `navigator.locks`: there a tab holds the person's writes for
another tab's sign-out on the lease that tab renews (`SIGN_OUT_RENEW_MS`,
`SIGN_OUT_LEASE_MS`), which a secure context never reaches.

`aloneProjects`:
The projects a command names: the rows whose claim is a wall-clock time, with the machine to
themselves.
Each sets `default: false`, which leaves all three out of a run that names no project and
takes nothing from a run that names one. `filterProjects` answers
`projects.filter(p => includeNonDefault || p.default)` where the command line named no
project, and ignores `default` altogether where it named any (`function filterProjects` at
node_modules/.bun/playwright@1.64.1/node_modules/playwright/lib/runner/index.js:2134);
`default?: boolean` is a field of `TestProject` and is `true` where it is unset
(playwright/types/test.d.ts:170). So `--project=chromium-alone` selects this project as it
always did, `bun run e2e:clock` selects all three, and a run that names none holds no row of
theirs.
That field is also what keeps a file filter cheap, and it replaced something that did not.
Each of these projects named every project before it in `dependencies`: that ordered the run,
and it also pulled the whole suite in behind any
command naming one of their files, because a filter narrows a project it selects and
never a project selected to run before it. With no dependency and no place in the default
selection, such a command now selects nothing at all, so the configuration refuses it at the
top of `e2e/playwright.config.ts` (`clockFile`) and prints the command that runs the file.
What gives these rows the quiet machine is no longer the order they run in: it is a run one
worker wide. For the rows that measure through `e2e/main-thread-hold.ts` the row itself holds
the run to that: its guard fails a measuring row in a run of more than one worker rather than
letting it report a reading of what the other workers were running, so such a reading survives
only where it was taken alone, whatever project it was taken in. `agent-workspace-timing.e2e.ts`,
`agent-workspace-budget.e2e.ts` and `inbox-dismissed-timing.e2e.ts` read their own clocks rather
than using that guard.
For those files, the refusal at the top of `e2e/playwright.config.ts` (`clockFile`) prints `--workers=1`, and
`bun run e2e:clock` names it too.
Each still caps its own workers at one, which holds a project's own rows to one at a time
however wide the run is: `workers: 1` in `e2e/playwright.config.ts` is that config's default, which a command
line replaces, and CI names its own (.github/scripts/dispatch-browser-shard-suite.sh and
dispatch-browser-alone-suite.sh). Playwright 1.64.1 takes that cap per project -
`testProject.workers`, "The maximum number of concurrent worker processes to use for
parallelizing tests from this project"
(node_modules/.bun/playwright@1.64.1/node_modules/playwright/types/test.d.ts:761), which its
dispatcher holds a project's running jobs to (`_workerLimitPerProjectId`,
`playwright/lib/runner/index.js`) - and the run's own `workers` stays what it was given, so
the rest of the suite runs as wide as ever. A worker here resolves a stack as any other
worker does (`TEST_PARALLEL_INDEX`, e2e/harness-ports.ts), so these rows run against one
stack's harness while the other stacks stand idle.
Each engine keeps the rows it ran. `heavy-bodies.e2e.ts` ran in `chromium`, `firefox` and
`webkit`, for the reasons written in the paragraphs of `chromium`, `firefox` and `webkit`, and runs here in all three;
`nested-directive.e2e.ts` ran in `chromium` alone and runs in `chromium-alone` alone, as does
`agent-workspace-timing.e2e.ts`, whose rows time the live view and the Agents page in the one
engine the timed halves are claimed for (the untimed halves of those checks stay in `chromium`
and `iphone`, in `agent-view-cost.e2e.ts` and `agents-window.e2e.ts`).
`agent-workspace-budget.e2e.ts` also runs only in `chromium-alone`. It times a sleeping
conversation's wake after exercising the pane and subscription budget.
`inbox-dismissed-timing.e2e.ts` also runs only in `chromium-alone`; the focus and row-count
proof runs in `chromium`, in `inbox-dismissed-window.e2e.ts`.
These three select by `testMatch` alone, where `webkit` and `firefox` select by an engine tag:
their axis is the file, not a behaviour. Every row of a clock-read file runs here whatever it
asserts, because what puts it here is that its claim is a wall-clock time, and
`heavy-bodies.e2e.ts` carries no engine tag at all - the two tagged projects ignore it.
Each also sets `retries: 0`, which Playwright takes per project as it takes `workers`,
against the one retry the run takes on CI. The reason is these rows' own, and holds whatever
the reporting around them does: a row whose claim is a wall-clock time has nothing to gain
from a second attempt, because a threshold that a regression misses half the time would fail
the first attempt, pass the retry, be reported `flaky`, and leave the run green where it
should be red. `multiprocessProjects` (the paragraph of `multiprocessProjects`) sets the same value on a different argument.

`busProjects`:
The project whose stack runs a bus (`busProjectNames`, e2e/configurations.ts): the rows whose
claim is a delivery Dispatch's outbox makes, which runs only where the server has NATS.
`e2e/global-setup.ts` sees it among the run's projects and has the pool start a JetStream
server for each stack before its harness (e2e/harness-bus.ts), and hands the stack its address
as `DISPATCH_E2E_NATS_URLS`, which e2e/run-server.sh gives the server as its `NATS_URLS` and
e2e/fake-envoy.ts reads its frames from. A bus changes the server for every row of the run, so
that hook refuses a run that selects this project beside any other, and every project in `parallelProjects` (`e2e/playwright.config.ts`)
that would otherwise see its files ignores them (`busSpecPattern`).
`default: false`, so a run that names no project holds no row of it, and `bun run e2e:bus`
names it; Desktop Chrome, the configuration `chromium` runs the rest of the suite in. `workers:
1`, which is one stack and one bus: each row reads the frames of one fake listener, and two
rows on one stack would empty each other's frames as they empty each other's database.
`retries: 0`, against the one retry the run takes on CI: a delivery these rows read missing
once and present on a second attempt is a copy the outbox lost or sent late, which is the
defect they exist to find, and a retry would report it `flaky` and leave the run green.

`VISUAL_CAPTURE`:
`--disable-partial-raster`, on both visual projects: Chromium then draws every tile it redraws
whole, rather than only the part of it a later paint invalidated. A tile drawn once and then
partly redrawn differs at the edges of what was redrawn from the same tile drawn whole, so with
partial raster on, one page at one layout came out in more than one rendering, depending on the
order its paints came in. The Inbox, shot 20 times in the visual image with its own fonts, came
out in two renderings in light, 7 and 13 times, and with the DevTools LayerTree domain on in the
one the committed baseline refused, 20 times of 20. Every difference was at x 832 or right of
it, which is the main column's left edge plus one 512 px tile, and main's build of that page
varied the same way on the other side of that edge. With the flag the same 20 shots gave one
rendering in light and one in dark, and the same two with LayerTree on.
The flag changes what is captured, not what is compared: the spec's comparison and its
tolerance are as before.

`visualProjects`:
The containerised visual review: one row per page of `e2e/review-routes.ts`'s shot set, each
comparing that page against a committed baseline in light and in dark, and the pages a phone
width rearranges once more in that viewport (e2e/visual.e2e.ts).
Both projects run that one spec and split its rows by the ` @phone` tag its phone rows carry,
the tag the suite already selects phone rows by (`phoneTagged` in `e2e/playwright.config.ts`): `visual-phone` greps
it and `visual` inverts it, so every row runs under exactly one project and reads the
baseline directory of that project alone. Each also names ` @phone-only` on its own side of
that split, so a phone row written here with that tag alone lands in `visual-phone` rather
than in both projects at once; no row of this spec carries it today.
A baseline a person takes and a baseline CI compares must be the same rendering, so both
projects run inside the pinned Playwright image and nowhere else: `e2e/visual-run.sh` seeds on
the host, starts that container and runs exactly these two projects in it. A run outside the
container reaches the rows, and every one of them skips itself, because the host's browser
builds, fonts and GPU stack are not the image's and its shots would be a different rendering
of the same page (the skip and its message are in the spec).
They are declared unconditionally, never behind the variable that turns the rows on.
`e2e/__tests__/row-configurations.test.ts` lists `e2e/playwright.config.ts` in a subprocess whose environment
is cut to `HOME`, `PATH` and `DISPATCH_E2E_PROCESSES`, so a project declared only when a
variable is set is invisible to that guard: its rows would never be checked for a duplicate
configuration while the test still read green.
They sit after `aloneProjects` in a group of their own rather than among the parallel
projects, because `parallelProjects` in `e2e/playwright.config.ts` is the projects that run as wide as the run's own
workers and each of these caps its own workers at one, for the reason below.
`workers: 1`, which Playwright takes per project: these rows compare images, and two of them
drawing at once on one machine is the contention that makes a comparison read a half-drawn
frame. `retries: 0`, against the one retry the run takes on CI, for a reason of their own: a
screenshot comparison that fails and then passes is a tolerance that is too tight or a page
that is not settled, and either one is the thing this layer exists to find, so it is reported
as a failure rather than as a flake.

`snapshotPathTemplate`:
A baseline is an input a person reads in a review, not an output of a row, so these files
live beside the suite at `e2e/__screenshots__/<project>/<route>-<scheme>.png` and are
committed - the one place in this suite a spec's file is not under `testInfo.outputPath()`.
The template carries no `{platform}` segment, which the
default template adds: every shot is taken in the one pinned Linux image, so the segment
would say the same thing on every file and in the name of each the route and the scheme
are what a reader is looking for.

`stubProjects`:
The stubbed layer: a real browser against a recording of the API (e2e/stub/).
It is declared unconditionally, like `visualProjects` in `e2e/playwright.config.ts` (the paragraph of `visualProjects`) and for the same reason: the guard
that finds a row running twice in one configuration lists `e2e/playwright.config.ts` in a subprocess whose
environment is cut to `HOME`, `PATH` and `DISPATCH_E2E_PROCESSES`
(e2e/__tests__/row-configurations.test.ts), so a project declared only when a variable is set
would be invisible to it.
Its origin is its own, a static file server over `web/dist` rather than a Dispatch server
(e2e/stub/origin.ts), which is also what gives it a configuration key of its own: `chromium`
runs the same engine at the same viewport, and the origin is what tells the two apart.
`testIgnore: []` because `e2e/playwright.config.ts`'s own `testIgnore` holds `stubSpecs`, to keep a project
that names neither selector from picking these rows up; a project's `testIgnore` replaces this
one's, so the empty array is what lets these rows reach the project that exists for them.
Recording (`DISPATCH_E2E_STUB_RECORD=1`) is the one run where these rows meet the real stack:
the project takes the harness's base URL, the static server is not started, and each row writes
what it fetched (e2e/stub/stub-test.ts).
`retries: 0` on both, for two reasons of this layer's own. On replay a stubbed row reaches
no server, no database and no fake: its answers come from a committed file, so a row that
fails once and passes once is not a flake to be retried past but a defect of the recording,
the page or the row, and the lane should say so. A recording run does reach the real
harness, and it takes no retry either, deliberately: it is the run that writes what every
later replay reads, so a row that only passed on a second attempt would commit whatever
that attempt happened to fetch. And the dead-recording guard
(`deadRecordingGuard`, e2e/stub/stub-test.ts) would otherwise be retried away: measured in
this issue's pod, Playwright re-runs a row that called `test.skip` without running its
fixtures at all, so the guard's refusal is raised on the first attempt and never on the
retry, and the run reports the row flaky and exits 0.

`stub-phone`:
The phone half, which `iphone` is to `chromium`, and exactly that: `stub` runs every stub
row as `chromium` runs every row of the suite, and this one greps the `@phone` tag as
`iphone` does. `stub` does **not** invert the tag, which it did until a review read the
three rows that cost: a `@phone` row that `chromium` ran at the desktop width lost that
case in the move, and a moved row has to assert what it asserted before. A row that is a
phone row alone carries ` @phone-only` beside its `@phone`, which this project greps and
`stub` inverts - the second tag, and not the first, is the one a desktop project may
invert. Those rows used to say it in their own bodies instead, with a `test.skip` against
`testInfo.project.name`, so `stub` scheduled a row it was never going to run.

`testIgnore`:
The projects in `e2e/playwright.config.ts` that name no `testIgnore` of their own inherit this one. `stubSpecs` is
here so that a project which names neither selector never picks a stubbed row up: the `stub`
project names `testIgnore: []`, which is what lets those rows reach it.

`fullyParallel`:
Every row is independent: it empties its stack's database and fake listeners itself
(e2e/seed.ts), and a worker never runs two rows at once, so rows of one file may run in
different stacks. A file whose rows must run in order says so itself, with
`test.describe.configure({ mode: "serial" })` and the reason.

`workers`:
One worker by default, where Playwright's own default is half the machine's cores. A worker
costs a whole stack - a Postgres, a Go server and three to six fake listeners
(e2e/harness-pool.ts) - so a 16-core workstation would otherwise start eight of them before
its first row. CI names its own `--workers`, which `globalSetup` reads as `config.workers`
and starts that many stacks for.

`retries`:
One retry on CI, none locally. A row that fails once and passes on the retry is reported
`flaky` rather than failed, which is what the merged report of the dispatch-browser lane
publishes its flake rate from. Locally a retry would hide a failure the developer is looking
at, and `bun run e2e` is read as pass or fail. This is the value of every project that sets
none of its own: the three `-alone` projects, `chromium-bus`, the two `visual` ones, the two
stubbed ones and the multiprocess one each set `retries: 0`, each for a reason its own
paragraph gives.

`reporter`:
`failure-reporter.ts` writes nothing and prints nothing, and is the one way `globalTeardown`
learns how this run's rows ended, which is what decides whether its stack logs are kept
(e2e/run-outcome.ts says why no other way reaches it). It is in every run that takes this
list - and a `--reporter` on the command line REPLACES this list rather than adding to it,
which is why a run given one keeps its logs whatever it did, and why
.github/scripts/dispatch-browser-shard-suite.sh and dispatch-browser-alone-suite.sh name
this file in theirs. `shard-reporter.ts` does nothing in a run without `--shard`, and in one
with it places the rows on the legs by measured row time in place of Playwright's split by
count (e2e/shard-split.ts says why), so a local `--shard` run holds the rows the CI leg of
that number holds; the shard job names it in its own list for the same reason as above. With
E2E_MEASURE_FILE set, the timing fixture's reporter writes one row per test beside the list
reporter's own output (e2e/measure-reporter.ts); without it the run is untouched.

`trace`:
One value for both runs. `retain-on-first-failure` records the first attempt and keeps it
when that attempt failed (`mode === "retain-on-first-failure" && this._testInfo.retry
=== 0`, node_modules/.bun/playwright@1.64.1/node_modules/playwright/lib/worker/
workerProcessEntry.js:554), so a flaky row carries the trace of the attempt that failed,
which is the one that explains it. `on-first-retry` records on the retry alone (:550,
`retry === 1`), and a row is flaky exactly when its retry passed, so that mode would keep
a trace of a green run and leave the failure none. Locally, with `retries: 0`, the first
attempt is the only attempt, so this is the `retain-on-failure` the suite had before.
Recording every first attempt leaves each worker's trace files in its artifacts directory
(`<outputDir>/.playwright-artifacts-<n>/traces`) until the worker exits: about 5,500 files
after a hundred rows. Playwright 1.64.1's runner removed them before it let the worker's
stop end, and timed that wait by heartbeats of a worker that had already exited, so a slow
disk printed "worker-<n> process did not exit within 300000ms after stop" for a worker that
had exited. patches/playwright@1.64.1.patch removes them in the background instead, and
e2e/__tests__/playwright-worker-exit.test.ts holds that.

`globalSetup`:
Starts this run's stacks and checks each of them before any row (e2e/global-setup.ts), and
stops them afterwards (e2e/global-teardown.ts). Both hooks are declared for every run,
including the two that start nothing - the stubbed layer alone, and a run against servers a
person started - because that decision is the hook's own, which is where a reader now finds
it. A deployed run starts a stack of the fakes alone, and the hook says why.

`webServer`:
The one server `e2e/playwright.config.ts` declares itself, and it serves files: the built SPA, for the
stubbed layer's own origin (e2e/stub/static-server.ts). The harness is the pool's, which
`globalSetup` starts (e2e/harness-pool.ts).
It is declared for a run that holds a stubbed row and for no other (e2e/stub/selection.ts
says which runs those are and why the question has to be asked at all).
`reuseExistingServer: false`, deliberately, and it is the one thing that makes the fixed
port safe. The port has to be fixed because Playwright polls a URL before the command it
starts exists; reusing whatever answers it would let a second checkout on one machine
replay this one's rows against that one's `web/dist`, silently, since the probe only asks
for a document every build serves. Refusing instead makes the collision a message:
Playwright says the port is in use and names it, and `DISPATCH_E2E_STUB_PORT` moves this
run off it.

`cwd`:
Playwright runs a `webServer` command in the config's own directory, and every
command of this package is written from the package root, as `package.json`'s
scripts are.

`projects`:
A deployed run (`PLAYWRIGHT_BASE_URL`, `bun run e2e:deployed`) gets no stub project at
all: the stubbed layer replays a recording against a build this checkout made, so against
a deployed server it would prove nothing about either, and `e2e:deployed` names no project
and builds no `web/dist` to serve. `stub.declared` is that answer, and `holdsStubRow`
in `webServer` (`e2e/playwright.config.ts`) is built on the same one, so a server can never start for a project this list leaves
out, nor a project be declared with no server to answer it.
Both visual projects (`visualProjects`) are declared in every run, as the paragraph of `visualProjects` says.
