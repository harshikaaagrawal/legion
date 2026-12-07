# Envoy diagnostic scripts

## e2e-local.sh

Runs the local listener against a throwaway NATS server it builds and runs
itself (`internal/testnats/cmd/natsd`), so it needs no container runtime. It
posts signed public GitHub fixtures and a three-paragraph direct message,
checks the one-warning response for a never-seen GitHub repository, reads the
registered session back by id from `/v1/registry/<session_id>` and an id that
never registered as `404 {"error":"no live session <id>; this listener does
not know when it last registered","state":"gone"}` — dispatch://INFRA-392 puts
the state the refusal was decided on beside the kept `no live session <id>`
prefix, with a `last_seen` only when this listener still remembers a
registration, and, when it remembers none, those words in its place rather
than a missing field, so a sender can tell a session this listener watched
reach the gone horizon from one it has never heard of — rejects an unheld
role publish before claiming it for a stand-in session that takes every
delivery from its own NATS consumer, refuses a registration naming a port,
captures the raw notification envelopes, and proves that the shared TypeScript
renderer prints the full direct message once, with no separate summary line
repeating its first line.

The script checks the INFO caller record for the accepted direct send and the
WARN records for a send to an unknown session and a role publish without a
source session. It matches the route, the target session or topic, and the
outcome and HTTP status in `listener.log`. Each record carries a generated
`request_id`, the loopback `peer` address and port, and `credential: "none"`.
None carries a message, payload, payload summary, or payload reference.
The response and bus-envelope checks still verify the message contents.

When NATS stops, the listener refuses a send with `503`,
`{"error":"envoy: the message bus did not answer: …"}` and `Retry-After: 1`.
The script checks the refusal over curl and through `createEnvoyClient` within
the client's five-second deadline. The client raises an
`EnvoySendUnconfirmedError` with its resend key and the listener's 503
`EnvoyApiError`, rather than timing out. This step runs last because it stops
the run's NATS.

```bash
packages/envoy/scripts/e2e-local.sh
```

The run writes its reusable evidence to `packages/envoy/out/e2e/`:

- `envelopes.jsonl` — raw NATS envelope frames
- `session-frames.jsonl` — the envelopes the session took from its own consumer
- `rendered-ts.txt` — `renderInbound` output for every envelope
- `listener.log` — the listener's own log, including one record per send and publish
- `absent-session-response.json` — the 404 body naming the session nothing registered
- `bus-down-send-response.json`, `bus-down-send-headers.txt`,
  `bus-down-send-result.txt` — the bus-down 503 body, its headers, and its
  status and `time_total`
- `bus-down-client-error.json` — the `EnvoySendUnconfirmedError` the real client raised for it

The OS chooses the NATS and listener ports, and each URL is built from the port
its own process reports. `E2E_NATS_PORT` or `E2E_PORT` sets a port explicitly:
it is used as given, and one already in use fails the run with `address already
in use`. The session opens no port: it registers with none, which a listener
now refuses above 0, and takes its messages from its own NATS consumer. The
NATS server is a process of this checkout's own build, stopped on exit with the
listener and the two fake clients. CI runs it as the `envoy-e2e-local` job of
`.github/workflows/ci.yaml` on every change its `envoy_e2e_local` filter matches.

## e2e-refill.sh

Proves on the real listener and a NATS server of its own (`internal/testnats/cmd/natsd`, its file
store under the output directory) that the listener keeps its copy of a bucket while it reads the
bucket again, and that its two list routes refuse, with no active-sessions sample, while it cannot
stand behind that copy (INFRA-261). `internal/testnats/cmd/refillrig` does the work a shell cannot
do quickly: it seeds the session and interest buckets, through the listener's
`POST /v1/interests/subscribe` and straight into the buckets, deletes and recreates a bucket,
polls `GET /v1/sessions`, `GET /v1/interests/` and `/metrics` as fast as they answer, and judges
each scenario from those polls beside the listener's own log lines.

```bash
packages/envoy/scripts/e2e-refill.sh [--scenario reread|interrupt|refuse|recreate-live|all]
```

The listener's watcher reads its bucket's stream every 2 s, so it finds a recreated bucket itself
and starts the read of the new bucket at once. The `reread` and `interrupt` scenarios observe that
read of a whole bucket, so the rig stops the listener (`SIGSTOP`) while it deletes, creates and
fills the bucket, and continues it once the bucket is full, just after a tick of the listener's
30 s self-health monitor, so no tick falls while the listener is stopped.

- `reread`: registers 3,000 `old` and 3,000 `both` sessions, then recreates the session bucket
  holding `both` with changed titles and 3,000 `new`, the interest bucket the same way with changed
  directories, and the session bucket again with the very records it holds (only its creation time
  changes). Each new bucket carries 100,000 delete markers among its records, so the read outlasts
  many list answers. Every `old` and `both` row must be listed until the read's completed
  `cache warm-up` line, a delivered row never goes back, and the list is exactly the bucket after
  it.
- `interrupt`: on a 41,000-record session bucket, stops NATS the moment the read of the new bucket
  begins (its `bucket was recreated; its cache is re-read` line), either with `SIGSTOP` until the
  scan times out (or the watcher ends) and then `SIGCONT`, or with `SIGKILL` and a restart
  (`--interrupt-by stop|restart`, both by default). Nothing may be removed until a later read,
  which the listener starts itself, completes and sweeps; the verdict names which incomplete
  outcome the log shows.
- `recreate-live`: recreates the session bucket under a running listener, 26 to 28 s before a
  self-health tick, so the tick cannot be what reads it, in two shapes: an old stream shorter than
  the new one, and one longer (the old bucket's records written three times). The old bucket has a
  60 s `MaxAge` (the listener adopts a bucket's), 1,000 `same` and 1,000 `chg` sessions, and `hb`,
  whose old record expires 3.5 s after the recreate; the new one holds `same` unchanged, `chg` with
  changed titles, 1,000 `new` and `hb` renewed. The recreate lands between two of the watcher's
  stream probes, and NATS is stopped for 4 s from the watcher's `bucket was recreated under its
  watcher` line, so `hb`'s old record expires after the copy stopped following and before the read
  delivers its renewal. Each shape passes when the watcher logs that finding and completes the read
  of the new bucket before the tick, with no self-health failure or rebuild; every `GET
  /v1/sessions` answer lists every record of the old copy, `hb` included, until the read completes;
  none answered before a line says the copy stopped following lists records only the new bucket has
  while lacking others it held (a consumer nats.go moved onto the new stream resumes past the
  sequences the old one covered); and once the read and the fill are done the list is exactly the
  new bucket. A listener that finds a recreate only by the self-health tick's `Check` fails both
  shapes: the longer one shows nothing of the new bucket before the tick, the shorter one part of
  it. `refillrig recreate -fill-log` records when each record of the fill was acknowledged, so a
  read that begins before the fill is done is judged against what the bucket held. NATS sends the
  first 2 MB of the new bucket at once, without waiting for the listener (the push consumer's
  flow-control window). In an agent pod with 2 CPUs it had sent all 3,001 records about 18 ms after
  the read began, and the stop on the finding line came 0.2 to 24 ms after that line. A stop that
  comes after the send holds nothing back, and the shape is `INVALID`: the one at 24 ms was. So a
  shape that is `INVALID` runs again on a fresh NATS and listener, up to three attempts in all, with
  a later attempt's evidence in `recreate-live/<shape>-attempt-<n>`. A missed window is never a
  pass, so another attempt changes no judgement. A `PASS` or `FAIL` on a later attempt says so and
  quotes the `INVALID` reason of each earlier attempt. Three `INVALID` attempts give `INVALID`, with
  all three reasons.
- `refuse`: a start on 40,000-record buckets, where every list answer is the refilling `503` with
  `Retry-After: 5` or the whole bucket and no gauge has a sample while its list refuses; NATS down
  past the 2-minute stale bound, where both lists answer the refilling `503` and `/metrics` has
  neither gauge's sample, then a complete `200` within 30 s of NATS's return with both gauges equal
  to the lists; and empty buckets, which answer `200 []` and `0` samples. The outage waits out the
  real bound, which the listener has no setting for, so the scenario takes about four minutes.
  `--during-refuse <command>` runs while both lists refuse and `--after-refuse <command>` once they
  are whole again, each with `bash -c`, `ENVOY_URL` and `REFILL_RIG_ROLE`, `REFILL_RIG_HOLDER` (a
  registered session whose topics make it that role's holder), `REFILL_RIG_SESSIONS` and
  `REFILL_RIG_DIR` exported, so another client (an MCP host, Dispatch) is checked in the same
  window; their output is in `refuse/during-refuse.log` and `refuse/after-refuse.log`.

Each scenario prints `verdict <scenario> PASS <what it saw>`, `FAIL <reason>`, or
`INVALID <reason>` when the run missed the window it was there to observe (no poll inside the read,
a scan that finished before the interruption, a read that began before the bucket was filled, a
self-health tick inside the read of `recreate-live`), which is never a pass. `recreate-live` runs an
`INVALID` shape again, up to three attempts (above). It exits 0 when every verdict passes, 1 on a
`FAIL`, and 4 on an `INVALID` with no `FAIL`. `--listener-bin` and `--natsd-bin` run other builds,
such as the merge base's for a negative control. The evidence (each scenario's listener and NATS
logs and every poll, one JSON line each) goes to `--out` (default `$TMPDIR/envoy-e2e-refill`).
`E2E_REFILL_NATS_PORT` (14232) and `E2E_REFILL_PORT` (19030) move the ports.

A record's set and variant are in what the listener keeps of it: the session id names the set, a
session row's title (`refill <set> <index> v<n>`) and an interest row's directory
(`/refill/<set>/v<n>`) name the variant. The listener drops a registration's topic that no stream
subject captures, so no seeded record carries its variant in a topic. `refillrig register` asks for
each session's own consumer, as a plugin does: the listener refuses a registration that asks for
none unless it comes from `@sjawhar/pi-envoy` 14.1.0 or later, and the rig names no plugin.

A full run takes about ten minutes. CI runs it as the `envoy-refill` job of
`.github/workflows/ci.yaml` on every change its `envoy_refill` filter matches.

## dev-airlock.sh

Brings up the whole local surface the airlock's checks run on, with no container
runtime and no cluster, and prints the exports a check needs. It runs
`dev-broker.sh` for Postgres, `dev-oidc-issuer`, the six built binaries and that
script's own broker, and reads what it printed, rather than starting any of that a
second time. On top it starts a `cmd/dev-proxy-stands` of its own (the stand-in
services S and T, the GitHub, Google and Microsoft endpoints and the AWS service, the `ca` stand,
the stand-in of Certificate Authority Service, and the anthropic kind's Admin API at
`api.anthropic.com` with the IAM `generateIdToken` and Anthropic token exchange the broker mints
its tokens at), which is a second such process: `dev-broker.sh` starts one too, for the GitHub its
own `github-app` secrets mint at, and this script points nothing at that one. It then writes a
profiles file (`BROKER_PROFILES_FILE`, in the kinds form: a `kinds` list of a test kind for each
stand-in and the `anthropic` kind as the deployment writes it, the `github-app` secret's profile,
`AIRLOCK_PLAIN_GITHUB` of an untagged copy of that App, and the narrowed anthropic secret's
profile) and a memory store whose secrets each name their kind in a `proxy` tag, gives the
`ca` stand the profiles file's hosts as its policy, starts **two** broker processes on a database
of their own with the whole `BROKER_AIRLOCK_*` block and the proxy chain's settings, puts one TCP
front
over both brokers' API ports and one over both proxy ports (`dev-airlock-stands
front`, round-robin per connection), and enrols one pod session the way the Legion
daemon does — a service login at `POST /v1/launcher-credentials/token`, then
`POST /v1/enrollments` of kind `pod` — so `agent-secrets self` answers `kind: pod`.
It keeps that session's lease alive for as long as it runs, with the renewer the
Legion worker shim gives a pod: `agent-secrets renew --pod-token-file` on the pod
token `dev-oidc-issuer` rewrites in place. The broker ends a session whose lease
(`BROKER_LEASE_SECONDS`, 900 seconds by default) passes unrenewed, and every grant
of it with it, so without the renewer a check that holds a grant for longer would
have its calls refused 407 midway.

Each broker takes its proxy's intermediate from the `ca` stand (`BROKER_PROXY_CA_POOL`,
`BROKER_PROXY_TEST_CA_URL`), as a production pod takes it from its pool, and the script
waits for each broker's `proxy intermediate` line: every call a check makes through the
proxy verifies a chain of test root, test intermediate and leaf. `AIRLOCK_CA_CERT_FILE`
is a file of the stack's two roots, that test root and the stands' own authority, which
a client of the stack trusts; `PROXY_ROOT_FILE` is the test root alone. The brokers and
the `ca` stand date their certificates by one clock file, `PROXY_CLOCK_OFFSET_FILE`
(`BROKER_PROXY_TEST_CLOCK_OFFSET_FILE`), which holds `0s` until a check writes another Go
duration into it. `PROXY_CA_URL` and `PROXY_CA_POOL` name the stand and the pool,
`PROXY_STANDS_CA_CERT_FILE` and `PROXY_STANDS_CA_KEY_FILE` the stands' own authority, which
a check can mount as a broker's self-signed pair.

```bash
DEV_BROKER_POSTGRES_URL="$LEGION_TEST_PG_DSN" packages/envoy/scripts/dev-airlock.sh
```

Everything it makes lives under `${TMPDIR:-/tmp}`, as `dev-broker.sh`'s work
directory now does. Each bound host (`s.airlock.test` and the rest) listens on port
443 of a loopback address of its own, because the airlock refuses a request whose
`Host` header is not its CONNECT target and a client writes the port into that
header for every port but 443. The airlock's secrets are owned by the service the
enrolled pod runs as, so its requests for them are granted at once; the
`azure-login` secret and the two `anthropic-federation` secrets
(`AIRLOCK_ANTHROPIC_NARROWED`, `proxy-narrowed=true` with one profile of the kind's three
`allow` rows, and `AIRLOCK_ANTHROPIC_KIND`, with none) are human tier, and the exports
name the approver and the sign-in URL a check approves them with. `api.anthropic.com`
resolves to the Admin API stand on 127.0.0.6 (`BROKER_AIRLOCK_TEST_RESOLVE`), and the
broker mints at the IAM and token exchange stands (`BROKER_AIRLOCK_TEST_IAM_CREDENTIALS_URL`,
`BROKER_AIRLOCK_TEST_ANTHROPIC_TOKEN_URL`); a POST of `{"expires_in": <seconds>}` to
`AIRLOCK_ANTHROPIC_ANSWER_URL` changes the lifetime the exchange answers.

Options: `--keep-values` and `--no-kind`, the two negative controls
(`BROKER_AIRLOCK_TEST_KEEP_VALUES` and `BROKER_AIRLOCK_TEST_NO_KIND`),
`--idle-seconds N` (`BROKER_AIRLOCK_IDLE_SECONDS`; check k9's control sets 60),
`--one-broker`, and `--help`. A usage error exits 2.

`dev-airlock.test.sh` proves the driver's own decisions behind fake binaries — the
work directories under `TMPDIR`, two brokers with the whole airlock block on one
database, each taking its intermediate from the `ca` stand on the one clock file, the stand's
policy given before the brokers start, the file of both roots, the profiles file in the kinds form
with every secret but the plain App behind a kind of it by its `proxy` tag, the `anthropic` kind as
the spec writes it and its two secrets tagged and bound, one front over each pair of ports, the
options reaching the brokers, the enrolment written beside the session key, the session's renewer,
the usage error, and the cleanup stopping everything it started — with no real Postgres, no network
and no Go build; CI runs it in the `envoy-go-checks` job
(`.github/workflows/ci-job-envoy-go-checks.yaml`).

`dev-airlock-lease.test.sh` proves the renewer works on the real stack: it starts
the stack with one broker and `BROKER_LEASE_SECONDS=91`, the shortest lease the
broker starts with at its default sweep, holds one 30-minute grant of
`AIRLOCK_DEMO_TOKEN`, and calls S through the proxy front at once and again three
leases later. Both calls must reach S with the real value, and the session must still
be the one enrolled, with a later lease. It prints a `PASS:` or `FAIL:` line for each
and ends `dev-airlock-lease: passed` or `dev-airlock-lease: failed (<n> of <m>)`. It
needs what `dev-airlock.sh` needs, takes the stack's start plus about five minutes,
and is not part of CI. Without the renewer, the second call is refused 407 "grant is
expired, revoked, or its session ended".

## proxy-chain-check.sh

Runs the checks of the proxy's chain on the local stack (`dev-airlock.sh --one-broker`)
and prints, for each property, what it expected beside what it got, in the same result
block as `judge-check.sh`. It moves the stack's clock by writing `PROXY_CLOCK_OFFSET_FILE`,
so it drives days of a broker's life without a restart, and makes each call at a moved
clock with `openssl s_client` under `agent-secrets`, through the grant's own proxy URL,
verifying the chain the broker presented against the test root alone at that moment
(`-attime`). A step that needs another broker starts one beside the stack's, with the stack
broker's environment (`lib/exec-env.sh`), and points the two fronts at it. The stack's start, its
banner reading and the extra-broker launch are `lib/check-stack.sh`, which `judge-check.sh`
sources too; `judge-check.test.sh` tests that file, with no stack, and that `judge-check.sh`'s
report of a run that evaluated no property says `UNKNOWN` and fails.

```bash
DEV_BROKER_POSTGRES_URL="$LEGION_TEST_PG_DSN" packages/envoy/scripts/proxy-chain-check.sh [k27|k21|compat]
```

- `k27`, the default: the first call's leaf chains through an intermediate to the test root
  and lasts at most 25 hours; at 5 days and 1 minute the broker logs a new intermediate and
  the call succeeds; with the `ca` stand failing from day 4, the leaf at 6 days and 12 hours
  ends no later than the old intermediate; when the stand answers again the broker logs a
  new intermediate; a second process is not ready while the stand fails; a broker rolled onto
  a profiles file with a new host before the stand's policy names it is not ready, and after
  the policy is applied the call to the new host succeeds. Its negative control is a broker
  with `BROKER_PROXY_TEST_RENEWAL_MARGIN=0s`, which at 5 days and 1 minute still signs with its
  first intermediate and logs no renewal.
- `k21`: a broker whose mounted `BROKER_AIRLOCK_CA_CERT_FILE` and `BROKER_AIRLOCK_CA_KEY_FILE`
  are an intermediate and its chain to its root starts, ready, and signs a leaf a client
  verifies against the root alone; its control, the same intermediate with no chain, is
  refused at start.
- `compat`: `agent-secrets` built from a release before the chain (`--old-client-ref`, the
  newest `legion-envoy-v*` tag by default), given a release that carries two roots
  (`BROKER_PROXY_RELEASE_ROOTS_FILE`), writes both into its bundle and reaches S through a broker
  signing under either; its control, a release carrying one root, cannot verify a broker
  signing under the other.

It ends `check <part>: passed`, `check <part>: failed (<n> of <m>)`, or `check <part>: UNKNOWN`
when it evaluated no property, and exits 0 only when every property passed. It needs what
`dev-airlock.sh` needs and openssl 3; `compat` also builds the old client from git. Each bound
host listens on port 443 of a loopback address, so run it where this user may bind 443 and no
other stack holds it (a container's network namespace does). `--keep-stack` leaves the stack
and the run's work directory up.

`proxy-chain-check.test.sh` proves, with no stack, the parts its verdicts rest on: its usage
errors, `call`'s reading of a transcript shaped like `openssl s_client -showcerts` output, holding
a chain made there (the client's exit, the HTTP status, the certificates presented, the leaf's
start and end and the signer's serial), the reading of a broker's `proxy intermediate` lines, the
clock file, and a report
that evaluated nothing saying UNKNOWN. CI runs it in the `envoy-go-checks` job.

## airlock-check.sh

Runs one `before_merge` check of the airlock's verification document
(dispatch://INFRA-1352/artifact/verification-md) end to end and says whether it
passed, so the implementer who records the result and the tester who re-runs it read
the same evidence. It starts the stack the check needs (`dev-airlock.sh`, with the
options that check's negative control asks for), runs the check's steps, runs the
negative control, stops the stack, and prints a result block to paste into `dispatch
result` — what the check expected, what this run observed and what the control did —
then one `PASS:` or `FAIL:` line for each property the check's outcome sentence
names and one for its control, an `UNKNOWN:` or `DEFERRED:` line for a property this
head does not build (no pass), and last `check <id>: passed`, `check <id>: failed
(<n> of <m>)`, or `check <id>: not every property judged (...)`, which exits 3.

```bash
DEV_BROKER_POSTGRES_URL="$LEGION_TEST_PG_DSN" packages/envoy/scripts/airlock-check.sh k3
```

`<id>` is `k1`, `k2`, `k3`, `k4`, `k5`, `k6`, `k7`, `k8`, `k9`, `k15` or `k47`.
`--keep-stack` leaves the stack and the run's work directory up to look at a failure
with, `--help` prints the usage, and a usage error exits 2. `k9` is a long run — ten
minutes of connections and two stacks, about twenty-five minutes in all; `k47` builds
two control brokers and takes about ten; every other check takes a few minutes.

`k8` runs `envoy-broker profiles check <copy> --against <the head's file> --secrets-json
<store list>` on ten copies of the stack's profiles file, the store list being the fake
store's tags in `gcloud secrets list`'s form, since a profile with no `proxy` string takes
its kind from its source's tag and the check answers 3 without them: a kind with no host,
a kind's new host, header and variable, a kind's changed `fields` (an `UNKNOWN:` line: the
named-fields slice builds them), a new row of a kind's `allow`, a new row of a profile's
`allow` inside its kind's, a kind removed, a kind naming a secret, and a file that is no
JSON. The removed kind is run twice: against the store as it is, where a secret still
tagged with that kind is refused and the copy with it, and against the store with that
kind's secrets untagged, where the copy passes and lists the kind removed. It starts a
local broker on each failing copy and reads its refusal, then gives a test key a judge
tag of 1800 seconds and reads the policy load's refusal; the head's file against itself
and the same key at 900 seconds are its control. The pull request half of k8 is the
deployment's.

`k47` is the `anthropic` kind's check: it prints the kind, and for each anthropic
secret approves its grant as the stack's person and sends, with the placeholder as a
Bearer token, the three requests the kind allows and three it refuses, then reads the
Admin API stand's, the IAM stand's and the exchange's records, the broker's call and
mint lines, the command's environment and the release answer. It runs a parent whose
`NO_PROXY` names `api.anthropic.com` (its control, a grant of another kind, keeps the
entry), a new grant whose first call meets an exchange that answers an `expires_in` of
3601, and the rules test on a copy whose kind allows `GET` alone, with
`--secrets-json` built from the fake store's tags. Its two code controls are brokers
built from a copy of this module with one defect put in, the kind's `allow` out of the
decision and the minter's lifetime bound out, started beside the stack's with its
fronts pointed at them. It judges whether the command's environment holds the placeholder
in `ANTHROPIC_ADMIN_TOKEN`. Every call names the stand's loopback address with curl's
`--resolve`, so no call reaches Anthropic.

No line it prints is a credential: a value is compared by its SHA-256 (the first 16
hex digits) and its length, and every line that compares one says so, which is a rule
of the verification document itself.

Four checks need more than the stack. `k1` scans the command's memory, and
`/proc/sys/kernel/yama/ptrace_scope` is 1 in a Legion pod, so only an ancestor of the
command may read its `/proc/<pid>/mem`: the scan is a small Python program
(`scripts/airlock/memscan.py`) that starts `agent-secrets` itself and scans the
descendant it started. `k6` and `k7` drive real clients and the real consumers:
`airlock-clients.sh` below installs `az`, `gcloud`, `pulumi` and `boto3`. `k6` signs
`az` in as an admin `az` command does under its grant (`az login --service-principal`
with the grant's federated token, in a throwaway `AZURE_CONFIG_DIR`). `k7` runs its
GitHub admin and Google Workspace calls under `agent-secrets` itself, and `gcloud`
with the operator's login as its access token file in a throwaway `CLOUDSDK_CONFIG`;
these are the check's own steps. `k7` fetches `shims/gh`, the two scripts it runs and
`gws/accounts.json`, whose read tier it reports, from `sjawhar/dotfiles` at main with
`gh api`. `k15` needs no stack: it builds the Lean model with `lake`, prints its
theorem statements and their axioms, runs the comparison fuzz test for ten minutes,
and runs exactly ten mutants through `airlock-mutants.sh`: verification k15's five Go
mutants and two model mutants, and the kinds slice's `lean-no-widen`, `go-no-widen` and
`go-override-kind-allow-only`. Each must be caught and no other may run.

Before starting `k7`, set these operator inputs. An absent or empty input is a usage
error (exit 2), reported before setup starts, and so is a broker name that is not
uppercase letters, digits and single underscores starting with a letter, the one form
`k7`'s fixtures map to a store id until their secrets take dotted names:

- `AIRLOCK_GCLOUD_SECRET`: the broker name of the operator's gcloud login, which the
  `gcloud` step reads, for example `GCLOUD_OPERATOR`.
- `AIRLOCK_GWS_READ_SECRET`: the broker name of the operator's Google Workspace
  read login, for example `GWS_OPERATOR_READ_OAUTH`.
- `AIRLOCK_GWS_ADMIN_SECRET`: the broker name of the operator's Google Workspace
  administrator login, for example `GWS_OPERATOR_ADMIN_OAUTH`.
- `AIRLOCK_GWS_TIER_KEY`: the account key in `gws/accounts.json` whose
  `tiers.read.command` the check reads, for example `operator`.

The check uses fake login values in its local store, each stored under the name the
broker reads its input's name by (lower-cased, each underscore a hyphen). These inputs
identify the consumer's existing broker names and account; they do not rename the
operator's logins. `bash packages/envoy/scripts/airlock-check.test.sh` calls the k7
fixture, GitHub admin and Google consumer boundary directly under fakes. It checks
required inputs, fake broker rules, store names, the name and reason each nested
`agent-secrets` call asks with, and consumer results without starting a stack, k8's
broker start on its own, k6's login steps (the login, the command's exit status and
the removal of their directory, after a TERM too), k6's az wrapper with an az shim
first on PATH (a shim that looks az up on PATH again must reach the real az, not the
wrapper), `approve_record` against a `python3` stand-in of the broker's approval page: it must post back every `printed` and every `profile_digest` field of a page that prints two records, and the same helper without either is refused 403; the file's own EXIT trap, run in a shell of its own under `set -euo pipefail` with a stand-in that is still running and one that has already exited: the shell must end with its own status, 0 or 1, must have stopped the stand-in, and must remove its work directory. It also runs `k47`'s readers (the kind, the broker's lines, the Admin API stand's and the exchange's records, the token search, the `--secrets-json` list and the two control edits) and `k8`'s copies on fixtures, each with a control the reader must catch, and holds the verdict to exit 3 for a run with an `UNKNOWN:` or `DEFERRED:` property or none judged.

The programs the checks drive are files, not text a run writes out. The three Go
clients are subcommands of `cmd/dev-proxy-stands`, the binary `dev-broker.sh`
builds and `dev-airlock.sh` runs: `probe-private` is `k4`'s private-address probe,
`probe-bound` is `k7`'s call to a bound host, and `load` is `k9`'s load driver and
the plain tunnel its baseline goes through. CI compiles and vets all three with the
rest of that command. The others are under `scripts/airlock/`: `k7-consumers.sh`
(the fixture and Google consumer boundary), `memscan.py`, `k6`'s boto3 steps
(`aws-boto3.py`), `k7`'s Slack poster (`slack.ts`) and `k7`'s git credential helper.

The grant's proxy password and placeholder stay out of a command's arguments, which
every process of the pod reads in `/proc/<pid>/cmdline`. `load` reads the proxy URL from
`--proxy-file` and the bearer from `--header-file`, and refuses `--proxy` and `--header`;
curl reads the proxy from a config (`-K`) and the header from standard input; and `k7`'s
git step reads the proxy from `GIT_CONFIG_*`. Each file is a `<(printf …)` path.

Where a check needs a secret the stack does not hold, the run extends the stack's own
memory store and makes every broker reread it. A control that needs other
profiles or another proxy setting — `k4`'s, which turns the refusal of a loopback address
off for one host — is a second broker process on the stack's own database, authority
and stand-ins with that one setting changed, and the step's `HTTPS_PROXY` pointed at
it. Every broker the run starts of its own — that control's, `k7`'s and the ones `k8`
expects to refuse to start — takes its environment from the running stack broker
(`/proc/<pid>/environ`) with the few variables it must change put in their place, so
none of them can be missing a setting `dev-airlock.sh` gave the stack's. `k7` goes
furthest with that device: its names are the consumers' own and its hosts are the real
services, so its broker has the stack's whole environment with its profiles file, its two
ports and its public URL changed, and both `AGENT_SECRETS_URL` and the grant's proxy
point at it. `k5`'s control is a second stack under `--keep-values`, `k6`'s a second
stack under `--no-kind`, and `k9`'s a second stack under `--idle-seconds 60`.

`k6` approves its own human-tier grant the way a person does: a pod session has no
operator, so the run signs in at the stack's issuer, which signs the approver in with
no page to fill, reads the request's page and posts the decision back with an `Origin`
header and each profile fingerprint the page printed, without which the broker refuses
the approval as one whose profile changed. `k9` runs each broker with `GOMAXPROCS=1`
by exporting it into the environment it starts the stack with, since `dev-airlock.sh`
has no option for it, and reads each
broker's CPU time from `utime` and `stime` in `/proc/<pid>/stat` and its peak memory
from `VmHWM` in `/proc/<pid>/status`, which is the quantity `getrusage` reports as
`ru_maxrss` for a process one can wait on — these two are `dev-airlock.sh`'s children,
not the check's.

It needs bash, curl, jq, go, python3, openssl, node and psql; `k2` and `k7` also need
`gh` (`k2`'s own step and the negative controls of `k2` and `k7` run the
`agent-secrets` of the pinned release before the airlock, `OLD_CLI_DEFAULT_TAG` in the
script, which `AIRLOCK_OLD_CLI_TAG` overrides, and `k7`'s consumer files come from
`sjawhar/dotfiles`), `k6` and `k7` need `bun`,
`wget`, `git`, `uv` and the clients `airlock-clients.sh` installs, `k9` needs `git`,
and `k15` needs `lake` from the Lean toolchain the environment names. Each bound host
listens on one loopback address and port 443, so only one stack runs on a machine at a
time.

## github-profile-check.sh

Runs the end-to-end checks of the broker's GitHub credentials on a local stack of its own: `p1`,
the profiles file served; `p2`, a GitHub profile's token asked for with its permissions cut to
what the installation holds; `p3`, a proxied profile's token kept in the proxy and sent only where
its kind allows; `p4`, a body carrying the removed `github_app` field refused
`GITHUB_APP_FIELD_REMOVED`; `p5`, a dotted App's access words served, its own name refused and a
target outside its accounts refused; and `p6`, the App's own token put only into a `GET` or a
`HEAD` under `/app`. It prints one `PASS` or `FAIL` line for each property they name, then
`all <n> assertions passed` when every one passed, so a reader tells a complete run from a
cut-off one.

```bash
DEV_BROKER_POSTGRES_URL="$LEGION_TEST_PG_DSN" packages/envoy/scripts/github-profile-check.sh
```

It starts `dev-broker.sh`, whose profiles file declares the kind `github` and the namespace
`demo`, names three of its uppercase `github-app` secrets, the two proxied profiles
(`DEMO_GITHUB_READ` and `DEMO_GITHUB_ADMIN_READ`) whose source is `DEMO_GITHUB_APP_PROXIED`, a copy
of `DEMO_GITHUB_APP` tagged `proxy=github`, and `github.demo.app`, the profile of the App's own
token of `github.demo`, a dotted App that serves its five access words with no profile of theirs.
It sets `DEV_BROKER_GITHUB_PERMISSIONS`, so the App's installations hold less than the profiles
and the words ask for, and `DEV_BROKER_PROXIED_GITHUB_IP`, so the stand-in GitHub is served over
TLS on port 443 of a loopback address (`GITHUB_PROFILE_CHECK_GITHUB_IP`, 127.0.0.9 unless set),
where the broker's proxy reaches it as `api.github.test`. It is the one driver that hands the
stand-in an installation map (`dev-airlock-stands --installation-permissions`). It enrols one pod
session of the service that owns the secrets, as the Legion daemon enrols a worker pod.

- `p1` reads the broker's `broker: profiles applied` line, runs `broker profiles check` on the
  stack's file with the store's tags (`--secrets-json`), which reports each profile and the
  namespace `demo` added, and adds an uppercase `github-app` secret no profile names to the store,
  which is refused `PROFILE_REFUSED` naming `github-app-by-name`.
- `p2` reads the token request the stand-in recorded, the broker's left-out lines and the values
  answer's `github_left_out`, drives an empty cut (`PROFILE_MINT_REFUSED`, no token request) and a
  token wider than asked (`MINT_FAILED`, given back).
- `p3` runs a child under each proxied profile: its value, sent straight to the stand-in, is
  refused; its read through the proxy reaches the stand-in with a minted token; a `POST`, which
  the `github` kind's `allow` does not hold, is refused by the proxy and reaches nothing; and the
  stand-in's deploy-key, organization-installations and commit-status routes answer by what the
  cut left in each token.
- `p4` posts a `github_app` body with `curl` to `POST /v1/requests` and
  `POST /v1/grants/{id}/values`.
- `p5` runs `github.demo.read --target acme-org`, whose token request the stand-in records with
  the `read` permissions cut; asks for `github.demo` by its own name, which is refused
  `PROFILE_REFUSED` naming `github-app-by-name` and the five words, `github.demo.push` among
  them, and runs nothing; and asks for `github.demo.push --target other-org`, which is refused
  `TARGET_REFUSED` with no token request to the stand-in.
- `p6` runs a child under `github.demo.app`, as `github.demo.app=DEMO_APP_TOKEN` since a dotted
  name is no shell name and gets no variable of its own: its `GET /app` through the proxy reaches the
  stand-in, which verifies the token as the App's own and answers 200, and its
  `POST /app/installations/<id>/access_tokens` is refused by the proxy, `403 APP_TOKEN_REFUSED`,
  so the stand-in is sent no such call.

No line it prints is a credential: a child prints the status of each call and no part
of any answer, a token read back from the stand-in is printed by its length, and a
refusal is printed as `agent-secrets` wrote it. Every line names the exit or HTTP status
it read. When the stack does not start, or the session cannot be enrolled, it prints one
`UNKNOWN` line saying which and exits 3, since no property was read. It exits 0 when
every property passed, 1 when one did not, and 2 on a usage error; `--keep-stack`
leaves the stack and the run's work directory up to look at a failure with, and
`--help` prints the usage.

Its negative control swaps the broker and drops the namespaces list (and `github.demo.app`) for
it: `DEV_BROKER_BROKER_BIN`, which it passes
to `dev-broker.sh`, names a broker binary that script starts in place of the one it
builds, and a broker built before dotted names fails `p5`, `p6` and the two lines of `p1` that
want the namespace and the reason `github-app-by-name`. Such a broker reads no `namespaces` list,
so the control sets `DEV_BROKER_PROFILES_WITHOUT_NAMESPACES=1` too, which `dev-broker.sh` takes to
write the profiles file without the list and without `github.demo.app`:
`DEV_BROKER_BROKER_BIN=<a broker built before dotted names>
DEV_BROKER_PROFILES_WITHOUT_NAMESPACES=1 scripts/github-profile-check.sh`. It needs bash, curl 7.84 or
later, jq, go and setsid, and a machine that
lets this user bind port 443 of a loopback address, as a Legion pod does; elsewhere the stand-in
cannot bind it and the run is `UNKNOWN`. It takes a few minutes once Go's build cache
holds the stack's binaries; on a cold cache it waits for `dev-broker.sh`'s six builds
under a bound of their own, up to 30 minutes. The stack runs in a session of its own and
is stopped as one process group, so a stop during the build ends that build with the
stack.

## project-secrets-check.sh

Shows on the local stack that a private Dispatch project's secret goes only to a
credential that names the project (R11 of dispatch://INFRA-3862). It starts one
`dev-stack.sh --project-access` run, makes `PRIV` private (owner carol, access list
bob), writes `PRIV_KEY` (tagged `dispatch-project=PRIV`, shared, agent tier, and `proxy=priv`, the kind the stack's profiles file declares) and
`PUB_KEY` (untagged), and drives six callers. For each it runs `agent-secrets request`
of the two secrets and one trade (`packages/cipher-client/scripts/print-trade.ts`,
which prints the token's `project_scope` and `projects` from the broker's
introspection), and prints one `PASS` or `FAIL` line per answer, naming the caller and
the secret. The last line is `project-secrets-check: <n> rows ran, <m> passed`; it
exits 0 only when all 16 rows ran and passed.

```bash
cd packages/envoy && LEGION_TEST_PG_DSN=... bash scripts/project-secrets-check.sh
```

| Caller | What passes |
| --- | --- |
| PRIV's pod (`legion-priv-worker`, mapped to PRIV for carol by its exchange entry) | its trade is `named` with `["PRIV"]`; after `agent-secrets enroll --pod --service legion-priv`, `PRIV_KEY` and `PUB_KEY` are granted |
| carol's session listing PRIV (`AGENT_SECRETS_PROJECTS=PRIV`) on the stack's machine, which no machine registration names | avenue F's refusal (`machine_not_registered` at the trade, `MACHINE_NOT_REGISTERED` at enrollment); before F's check exists, only a `person`-scope token with `["PRIV"]`, and both secrets granted. The line says which branch ran |
| alice's session listing PRIV | her trade is refused (her person cannot see PRIV) and her enrollment is refused `PROJECT_NOT_VISIBLE` |
| carol's session naming nothing | `PUB_KEY` granted, `PRIV_KEY` denied `project-not-named` |
| the machine's own session | its trade names no project, `PUB_KEY` granted, `PRIV_KEY` denied `project-not-named` |
| PRIV's pod behind the airlock | a request through the proxy that spends the `PRIV_KEY` placeholder is served by the bound host (the host's own answer is read); after carol is taken off PRIV and the broker's 30-second K3 cache has passed, the next request's `CONNECT` is refused 407 |

carol and alice each sign in with `agent-secrets login` on a box of their own (a HOME,
key directory, sign-in store and `agent-secrets-helper` each), at the stack's issuer.
Their sessions read no sign-in, so `agent-secrets register --exec` sends them to the
box's helper, which enrolls them under the person's sign-in with the projects the
session listed.

The negative control writes `PRIV_KEY` with no project tag; its `proxy` tag stays. Every caller then gets it,
and the run exits 1 with the line `control: the first caller that got PRIV_KEY although
it should have been refused: <caller>` (on the right stack, carol's session naming
nothing):

```bash
LEGION_TEST_PG_DSN=... bash scripts/project-secrets-check.sh --control untagged
```

Live mode runs the session half against a deployment and writes nothing:

```bash
bash scripts/project-secrets-check.sh --broker-url <broker> --secret <NAME>
```

Its environment names the pod's exchange token (`AGENT_SECRETS_MACHINE_TOKEN_FILE`),
the pod's enrolled key directory (`AGENT_SECRETS_KEY_DIR`), the operator's helper with
its machine login (`AGENT_SECRETS_HELPER_SOCK`), and an account token the broker lists
in `BROKER_API_ACCOUNTS` (`AGENT_SECRETS_ACCOUNT_TOKEN_FILE`), the only caller the
broker lets read a token's introspection. A missing one of the first three exits 2; a
missing account token fails the trade line as `UNKNOWN`. It runs the pod's trade (which
names the project), the pod's request for the secret, and the operator's session
listing that project, which reads F's check as the stack's row does. It takes no
Dispatch URL, since nothing of the session half reads one.

Until avenue A's `DISPATCH_ACCESS_ACCOUNTS` boot setting (t-a-5) and its private-project
switch (t-a-20) are on the branch under test, the run writes Dispatch's rows directly
in place of three of A's routes, reads them back, and says so on its output. The writes
are two functions, each named for the route it stands in for, so each body becomes that
call once the route answers: `standin_patch_access_private` for `PATCH
/api/v1/projects/PRIV/access {"visibility":"private"}` and `PUT
/api/v1/projects/PRIV/access/people/bob@example.com`, and, in the airlock row,
`standin_patch_access_owner` for `PATCH /api/v1/projects/PRIV/access
{"owner":"bob@example.com"}`. The rows need A's schema (`projects.owner`,
`projects.visibility`, `project_access`), so on a Dispatch without it the run stops
before any row with the route the write stands in for.

`scripts/project-secrets-check.test.sh` proves the driver's own decisions with fakes of
`dev-stack.sh`, `agent-secrets`, its helper, `bun`, `psql`, `curl`, `python3` and
`sleep`: each row passes on the right answer and fails naming its caller and secret on
a wrong one, the control fails, a run whose rows matched nothing fails, and live mode
refuses half its options. It needs bash and jq and takes a few seconds. The driver
needs what `dev-stack.sh` needs (Docker included, for the airlock's stands), `bun` with
this repository's packages installed, and a few minutes.

## callout-check.sh

Proves, on the whole local stack behind the NATS auth service, what the hub lets a
connection reach: `check c-callout-live` of the NATS auth service's verification.
`dev-stack.sh --callout` is that stack: natsd behind the auth callout, the service in two
brokers on one database, and the listener and Dispatch connecting as services with the
NATS-audience tokens the issuer writes them. All of what `--callout` adds is in
`lib/callout-stack.sh`, which `dev-stack.sh` sources on every run; without the option each
addition is empty. The check prints one line per property:
a session subscribes its own delivery channel; it is refused another session's, in
nats-server's own words (`Permissions Violation for Subscription to "..."`); a connection
with no credential is refused, and a token neither broker issued is refused (a stand-in token
endpoint plays the other broker), each in nats-server's own `Authorization Violation`, the only
answer `natsprobe` exits 4 for; the hub lists the listener's connection authorized as
`listener/<its machine id>`; and with one broker killed, three new sessions are each
admitted within 2 s, the first counted from the kill. A session opened before the hub has
read the killed broker's close can be routed to the dead replica and refused at the hub's
authorization timeout, so the check opens the first session once the hub lists one
`envoy-broker-callout` connection fewer (both brokers' connections carry that name, with the
broker's build after it when the binary names one), and says how long the drop took. The last
line is `all 6 assertions passed` (exit 0) or `<k> of 6 assertions failed` (exit 1); a probe that
reports nothing reads `UNKNOWN` and fails.

```bash
LEGION_TEST_PG_DSN=postgres://... bash scripts/callout-check.sh   # starts and stops its own stack
# or, in a shell that exported a `dev-stack.sh --callout` banner:
bash scripts/callout-check.sh
```

With nothing exported it starts `dev-stack.sh --callout` itself, passing on its own
arguments (`--database-url`, `--binaries`), and stops it on exit, which drops its
databases; against an exported stack it kills that stack's second broker, which the stack
outlives. Each probe is `natsprobe` (`cmd/natsprobe`), which tries any one subject by
hand too: as a session it trades the stack's pod token for a broker token, as a service
it presents `--service-token-file`, and `--no-credential` presents nothing.
`callout-check.test.sh` holds the verdicts to fakes, including the negative control:
`CALLOUT_CHECK_GRANT_ALL=1`, a service granting every session's channel, fails line 2, and
a hub that never drops the killed broker's connection fails line 6.

## backend-count.sh

Counts, for each test it names, the runs that passed on each store the registry holds: the
test's own subtest of each store (`onEachStore`, `cmd/cipher/store_rig_test.go`), so a store or
use change cannot pass on one store alone. The stores are the base names of the registry's files,
`internal/cipher/secretstore/backends/*.go` other than `backends.go` and the tests; a registry
with none prints `UNKNOWN: no registry file` and exits 1.

```bash
packages/envoy/scripts/backend-count.sh PACKAGE... -- TEST...
```

It runs only the named tests in only the named packages, `go test -json -count=1 -timeout 5m
-run '^(TEST|…)$' PACKAGE...`, each package a `./` path under `packages/envoy`, and prints
`TEST aws=N gcp=M memory=K` for each, then `go_test_exit=E`. It exits 1 when no package or no
test is named, when a package is not a `./` path, when a name is not a Go test name, when a named
test has no passing run on some store (a test in none of the named packages included), or when go
test failed. It counts only the tests it names, so another test's store subtests cannot stand in
for a new test's.
`GO_TEST_SKIP` is go test's `-skip` pattern: the negative control
`GO_TEST_SKIP='^(TestA|TestB)$/^memory$'` makes both lines read `memory=0` and the run exit 1.
`backend-count.test.sh` holds it to that behind a stub `go` on `PATH`, which `envoy-go-checks`
runs as "Count test for backend-count.sh": a named test with no memory pass fails naming memory,
and a registry directory with no store file (`BACKEND_COUNT_REGISTRY`) is `UNKNOWN`.
`GO_TEST_TIMEOUT` replaces the 5-minute `-timeout`, which `ci.yaml`'s `envoy-go` job counts
in its time budget; the job runs it as "Count the store-form rows on each backend", over
`./cmd/cipher/` and `./internal/cipher/api/`, as those tests' one run: the job's unit
step skips them by name (`BACKEND_COUNT_TESTS` in `.github/scripts/ci_job_reads.py`).
On CI the counter also keeps its report in `$RUNNER_TEMP/go-test-events/backend-count-*.jsonl`,
one file per run for the job's artifact. Locally it deletes the temporary report on exit.

## database-skips.sh

The one skip counter of the module's database-backed packages: it runs `go test -json` and
counts the tests that skipped, and fails on any. A database suite skips, which go test counts
as a pass and prints nothing for without `-v`, when its variable is unset, and a `t.Skip`
left in one skips it with the variable set.

```bash
BROKER_TEST_DATABASE_URL=postgres://… packages/envoy/scripts/database-skips.sh
DISPATCH_TEST_DATABASE_URL=postgres://… BROKER_TEST_DATABASE_URL=postgres://… \
  packages/envoy/scripts/database-skips.sh --var DISPATCH_TEST_DATABASE_URL \
  --var BROKER_TEST_DATABASE_URL --race --timeout 70m '-run=^(TestA|TestB)$' ./internal/dispatch/api/
packages/envoy/scripts/database-skips.sh --report REPORT.json [PACKAGE...]
```

A `PACKAGE` is a pattern under `packages/envoy`, `./dir/` or `./dir/...`. With none it runs
its default table, `./internal/cipher/...` and `./cmd/cipherd/`, less the packages its
`DEFAULT_EXCEPT` takes out of them: the race lane's packages under the broker's tree, of which the
auth service's `natscallout`, which opens no database, is the one today (`DATABASE_SKIPS_PATTERN`
in `.github/scripts/ci_job_reads.py`, which refuses the script when `DEFAULT_EXCEPT` says
anything else). That is one `go test -json -count=1 -timeout 15m` from `packages/envoy`, then it
reads that report. `--var NAME` names a variable the packages need, and repeats; with none it is
`BROKER_TEST_DATABASE_URL`. A named variable that is unset or empty prints
`database_skips=UNKNOWN` naming it, and nothing runs.
`--race` adds `-race`, and `--timeout D` replaces the `-timeout`, as `GO_TEST_TIMEOUT` does
when `--timeout` is not given; it bounds each package's test binary and not the run, since
the packages run several at a time, so one that starts late ends later. `--skip PATTERN` adds
go test's `-skip`; go test reports nothing for a test it leaves out, so that test is neither
run nor counted as a skip. `--count-table` runs every `PACKAGE` and counts the skips of the
default table's packages among them alone; the others' skips are not counted and they are not
held to showing a run, but a failure of theirs fails go test and so the count. A run whose
packages hold none of the table's prints `database_skips=NONE`, not a zero, and passes or fails
on go test's result. `-run=PATTERN` adds go test's `-run`, in the one shape `.github/scripts/go_legs.py`
prints for a leg that runs a group of a package's tests, `^(Name|Name|…)$`, each alternative a
whole test name: `Test`, `Fuzz` or `Example`, then no whitespace and no regex metacharacter, the
rule `go_legs.py`'s `TEST_NAME` lists tests by. An `EXPECTED_SKIPS` line whose test the package
still has (`go test -list .` under the run's flags) and the pattern leaves out is another leg's
and is not held; a line whose test the package no longer has is held, and reads UNKNOWN, in every
leg. Any other `-run` shape (`^(.*)$`, `^(A)|(B)$`, a bare name) is refused as a usage error
before any test runs. `--report` reads a `go test -json` report instead and runs nothing, and
refuses the six options that shape a run (`--var`, `--race`, `--timeout`, `--skip`,
`--count-table`, `-run`).
On CI each test run also keeps an exact copy of its report in
`$RUNNER_TEMP/go-test-events/database-skips-*.jsonl` for the job's artifact. Locally the
temporary report is deleted on exit. `--report` writes no events file.

It names the packages as `go list` does under the run's own flags, so a pattern spelled
`./cmd/./cipherd/` counts the package it runs. It prints `SKIP PACKAGE TEST` for each skip of a
listed package, then `database_skips=N` and, for a run of its own, `go_test_exit=E`. The tests
`EXPECTED_SKIPS` names in the script skip by their own design in every CI run, which sets the
database variables and none of what those tests need (a corpus, a seeded database, a built
Lean model, the timing lane's `DISPATCH_BENCH_TIMING`), and are not counted; each line gives
its reason, and a line without one
is refused. A report that is missing or empty, one in which a listed package with test files
holds no test that passed or failed (its tests all skipped, or its `TestMain` returned before
it ran them), and an `EXPECTED_SKIPS` line whose package is listed but whose test the report
does not hold, print `database_skips=UNKNOWN`, name what could not be read, and exit 1. A
failed test fails the count, read from a report as in a run. It exits 0 only when tests ran,
none skipped but the expected ones, none failed, and go test passed. A failure prints, on
stderr, each failed test, each test a failed package never finished, that package's output
from its first `panic: ` on, that of its tests that did not pass, and any line test2json files
under a test after that test's own `--- PASS` or `--- SKIP` (a timed-out binary's goroutine
dump and a data race report among them), the build output and, for a run of its own, go test's
stderr. A run of its own also prints each package's `pass|fail PACKAGE <seconds>s` on stderr.

`ci.yaml`'s `envoy-go` job runs its unit legs through it as "Unit test envoy Go package", each
over the packages `.github/go-legs.yaml` lists for that leg, with `--timeout 20m`, `--skip` of
the web display fixture's two tests, which `envoy-go-build` runs, of the five that
`envoy-go-skips`' "Count the store-form rows on each backend" runs (`backend-count.sh`, above),
and of the 45 rows whose bound is on time, which `envoy-go-alone` runs on a runner nothing else
loads (`UNIT_ALONE_TESTS` in `.github/scripts/ci_job_reads.py`), `--count-table`, and a step
limit of its own (`timeout-minutes: 30`) that its time budget counts; one go test a leg lets the
broker's packages share its `-p` slots with the rest of the leg.
`envoy-go-race-api` runs the Dispatch API through it in three legs, each piping its group's
`-run=^(…)$` and `./internal/dispatch/api/` into the second line above's options.
`database-skips.test.sh` holds it to eight controls, which `envoy-go-skips` runs as "Test the
database skip counter": a skip planted through a Go overlay in `./internal/cipher/api/`,
`./cmd/cipherd/` and `./internal/dispatch/api/` is counted; either variable unset or empty is
UNKNOWN; a report that shows no run (no test ran, only expected skips ran, or one package ran
none) is UNKNOWN, a failed test fails, a race report filed under a passed subtest is printed, and
a skip in a package spelled other than canonically is counted;
`--timeout 1s` ends a package's binary; a copy with
one `EXPECTED_SKIPS` line deleted, in a temporary checkout, counts that test's skip; with
`--count-table` a skip planted in a package outside the table is not counted, one planted in the
table's package among them is, a failure planted outside the table fails the count, and a run
with no package of the table prints `database_skips=NONE`; and with `-run`, a run that leaves most
expected tests out passes, a line for a test the package does not have reads UNKNOWN and is the
one named, a name with a non-ASCII letter is taken, and three shapes that are no list of whole
names are refused, as is `-run` beside `--report`. The eighth holds the test's own output: a
control that passes prints no line that a reader or a grep of the CI log takes for a test failure
(`--- FAIL:`, a `FAIL` or `UNFINISHED` line, a panic, a race report), since its planted tests'
output is printed only beside a control that failed; and each test the script plants is named
`TestPlanted…`, which it checks against every failed or unfinished test its controls' runs
printed, so a grep tells a planted failure from a real one. It needs a scratch Postgres named by
both `BROKER_TEST_DATABASE_URL` and `DISPATCH_TEST_DATABASE_URL`.

## forced-order.sh

Runs the forced-order tests of each package named, every `TestForcedOrder…` test, on a
nats-server whose own code carries hold points: places where a test parks the server's goroutine
(`internal/testnats/hooks.go`, `testnats.Hook`) to force an order its scheduling would only
sometimes produce — a consumer's state write held while a consumer of the same name is deleted
and created again, a JetStream API request held while its server shuts down, released before
`Stop` returns, a committed stream entry held before one server stores it.

```bash
packages/envoy/scripts/forced-order.sh ./internal/testnats/hooktest/
packages/envoy/scripts/forced-order.sh -server 2.15.3 ./internal/testnats/hooktest/
packages/envoy/scripts/forced-order.sh -server 2.10.29 ./internal/testnats/hooktest/
packages/envoy/scripts/forced-order.sh -C packages/daemon ./internal/testnats/
packages/envoy/scripts/forced-order.sh -C packages/daemon -server 2.15.3 ./internal/testnats/
packages/envoy/scripts/forced-order.sh -drop write.preIO ./internal/testnats/hooktest/
```

It copies nats-server's module at the version it runs out of the module cache, applies
`internal/testnats/testdata/hooked/v<version>/server.patch` to the copy, and adds the shared
`testdata/hooked/zz_measure.go` (the event, the hook and the reporting helpers) and that version's
`zz_measure_write.go` (its consumer state writer, and on 2.15.1 and 2.15.3 the duplicate-window
hooks, which read that version's own fields). It then runs
`go test -tags odatrace -race -v -run '^TestForcedOrder'` with
nats-server replaced by the copy: for a module of the workspace, in a copy of `go.work` with
absolute `use` paths, so every other module version is the one CI's own build links, except a
module the hooked version requires at a later release (2.10.29 adds `go.uber.org/automaxprocs`;
2.15.3 raises `antithesis-sdk-go`, `klauspost/compress`, `nats-io/jwt` and `nats-io/nkeys`
to the releases its `go.mod` requires); for a module with no workspace, on a copy of the
module's `go.mod`. A workspace that does not use the module, or that holds a replace, is
refused, and so is a module whose `go.mod` replaces nats-server, since the hooked copy would
take the replacement's place. It reads go's JSON with `jq`. Nothing else of nats-server
changes, the repository's own files are never written, and no other build sees a hook.
The hold points are `write.preIO`, `write.preRename` (2.15.1 and 2.15.3: 2.10.29 writes `o.dat` in
place), `flush.encoded`, `store.create`, `api.worker`, `client.publish`, `meta.apply`,
`stream.apply`, and `dedupe.reset` and `dedupe.purged` (2.15.1 and 2.15.3: a stream update past its
re-arm of the purge of remembered duplicate ids and before it stores the new window, and a purge
that has done its work with the dedupe lock held; 2.10.29's purge takes the lock its update holds
across both steps, so no purge runs between them there);
`hooks.go` says where each one is. A server's shutdown, and its lame duck, report `server.shutdown`
before they stop anything and `server.down` once the shutdown has waited for its goroutines: the
hook releases every hold on that server at the first and parks none of its goroutines until the
second, so a `Stop` or a `LameDuck` with an operation held returns, and the held operation lands
or fails. 2.15.1's lame duck stops JetStream before it calls `Shutdown`; 2.15.3's closes its
clients first and leaves JetStream to `Shutdown`; on both the report comes as the lame duck
begins, before it moves its Raft leaders.

`-C` names the module, relative to the caller's directory, as `go -C` does (`packages/envoy` by
default), and the packages are relative to it; an empty `-C` is refused. `-server` is the
nats-server version, by default the one the build links; 2.15.1 (the VM hub's), 2.15.3 (the
clustered hub's) and 2.10.29 are hooked, and any other version is refused, so a module
that moves to a new nats-server fails here until its hooks are ported; an empty value
is refused too. `-drop <point>` removes the hook calls that pass that point, exactly,
before the build, which is each test's control: a test holding at a dropped point fails
waiting for its hold, and with `-drop server.shutdown` the test that stops a held server
fails at its own deadline, since the stop then waits for the parked goroutine. A name no hook of
that version reports is refused before anything is built, so a mistyped point cannot fail a test
on a compile error. It fails, naming the package, when a package declares no `TestForcedOrder`
test, or runs none because every one skipped. The script reads each package's verdict from its own
events and replaces a skip-only package's `ok` with `FAIL`.

`GO_TEST_TIMEOUT` replaces the 10-minute `-timeout`. `forced-order.test.sh` checks nine cases:
five refusals (a package whose tests all skip, an unknown `-drop` point, an empty `-server`, an empty
`-C`, and a module that replaces nats-server), verbose test output with no gotestsum summary, two
passing packages with interleaved events, a skip-only package whose `ok` event follows another
package's output chunk with no newline, and a failing package whose `--- FAIL` event follows
another package's output chunk with no newline.
`ci.yaml`'s `envoy-go-race` job runs that test, then the script three times: with no `-server`,
so on the version the workspace links, and with `-server 2.15.3`, each on
`./internal/testnats/hooktest/` and `./cmd/listener/` (whose forced-order row holds
`dedupe.reset`), and with `-server 2.10.29` on `./internal/testnats/hooktest/` alone, since that
version has no `dedupe.reset`, so the listener row would skip there and leave a package whose
every forced-order test skipped. Its `daemon-go` job runs it with `-C packages/daemon`, with no
`-server` and with `-server 2.15.3`; the daemon refuses 2.10.29 (`natsversion.Refusal`). So when
`go.mod` moves to a nats-server with no hooks, both unversioned steps fail until the hooks are
ported. Each job counts the 10 minutes of each step in its time budget.

The log shows Go's verbose output. Only `go test -json` stdout goes into the events file.
CI keeps the events in `$RUNNER_TEMP/go-test-events/forced-order-*.jsonl`. A local run deletes
the temporary events file on exit.

## store-live-check.sh

Runs one secret store's live contract tests against that store's real service and counts
what they did, so a live run that ran nothing cannot read as a pass. Run it from
`packages/envoy`, where its `go test` finds the store's package:

```bash
BROKER_GCP_LIVE_PROJECT=<project number> BROKER_GCP_LIVE_KMS_KEY=<key name> \
  scripts/store-live-check.sh gcp
```

The store is named by its registry id. Today the one store with live tests is `gcp`
(`go test -tags gcplive -run Live ./internal/cipher/secretstore/gcp/`), whose
`TestGCPLiveRunsTheStoreContract` and `TestGCPLiveRunsTheWriterContract` make each contract
case's secrets under a random `broker-live-<hex>-` prefix of that project and delete them when
the case ends. The writer contract signs in from the environment, as `agent-secrets` does, and
arms its lost answers and refusals between the writer and the wire.

It prints `passed=N skipped=M failed=K`, each skipped or failed test's name, how many cases
of each of the store's two live contracts passed, and where the event stream is kept
(`STORE_LIVE_CHECK_EVENTS`, else a file of its own). It exits 0 only when N is above zero, M
and K are both zero, and each live contract (`TestGCPLiveRunsTheStoreContract` and
`TestGCPLiveRunsTheWriterContract` for `gcp`) passed with its store's level and at least one
case, so a run of some other live test alone, or of one contract alone, a contract renamed or
deleted, is no pass. A skip counts as a failure because a
live test skips when its variables are unset, which is the shape a live run fails in: the
tests pass, nothing ran, and the run looks green. A run that wrote no event at all prints
`UNKNOWN: go test wrote no events` and exits 1, so an empty set is never read as a pass, and
a run whose store variables are unset is refused by name before go test runs.
`store-live-check.test.sh` holds it to its rows behind a stub `go` on `PATH`, which
`envoy-go-checks` runs as "Isolation test for store-live-check.sh": a run whose tests all
passed, with each contract's cases counted and its events kept, also with no events path set;
one of another live test alone; one of the read contract alone; one of the contract with no
case; one with a skip; one with a failed case; one that wrote no event; one with the store's
variables unset; one naming no store; and one naming a store with no live tests.

## store-forms-check.sh

Runs every secret form of `agent-secrets` against a running broker on one store, the surface
check of the CLI and the broker reading the same store:

```bash
packages/envoy/scripts/store-forms-check.sh --store memory
DEV_BROKER_GCP_PREFIX=projects/<number>/secrets/<id prefix> DEV_BROKER_GCP_KMS_KEY_NAME=<key name> \
  packages/envoy/scripts/store-forms-check.sh --store gcp
```

It starts `dev-broker.sh` in that store's mode, takes its banner's exports, enrolls a pod session
under the stack's registrar (`dev-airlock-stands enroll-pod`, as the banner's own example does)
whose key directory `AGENT_SECRETS_KEY_DIR` names, and with the `agent-secrets` the stack built
runs, on a fresh name `STORE_CHECK_<hex>`: `secret create` (the value piped in), `show`, `list
--json`, `set`, `retag --tier human`, `delete` and `restore`. Each write's reread is signed with
that session, so the broker answers it with what it now serves, and a write's row needs that
answer: `broker: serving ...` after create, set, retag and restore, `broker: ... is deleted in
...` after delete. A reread the broker only accepted (HTTP 202, `broker: rereading ...`), its
answer to an unsigned call, fails the row. The row also reads the write's effect back: `secret
show --json` shows the tier retag set, the deletion delete scheduled and restore cleared (a
restore only after a deletion is read), and the store itself, read without the CLI (the memory
secrets file, or Secret Manager through `gcloud`), holds the value create and set wrote. `show`
and `list --json` must name the secret. It prints `PASS <row>` (a write's with what it observed)
or `FAIL <row>: <why>` per form and `store-forms-check: <n> rows ran, <m> passed`, and exits 0
only when all seven passed; a stack that printed no banner, or that the session could not be
enrolled in, runs no row and exits 1. `--control vanished` removes the secret behind the CLI's
back after `create` (memory: from the file the broker follows; gcp: `gcloud secrets delete`), and
the run must then fail on `show`. The GCP run leaves its secret deleted in Secret Manager's own
sense (an expire time 30 days out); `gcloud secrets delete` removes it outright. It needs bash,
jq and setsid (the stack runs in a session of its own), what `dev-broker.sh` needs, and for
`--store gcp` gcloud; a missing one of jq, setsid or gcloud is refused by name, exit 2, before
anything starts.
`store-forms-check.test.sh` holds it to eight controls behind stand-ins for `dev-broker.sh`,
`dev-airlock-stands` and `agent-secrets` on `PATH`, which `envoy-go-checks` runs as "Isolation
test for store-forms-check.sh": a full pass on the broker's answers, a failed `show`, a banner
without its exports, the vanished control, writes that change nothing, writes that take effect
while the broker only accepts each reread, a stack the session cannot be enrolled in, and a
machine without setsid.

## aws-moto-check.sh

Runs the built `agent-secrets` against moto's AWS, with no AWS account:
`cmd/cipher/secret_moto_test.go`'s `TestTheBuiltCLIAgainstMoto` (build tag
`moto`), which creates IAM users `writer` and `nobody` in moto, writes them as profiles,
turns moto's IAM checks on, and runs the secret forms under each source of the AWS SDK's
own order: access keys in the environment, which outrank `AWS_PROFILE`; `AWS_PROFILE`;
`AWS_DEFAULT_PROFILE`; and the rest of the default chain (a container credentials
endpoint the test serves), reading each form's `using` line. A profile variable that names
a profile the AWS config does not hold stops the command before that endpoint signs in.

```bash
packages/envoy/scripts/aws-moto-check.sh [BINARY]
```

It starts `moto[server]==5.2.5` through `uvx` on a free loopback port under the account
the tests' key ARN names, runs the test with `AGENT_SECRETS_BINARY` set to BINARY (empty:
the test builds the CLI from this tree), stops moto, and exits with go test's status; the
test fails, and never skips, without `AGENT_SECRETS_MOTO_URL`. A release binary as BINARY
is the negative control. moto ignores a policy's conditions and refuses with an XML
`AccessDenied` rather than `AccessDeniedException`, so this proves no IAM policy, and
the refusal's text is proved in process only. It needs uv, curl, python3 and go.

## airlock-lean-axioms.sh

This script holds the airlock model's theorems to the axioms Lean's own kernel admits.
The `formal-models` job and `k15` of `airlock-check.sh` both run it.
Both count the `#print axioms` lines of `Axioms.lean`, so both check each theorem added there.

```bash
packages/envoy/scripts/airlock-lean-axioms.sh packages/envoy/internal/cipher/proxyrules/lean
```

It runs `lake env lean Axioms.lean` in that directory and writes what that printed to
its stdout, so a reader of either log sees the axioms. What is wrong goes to stderr
and exits 1: an axiom outside `propext`, `Classical.choice` and `Quot.sound`, a
`sorryAx`, a count of printed theorems other than the number of `#print axioms` lines
in `Axioms.lean`, or a `lake env lean` that failed. `--axioms-file PATH` keeps a copy
of the axiom text for a caller that reads it back, which is what `k15` does for its
result block; `--help` prints the usage, and a usage error exits 2.

## airlock-clients.sh

Installs the clients checks `k6` and `k7` drive — the Azure CLI, the Google Cloud CLI,
Pulumi with the Tailscale provider, and boto3 — each at a pinned version whose SHA-256
is checked before anything of it runs, under `${TMPDIR:-/tmp}`, and prints the exports
a check needs on stdout. A Legion issue pod has no Pulumi and no boto3, and a pod on a
worker image from before dispatch://INFRA-3257 has no `az` and no `gcloud` either. An
image since then carries both, and the script still installs its own, first on the
`PATH` its exports set, so the checks drive the same versions on every digest:

```bash
eval "$(packages/envoy/scripts/airlock-clients.sh)"
```

Everything it says about itself goes to stderr and every line of stdout is an export
(`PATH`, `CLOUDSDK_PYTHON`, `PULUMI_HOME`, `UV_CACHE_DIR`, `AIRLOCK_BOTO3_PYTHON`,
`AIRLOCK_PULUMI_TAILSCALE_VERSION`, `AIRLOCK_CLIENTS_DIR`), so the line above is the
whole of how a caller uses it; `airlock-check.sh` runs it that way for `k6` and `k7`.
A second run finds what the first installed and fetches nothing: each client sits
beside a stamp file holding the version and the digest the script pins, and a stamp
that matches is the install. `--dir DIR` installs elsewhere, `--force` fetches again,
`--help` prints the usage, and a usage error exits 2.

Every fetch is a download with a checksum, this repository's one toolchain pattern
(`.github/actions/install-elan/install.sh`,
`packages/daemon/docker/worker.Dockerfile`): the bytes are written to a temporary
name, their SHA-256 is compared with the pinned digest, and only then are they
unpacked or installed. A digest that does not match leaves nothing behind and ends the
run. The two Python clients are pinned that way rather than by `uv run --with
<package>==<version>`, which pins the version but checks no digest: their wheels are
fetched and checked, then installed with `uv` into an environment of their own, so the
client itself is the pinned and checked artifact and `uv` resolves its dependencies
from that wheel's own requirements.

## airlock-mutants.sh

Proves that the airlock's differential fuzz test, the Lean proofs, the proxy's own tests and
the policy's and the request state machine's tests catch a defect. Each file of
`internal/cipher/proxyrules/testdata/mutants`, `internal/cipher/proxy/testdata/mutants`,
`internal/cipher/policy/testdata/mutants` and `internal/cipher/requests/testdata/mutants` is one
defect as a unified diff; for each, the script copies `packages/envoy` to a fresh directory under
`$TMPDIR`, applies that one patch there, and requires the copy to fail — a `go-*.patch` under the
comparison fuzz test over the committed seed corpus, a `lean-*.patch` under `lake build` or, when
it still builds, that same comparison against the mutated model, and a `proxy-*.patch`,
`policy-*.patch` or `requests-*.patch` under every test its own `# must fail: <Test>` lines name,
in that package. By default, a `proxy-*.patch` must fail each of those tests in both runs of the
proxy package's `TestMain`, the run of an HTTP/1.1 client and the run of an h2-only one: a named
test that passes, skips or ends with no verdict in either run is not a catch, and the `FAIL:` line
names the test and the run, and for a run with no verdict what ended it: its deadline or a kill,
or the test binary itself, with its exit status. A `requests-*.patch` needs the Postgres
`BROKER_TEST_DATABASE_URL` names. Without one it is not run: it prints `UNKNOWN:`, the summary
names it, and the run exits 3, so a check that reads the exit never takes a mutant nobody ran for a
caught one.
`--skip-database-mutants` leaves those mutants out on purpose: each prints `SKIPPED:`, the summary
lists them, and they alone do not make the run exit 3. Each `proxy-*`, `policy-*` and `requests-*`
mutant's named tests run first on an unpatched copy and must pass there, a proxy mutant's in both
runs: one that fails there (a database that refuses connections, a test broken on the head) is
reported `UNKNOWN:` and not run, since its failure would read as a catch. A run in which no mutant
ran exits 3. A mutant nothing catches fails the run.

If a proxy mutant's defect affects only one protocol, add one `# fails in: http/1.1` or
`# fails in: h2` line to its header. Say in the header why only that run is affected.
Each named test must fail in that run. The script does not run the other protocol on the patched
copy. Each test must still pass in both runs on the unpatched copy. The script refuses any other
value, more than one `# fails in:` line, or a `# fails in:` line in a policy or requests mutant.
The `PASS:` line names the runs that caught the mutant.

Each named test of a `proxy-*`, `policy-*` or `requests-*` mutant runs in a test binary run of its
own (`go test -c` once per package of the unpatched copy and once per run of a mutant, then the
binary with `-test.run '^<Test>$'`), in each run it is held to, under a deadline of its own:
`-test.timeout` from `AIRLOCK_MUTANT_RUN_TIMEOUT`, whole seconds or minutes above `30s` (`90s` by
default; a wait of `internal/testwait` gives up 30 s before the deadline, so a row caught by a
give-up fails 60 s into its run), with a kill a minute past it.
For the proxy runs it sets `AIRLOCK_PROXY_TEST_PROTOCOL` to `http/1.1` or `h2`, which
makes the proxy package's `TestMain` run that one protocol alone; unset, `TestMain` runs both. One
`go test` of all the named tests would not do: a row whose wait gives up in the HTTP/1.1 run spends
the deadline of every later named test, and `go test` kills the binary in the h2 run before that
run gives a verdict, so the catch would rest on the HTTP/1.1 run of the first named test alone.

```bash
BROKER_TEST_DATABASE_URL=<a Postgres server> \
  packages/envoy/scripts/airlock-mutants.sh [--skip-database-mutants] [<name>...]
```

The `go-*` mutants compare against the model this checkout built, at
`internal/cipher/proxyrules/lean/.lake/build/bin/airlock-model` (`lake build` in
`internal/cipher/proxyrules/lean`); the script reads no `AIRLOCK_MODEL` of its caller's.
With no name it runs every mutant; a name is a patch's file name with or without
`.patch`. It prints one `PASS:`, `FAIL:`, `UNKNOWN:` or `SKIPPED:` line per mutant. It
exits 1 when any was not caught, else 3 when any was not run or none ran, else 0, and 2 when a
tool it needs is missing (`go`, GNU `patch` or `git`, coreutils `timeout` for the `proxy-*`,
`policy-*` and `requests-*` mutants, and `lake` for the model mutants) or
`AIRLOCK_MUTANT_RUN_TIMEOUT` is not a deadline it takes. `airlock-check.sh k15` runs it on its ten
`go-*` and `lean-*` mutants, which need no database. No patch ever touches this repository.

`bash packages/envoy/scripts/airlock-mutants-apply.test.sh` checks that every mutant patch of
those four directories still applies to the tree (`git apply --check -p1`, which writes
nothing), so a change to the code a patch mutates cannot leave the patch stale unseen. It needs
no database, model or Lean, and envoy-go-checks runs it. It exits 0 when every patch applies, 1
naming each one that does not, and 3 when it found no patch.

## listener-deploy-probe.sh

Watches an Envoy listener from a client's seat while its deployment rolls, and
judges whether any task refused `/v1` while it was in service. A rolling deploy
runs the old and the new task side by side, and a caller that resolves the
listener's name (Dispatch, the Legion daemon, every plugin) can reach either.
Every tick the probe resolves the name with `getent ahostsv4` (or takes the
tasks' addresses from `--targets`) and asks each address, and the name itself,
for `/healthz` and `GET /v1/sessions`. It needs bash, curl, getent and sed only
(no jq), so it also runs inside a listener task over `aws ecs execute-command`.

```bash
ENVOY_TOKEN_FILE=<path to the listener bearer> \
  packages/envoy/scripts/listener-deploy-probe.sh \
  --url http://envoy-listener.internal.example:9020 --duration 300
```

Start it, then start the deploy (for example an ECS `--force-new-deployment`),
and let it run past the old task's exit. Options:

- `--targets <ip,ip>` — probe these addresses instead of resolving the name,
  e.g. both tasks' addresses from `aws ecs describe-tasks`.
- `--token-file <path>` — the listener's `/v1` bearer (default
  `$ENVOY_TOKEN_FILE`, then `$ENVOY_TOKEN`). The bearer reaches curl in a header
  file, never on its command line.
- `--interval <s>` (default 1) and `--duration <s>` (default 300; `0` runs
  until Ctrl-C, which still prints the summary).
- `--request-timeout <s>` (default 3, a decimal allowed) — how long each
  request may take, its connection included; the connection alone gets 1 s.
- `--send-to <session>` — also `POST /v1/messages/send` to that session at every
  target each tick, under one idempotency key per tick.
- `--dispatch-url`, `--dispatch-token-file`, `--dispatch-issue <KEY>`,
  `--dispatch-session <session>` (all four together), `--dispatch-mode btw|steer`
  (default `btw`), `--dispatch-every <n>` (default 10) — post a Dispatch issue
  message targeting the session every `n` ticks and record its delivery
  attempt's `state` (and `error`), or `http_<code>` (and Dispatch's `error`)
  when Dispatch refuses the post, which is how a Dispatch delivery during the
  overlap is observed.

Each tick prints one tab-separated line per target:
`ts target healthz_code healthz_status v1_code v1_error send_code dispatch_state`
(`000` when no whole answer came, with `v1_error` naming why for `/v1`: `no connection`,
`timeout`, `empty reply`, `connection reset`; `-` for a column that does not apply; the Dispatch
attempt rides the name's line). On exit it prints, per target, when it was
seen, how many ticks `/healthz` answered, and the `/v1` non-200 answers at the
ticks `/healthz` answered 200, counted by `code:error` with the first and last
time, then the sends and Dispatch attempts by outcome, then the verdict. A
signal ends the run the same way, whether it reaches the probe alone
(`kill <pid>`) or its whole process group, as Ctrl-C at a terminal and
`timeout -s TERM` send it. The group's signal also kills the request or the
sleep in flight. The target whose request it cut short, and each target after
it in that tick, print no line for that tick and are not counted; the summary
and the verdict cover every target line printed before it, and a Dispatch
message that tick had already posted.

### Verdict and exit codes

A target **fails** when `/v1/sessions` answers anything but 200 at any tick
where its `/healthz` answered 200 (whatever its `status`, `starting` included),
or when it never answers `/v1/sessions` 200 at all. A `/v1` request that times
out (the probe allows 3 s by default, less than Dispatch's 5 s client timeout), or whose
connection closes or resets without an answer (what Go's `net/http` does after
a handler panics), is a non-200 answer: `000:timeout`, `000:empty reply`,
`000:connection reset`. One that finds nothing listening right after `/healthz`
answered (curl exit 7) is counted in the summary, not judged a refusal: a
listener that stops closes its listening socket first, so the task stopped
between the tick's two requests. A target that never answers `/healthz` is
**unreached**: named in the summary, not failed (a stale A record during the
handover is one). With `--dispatch-*`, the run also **fails** when any Dispatch
message did not record `state` `sent`: a failed delivery attempt, or a post
Dispatch refused (`http_401:invalid bearer token` for a wrong Dispatch
bearer), and the verdict names each such outcome with its count.

| Code | Meaning |
|------|---------|
| 0 | At least one target answered `/healthz`, every target that did passed, and every Dispatch message recorded `state` `sent`. |
| 1 | A target failed, a Dispatch message did not record `state` `sent`, or no target ever answered `/healthz`. |
| 2 | Usage error, or every `/v1` answer of the run was 401 or 403: the bearer is wrong, not the listener. |
| 4 | A required tool is missing (`curl`, `sed`, or `getent` without `--targets`). |

A listener from before LEGION-456 keeps `/v1` closed until its durable binds,
so during a rolling deploy the replacement answers `/healthz` 200 `starting`
and `/v1` 503 `service starting` for most of a minute and the run exits 1. A
listener that opens `/v1` once its caches are warm passes.

The refilling answer is another cause. A listener answers `GET /v1/sessions`
`503` with `Retry-After: 5` and code `refilling` (`503:envoy: the agent list is
refilling; try again in a moment` in the summary) while it cannot stand behind
its copy of the session or interest bucket: before its first complete read of
the bucket (its closed `/v1` start gate gives this route the same answer, and a
cache warm-up that timed out opens `/v1` on a copy still being read), or once a
re-read has not completed for longer than its bound (2 minutes, or half the
bucket's `MaxAge` when that is shorter). Its `/healthz` answers 200 all the
while, so the target fails: a client that reached it then was refused the list
(INFRA-261).

`listener-deploy-probe.test.sh` proves the verdict over two fake tasks, one
Python process per case serving `127.0.0.1` and `127.0.0.2` on one port the
kernel chose, behind a fake `getent`, and that a `TERM` sent to the probe's
process group during its sleep or a request, or an `INT` during its sleep,
still ends in the summary and the verdict. Its other cases give the probe a
`sleep` that returns at once, since no verdict depends on the time between
ticks, and read the bounds each request is given; CI runs it in the `envoy-go-checks`
job, whose steps are in `.github/workflows/ci-job-envoy-go-checks.yaml`.

## daemon-release-gate.sh

Says whether every production reader of a message name runs a build of cybermonklabs/legion at or
after a commit: the reading a pull request quotes before it moves a producer onto the new form of a
name (dispatch://INFRA-3862). A Legion daemon whose image predates the both-forms reader takes an
issue event named in the new form for another project's and acknowledges it with no fact, so a
producer that moves first stops the fleet's workflow in silence.

```bash
packages/envoy/scripts/daemon-release-gate.sh --deployment <owner/repo> <commit>
packages/envoy/scripts/daemon-release-gate.sh --deployment <owner/repo> --listeners <commit>
packages/envoy/scripts/daemon-release-gate.sh --deployment <owner/repo> --clients [--dotfiles <dir>] <commit>
```

`--deployment` names the deployment repository whose Pulumi stacks pin the readers' images; it is
required, and the gate compiles in no deployment's name. Each stack's config keys are under its
Pulumi project's name, which the gate reads from that stack's own `Pulumi.yaml` (`name:`): a stack
whose `Pulumi.yaml` is missing, declares no name, or declares one Pulumi refuses (anything but
letters, digits, `_`, `.` and `-`) prints `UNKNOWN` by name, and no name is guessed.

The deployment's Legion projects are the files of its `legion/projects/` (`<nn>-<KEY>.yaml`, one
mapping of a project's settings each, in file-name order), as the deployment's legion program reads
them. Only a deployment with no such directory (GitHub answers 404) still declares them in the
projects list of `legion/Pulumi.prod.yaml`, as that program did before the files. Any other failed
listing, a listing of 1,000 entries or more (GitHub lists no more, so it may have stopped short),
an entry that is no file (a link or a directory), a file with no download URL (GitHub lists a
submodule so), a file that is not one mapping, a file that program refuses (a name that is not
`<nn>-<KEY>.yaml`, or a `key` that is not that KEY), and a deployment that declares no project
print `UNKNOWN` naming what the gate read. A file GitHub serves with any encoding but base64 (it
serves a file of 1 to 100 MB with encoding `none` and no content) is a file the gate cannot read,
never an empty one. A project whose `key` is no project key (`[A-Z][A-Z0-9]*`, which the list is
held to as the files are), whose `replicas` is no count, whose `daemon` is no boolean, or whose
image is no plain reference prints `UNKNOWN` by name: it is never skipped, and its image is never
read cut short.

Without a mode it reads the image each Legion daemon runs: each project's `daemonImage` when
set, else its `image`; a project at `replicas: 0` or `daemon: false` prints `SKIPPED` by name. An entry at
`runtime: tmux` runs its daemon on the project's host VM from `host.legionWorker`'s legion, not from
its `image` (deployment `legion/host.go`), and the gate reads no image for it: it prints `UNKNOWN`
by name, as does an entry on any runtime but `kubernetes`, the default. Each pin's
`org.opencontainers.image.source` and `.revision`
labels are read with `docker buildx imagetools inspect`, an OCI image index one platform at a time
(its `.Image.Config.Labels` is `null`), its `unknown/unknown` attestation entries left out, every
platform agreeing. A pin built from `https://github.com/cybermonklabs/legion`, or from a name the
deployment records as the same repository — the `repositoryRenames` pairs of its Legion projects,
which the daemon reads as `repository_renames`, so a build made as `sjawhar/legion` before the
transfer is a build of this repository — passes when GitHub's compare of `<commit>...<revision>`
answers `ahead` or `identical`, its line naming the rename; a pin built from any other repository
is refused by name and never compared. A revision label that is not a commit id, 7 to 40 lowercase
hex digits, prints `UNKNOWN` and is never compared: GitHub's compare resolves any ref, so a label
naming a branch (`main`) would compare as wherever that branch points now.

With `--listeners` it reads the listener pins the same way: envoy-cluster's `envoyImage`,
dispatch's `listenerImage`, which that stack sets on its listener in place of `envoyImage`, the
Dispatch server's (a dispatch stack that sets none reads `UNKNOWN`, since its deployment requires
that key, deployment `dispatch/main.go`, and the listener runs no other image), and envoy's
`listenerImage` when the deployment declares the VM hub, `gcp:NatsHub`, whose listener is that
pin's only reader. It judges the Dispatch server's own `envoyImage` too, under the key
`dispatch-server` and never in the listener's place: the server connects to the hub itself
(`cmd/dispatch`: its intakes in `startup_delivery.go` and its agent conversation relay in
`startup_message_bus.go`), and
`legacy-subjects-gate.sh`'s fact (a3) maps each user of the hub that may publish a notification
subject to one of these keys. The VM hub's removal deletes its pin with it, so the gate decides the
hub from the deployment's program, never from the pin: it fetches the deployment repository as one archive at
the head of its default branch and reads every Go file in it that is not a `_test.go`, outside
comments and strings, a link at its target. GitHub makes the archive as `git archive` does, which
leaves out each path a `.gitattributes` marks `export-ignore` and rewrites each it marks
`export-subst`, so the gate also reads the commit's tree (`git/trees/<sha>?recursive=1`) and holds
the archive to it: each Go and module file the tree holds must be in the archive, and each file it
reads must be the tree's blob, by git's own hash of it. A use of `NewNatsHub` anywhere but as the
name of the func that defines it, which Go declares only outside every brace, declares the hub, and
so does the hub's type token, `envoy-infra:gcp:NatsHub`, written as one string, anywhere but inside
the generated SDK's own `NewNatsHub` and as a `case` of its switch of the types it rebuilds: the
gate prints `VM HUB: <file>:<line> at <sha> uses NewNatsHub` (or `registers
envoy-infra:gcp:NatsHub`) and reads the pin, which, if absent, stays `UNKNOWN`. Used nowhere, every
file read, it prints `NO VM HUB: envoy/ at <sha> declares no gcp:NatsHub` and reads no VM pin. A
head, tree, archive or file it cannot read, a tree GitHub lists only in part, a file the archive
leaves out or changed, a Go or module file that is a Git LFS pointer, a hard link, a link that
leaves the repository, a submodule (a tree entry of type commit, or a `.gitmodules`), whose code
GitHub's archive does not hold, a local `replace` or `use` of `envoy/go.mod` or a `go.work` that
leaves it, and an `envoy/` with no Go file or no `go.mod` print `UNKNOWN`, so a missing pin never
reads as a hub that is gone. A stack pin that is no plain image reference prints `UNKNOWN` and is
never read.

With `--clients` it reads the clients that deliver to a session, each of which must carry the
client follow filter of `<commit>`, since an older one passes a frame in a form it does not match
in silence:

- In each `image` a running project names (each read once however many projects name it), and in
  the agent-session image the deployment's `sessions/` stack pins (`sessions/Pulumi.prod.yaml`
  `<project>:image`, `<project>` the name `sessions/Pulumi.yaml` declares; that image is built FROM
  the worker image and links its `/opt/legion/pi-envoy`), the two clients the worker build puts at
  `/opt/legion`: `/opt/legion/pi-envoy/package.json` and `/opt/legion/claude-envoy/package.json`
  must both be there, each the package it should be, and the image is judged by the commit its
  build ran at, which `/opt/legion/bin/legion version` in the same image prints (`legion <version>
  commit <sha>`). A manifest's version names no build: claude-envoy's keeps its source's static
  version, and pi-envoy's names a release only when a release build sets it. A `sessions/` stack
  or pin the gate cannot read prints `UNKNOWN` by name. The gate reads pins, not running pods: a
  session launched with an image of its own (a per-launch `--image`) runs clients outside them, and
  a pod keeps the image it started with until it is rolled or repinned, so right after a pin moves,
  `GATE OPEN` speaks for the pins while running sessions may still load the older pi-envoy.
- For each running project's daemon, its `daemonImage`, else its `image`. No session loads the
  clients of the daemon's own container, but the daemon installs `@sjawhar/pi-envoy@<version>` into
  a kept session pod on a stale-plugin relaunch (`packages/daemon/internal/daemon/kubernetes.go`,
  `ResolvedPlugins`): the project's `runtime.kubernetes.plugins` when its `legion.yaml` sets one,
  else the pair linked into the image's legion, which `legion version` prints on its second line
  (`plugins @sjawhar/pi-legion <v> @sjawhar/pi-envoy <v>`). That version is judged by the commit of
  its release tag, never by the image's build commit. The gate reads a project's `legion.yaml` from
  the deployment's rendering of it, `legion/testdata/<key in lower case>-legion.yaml`, which the
  deployment's `TestCommittedStackConfig` holds byte for byte to what its legion program renders
  (`renderLegionYAML`); the project files carry no `legion.yaml` key of their own. That program
  renders no `plugins` key today and refuses a project field it does not know, so the linked pair
  decides, and reading the rendering keeps the gate right if the program starts to set it. A
  rendering it cannot read or that sets no `runtime.kubernetes` (every kubernetes project's
  rendering holds it), a legion that links no pair where the rendering sets none, and a second
  line that names no pi-envoy version print `UNKNOWN`. A project with no `daemonImage` runs its
  daemon from its `image`, which is then judged both ways.
- Each command runs in the image with `docker run --rm --quiet --network none --read-only
  --cap-drop ALL --security-opt no-new-privileges --entrypoint`, and every text read from an image
  is printed with its control characters written as `\x<hh>`, so no image can print a line of the
  gate's own. An image not pinned by digest prints `UNKNOWN` and is never run: under a tag, docker
  runs whatever image it holds by that name. `docker run` pulls an image docker does not hold, and
  the gate leaves it there; each worker image is several gigabytes, so remove the ones a run pulled
  (`docker image rm <ref>@sha256:<digest>`) when you are done. A project on a tmux host prints
  `UNKNOWN`: its sessions run the host's clients.
- On this developer box, under `--dotfiles` (default `~/.dotfiles`): the `@sjawhar/pi-envoy` pin of
  `omp/plugins/package.json` and, where it differs, the copy installed beside it; each
  `claude-envoy@legion-plugins` install the dotfiles' Claude Code plugin record
  (`.claude/plugins/installed_plugins.json`) holds, by the manifest at its `installPath`, which must
  lie inside the dotfiles' `.claude`; and the claude-envoy version the marketplace `legion-plugins`
  serves to `.claude/settings.json`. The marketplace is read as Claude Code reads it: its GitHub
  `repo` at its `ref` (sent percent-encoded), the file at its `path`, by default
  `.claude-plugin/marketplace.json`, and the plugin from its npm `registry` when the entry names
  one, which must be an `https` URL (`--registry=<url>`); a `path` with an empty, `.` or `..`
  segment, and any other key of the marketplace source or the npm source, print `UNKNOWN`, since
  either may move what is installed. A marketplace or npm source value that ends in a newline or
  holds a NUL, and a key that is empty or that the shell's read takes to nothing, print `UNKNOWN`
  too. The marketplace's `version` is the spec npm installs from, and
  only a registry spec names a release: npm's own parser (the npm-package-arg npm ships) must call
  it a range, an exact version or a dist-tag. Any other spec (a directory, a git repository, a
  tarball URL, an alias) prints `UNKNOWN` before npm fetches it, since npm builds it from its
  source and runs its `prepare` script even under `--ignore-scripts`. The version is the one npm
  itself takes on this box: the gate runs `npm pack @sjawhar/claude-envoy@<range> --dry-run
  --ignore-scripts --json` in a directory with no `package.json` or `.npmrc` of a project, so npm
  applies every rule of its own pick under the box's npm configuration (the dist-tag its `tag`
  setting names, `before` and, on npm 11, `min-release-age`, deprecation, and the engines of the
  node and npm it runs on), and the gate judges the one version npm answers. The dry run fetches
  the package into npm's cache and writes nothing else. An answer that is not one package named
  `@sjawhar/claude-envoy` prints `UNKNOWN`.
  Each version must be an exact release version and is judged by the commit of its release tag,
  `pi-envoy-v<version>` or `claude-envoy-v<version>`. A settings file that enables no
  `claude-envoy@legion-plugins` prints `SKIPPED`. A pi-envoy in `~/.omp/plugins` or a profile's
  plugin tree that is not the dotfiles' copy, a claude-envoy recorded in `~/.claude` or another
  `CLAUDE_CONFIG_DIR`, a link that does not resolve, a directory the gate may not search, a
  marketplace entry it cannot read, a marketplace that names claude-envoy twice, and a profile,
  `HOME`, dotfiles directory or `CLAUDE_CONFIG_DIR` whose name is not UTF-8 print `UNKNOWN`. The
  Python reader receives path questions and program arguments over its pipe. The gate still
  passes paths to `jq` on the command line. A launcher that reads arguments as text, such as a
  mise shim, can change a non-UTF-8 path passed to `jq` or the Python reader's script path at
  startup. A session started before a pin moved still runs the plugin it loaded: the gate reads
  pins and installs, not processes.

It prints a line per pin or surface (`PASS`, `GATE SHUT`, `UNKNOWN`, `SKIPPED`, `VM HUB` or
`NO VM HUB`) and the verdict on the last: `GATE OPEN` (exit 0) only when every pin it read passed
and it read at least one, `GATE SHUT` (exit 1), or `UNKNOWN` (exit 3) for a pin, file, package,
version or comparison it could not read. Every text it reads from outside it (an image, the
deployment's files and archive, a marketplace, npm, the dotfiles, an error a command printed) is
printed with its control characters written as `\x<hh>`, so none can start or rewrite a line of
the gate's own. A usage error, a missing `--deployment`, both modes, or a `--dotfiles` without
`--clients` among them, exits 2 and reads nothing. It needs `gh` with read access to both
repositories, docker with buildx able to read each pin's registry, `jq`, python3 with PyYAML and,
for `--clients`, `npm`. Make each registry login into a `DOCKER_CONFIG` of your own, so the shared
one is untouched: for ghcr.io, a token holding `read:packages`, such as `gh auth token`, given to
`docker login ghcr.io -u x --password-stdin`; for the Artifact Registry images
(`<region>-docker.pkg.dev`), a Google login that may read them, in the same `DOCKER_CONFIG`, for
example `gcloud auth
print-access-token | docker login <region>-docker.pkg.dev -u oauth2accesstoken --password-stdin`,
or `gcloud auth configure-docker <region>-docker.pkg.dev` run with that `DOCKER_CONFIG` set, which
makes docker ask `docker-credential-gcloud` for each pull. With only the ghcr.io login, every
Artifact Registry image prints `UNKNOWN`. The VM hub, the images' clients and the developer box
are read by `lib/daemon-release-gate-read-vm-hub.sh`, `lib/daemon-release-gate-read-image-clients.sh`
and `lib/daemon-release-gate-read-developer-box.sh`, which the gate sources.

`daemon-release-gate.test.sh` proves every verdict behind a fake `gh`, a fake `docker` that
answers a single image and an index the way the real one does and runs an image's files, and a
fake `npm`. Its fakes, fixture builders and assertion helpers are in
`lib/daemon-release-gate-harness.sh`, and its scenarios of the daemon leg, the listener pins, the
VM hub, the images' clients, the developer box, its versions, a project's fields and the reads
that come back short in `lib/daemon-release-gate-cases-<group>.sh`, one file a group. Each run of
the test runs one group, in a process of its own (`lib/daemon-release-gate-group.sh`), and prints
its output as it runs, then the group's line with the seconds it took. From `packages/envoy`:

```bash
bash scripts/daemon-release-gate.test.sh <group>     # one group alone
bash scripts/daemon-release-gate.test.sh --groups    # the group names, one a line, longest first
bash scripts/daemon-release-gate.test.sh --real-npm  # npm's node and CLI paths, one per line
failed=0; for g in $(bash scripts/daemon-release-gate.test.sh --groups); do bash scripts/daemon-release-gate.test.sh "$g" || failed=1; done; [ "$failed" = 0 ]
```

The groups are `versions`, `listeners`, `developer-box-surfaces`, `developer-box-records`,
`developer-box`, `short-reads`, `short-reads-clients`, `vm-hub-archive`, `image-clients`,
`image-clients-pins`, `vm-hub`, `daemons` and `project-fields`. With no argument or an unknown
argument, the test exits 2 before setup. Listing or running groups also exits 2 if the list and
the case files under `lib/` name different groups.
The `envoy-go-checks` job (`.github/workflows/ci-job-envoy-go-checks.yaml`) runs `--real-npm`
once and exports the two paths as `DAEMON_RELEASE_GATE_TEST_REAL_NPM` before queuing the groups.
When the variable is unset, a group finds the paths itself before its first `--clients` run.
A group with no `--clients` run does not use npm. Two controls run in CI. A copy of the gate whose
VM leg reads an absent `listenerImage` as no hub, and one that reads pi-envoy alone in an image,
must each open on the fixture that exists to catch it.

## legacy-subjects-gate.sh

Says whether any reader or writer of the bus still uses the old form of a name the project rename
moved: an issue event named by its key alone (`notifications.dispatch.issue.ACME-12.…`), an agent's
or a role's name with no project (`notifications.agent.<session>`, `notifications.role.<role>`), a
kept lane with no project, and a failed-delivery report of one. It is the reading a pull request
quotes before it refuses the old form and deletes the code that reads both forms. One reading
cannot show that nothing moved, so the gate is read twice, the second no sooner than 180 s after
the first, so each listener's counter line at the second is newer than the one the first read:

```bash
packages/envoy/scripts/legacy-subjects-gate.sh --context <kube-context> --record first.json [--listener <machine>=<url>]... [--bus-alias <nats-urls>]...
# at or after the time the first run names:
packages/envoy/scripts/legacy-subjects-gate.sh --context <kube-context> --record second.json --since first.json [--listener <machine>=<url>]... [--bus-alias <nats-urls>]... \
  --deployment <owner/repo> --new-form-commit <commit> --hub-statefulset <name> [--hub-server <name>]... \
  --publisher <identity>=<pin key>... [--broker <namespace>/<deployment>]
# once the second reading prints (a1), (a2), (a3) and (b) true and (c) false:
packages/envoy/scripts/legacy-subjects-purge.sh --context <kube-context> --reading second.json
# then a new pair of readings, which opens only when (c) is true too
```

A listener outside the cluster is read over `https`; `--insecure` takes an `http://` URL, whose
answer anyone on the way could read or change. `--bus-alias <nats-urls>` names another `NATS_URLS`
that reaches the same NATS servers as the listener Deployment's: a listener container that dials
it is read as one of the bus's. When Service `envoy-hub`, which `envoy-listener` dials, selects a
hub's pods in the cluster, the hub's own Service `envoy-nats` reaches the same servers, and the
hub's session listener `envoy-nats-listener` dials that one, so a reading of such a cluster names
it: `--bus-alias nats://envoy-nats.envoy.svc.cluster.local:4222`. Give the same `--bus-alias` at
both readings: a listener the first reading read and the second skips prints `UNKNOWN`. Once the
hub is not static, `--token-file <path>` names where the listener Deployment mounts its projected
NATS token, which the Job then connects with in place of the seed, and `--inbox-prefix <prefix>`
the inbox prefix the listener identity's grant subscribes, which every `nats` call of the Job then
takes.

### The five facts

The second reading opens only when the fleet is clean (below) and five facts read true. Each is
printed on lines that name it first, `(a1) the pins`, `(a2) the running clients`,
`(a3) the publishers`, `(b) the consumers`, `(c) the stream`, and kept in the record's `facts` as
`true`, `false` or `unknown`; a fact the gate cannot read, and a census that enumerated nothing, is
`unknown`, never `true`.

- **(a1) The pins**, for the clients that start later: `daemon-release-gate.sh --deployment
  <owner/repo> --clients [--dotfiles <dir>] <commit>`, run beside the gate, where `<commit>` is
  `--new-form-commit`, the full commit from which every client writes only new-form names. It is
  true when that gate prints `GATE OPEN` having read at least one pin, false on any of its
  `GATE SHUT` lines, and unknown otherwise.
- **(a2) The running clients**: every connection of every hub server, read with
  `$SYS.REQ.SERVER.PING.CONNZ`, page by page, each from the last connection of the page before,
  from a Job of its own (`lib/legacy-subjects-gate-census.sh`) as the `legacy-cutover` user, under
  a connection name the reading draws and leaves out. Each server answers for the account that
  user sits in, the clients' own (`$G` on a hub with no private project). Every server
  `--hub-statefulset` names (its pods, `<name>-<ordinal>`, as each server names itself) and every
  `--hub-server` must answer every page, and no other server may. Each connection must end its
  name with its build, or with its build and then `privacy-required`, which a listener in required
  privacy mode keeps last: `legion@<commit>`, judged by GitHub's compare of `--new-form-commit`
  with that commit, or `@sjawhar/<plugin>@<version>`, judged by its release tag
  (`pi-envoy-v<version>`; `claude-envoy-v<version>` for claude-envoy and codex-envoy). A build
  behind or beside the commit makes it false; a connection that names no build, a server that does
  not answer, a census that moved between its pages (a count that changed, or a page that does not
  begin with the connection the page before ended on, which a connection closing below the pages
  read shifts at an unchanged count) and one with no connection but its own make it unknown. It
  never reads port 8222.
- **(a3) The publishers**: every user of the hub that may publish a notification subject runs a
  listener pin at or after `--new-form-commit`. The users are read from the hub's `auth.conf`, the
  key of the one ConfigMap the `--hub-statefulset`'s pods mount that holds it, in the shape
  `infra/core`'s `Authorization.Render` writes, each line read whole
  (`lib/legacy-subjects-gate-publishers.jq`): each user, by its `# <name>` line, whose publish allow
  list can match a notification subject (`notifications.>`, `notifications.<x>.>`, `*.>`, `>`) or
  that has none, which allows every subject, unless one deny entry matches every notification
  subject. A line that only begins as one of Render's, which nats-server can read on past its
  value (`no_auth_user: "U…"; accounts { … }`), and a user's object with a key Render does not write
  (`pub` beside `publish`, say) or written otherwise than Render writes it (a key twice, or
  escaped) are another shape. Behind an auth callout, each entry of the auth service's
  `BROKER_NATS_SERVICES`, read from the Deployment `--broker` names once it has settled on its spec
  (its controller has seen its generation, every replica is of that spec and available, and none
  is terminating where the cluster counts those), is one too when
  `lib/legacy-subjects-gate-callout-publishers.json` marks its kind as publishing, by the name the
  service gives its user (`<kind>/<machine id>`). That list classifies every kind config declares,
  and a session's token; natscallout's
  `TestTheGateCountsEveryCalloutKindWhoseGrantPublishesANotificationSubject` holds it to those kinds
  and to the grants the service answers (`dispatch`, `edge-listener`, `listener` and
  `webhook-listener` publish today). Nothing the gate reads links a user to the stack that runs it,
  so the operator maps each
  with `--publisher <identity>=<pin key>`, repeated for a user more than one process runs, to a key
  of `daemon-release-gate.sh --listeners`, run beside the gate: `envoy` (the VM hub's listener),
  `envoy-cluster`, `dispatch` (Dispatch's listener) or `dispatch-server`. An edge listener's entry
  (`edge-listener/<machine id>`) maps to `envoy-cluster`: the deployment names the edge listener's
  replicas as that stack's. No edge listener runs yet, so until that stack runs one on a pin
  `--listeners` reads, the mapping is the operator's claim. It is true when every such user is
  mapped and every key it maps to printed `PASS`; a key that printed `GATE SHUT` makes it false; a
  user no `--publisher` maps, a key with no `PASS`, a `--hub-server` (whose users cannot be read),
  an `auth.conf` of another shape, a callout with no `--broker`, whose Deployment cannot be read,
  is rolling out or sets the variable through `valueFrom`, or whose auth service admits an entry
  of a kind the list does not classify, and no such user at all make it unknown, never a pass. The
  record keeps each `--publisher` as given, with its key's verdict (`facts.publishers`). The
  operator's account needs `get` of the ConfigMaps the StatefulSet mounts in `envoy` and, with
  `--broker`, of that Deployment in its namespace; a read it is refused is `UNKNOWN`, naming
  kubectl's answer, and the reading exits 3, the gate's `UNKNOWN`, never 2, which stays the usage
  error that reads nothing and writes no record. A user is judged by the pin it is mapped to, not
  by the build its connections run: a process outside the pins that holds a mapped user's
  credential is seen only by (a2), while it is connected. `lib/legacy-subjects-gate-publishers.jq`
  includes no module and calls builtins alone: jq 1.8.2 fails an assertion (`src/compile.c`,
  `expand_call_arglist`) when a function of an included module calls one its own module included,
  so its readers answer what they read as read and the judge writes it out.
- **(b) The consumers**: each consumer of the stream has acknowledged the newest message of the
  old-form subjects its filters match: its ack floor's stream sequence equal to that message's
  holds, since the floor's own message is acknowledged, and one below it shuts. It is unknown for
  every read the surface lines call unread: the NATS reads' log cut short, a consumer list not read
  whole, a consumer the server could not read (`missing`), fewer distinct consumers than the
  server counts, an empty list, a list with no Legion daemon's consumer, the stream's subjects not
  read whole or a read of the issue or agent family that saw nothing, and an old-form subject whose
  last message was not read. `legacy-subjects-purge.sh` purges on this fact and reads no consumer
  itself, so a consumer (b) did not read is one whose messages a purge would take unacknowledged.
- **(c) The stream** holds no old-form message, under any of the four families; unknown when the
  log is cut short, the subjects were not read whole, or a read of the issue or agent family saw
  nothing.

Every Envoy client names its build after its connection name: the listener, Dispatch and the
broker by the commit the envoy image stamps (`internal/buildversion`), the listener of the release
tarball by the commit its release build stamps the same way, the daemon by the commit
`legion version` prints, and pi-envoy and claude-envoy by the `dist/build-commit` stamp the
worker image writes beside their bundles, else a release's version.

**What the five facts do not cover.** The 72-hour wait they replace saw any client that used an
old form while the stream kept its messages, connected at the reading or not. The facts see a
client only while a pin names its build, (a1) for the clients `daemon-release-gate.sh --clients`
reads and (a3) for the listener pin each user of the hub that may publish is mapped to, or while it
is connected as the census runs (a2); between the two readings the listeners' counters and the
stream's old-form messages see one that writes. So no reading sees a client at an older build that
no pin names, or older than the pin it is judged by, and that is not connected from the first
reading to the census: a session started with a custom `--image`, a session parked or on a machine
that is off, a session on a developer box other than the one `--clients` reads, or an Envoy
listener outside the pins that connects as a mapped user. The span between the readings bounds it:
the longer it is, the more such clients come back and write while it runs, and nothing here sets it
longer than the 180 s above. What such a client meets when it comes back,
read from the code at this commit and from what the switch is to do (refuse the old form and
delete the code that reads both):

- **A session plugin** (pi-envoy, claude-envoy, codex-envoy) publishes no notification subject
  itself: its NATS grant publishes reply inboxes and its own agent-stream frames alone
  (`natsgrant`'s `session`), and every message, interest and role claim it gives goes through the
  listener's routes (`/v1/messages/send`, `/v1/messages/publish`, the registration). Until the
  switch the listener takes an old form and counts it. After it, the listener refuses it with
  `400 legacy_subject`, naming the new form: the call fails where the plugin sees it, nothing is
  stored, and an interest it cannot register delivers it nothing.
- **An Envoy listener at an older build** writes a session's agent subject in the old form itself,
  for the messages it builds for a session (`contracts.LegacyAgentSubject` in `cmd/listener`'s
  `role_lane.go`, `confirmed.go`, `role_keep.go` and `role_takeover.go` at this commit), straight
  to the stream, which its grant (`notifications.>`) and the stream's subjects let it store. Until
  the switch every reader takes both forms. After it no session consumer filters the old form, so
  such a message is stored, acknowledged to the listener and never delivered: lost, with no error
  to anyone. Its durable `listener-<machine>` on the stream names it to a reading (`UNKNOWN`)
  until the durable lapses, 7 days after the listener last used it (`cmd/listener/durable.go`).
  (a3) holds the user it connects as to a listener pin, so a listener the pins run is behind only
  when that pin is, and then the gate shuts; one run outside the pins under that user is not seen.
- **A session whose consumer is gone** (deregistered, swept, or unpulled past its inactive
  threshold, an hour or more, `bus.InactiveThresholdFor`) is no consumer (b) reads. When it
  registers again its consumer starts after its resume record's floor and takes what the stream
  stored for it since, in both forms until the switch (`bus.SessionConsumers`' `create`). The purge
  takes every old-form message up to the reading's last one, read by such a session or not, where
  the wait left them until they aged out. So a session whose consumer went while it was away and
  that comes back between the purge and the switch never gets the old-form messages sent to it
  before the producers moved. After the switch its consumer filters the new form alone, so it would
  not get them then either.
- **A restore of the stream** is no client, and no fact reads one. A restore makes the stream an
  archive holds, its messages and its consumers as they were when the archive was taken, and
  nats-server refuses one while a stream of that name exists (v2.15.1's `jsStreamRestoreRequest`
  and `jsClusteredStreamRestoreRequest`), so it follows a delete of the stream. The clustered hub's
  move user may make both, as an operator's act: its grant holds the stream's delete, the restore
  request and the subjects the archive's chunks go to (`$JS.API.STREAM.DELETE.*`,
  `$JS.API.STREAM.RESTORE.*`, `$JS.SNAPSHOT.RESTORE.>`; `prodRenderMoveDestination` in
  `infra/gcp/production_render_test.go`, as `infra/gcp/testdata/production-render.golden` renders
  it), and no other user that render writes may publish the restore request. The same grant's
  `$JS.API.STREAM.UPDATE.*` can instead name a copy restored under another name among the stream's
  sources, and the stream stores what it sources under each message's own subject (nats-server
  refuses an update of a stream's mirror, not of its sources). An archive taken before the purge
  holds the old-form messages the purge took, and a restore keeps the stream's `envoy_stream_id`,
  which lives in its configuration (`bus.StreamIDMetadataKey`). So a restore of such an archive
  after the second reading that read (c) clean puts old-form messages back on
  `ENVOY_NOTIFICATIONS`, and only a new reading would see them: the operator restores no such
  archive, under any name, between that reading and the switch. Until the switch every reader
  takes both forms. After it a consumer the listener sets filters the new form alone and delivers
  no restored old-form message, which stays stored; a consumer the archive brings back keeps the
  filters it had then, both forms, until the listener sets them again (`bus.SessionConsumers`'
  `Ensure` and `UpdateFilter`).

(a3) also reads the users the hub and its auth service are given, not the ones their running
processes hold. A hub server loads `auth.conf` from the ConfigMap only once the kubelet updates the
mounted file and the chart's config reloader reloads the server. The hub's pod template carries no
checksum of the ConfigMap (`configChecksumAnnotation: false` in `infra/gcp/clusteredhub_kube.go`),
so a change to it rolls no pod, and the StatefulSet reads settled while a server still admits a
user the ConfigMap has dropped. In the same way, on a cluster that does not count terminating pods
(`status.terminatingReplicas`), an auth service whose old pod is still stopping reads settled,
and that pod can answer the callout by its old list until it stops. A user dropped in such a span
that still connects at an older build is seen only by (a2), while it is connected.

**The `legacy-cutover` user.** The census and the purge run as one temporary static NATS user of
the hub, which the deployment adds for the cutover and removes before any project is private (a
hub with a private project refuses every static client user). It publishes exactly
`$SYS.REQ.SERVER.PING.CONNZ`, `$JS.API.STREAM.PURGE.ENVOY_NOTIFICATIONS`,
`$JS.API.STREAM.INFO.ENVOY_NOTIFICATIONS`, `$JS.API.CONSUMER.LIST.ENVOY_NOTIFICATIONS` and
`$JS.API.STREAM.MSG.GET.ENVOY_NOTIFICATIONS`, and subscribes `_INBOX_legacy_cutover.>` alone.
Its Jobs run in `envoy` as the ServiceAccount `legacy-cutover`, mount its nkey seed through the
SecretProviderClass `legacy-cutover-nats-seed` as the file `nats-seed`, and take the inbox prefix
`_INBOX_legacy_cutover`. The deployment grants that ServiceAccount alone the read of the seed, and
no developer box's own identity reads it, but any principal that may create pods in `envoy` can
start one as that ServiceAccount with that class mounted, as these Jobs do, and read the seed:
the gate's operator already holds that role. So while the deployment keeps the user, the boundary
around its grant, the purge of `ENVOY_NOTIFICATIONS` among it, is who may create pods in `envoy`,
the boundary the listener's own seed has.

### legacy-subjects-purge.sh

`legacy-subjects-purge.sh --context <kube-context> --reading <record>` makes fact (c) true in place
of waiting out the stream's retention. It refuses (`REFUSED`, exit 1), calling nothing, unless the
record is a second reading of that cluster whose (a1), (a2), (a3) and (b) are `true`. It then runs
one Job as the `legacy-cutover` user (`lib/legacy-subjects-purge-nats.sh`) that purges nothing when the
stream is not the reading's (its `envoy_stream_id`), when its subjects cannot be read whole, or when
an old-form subject holds a message after the newest one the reading found; otherwise it purges
each old-form subject by itself (`$JS.API.STREAM.PURGE.ENVOY_NOTIFICATIONS` with that literal
subject as the filter, so no new-form message goes, and the sequence after the newest old-form
message the reading found as its `seq`, so an old-form message published after the Job's check
stays) and reads the subjects back. It prints a `PURGED` line per subject and `PURGED` (exit 0)
when the read-back holds no old-form subject, or `UNKNOWN` (exit 3). Its Job is created, deleted
and read back as the gate's are, labelled `created-by: legacy-subjects-purge`.
`legacy-subjects-purge.test.sh` proves each verdict against a fake `nats` that keeps the stream's
messages, so each case reads what the stream holds after the driver ran; CI runs it beside the
gate's test.

### What the gate reads

What it reads, all of it read-only:

- **Every listener's counter**: `envoy_listener_legacy_subjects_total` (every label set: `interest`
  for a topic a registration named, `role` for a role a claim named, `role_read` for a valid role a
  publish, the role lane or `GET /v1/roles/<role>` named) and the start-time gauge
  `envoy_listener_start_time_seconds`, whose one label, `machine`, is the listener's
  `ENVOY_MACHINE_ID`. The listeners in the cluster are found by what they run, not by name: every
  container, in any namespace, of an image whose path ends `legion/envoy` that runs the image's own
  entrypoint (`envoy-listener`), on the bus the reading is about: the `NATS_URLS` of the
  `envoy-listener` Deployment, or a `NATS_URLS` named with `--bus-alias`. A listener container on
  another bus (a load-test stack's, on its own NATS) is named (`SKIP`), with its machine and its
  `NATS_URLS` (any user, password or token in it masked: `user:***@`, `***@`), and not read. Each
  is read from its pod's log: a listener logs the two metrics, as `/metrics` serves them, on a
  `listener legacy subjects` line every minute, and the gate takes the newest of the last five
  minutes, which must be at most three minutes older than
  the reading. The log and not `/metrics`, because the operator may read every listener pod's log
  and may not reach Dispatch's listener's `/metrics`: the API server's pod proxy is refused in
  namespace `dispatch`, and that listener's NetworkPolicy admits its port from Dispatch's own pods
  alone. A listener outside the cluster, such as a VM hub's, is named with
  `--listener <machine>=<url>`, the machine being its `ENVOY_MACHINE_ID`, and read at
  `<url>/metrics`. Each reading is held to the machine it was read as: an outside listener's gauge
  must name the machine the operator gave, and a pod's must name its container's
  `ENVOY_MACHINE_ID` when it names one, so a URL serving another listener prints `UNKNOWN` rather
  than counting for that machine. Every listener with its durable on the bus (`listener-<machine>`),
  bound now or not, must be one of those: one that is not prints `UNKNOWN` by name, so a listener
  nobody named, or one offline, asleep or restarting at the reading, is never left out of the count
  while its durable lasts (7 days unbound); the line says to name it with `--listener` if it runs
  outside the cluster, or its `NATS_URLS` with `--bus-alias` if it runs in the cluster and dials the
  bus by another address. A listener container on another bus that serves as the machine of a
  listener the reading read prints `UNKNOWN`, naming both: that machine's durable can be either's,
  so the one read does not show what the other counted. So does one whose `ENVOY_MACHINE_ID` is no
  literal value (set through `valueFrom` or `envFrom`, holding a `$(VAR)` reference Kubernetes
  expands, or not set), whose machine the gate cannot read; set it as a literal value. A literal
  machine is read trimmed of white space, as the listener reads it. A listener container that lists
  `ENVOY_MACHINE_ID` or `NATS_URLS` more than once prints `UNKNOWN`, naming every value: the
  kubelet takes the last entry of a name, and the gate would read the first.
- **Over NATS**, from a one-off Job in namespace `envoy` that connects as the in-cluster listener
  does (`lib/legacy-subjects-gate-nats.sh`): who the server says the connection is
  (`$SYS.REQ.USER.INFO`, which the in-cluster listener's static grant refuses, so the gate then
  names the credential: the seed's nkey user, or the token's subject); the stream's info; every
  consumer of the stream (`$JS.API.CONSUMER.LIST`, which the listener's grant holds, where `nats
  consumer ls` asks `CONSUMER.NAMES`, which it does not); the stream's subjects under
  `notifications.dispatch.issue.>`, `notifications.agent.>`,
  `notifications.envoy.exceptions.notifications.agent.>` and `notifications.envoy.kept.>`; the
  last message of each of those subjects in an old form (`$JS.API.STREAM.MSG.GET` by
  `last_by_subj`: its subject, stream sequence and time alone, never its content; at most 1000 of
  them, the rest counted, since they only name the newest old-form message and decide no verdict);
  and every record of the interest store `envoy_interests`. A list longer than one answer is read
  page by page, each page from the last item of the page before, and a refused or empty answer
  ends that list's reads at once.

The first reading shuts on no old-form name. The stream keeps the old-form messages published
before every producer moved, and interest records and consumer filters may still be in an old
form, so the first reading names each it finds (`FOUND`) and records the stream's last sequence,
the newest old-form message and every old-form counter. The second reading shuts on any old-form
message the stream still holds (one published after the first reading's last stream sequence named
apart); a listener whose count rose
under any kind; a consumer one of whose filters only an old-form name matches and whose new form
the same consumer does not also filter under every project its names carry (a Legion daemon's
`legion-go-<project>-<kind>` or any other; a session consumer filters both forms of its topics
until the old form is refused, so its old filter loses nothing; a new form under one project,
beside an old filter whose names carry any, covers that project alone); an interest record holding
an old-form topic other than its session's own agent subject, which the listener writes into every
record itself until the old form is
refused; a reading named with `--since` that shut the gate; less than 180 s between the two, or a
listener whose counter line is no newer than the one the first reading read; and a fact read false.
The old form is the gate's own
rule (`lib/legacy-subjects-gate-forms.jq`, `old_form`, which the gate also hands the Job to choose
the subjects whose last message it reads), so the gate stays right once the code that reads both
forms is deleted. It takes as old a filter that matches some old-form name of a family the rename
moved and no new-form name of it, even where it names no key: `notifications.dispatch.issue.*.comment.created`
has the old form's length, one token short of every new-form issue event's name, so it hears the
old form alone; the listener's counter takes it as old too (`contracts.LegacyIssueFilter`). A filter
that reaches a family through a wildcard in the family's own tokens
(`notifications.dispatch.*.*.comment.created`, `notifications.*.reviewer`, `*.role.reviewer`,
`notifications.envoy.kept.*.x`) is held to the same rule; the counter holds an issue filter to it,
and is narrower on the agent, role and kept families' wildcards.

What it cannot see prints `UNKNOWN`, never `GATE OPEN`: a surface it could not read or that
answered nothing (no listener, no Legion daemon consumer, no issue or agent subject on the stream,
no interest record, which a production bus always holds), a refused read named by its request, a
list whose pages do not join (the server's count changed between them, a page does not start at
the last item of the one before, or fewer distinct items were read than the server counts), an
answer that is no JSON object, a listener that is not running or whose newest counter line is
stale, a build that logs or serves no old-form counter, a reading whose start-time gauge names
another machine than the one read (or none, outside the cluster), a listener that restarted between
the readings (its pod's restart count or its start-time gauge moved, or it is a new pod), a
listener of the first reading that is gone, a listener on another bus that serves as the machine of
a listener read or whose `ENVOY_MACHINE_ID` is no literal value, a start-time gauge served at one
reading only, a record that cannot be written,
and at the second reading: a first reading that did not read every surface, a stream that is not the
one the first reading read (its `envoy_stream_id` changed), readings further apart than a
listener's durable outlives its listener, and a fact it could not read. A listener read at two
readings is compared only while both readings show it is the one process. A judgement that fails
on what it was given prints `UNKNOWN` and writes its record too.

The Job takes the ServiceAccount, the NATS URL, and the NATS seed file (or, with `--token-file`,
the projected token) and the volume holding it from the listener Deployment `envoy/envoy-listener`
as deployed, runs the nats-box image the deployment pins for its own NATS Jobs as nobody (65534)
with every capability dropped, no Kubernetes API token mounted and a scratch directory in memory,
with `backoffLimit: 0`, `activeDeadlineSeconds: 300`, `ttlSecondsAfterFinished: 600`, and labels
`created-by: legacy-subjects-gate` and `owner: <your login>` (`unknown` for a uid with no name).
The gate reads the Job's log, deletes it and reads back that no Job or pod of its name is left;
one it could not delete prints `UNKNOWN` with the command that deletes it, and one it could not
create is never deleted. The Job's log holds what the gate judges and no more: of an interest
record, its session id and its topics, never its directory, machine or title; of a stored message,
its subject, stream sequence and time; of a seed `nsc` could not read, a fixed line. The cluster
keeps that log in its logging backend after the Job is deleted, as it keeps the listener's own,
which already logs every topic it delivers, so the Job adds no kind of text the namespace does not
log.

It prints `IDENTITY` (whom the NATS reads ran as), `READ`, `SKIP` (a listener container on another
bus, with its machine), `PASS`, `FOUND` (an old-form name a first reading found), `GATE SHUT` or
`UNKNOWN` per surface, the Job's creation and deletion, and the
verdict alone on the last line; no line of a reading prints a URL's user, password or token
(`user:***@`, `***@` in its place), whether a `NATS_URLS` or a `nats` error naming its server holds
it. The last line is `GATE OPEN` (exit 0) at a clean second reading, `GATE SHUT` (exit
1), `UNKNOWN` (exit 3), and at a first reading that read every surface `FIRST READING`, naming its
`FOUND` count, the stream sequence the second reading reads after, and when to read again (exit 4).
It writes the reading to `--record` in every case, as a new file in a directory that exists when
the gate starts: a file made at that path meanwhile is left as it is, and the reading prints
`UNKNOWN`. A second reading that opened is a first reading for the next one. A usage error exits
2 and reads nothing. It
needs `kubectl` signed in to the cluster as an account that may list pods in every namespace, read
the logs of the listener pods in each namespace that runs one, read the listener Deployment, and
create, read, read the logs of and delete Jobs and pods in `envoy` (a developer box's account: list
through its `container.viewer` role, the rest through its `edit` role in `envoy` and its `pods/log`
read in `dispatch`), plus `jq`, `curl` and `base64`; at a second reading, `gh` (read access to
cybermonklabs/legion), read of the hub StatefulSet and of the ConfigMaps its pods mount in `envoy`,
with `--broker` read of that Deployment in its namespace, and what `daemon-release-gate.sh` needs.

`legacy-subjects-gate.test.sh` proves every verdict behind a fake `kubectl`, a fake `curl`, a fake
`gh` and a fake `daemon-release-gate.sh`, with each Job's log written in its own format, runs the
Job's own script under `sh` behind a fake `nats`, and holds the old-form rule row by row. Each run
of the test runs one group of its cases, `readings`, `facts`, `publishers` or `rules`, with the same
command shape as `daemon-release-gate.test.sh` (`<group>`, `--groups`, exit 2 for none or an unknown
one, and for any run while a `group_<name>` function of the file is one the list does not name),
and the loop that runs every group, each alone, is
`failed=0; for g in $(bash scripts/legacy-subjects-gate.test.sh --groups); do bash scripts/legacy-subjects-gate.test.sh "$g" || failed=1; done; [ "$failed" = 0 ]`.
CI runs each group as a pool entry of its own in the `envoy-go-checks` job of
`.github/workflows/ci.yaml`.

## Measuring search on a copy of the corpus

Three scripts measure a change to Dispatch search against the real corpus rather than a seeded
one. The copy is production data: it stays on the machine that restored it.

`corpus-copy.sh` restores the newest nightly dump into a Postgres container of its own and prints
its `DATABASE_URL`. The bucket the dumps land in is the deployment's, so it is a required input:

```bash
DISPATCH_BACKUP_BUCKET=<bucket> packages/envoy/scripts/corpus-copy.sh
```

It downloads the dump under `DISPATCH_CORPUS_DIR` (default `$TMPDIR` or `/tmp`) and deletes it once
it is restored, whether or not the restore succeeded. `DISPATCH_CORPUS_CONTAINER` (default
`dispatch-corpus-pg`), `DISPATCH_CORPUS_PORT` (default `55433`, on `127.0.0.1`) and
`DISPATCH_CORPUS_DATABASE` (default `dispatch_corpus`) name the copy. Run again while the container
holds the database, it prints the URL and restores nothing; `docker rm -f -v <container>` deletes the
copy and its data volume.

`corpus-copy.sh` restores the dump with `restore-dispatch-dump.sh <dump-file> [database-name]`,
which restores one dump on any server: into a database of its own on the server
`DISPATCH_ADMIN_URL` names (default: `dispatch-pg`'s), after which it prints that database's
`DATABASE_URL`. The printed URL leaves out any password `DISPATCH_ADMIN_URL` carries, which its
operator already holds, and keeps the default's fixed dev password `dispatch`.

`search-smoke.sh` prints what a searcher sees for each query in a file
(`search-smoke-queries.txt` is one): it starts `envoy-dispatch` against the copy, built from this
checkout or named with `--binary`, and prints each answer as one line of totals, a `took_ms` line,
and one `pos kind owner id snippet` line per hit. Two builds' runs diff, which is the before and
after of a ranking change. The server runs with a throwaway `HOME`, a made-up agent token and a
trusted identity header, so it reads no operator configuration and holds no credential, and with
NATS off. It migrates the database it is given, as every start does, so point it only at a copy.

```bash
DATABASE_URL=<copy> packages/envoy/scripts/search-smoke.sh \
  --queries packages/envoy/scripts/search-smoke-queries.txt [--binary <envoy-dispatch>] [--limit 20] [--offset 0]
```

`search-latency-compare.sh` compares a base checkout (usually `main`) with this one on the same
copy: it runs `TestSearchLatencyOnCorpus` from each, alternately, for five rounds by default, prints
every run's p50 and p95, and exits 1 when this checkout's median p95 is more than 10% above the
base's. A copy answers in whatever time the machine and its load allow, so the bound is relative,
never a fixed number of milliseconds.

```bash
DISPATCH_BENCH_DATABASE_URL=<copy> packages/envoy/scripts/search-latency-compare.sh <base-checkout> [rounds]
```

## build-dispatch-build.sh

Builds one Dispatch build from a commit of this repository into a directory, for the two-build
test (`cmd/dispatch/twobuild_*_test.go`, `go test -tags twobuild`), which runs it beside this tree
on one Postgres and one NATS, and for the browser suite's cross-build run
(`packages/dispatch/e2e/cross-build.multiprocess.e2e.ts`), which drives one build's page against
the other build's server. It extracts `git archive <commit>` into `<dir>/src`, so it makes no
worktree or branch, and builds each part as that commit's own image build does:
`bun install --frozen-lockfile`, the contracts' `gen:go` and `build`, `bun run build:web`, the
commit's own `packages/envoy-client/scripts/build-dispatch-cli.sh`, and `go build ./cmd/dispatch`
with `GOTOOLCHAIN=auto` and `-ldflags "-X main.buildCommit=<sha>"`. `bun run build:web` is stamped
with `DISPATCH_BUILD=<sha>`, so each commit builds the same web app wherever it runs.

```bash
packages/envoy/scripts/build-dispatch-build.sh --previous-release --out "$TMPDIR/dispatch-previous"
packages/envoy/scripts/build-dispatch-build.sh --commit <sha|tag> --out <dir>
```

`--previous-release` builds the newest `legion-envoy-v*` tag that is an ancestor of
`git merge-base HEAD origin/main`, so it needs `origin/main` and the tags fetched. `--commit HEAD`
builds the current branch the same way. The script refuses a commit that is not an ancestor of
`HEAD`, and a commit older than the release `legion-envoy-v30.11.0`, the oldest build either test
can run as the earlier side: that release carries migration 0117, from which two builds share one
database, and migration 20261111210103, after which every project it creates must name a default
assignee (`cmd/dispatch/README.md`, "Database migrations"), serves on a socket handed to it, which
the browser harness holds for it, and knows the one dev sign-in cookie key that run gives both of
its servers. `<dir>` must be absent or empty, or already
hold a complete build of the same commit, which the script leaves as it is. It then holds
`envoy-dispatch`, `web/` (the web app), `dispatch.js` (the `dispatch` command, run as
`bun dispatch.js`), `pmdoc/testdata/corpus/`, `pmdoc/schema/blocks.json` and `text/testdata/` from
the commit, and `COMMIT`, the full sha, written last. Point `DISPATCH_PREVIOUS_BUILD` at `<dir>` to
run the two-build test.

`--resolve` in place of `--out <dir>` builds nothing: it makes the same refusals and prints the full
sha the script would build, which CI's `dispatch-two-builds` job (`.github/workflows/ci.yaml`) keys
its cache of the build by before it builds.

```bash
packages/envoy/scripts/build-dispatch-build.sh --previous-release --resolve
```

## Measuring the related-item check on a project's duplicates

`related-recall.sh` copies one project's pairs of issues closed one into the other, and every other
issue of the project they compete with, from a Dispatch server into a JSONL file, for
`TestRelatedRecallOnDuplicates` (`internal/dispatch/api`). A pair is a done issue whose close
reason names one other issue that covers it: `Duplicate of`, `Duplicate:`, `Folded into`,
`Covered by` or `Superseded by`, in any case, followed by a Dispatch issue reference
(a Dispatch link to `<KEY>`, a bare `<KEY>` of one of the server's projects, or an `/issues/<KEY>` link).
The close reason is the issue's last top-level message posted at or before its close, the message
`dispatch issue-update --status done --reason` posts just before the close; the `issue.closed`
event carries no reason. A reason naming only a pull request, several issues or the issue itself
is not a pair. A reason its author deleted since has no words left and is counted as deleted,
never as no reason. Two closes naming the same two issues make one pair, by the first close.

Each pair's query is its later-filed issue as filed: its first title and first spec version. That
is the closed issue when the issue its reason names came first (forward), and the named issue
when that came later (reversed). The target, the issue the check should list, is the earlier one,
its title and spec as of the query's filing. Pairs naming another project's issue, or one that
does not exist, are counted and left out. It reads with the caller's own token, sends only
`GET`s, one at a time, and prints counts only: done issues read, close reasons with a wording,
close reasons deleted since, those that are not a pair by what they name (`no_reference` is a
wording followed by no issue or pull request), pairs found and kept per wording with forward and
reversed, pairs left out by reason, chains (a pair's named issue itself closed into another), and
issues copied.

```bash
DISPATCH_URL=<server> DISPATCH_TOKEN_FILE=<token file> \
  packages/envoy/scripts/related-recall.sh <project> "$TMPDIR/recall.jsonl"
```

The file is production data: it is written with mode 600 and never committed. The test loads it
into a fresh test database, every issue open, under its own key, with its latest title and spec.
For each pair it sets the target's title and spec to their text at the query's filing, takes the
query out of the search, refreshes the term statistics, runs the check's old 40-word OR query and
its keyword search over the query's text, then puts both issues back. It prints each pair's
wording, direction, the target's rank in each search and whether each lists it among its three
related items, then the counts per wording and over every pair. An idf-weighted coordination rank
of the same terms is printed beside them as an experiment. `DISPATCH_RECALL_REQUIRE_NO_LOSS=1`
fails it if the keyword search lists fewer targets than the old query.
`TestRelatedCheckLatencyOnRecallCorpus` loads the same corpus and prints the keyword search's p50,
p95 and max over 20 runs for the text of the issue `DISPATCH_RECALL_LATENCY_ISSUE` names and for a
10,000-word spec, and the refresh's duration.

```bash
cd packages/envoy && DISPATCH_TEST_DATABASE_URL=<test database> DISPATCH_RECALL_CORPUS="$TMPDIR/recall.jsonl" \
  go test ./internal/dispatch/api -run 'TestRelatedRecallOnDuplicates|TestRelatedCheckLatencyOnRecallCorpus' -v -count=1 -timeout 60m
```

## Measuring Dispatch's statements and its write routes on the seeded database

These are INFRA-325's own measurements: every changed statement's plan and time (A8), and the
median wall time of the six write routes the new triggers slow (A9). Both run against the seeded
measurement database `cmd/dispatch-seed` fills, never against a test database and never against
production. `DISPATCH_BENCH_DATABASE_URL` is the one gate: CI leaves it unset, so CI runs no
measurement.

### The statement timings

`internal/dispatch/benchtime` is the runner, and each package that owns statement texts carries
its own `statement_timing_test.go`, all named `TestStatementTimings`: `internal/dispatch/api`,
`internal/dispatch/refs`, `internal/dispatch/docs`, `internal/dispatch/sessionanswers` and
`internal/dispatch/legion/metrics`, whose one run takes a database `main`'s seeder filled and migrates it itself (its doc comment says how).
`Pair` takes a named pair of statement texts with their arguments, runs `EXPLAIN (ANALYZE, BUFFERS)` of each alternately on one connection, reports planning plus execution as the median of runs 2 to 12, prints both plans and fails when the after text's median is not below the before text's.
`Report` is that same two-sided reading with no bound, for a statement whose gain is real but smaller than the run-to-run spread of the parts it shares a statement with: the gate then sits on the piece whose text differs, as a pair of its own.
`PairBuffers` reads the shared buffers of each side's top plan node, under the plan made for its values and under the generic plan, prints each count with its plan, and fails when the after text does not read fewer under each plan.
The runner records the server settings it found and the subjects it bound (the largest project, its most heavily linked issue, the most anchored document, five sessions, an embedding, three words, and the start of the agents' answers window with its three sessions), each read from the database at run time, so a re-seed moves them with it.
A database seeded before the seed wrote deliveries holds no answers subjects, so every package's `TestStatementTimings` then fails when it binds its subjects: seed the database again with this checkout's `cmd/dispatch-seed`.

```bash
cd packages/envoy && DISPATCH_BENCH_DATABASE_URL=<seeded database> \
  go test -run TestStatementTimings -v -count=1 -timeout 90m \
  ./internal/dispatch/api ./internal/dispatch/refs ./internal/dispatch/docs ./internal/dispatch/sessionanswers
```

A statement whose gain needs a table a migration of this release adds has no such pair, because one schema cannot hold both sides of it.
`Before` and `After` measure one side of such a statement alone, with its plan and no bound, each line naming the side it read: the after side on a database at this release's schema, the before side on one migrated from the release before it.
Running this same test against each of the two databases is what puts the two sides together.
A statement whose gain needs only an index is a pair all the same, as `benchtime`'s package comment says: its before side's `Setup` drops that index, or puts back the one the release before read through, in the measuring transaction, which the run rolls back, so one database holds both sides.
Each test file says which statement is under which protocol and why.

`TestRelatedTermsRefreshTiming`, in `internal/dispatch/api`, measures the related-terms refresh,
which has no statement pair: it times one whole pass of the release before this one, one whole
pass of this build with no change, and eleven rounds each preceded by a hundred item writes
outside the timed part, and reports the median of the eleven. It writes 1,100 items to the
database it measures and leaves them there, so run it after the statement timings.
Its verdict is the wall time of those passes, which a loaded machine moves as much as the code
does, so it also needs `DISPATCH_BENCH_TIMING` set, and it skips without it.

```bash
cd packages/envoy && DISPATCH_BENCH_DATABASE_URL=<seeded database> DISPATCH_BENCH_TIMING=1 \
  go test -run TestRelatedTermsRefreshTiming -v -count=1 -timeout 90m ./internal/dispatch/api
```

### The write routes

`route-timings.sh` times the six write routes against one running server: the median wall time of
50 requests to each of `POST /api/v1/issues/{key}/comments`, `.../asks`, `.../messages`,
`.../artifacts` under a name that already exists, that same upload over a 100-660 KB document,
and `PATCH /api/v1/issues/{key}` with a title alone. It prints one tab-separated line per route -
the label, the route, the median in milliseconds and every reading - so a reader sees the spread.

The caller gives it the base URL and the issue key, so one command measures the base server and
the head server, and the plan's three base-and-head pairs are a loop:

```bash
for round in 1 2 3; do
  packages/envoy/scripts/route-timings.sh --url "$BASE_URL" --issue SEED1-1 --label "base-$round" >>runs.tsv
  packages/envoy/scripts/route-timings.sh --url "$HEAD_URL" --issue SEED1-1 --label "head-$round" >>runs.tsv
done
packages/envoy/scripts/route-timings.sh --summarise runs.tsv
```

`--summarise` prints each route's runs, the highest base run - what a rise is judged against,
since a rise inside the spread of the base runs is no rise - and each head run against it.
`DISPATCH_USER` names the caller (default `bench`), and the server must take it as a human
identity. The script writes 50 comments, 50 asks, 50 messages, 100 document versions and 50 title
edits for every run, which is what A9 measures: run it after the statement timings, and re-seed
before anything reads a row count again. `--requests`, `--body-bytes`, `--artifact` and
`--large-artifact` are the knobs; `--help` lists them.

### The split of search's buffer reads

`TestSearchReadSplitScript` and `TestSearchReadSplitReport` (`internal/dispatch/api/search_split_test.go`)
split the shared buffer reads of search's keyword statement and meaning statement.
For the rare, the medium and the common word, in the every-project form and the one-project form,
they compare `main`'s statements at 497581c7 (`search_oracle_test.go`) with the head's. Each run is
split into the keyword arms' ranking, the keyword arms' reads of their matches, each meaning arm,
the page and `CTE q`. The ranking is the keyword arms' reads less those of the same statement with
a constant rank in place of `ts_rank_cd`. Unlike the measurements above, this one also runs against
production: psql runs every statement, so the production run needs only the read login's command
(below). The tests skip unless their variable is set, so CI runs neither.

The pipeline has five steps. `$OUT` is an empty directory under `$TMPDIR`, and `$URL` is the
database measured.

```bash
cd packages/envoy
# 1. Write subjects.sql: benchtime's rules for the project, its issue's vector and the three words.
DISPATCH_SEARCH_SPLIT_OUT=$OUT go test -count=1 -run '^TestSearchReadSplitScript$' ./internal/dispatch/api
# 2. Read the subjects of the database measured.
psql "$URL" -X -q -At -v ON_ERROR_STOP=1 -f "$OUT/subjects.sql" -o "$OUT/subjects.json"
# 3. Write split.sql and split.json. The test prepares each statement on a migrated database of its own
#    to learn its parameter types; on the seeded database it also holds subjects.json to benchtime's rules.
DISPATCH_SEARCH_SPLIT_OUT=$OUT DISPATCH_TEST_DATABASE_URL="$LEGION_TEST_PG_DSN" DISPATCH_BENCH_DATABASE_URL="$URL" \
  go test -count=1 -run '^TestSearchReadSplitScript$' -v ./internal/dispatch/api
# 4. Explain every run; psql writes each plan under $OUT/plans.
psql "$URL" -X -q -v ON_ERROR_STOP=1 -f "$OUT/split.sql"
# 5. Print each part's medians, spreads and match counts, and apply the rule.
DISPATCH_SEARCH_SPLIT_IN=$OUT go test -count=1 -run '^TestSearchReadSplitReport$' -v ./internal/dispatch/api
```

Each run is `explain (analyze, buffers, verbose, format json) execute` of a statement prepared once,
in a read-only transaction that is rolled back, under `plan_cache_mode = force_custom_plan` and the
meaning scan's settings without the server's 15 s bound. The meaning statement is the one the
server picks for the form, from whether the embeddings `project_key` fill is done (`filled` in
`subjects.json`). Each side takes 5 runs of each statement unless `DISPATCH_SEARCH_SPLIT_RUNS`
says otherwise, alternating `main`'s side and the head's, and each run is followed by its run with
the constant rank. The 240 plans of 5 runs at `--scale 0.01` took one minute in the pod.

A word that this public repository may not name (a person, a customer, a company, a repository
or a host) is passed over for the next word by the same rule: give step 2
`-v pass_over='{word,...}'`. split.sql writes each plan to the absolute path of `$OUT` where step 3
ran, so run psql where that path is writable.

The report prints each run's parts with their shared hit and read blocks, and their sum beside
the run's total. Then it prints each part's median and spread (the largest run less the smallest)
on each side. The meaning document arm passes when the head's median is below `main`'s; every
other part but `CTE q` passes when the head's median is within `main`'s spread of `main`'s
median. It also prints the matches of each of the head's keyword arms, and fails when the common
word matches 1,000 or fewer items of every kind. Last, apart from the split and judged by no rule,
it prints the joined statement's plans: each plan file with its top node and total cost, and for a
custom plan its execution time and shared buffers, and then for each side and word one line that
names the custom plan with its median time and buffers, the same plan explained without
`ANALYZE`, and the side's generic plan with its top node and total cost. A run cut twice reads as
cut, with its refusal; a plan file that is not there reads as not run, which is every plan beside
the split after `split.sql`. The plans the parser was written from are in
`internal/dispatch/api/testdata/search_split`, and its `README.md` says how they were captured.

#### The production form

On production the reads go through a production read-only login. The rules in the deployment
repository's read-only database guide (`reads.md`) allow
one run of its one command for each read: `psql -X -q -w -v ON_ERROR_STOP=1 --single-transaction
-c 'SET TRANSACTION READ ONLY' -f - <conninfo>`, with the query on its input and a token of the
login as the password. psql opens the read-only transaction itself, so a read sends no `BEGIN`,
`ROLLBACK`, `SET TRANSACTION`, `PREPARE`, `EXECUTE`, session `SET` or psql backslash command, and a
read written by hand writes `public.` before each name of the database. `subjects.sql` and
`split.sql` break those rules, so steps 1 and 3 also write a production form beside them, in the
same `$OUT`:

- `subjects-read.sql`, written at step 1: the read of `subjects.sql`, which also writes each name
  with its schema (`public.issues`), with the words to pass over written in in place of psql's
  variable. `DISPATCH_SEARCH_SPLIT_PASS_OVER` lists them, comma-separated, for step 1; unset or
  empty, it passes over none. It prints the same JSON as `subjects.sql`.
- `split-read/NNN-<name>.sql`, written at step 3: one file for each explain, numbered in the order
  `split.sql` runs them. A file holds `set local search_path = public`, the run's settings and one
  `explain (analyze, buffers, verbose, format json)` of the server's statement text byte for byte,
  with each parameter written in as its value cast to its type, such as `(20::bigint)`. Postgres
  plans that text as it plans the prepared statement for the same values under
  `plan_cache_mode = force_custom_plan`. Under that `search_path` it looks up each bare name of the
  text in `pg_catalog` and then in `public` alone, matching explicit `public.` qualification while
  keeping the server's exact SQL text intact. Each plan goes to
  the file `split.sql` writes for the same run, so step 5 reads either form alike.
- After the split's runs, the plans of the joined meaning statement in the one-project form, on
  both sides, which the report prints apart from the split and judges by no rule. A search runs
  that statement for a request that names a filter, and for a project while the fill is not done,
  and its plan can change to the generic plan after a connection's fifth run of it. Where the fill
  is done, so that the one-project form runs the scoped statement, these are runs of the joined
  statement, as many a side as the split's, alternating the sides; where it is not done, the
  split's own runs of it serve. Then, for each word and side, the same custom plan explained
  without `ANALYZE`, which runs nothing, and for each side `explain (generic_plan, verbose, format
  json)` of the text with its parameters. Their plan files are under `joined/`, and `split.sql`
  runs none of them.
- `split-read/list.tsv`: one line for each file, in their order, tab-separated: the file, the plan
  file it writes, and its part. The part is `split` for a run of the split, which the rule judges,
  and `joined-custom`, `joined-plain` or `joined-generic` for the joined statement's plans beside
  it. The paths are relative to `$OUT`.

psql prints a plan as clean JSON only with `-A` (unaligned) and `-t` (tuples only). Without `-A`
it pads the text and ends each line with `+`; without `-t` it adds a header and a row count. Both
are output options and send nothing, so the production run adds them to the command, and writes
each answer to its file with shell redirection. The files hold UTF-8, the headline options' two
private-use characters among them, which psql sends as they are: the pod's client encoding is
UTF8.

Each file runs in a session of its own, where `split.sql` runs every plan in one session, so a plan
of the production form also counts the catalog pages a new session reads as it runs the
statement. On the seeded database at `--scale 0.01`, the 240 plans of the production form had the
nodes, indexes and estimated costs of `split.sql`'s 240 plans of the same runs, and read 0 to 211
shared buffers a plan more; `main`'s run and the head's read the same more in 117 of the 120 pairs.
The 248 files took 3 minutes in the pod.

The production run, outside the agents' peak hours. `read_file` is the read login's command with
the `PGPASSWORD` line of `reads.md`, its query read from the file `$1` and its answer written to
`$2`. Step 3 takes 3 runs a side, and has no `DISPATCH_BENCH_DATABASE_URL`:

```bash
cd packages/envoy
read_file() {
  PGPASSWORD="$(<the token command of reads.md>)" \
    psql -X -q -w -v ON_ERROR_STOP=1 -A -t --single-transaction -c 'SET TRANSACTION READ ONLY' -f - "<the conninfo of reads.md>" \
    < "$1" > "$2" 2> "$2.err"
}
# 1. Write subjects.sql and subjects-read.sql.
DISPATCH_SEARCH_SPLIT_PASS_OVER='<word>,...' DISPATCH_SEARCH_SPLIT_OUT=$OUT \
  go test -count=1 -run '^TestSearchReadSplitScript$' ./internal/dispatch/api
# 2. Read the subjects: one run of the command.
(cd "$OUT" && read_file subjects-read.sql subjects.json) || cat "$OUT/subjects.json.err"
# 3. Write split.sql, split.json and split-read/.
DISPATCH_SEARCH_SPLIT_OUT=$OUT DISPATCH_SEARCH_SPLIT_RUNS=3 DISPATCH_TEST_DATABASE_URL="$LEGION_TEST_PG_DSN" \
  go test -count=1 -run '^TestSearchReadSplitScript$' -v ./internal/dispatch/api
# 4. One run of the command for each file, in turn, in list.tsv's order.
(cd "$OUT" && while IFS=$'\t' read -r file output part <&3; do
  if [ -s "$output" ] || [ -e "$output.refused" ]; then continue; fi    # written, or recorded as cut, by an earlier pass of this loop
  cut=0
  until read_file "$file" "$output"; do
    if grep -q 'too many connections for role' "$output.err"; then sleep 30; continue; fi
    if ! grep -q 'canceling statement due to statement timeout' "$output.err"; then
      echo "stopped at $file ($part):" >&2; cat "$output.err" >&2; exit 1
    fi
    if [ $((cut += 1)) -eq 1 ]; then echo "$output" >> warm-second.txt; continue; fi    # cut once: run again at once, warm
    if [ "$part" != joined-custom ]; then
      echo "stopped at $file ($part), cut twice:" >&2; cat "$output.err" >&2; exit 1
    fi
    mv "$output.err" "$output.refused"; break    # a joined run cut twice is recorded as cut, and the run goes on
  done
  rm -f "$output.err"
done 3< split-read/list.tsv)
# 5. Print each part's medians, spreads and match counts, apply the rule, and print the joined plans.
DISPATCH_SEARCH_SPLIT_IN=$OUT go test -count=1 -run '^TestSearchReadSplitReport$' -v ./internal/dispatch/api
```

Step 4 keeps the read login's rules. Runs take turns: it runs one file at a time, one `psql` for
each, which exits when its explain ends, and never two at once, since the login's connection limit
of 2 is for every pod together. On `too many connections for role` it waits 30 s and runs the file
again. The 30 s rule: the login holds every statement to its `statement_timeout` of 30 s, which no
file sets, since the login refuses a `SET` of it. A file that stops with `canceling statement due
to statement timeout` runs again at once, so the second run reads warm caches, and
`warm-second.txt` lists its plan file. A run of the split that stops again stops step 4: it has no
result, and the run reports it with its plan file (`split.json` names its word, form, statement and
side) and the refusal text, rather than measure it another way, since an `explain` without
`analyze` reads no buffers. A joined custom run that stops again is recorded as cut: its refusal
goes to `<plan file>.refused`, and step 4 goes on. Any other refusal stops step 4 with the file and
psql's error, and `reads.md` says what each refusal means. Step 4 passes over a plan file already
written or recorded as cut, so the same loop, run again, goes on from the file that stopped it.

## coverage-scale.sh

Times the coverage counts' fill and recount (`CountsDeps.fill` and `CountsDeps.recount`, the statements of the counts that read every row they count) at production's size and a larger scale,
the recount in six states of `embeddings`, four of its visibility map and statistics and two after an embedder change,
and judges them against the bounds the counts loop holds them to:
four times the fill at the largest scale must stay within `coverageFillTimeout`, and four times the longest whole recount there within `coverageRecountTimeout`.
The route reads the kept counts and never `main`'s coverage statement, so the test no longer times that statement as the route's.
It runs `TestCoverageStatementScale` (`internal/dispatch/embedqueue`), which builds a synthetic corpus in a database of its own at each scale:
`testdata/coverage_corpus.sql`, production's counts and proportions of 2026-11-17 times the scale
(11,151 issues, 216,414 document versions and 984,012 window rows at scale 1),
with texts cut from this repository's `docs/` and `skills/` and each issue's spec of a size sampled from real specs.
The load runs with its tables' triggers off, so no count holds anything of the corpus, as at the first deploy of the counts.
Autovacuum is off on `embeddings`, so nothing but the test sets its visibility map or its statistics.
Once the corpus is loaded and the record step has run, it drops the two window indexes, `embeddings_window_embedded_since` and `embeddings_window_unembedded_since`, and builds each again with its migration's own statement, read from its file under `internal/dispatch/store/migrations` and run outside a transaction as the migration runner runs it,
timing each build and reading each index's size:
the downtime a deploy of those migrations takes, since Dispatch migrates before it serves.
It then times the fill once, before any count, so its refresh computes every issue's state row.
On each corpus it then times the whole recount in six states in turn:
`fresh`, every table vacuumed and analyzed;
`third`, one row of every third heap page of `embeddings` updated and the table analyzed, so about a third of its pages are not all-visible;
`all`, one row of every page updated and the table analyzed, so no page is all-visible;
`stale`, the table vacuumed, one row of every even page updated and the table analyzed, then one row of every odd page updated with no analyze after it,
so no page is all-visible while the statistics still record about half of them all-visible;
`embedder`, the configured embedder changed to another identity, whose identity step (`dropForeignVectors`, over every covered kind) drops every vector the corpus holds, with no analyze after it, so the statistics are the `stale` state's;
and `embedder-analyzed`, the same table analyzed.
The test fails the `stale` state unless its statistics record at least 0.3 of the pages all-visible (`laggingVisibleShare`), the share from which an earlier version of `main`'s coverage statement read the windows by index-only scans, which fetched every window row from the heap one at a time in such a state,
and the `embedder` state unless the identity step dropped a vector; it logs how many it dropped.
The fill and each recount run under a bound of 3 hours rather than their own, so each is timed to its end, on a pool whose statements a tracer times, so each group statement's time is read too:
the refresh of the issues' state rows, then the issue's group, the window kinds' group and each not-indexed kind's.
After each recount it checks that the kept counts and `main`'s two statements answer the same rows in one snapshot, for the state's configured identity (the new one from `embedder` on).
It drops the database before the next scale.

It runs as a Job in the cluster's `builds` namespace, never in an issue pod.
It starts a Postgres of its own on 127.0.0.1:5433 with `legion-testpg ensure`, where an issue pod's own test server already listens,
and a corpus of production's size is more disk than an issue pod may use;
the script refuses to start where a server already answers on that port.
It needs the worker image, which carries Go, the PostgreSQL 18 server with pgvector and `legion-testpg`,
and a scratch disk of about 10 GB for scales 1 and 2:
one scale's database at a time, the write-ahead log, the Go caches and the clone;
under `COVERAGE_SCALE_SERVE=1`, room for a second database at the largest scale, the copy below.
The Job runs it from `packages/envoy` of a clone:

```bash
cd packages/envoy && COVERAGE_SCALE_SCRATCH=/scratch scripts/coverage-scale.sh
```

`COVERAGE_SCALE_SCRATCH` (default `/scratch`) names the scratch disk.
The server's data directory (`LEGION_TESTPG_DIR`), `GOCACHE`, `GOTMPDIR`, `GOMODCACHE` and the tests' logs, `coverage-scale.log` and `coverage-fill.log`, go under it.
`DISPATCH_COVERAGE_SCALES` (default `1 2`) lists the scales, space-separated, and reaches the test as it is.
The fit needs two scales, so a run names at least two.
The script sets `LEGION_TEST_PG_DSN` and `DISPATCH_COVERAGE_SCALE_URL` itself,
both to `postgres://legion_test@127.0.0.1:5433/legion_test?sslmode=disable`.

It prints the server's version and the settings the times depend on
(`shared_buffers`, `work_mem`, `maintenance_work_mem`, `jit`, `max_parallel_workers_per_gather`, `effective_cache_size`),
then the test's output: for each scale the corpus's counts, each window index's build time and size, the fill's time, the report kind by kind and the items;
and for each state how many vectors its embedder change dropped, how many pages of `embeddings` the statistics record as all-visible and that share, the database's size,
and the whole recount's time with each of its statements'.
Each scale ends with a line that starts `coverage-scale: scale`, which names its items, the fill's time and each state's whole recount, each with its statements' times.
Read the result from the last line that starts `coverage-scale:`, which the script prints again, after every scale's line, as its last line.
It names the scales and S, the largest of them, with its items;
the fill at S and four times it against `coverageFillTimeout`;
the longest whole recount at S, its state, and four times it against `coverageRecountTimeout`;
each window index's build time and size at every scale;
then, for each state, the vectors dropped where the state changes the embedder, the share of pages the statistics record as all-visible and the whole recount, at the two smallest scales,
and the item count at which the whole recount would reach `coverageRecountTimeout` by a linear fit and by a power law `t = a × s^k` through the two points,
with the smaller of the two as a multiple of the 1 × corpus's items.
It ends with the slowest state, the one with the smallest multiple, with the corpus size in items at which its whole recount would reach `coverageRecountTimeout` and that size's multiple,
or the states where the recount did not grow between the two scales and no fit is defined.
`pass` means four times the fill at S is within `coverageFillTimeout` and four times the longest whole recount at S within `coverageRecountTimeout`;
`FAIL` means one of them is not.
The script exits with the test's own status, and with 1 when the test printed no `coverage-scale:` line.
CI never runs it: the test skips while `DISPATCH_COVERAGE_SCALE_URL` is unset.

### A server's start at the largest scale (`COVERAGE_SCALE_SERVE=1`)

`COVERAGE_SCALE_SERVE=1`, which reaches the test as it is, adds the fill-length check's start of the head's server on the corpus at S, the largest scale (`TestTheServerFillsTheCoverageCountsAtScale`):

```bash
cd packages/envoy && COVERAGE_SCALE_SCRATCH=/scratch COVERAGE_SCALE_SERVE=1 DISPATCH_COVERAGE_SCALES="1 $S" scripts/coverage-scale.sh
```

At S, once the corpus is loaded, analyzed, its issues' sources recorded and the corpus checked, and before the window indexes are built again or anything is counted,
the test closes every connection to that scale's database and copies it (`create database <name>_serve template <name> strategy file_copy`).
The load ran with its tables' triggers off, so the copy holds the corpus with every vector and no row of `search_coverage_filled`, `search_coverage_counts`, `search_coverage_deltas` or `search_coverage_issues`:
`done_at` is unset, as the first deploy of the counts finds production.
On a connection of its own, closed before the test goes on, it makes the copy what a production database is beside that:
autovacuum on `embeddings` as the migrations leave it, every session committing synchronously,
the boot's `document_search` pass (`store.FillDocumentSearch`) recorded as done, as on every database a server has booted on since that table's release
(the load writes the document versions with their triggers off, so none holds the search vector the pass copies, and the pass would end the boot),
and the corpus's tables vacuumed and analyzed, so the server's fill reads pages whose hint bits and visibility map are set, as the scale test's own fill does.
It prints the copy's name on a line that starts `coverage-scale-database:` and leaves the copy.

The script then runs `TestTheServerFillsTheCoverageCountsAtScale` (`cmd/dispatch/coverage_fill_scale_test.go`) with `DISPATCH_COVERAGE_FILL_URL` naming the copy, whatever the scale test's verdict,
and drops the copy after it.
The test starts the head's binary on the copy, reads from the server's own lines `since_start_ms` of `dispatch: listening`,
the timeout the fill's start line names (`coverageFillTimeout` in force), the fill's `elapsed_ms`, and the fill's end against the listening line's time,
and stops the server once the fill line is logged.
It starts it again, now with `done_at` set, and reads whether it logged a fill, `since_start_ms`, the timeout the recount's start line names (`coverageRecountTimeout` in force), the recount's `elapsed_ms`, and the recount's end against the listening line's time.
It prints one line that starts `fill-length:` for each of these, and last a line that starts `fill-length: pass` or `fill-length: FAIL` naming every one.
A missing line fails it at once.
The first start fails it when the server listened after its fill ended, when the fill failed or reached its timeout, or when `coverageFillTimeout` is less than four times the fill's time;
the second when it logged a fill, when the server listened after its recount ended, when the recount failed or reached its bound, or when `coverageRecountTimeout` is less than four times the recount's time.
The test hands `DISPATCH_TEST_COVERAGE_FILL_TIMEOUT`, when its own environment sets it, to both starts: the negative control's way to run the server with a fill timeout below four times the fill.

The script prints the `coverage-scale:` lines again and then the `fill-length:` lines, each test's verdict last.
It exits with the scale test's status when that is not 0, and otherwise with the server test's;
and with 1 also when the test printed no `coverage-scale-database:` line, when the server test printed no `fill-length:` line, or when the copy was not dropped.

## session-titles-scale.sh

Times what the first boot of the release that carries `session_titles` does before it listens, on a store larger than production's (R4 of that release's scale contract).
That release is the one whose last migration is `20261117100016`, and the four migrations the timed span applies are `20261117100008`, `20261117100010`, `20261117100015` and `20261117100016`.
The timed span applies those four with `store.MigrateThrough` at `20261117100016`, which runs the same internal runner as the boot's `store.Migrate`, stopped at that version, and then runs the unchanged `store.FillSessionTitles`.
It runs `TestSessionTitlesBootScale` (`internal/dispatch/store`), one run for each session count, each on a database of its own, which it creates and drops.
A run migrates its database with every shipped migration up to `20261117100016` but those four, and with none of a later release, which may depend on them.
It writes 15,000 issues across 22 projects (161 open and 540 done P0 issues among them, production's counts of 2026-11-23),
and writes the floor of events: the larger of 1,500,000 and 1.25 times production's newest event id, every one a `comment.created` event by a session actor that stamps a title, spread evenly over the run's sessions.
Each event's payload is about 1.7 KB of JSON that does not compress, so each heap row stays as wide as a row Postgres keeps whole, under its 2 KB TOAST threshold; production's mean payload is about 2 KB.
It then vacuums and analyzes `events` and `issues`, checkpoints, and times `MigrateThrough` and the fill.
A run fails when its store holds fewer events than the floor, when the span's runner applied anything but the four (its failure still reads `Migrate applied <n> of the slice's 4 migrations`), when the fill left a session without its title, or when the span took more than 60 s,
the bound that, with the boot's 30 s database probe and its other steps before `/healthz`, keeps the boot inside the compose deployer's 90 s (`wait_for_health` in `deploy/scripts/autodeploy.sh`).

It runs as a Job in the cluster's `builds` namespace, beside a Postgres of the Job's own, never against a server that holds anything of value.
The Job runs it from `packages/envoy` of a clone of the commit under test:

```bash
cd packages/envoy && DISPATCH_SESSION_TITLES_SCALE_URL=postgres://postgres:<password>@127.0.0.1:5432/postgres?sslmode=disable \
  DISPATCH_SESSION_TITLES_SCALE_NEWEST_EVENT_ID=<production's newest event id> scripts/session-titles-scale.sh
```

`DISPATCH_SESSION_TITLES_SCALE_NEWEST_EVENT_ID` is production's newest event id on the day of the run, read through `GET /api/v1/events/log?after=<id>&limit=1` (the highest `after` that still answers an event).
`DISPATCH_SESSION_TITLES_SCALE_SESSIONS` (default `110000 11000`) lists the session counts, space-separated.
`DISPATCH_SESSION_TITLES_SCALE_LOAD` is the negative control's alone: each run loads that many events instead of the floor, and must fail its count check.
`SESSION_TITLES_SCALE_SCRATCH` (default `/scratch`) holds `GOCACHE`, `GOTMPDIR` and the test's log, `session-titles-scale.log`.
A run needs room on the server's disk for its database and write-ahead log at the event floor it loads, and that grows with the floor; size the disk from a measurement at that input, not from a fixed figure.

It prints the server's version and the settings the times depend on, then the test's output, then each run's line that starts `session-titles-scale:` again, last.
That line names the verdict, the node (`NODE_NAME`), the CPUs, the server's version, production's newest event id, the floor, the event count, the heap's and the TOAST table's sizes, the mean payload, the sessions and the issues,
and the time of the migrations, the time of the fill, the span and its margin under 60 s.
The script exits with the test's own status, and with 1 when the test printed fewer such lines than the runs it was given.
CI never runs it: the test skips while `DISPATCH_SESSION_TITLES_SCALE_URL` is unset.

## going-smoke.sh

Proves, on a booted server, that the real `envoy-dispatch` binary answers a question over HTTP and
streams it. It builds `./cmd/dispatch`, starts the fake chat-completions model it serves itself,
boots the binary against `DATABASE_URL` with `DISPATCH_ANSWERER=endpoint` pointed at that model,
reads `GET /api/v1/going/capability` and refuses anything but `{"model_configured":true}`, seeds a
project and an issue whose own text is worth citing through the API as the identity header's
person, asks a question of that issue over `POST /api/v1/going/requests` and prints the run's id
and `ends_at`, then prints every frame of `GET /api/v1/going/requests/{id}/stream` as
`<elapsed ms> <event> <data>` as it arrives, so two builds' runs diff, with the first `text`
frame's arrival on a line of its own. It ends `going-smoke: OK` only when the stream carried at
least one `text` frame, exactly one `item` frame naming the seeded issue and exactly one terminal
frame, and the first `text` frame arrived before the stream ended; any refusal names what was
missing and prints the server's and the model's logs. It needs `curl`, `jq`, `python3`, `openssl`
and `psql`, and names the one it cannot find.

No cloud model is called: the model is a fake the script starts. It serves TLS, because
`DISPATCH_CHAT_ENDPOINT` is an absolute https URL with a host and no query or fragment
(`cmd/dispatch/answerer.go`, `chatEndpoint`), so the run makes a self-signed certificate for
`127.0.0.1` with the IP in a subject alternative name, serves it from a small `python3` server and
hands the binary `SSL_CERT_FILE`, which Go's `crypto/x509` reads — no setting of Dispatch's own is
bent to admit a plain-http endpoint. The fake answers a streamed completion that links the seeded
issue by the href the server gave it, in several frames with a pause between them, and refuses any
call that does not present the bearer `DISPATCH_CHAT_TOKEN_FILE` holds, so a run that reports OK is
one whose token file reached the call. The server runs with a throwaway `HOME`, a made-up agent
token and a trusted identity header, so it reads no operator configuration and holds no credential,
and with NATS off. `DATABASE_URL` names the Postgres server rather than one database: the run makes
a database of its own on it, which the binary migrates as every start does, and drops it at the end.

```bash
legion-testpg ensure
cd packages/envoy && DATABASE_URL="$LEGION_TEST_PG_DSN" bash scripts/going-smoke.sh
```

Options:

- `--binary <envoy-dispatch>` — run this binary instead of building `./cmd/dispatch` from this
  checkout.
- `--model-status <code>` — answer every call to the fake model with that status instead of a
  completion. `--model-status 401` is one negative control: the stream carries
  `error ANSWER_FAILED` and nothing else, and the run exits 1 naming the frames it did not get.
- `--no-model` — boot the server with `DISPATCH_ANSWERER` unset and no `DISPATCH_CHAT_*` setting.
  That is the other negative control: the capability route answers `{"model_configured":false}`
  and the run exits 1 naming it.

No CI job runs this one, and none should: it builds the binary, boots a server, serves TLS and
reads an answer as it streams, which takes a machine with a Postgres server and the better part of
a minute, and what it proves is that a reader gets an answer on a real deployment's own path — a
thing a person reads rather than a status a job reports. Run it by hand, or as the role proving a
change to `going/`, to the answerer settings in `cmd/dispatch`, or to the three `going` routes, and
paste its output: the frame lines are the evidence.
