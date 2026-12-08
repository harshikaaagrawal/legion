# Deploy

Compose definitions run the on-prem Envoy listener, the Dispatch server against an external
database, and a single-node Envoy with its own NATS. All services use host networking. The
listener serves `127.0.0.1:9020` for local session registration and webhook ingress; Dispatch
serves `127.0.0.1:8766` by default for the SPA, Google sign-in through a Cognito sign-in pool or
with Google directly, and the native Dispatch API.

**Every Dispatch send needs Dispatch's identity and a listener that names it.** Dispatch sends
every direct message, a message or mention to a `session:` or a `role:` route and a broadcast
alike, under the source `dispatch`, which the listener takes only from Dispatch's own verified
identity (`ENVOY_DISPATCH_PRINCIPAL` on the listener). Off Google Cloud, set
`ENVOY_ACCOUNT_TOKEN_FILE` to its service-account token for the listener's audience; on Google
Cloud, set `ENVOY_ACCOUNT_GOOGLE_AUDIENCE` to the listener's `ENVOY_OIDC_GOOGLE_AUDIENCE`. Without
either, or with a listener that names no `ENVOY_DISPATCH_PRINCIPAL`, Dispatch sends no direct
message through the listener's send route: every send is refused, and its attempt records why. A
message to a session that no store of the listener knows still goes, since Dispatch publishes it
on the session's subject itself (`queueForUnknownSession`). See
[Dispatch's identity at the Envoy listener](#dispatchs-identity-at-the-envoy-listener).

## Host configuration lives in `compose/.env`

Docker Compose reads `compose/.env` next to the compose files on every
`docker compose` invocation, so the host's Dispatch settings belong there — not
in a shell session. A `docker compose up` run by anyone (or any agent) then
reproduces the same deployment; exported variables only override it.
`compose/.env` holds secrets and is git-ignored; `compose/dispatch.env.example`
is the template for Dispatch:

```bash
cp compose/dispatch.env.example compose/.env
$EDITOR compose/.env
```

`compose/single-node.env.example` is the template for `single-node.compose.yml`;
the site's Envoy page ("Running Envoy on one machine") uses it.

For browser access over the tailnet, bind Dispatch to the host's Tailscale
IPv4 address and allow the plain-HTTP session cookie. The tailnet link is
already encrypted; nothing else on the host can reach that address:

```
DISPATCH_LISTEN_HOST=100.x.y.z        # tailscale ip -4
DISPATCH_SERVER_URL=http://example-host-devbox:8766 # the exact browser URL and sign-in callback origin
DISPATCH_INSECURE_COOKIE=1            # cookies over the http:// tailnet URL
```

The canonical address, `DISPATCH_SERVER_URL`, is a sign-in callback origin:
the server builds `<DISPATCH_SERVER_URL>/auth/callback` from `DISPATCH_SERVER_URL` in `compose/.env`, and Dispatch's client at the sign-in issuer — the sign-in pool's app client, or the Google web client — must list exactly that URL, and the callback of each served address ([A second address](#a-second-address)).
On Sami's devbox the canonical address is `http://example-host-devbox:8766` (recorded as `DISPATCH_PUBLIC_ORIGIN` in `compose/.env`).
A deploy whose `/auth/start` redirect stops matching it breaks sign-in for everyone, so the auto-deployer checks the redirect after every deploy and rolls back on a mismatch.

Never bind `0.0.0.0`: that exposes the sign-in endpoints and session cookies on
every interface.

## A second address

Dispatch serves a list of addresses.
`DISPATCH_SERVER_URL` is the canonical address, and `DISPATCH_SERVED_ORIGINS` lists the others.
A request whose `Host` names a served address is answered as that address, and a request whose `Host` names none of them is answered as the canonical address.
A deployment that moves from its tailnet address to a load balancer's address serves both addresses for a while, and then the load balancer's address alone.
`compose/dispatch.compose.yml` passes the container only the variables it names, and it names neither list and no `DISPATCH_TRUSTED_PROXY_RANGES`.
Add `DISPATCH_SERVED_ORIGINS`, `DISPATCH_FORMER_ORIGINS` and `DISPATCH_TRUSTED_PROXY_RANGES` to the `dispatch` service's `environment` before you set them in `compose/.env`.

1. Serve both addresses.
   Set `DISPATCH_SERVER_URL` to the load balancer's address, and `DISPATCH_SERVED_ORIGINS` to the tailnet address, so the tailnet address stays served:

   ```
   DISPATCH_SERVER_URL=https://a.example.test
   DISPATCH_SERVED_ORIGINS=http://example-host-devbox:8766
   ```

   List the callback of each address, `https://a.example.test/auth/callback` and `http://example-host-devbox:8766/auth/callback`, in Dispatch's client at the sign-in issuer before you deploy.
   Write each entry as a browser writes an origin, with no path, and give each address a host name of its own: Dispatch refuses to start otherwise.
   `DISPATCH_INSECURE_COOKIE` is one setting for every address, so with it set the cookie at an `https` address is not `Secure` either.
   Behind an internal Application Load Balancer, set `DISPATCH_TRUSTED_PROXY_RANGES` to its proxy-only subnet, so that Dispatch reads the client address the balancer appends.
   Dispatch keeps an idle client connection open for 650 seconds, above the 600 seconds an internal Application Load Balancer keeps an idle connection to a backend.

   `envoy-dispatch` closes its listener when its SIGTERM arrives, and then has 30 seconds to answer the requests in flight and stop (`stopGrace` in `cmd/dispatch/shutdown.go`).
   The `stop_grace_period` of `compose/dispatch.compose.yml` gives it those 30 seconds.
   That file sets no wait before the signal, so a connection that the load balancer opens after the signal is refused.
   Under `envoy-infra`'s `gcp:Dispatch`, two inputs set the drain of the app pod: `preStopSeconds`, a wait before the signal, 5 seconds by default, and `terminationGracePeriodSeconds`, the pod's grace period, 35 seconds by default (`infra/README.md`, "gcp:Dispatch").

2. Read the access log.
   Each `dispatch: request` line names the `Host` the request was sent to in its `host` field, so the lines show which callers still use the tailnet address (`cmd/dispatch/README.md`, "Access log").

3. Serve the load balancer's address alone.
   When no caller that matters uses the tailnet address, move it from `DISPATCH_SERVED_ORIGINS` to `DISPATCH_FORMER_ORIGINS`:

   ```
   DISPATCH_SERVER_URL=https://a.example.test
   DISPATCH_FORMER_ORIGINS=http://example-host-devbox:8766
   ```

   A link written at a former address is still a reference, so it keeps its target.
   A request at a former address is not served: `/auth/start` and `/auth/callback` answer `404`, a write that carries a session cookie answers `403`, and a proof that names the address is refused.

## Layout

- `compose/listener.compose.yml` — host-network listener container.
- `compose/single-node.compose.yml` — Envoy on one machine: a JetStream NATS of its own and the
  listener, both on loopback, for sessions that need to reach only each other. The site's Envoy
  page ("Running Envoy on one machine") walks through it.
- `compose/dispatch.compose.yml` — the production Dispatch server against an external database
  (`DATABASE_URL`).
- `compose/dispatch.acceptance.compose.yml` — isolated Postgres and Dispatch services for a
  deployed-image acceptance run, building the image itself; it is separate so production Compose
  commands need no acceptance-only harness variables, and the acceptance recipe none of
  production's.
- `scripts/up-listener.sh` — starts the listener with `docker compose`.
- `scripts/up-dispatch.sh` — starts Dispatch with `docker compose`.
- `scripts/sync-host.sh` — rsyncs `deploy/` to a remote host.
- `scripts/install-docker-debian.sh` — Docker install helper for fresh hosts.
- `scripts/read-secret.sh` — reads a secret from local SOPS-encrypted state.

## Image

The listener and Dispatch share the image built by `../docker/Dockerfile`. Its
build context is the repository root: a Bun stage builds the SPA and generates
the Go contracts, then a Go stage builds `envoy-listener` and `envoy-dispatch`.

`ENVOY_IMAGE_TAG` has no Compose default. `scripts/up-listener.sh` and
`scripts/up-dispatch.sh` set it to `local` for a checkout build. A host synced
without the Dockerfile must set a published image tag and pull it:

```bash
export ENVOY_IMAGE_TAG=<sha-or-release-tag>
docker compose -f compose/dispatch.compose.yml pull
docker compose -f compose/dispatch.compose.yml up -d
```

## Auto-deployer

`scripts/autodeploy.sh` polls `main`, selects the newest published Dispatch
image among its last 30 commits, creates a `pg_dump`, then pulls and starts
only the `dispatch` service. It retains the ten newest pre-deploy dumps. Its
defaults target the devbox; set `REPO`, `COMPOSE_PROJECT`, or `BACKUPS` to run
against another checkout, Compose project, or dump directory.

It needs, on the host it runs on, a running Docker daemon, Docker with the Compose plugin (`docker
compose version` must succeed), and `python3`, as does `scripts/up-dispatch.sh`. The tests need the
same daemon and an anonymous pull from `ghcr.io/cybermonklabs/legion/ci`, where they take Compose
2.12.2 from the repository's digest-pinned copy. `deploy/scripts/autodeploy_test.sh` runs one group
of its cases per run, `autodeploy_test.sh <group>`, and `--groups` lists the groups; each group runs
from a fresh fixture, as CI runs each as a pool entry of its own. Every group runs, from
`packages/envoy`, with `bash -c 'gs=$(bash deploy/scripts/autodeploy_test.sh --groups) || exit 1; for g in $gs; do bash deploy/scripts/autodeploy_test.sh "$g" || exit 1; done'`,
which runs the loop under bash whatever shell reads it, and exits 1 at the first group that fails
or when `--groups` fails.
`autodeploy_test.sh` runs its Compose reads on the Compose plugin straight, with `DOCKER_HOST` on a
socket nothing listens on, while the scripts themselves call `docker compose`. It takes the first
`docker-compose` in the docker CLI's default plugin directories (its config directory's
`cli-plugins`, then the four system directories), which must answer the version `docker compose`
answers, or the fixture fails by name. Both scripts read `compose/.env` only through
Compose's own resolution, and only through `docker compose config --format json`, so a setting
counts as Compose gives it to the container, quotes, `${...}` and an `export` prefix included; they
run on Compose 2.12.2, the oldest release their tests run (`autodeploy_test.sh` and
`up-dispatch_test.sh` take that release's binary by digest out of this repository's copy of the
`docker:20.10.20-cli` image, a row of `.github/ci-images.yaml`), and later ones, where
`config --environment`, which they do not use, needs 2.28. A configuration Compose refuses is
refused with no text of Compose's, which can quote a setting's value: the log names a required
variable missing a value, or else gives Compose's exit status and the `docker compose config`
command that shows its message. A failed read of the deployed tag is refused by name, never taken
for an env file that names no tag. Every line the deployer logs, those refusals included, is on
its standard output. Its Compose reads give up after 60 s, by name; `scripts/up-dispatch.sh` is run
by a person at a terminal, nothing unattended calls it, and its Compose calls have no time limit.

`compose/.env` owns `ENVOY_IMAGE_TAG` for the deployer: it writes the tag it deployed there and reads
the deployed tag back from it, so an `ENVOY_IMAGE_TAG` in the deployer's own environment (the
`export` of the "Image" steps above, say) is ignored by design. It writes `compose/.env` (the tag, and
its schema record `ENVOY_IMAGE_SCHEMA`) through a staging file beside it, `compose/.env.stage.XXXXXX`
(mode 0600), renamed over it; the deployer removes that file when it exits, and a deployer killed
by SIGKILL, which it cannot see, leaves it, under a name git ignores. The deployer sweeps such files
only when it starts, and only those more than a minute old, so a start sooner than that leaves one
for a later start. A `compose/.env` that is a symlink is replaced, at the deployer's first write, by
a regular file with the mode of the link's target; edits after that go to `compose/.env` itself,
since the link's old target no longer reaches Compose.

Two releases of Dispatch never serve the database together in this compose deployment:
`docker compose up -d --no-deps dispatch` stops and removes the old container before it starts the
new one, which boots and migrates. That order is this deployer's own, not a rule every deployment
keeps: a deployment that rolls Dispatch instead, running two processes against one database while
it rolls, is supported under the preconditions the server's own guidance names — the same keys
in every process (`DISPATCH_SIGNING_KEY`, or one shared data directory), which the server checks
itself (a process whose keys a live process does not share refuses to start), and every
migration written to leave the release before it able to read and write the schema
(`../cmd/dispatch/README.md`, "Running more than one process" and "Database migrations"). What
no deployment does is start an image older than its database's schema: migrations `0113` and
`0117` are each deployed with no earlier release running, and none is started over either again.

Run it continuously in its supervised host service, or use one pass for a
smoke check:

```bash
cd packages/envoy/deploy
scripts/autodeploy.sh --once
```
The health check waits, up to 90 seconds, for `/healthz` to answer `200` with
NATS connected: `"nats": false` fails it, and `"nats": null` (NATS turned off)
passes. Dispatch serves while NATS is down or refuses its credential, so a
`200` alone would keep an image whose NATS connection fails; such an image is
rolled back instead, as it was when Dispatch exited at boot without NATS. A
NATS outage fails the check for the previous image too, so its rollback then
reports that it did not become healthy. After health succeeds, the deployer
reads `DISPATCH_SERVER_URL` from `compose/.env` and checks that `/auth/start`
emits exactly `$DISPATCH_SERVER_URL/auth/callback`. It persists the new
`ENVOY_IMAGE_TAG` only after both checks. A pull that fails changes nothing; the previous image
keeps serving. A deploy that fails after the new image started restores the
previous tag and restarts only `dispatch`, unless the failed image changed the
set of migrations the database has applied. Before each deploy the deployer
reads every version in `schema_migrations` and records, as
`ENVOY_IMAGE_SCHEMA=<tag>:<max>-<count>-<digest>` in `compose/.env`, the set the
deployed tag runs against: the highest version applied, how many are applied,
and the SHA-256 of the versions, ascending, one per line. It is the set and not
`max(version)` alone because a migration whose version is below one already
applied, a numbered migration merged after a timestamped one deployed, leaves
the max where it was. The deployer keeps that record until the tag changes, so a
retry of a failed image compares against the set the previous tag runs against,
not the one the failed attempt left. When a deploy fails, it first stops the
failed image and confirms that no `dispatch` container still runs. Then it reads
the versions again, waiting on the advisory lock Dispatch's migration runner
holds, so a migration the failed image left in flight ends before the read. If
the stop or the read fails, or the value differs from the record, it starts
nothing, logs `refusing to roll back to <previous>` with both values, each as
`<max> (<count> applied)`, and exits 1. Recovery is then forward: deploy an image
that fixes the failure, or start the failed one by hand once its failure is
understood. Never start the previous tag against the newer schema.

A record the deployer before this one wrote is `<tag>:<version>`, a bare
`max(version)`. While the tag that wrote it is still deployed it is compared the
old way, refusing the rollback once the max has moved past it, so a retry in
flight across the upgrade keeps the safety it started with; it sees an
out-of-order migration only through the max. The first deploy under a new tag
records the set.

The deployer's database clients (`pg_dump` for the backup, `psql` for the schema
version) run in the `pg_dump` image under `docker run --init`, so the bound
`timeout` puts on the schema read also ends a hung connection. Each gets
`DATABASE_URL` with its password removed as its argument, and the password as
`PGPASSWORD`; docker reads both from the deployer's environment by name. So no
process's arguments carry the password, the containers' included, which are host
processes too. `psql`'s stderr is dropped, since its diagnostics can quote the
connection, and a failed read is reported by its exit status alone.

The deployer accepts `DATABASE_URL` in exactly one form, and refuses every other
before anything runs, with a log line that points here and never prints the URL:

```text
postgres[ql]://<user>[:<password>]@<host>[:<port>]/<database>[?<key>=<value>[&<key>=<value>]…]
```

- `<user>`, `<database>` and each `<value>` are ASCII letters, digits, `.`, `_` and `-`.
- `<password>` is ASCII letters, digits, `.`, `_`, `~` and `-`, and percent-escapes.
  So a password's `@ : / ? # [ ]`, `%`, a space and any other character, non-ASCII
  included, must be percent-encoded (`%40 %3A %2F %3F %23 %5B %5D %25 %20`).
  `%00` is refused, and the decoded password must be valid UTF-8: Docker rewrites
  other bytes on their way to the clients.
- `<host>` is dot-separated labels of ASCII letters, digits and hyphens, none empty
  and none starting or ending with a hyphen: a host name or an IPv4 address. No
  brackets or IPv6 literal, no second host, no socket path.
- `<port>` is 1 to 65535.
- `<key>` is `sslmode`, `connect_timeout` or `application_name`. A password in the
  query is refused, under any spelling.

The deployer checks the form with the ASCII ranges whatever the machine's locale.
In that form the deployer, libpq and Dispatch's driver (pgx) all read the same
password from the same place, so the deployer can be sure it hands that password
to its clients as `PGPASSWORD` alone. `compose/dispatch.env.example`'s URL is in it.

## Listener configuration

The base Compose files do not pass `ENVOY_KEEP_ROLE_WITHOUT_SOURCE_SESSION` or
`ENVOY_PROXY_PORT` to the container. Setting either value only in `.env` does not enable it.
To enable old-daemon compatibility, add a `compose/listener.compat.yml` override:

```yaml
services:
  listener:
    environment:
      ENVOY_KEEP_ROLE_WITHOUT_SOURCE_SESSION: "1"
```

From `packages/envoy/deploy`, run Compose with the base file first and the override second.
Use the same image tag and other settings as for the base deployment.

```bash
docker compose --env-file compose/.env -f compose/listener.compose.yml \
  -f compose/listener.compat.yml up -d listener
```

To restore the default refusal, run the same command without the override.
To enable the PROXY port, add `ENVOY_PROXY_PORT` to the `listener` service's environment in an override.
Restrict access to that port to trusted proxies before starting the listener.

| Var | Required | Notes |
| --- | --- | --- |
| `ENVOY_MACHINE_ID` | yes | Logical machine name used in published metadata, and the name of the listener's durable consumer (`listener-<machine id>`). A space in the id is a hyphen in that name, and a tab, carriage return, line feed, form feed, `.`, `*`, `>`, `/` or `\` is `%` and two hex digits. The listener refuses to start with an id that holds `%`, since that id can name another machine's durable, and with an id whose durable name is over NATS's 255-byte limit. |
| `NATS_URLS` | yes | Comma-separated NATS URLs. A URL after the first that carries a user name or password names its scheme (`nats://`, `tls://`, `ws://` or `wss://`), and a comma in a credential is written `%2C`; otherwise the start refuses the list, naming the URL by its position. |
| `ENVOY_ALLOW_REMOTE_NATS` | yes, for a shared NATS | Set to `1` to reach a NATS that is not this host's own. The listener owns the `ENVOY_NOTIFICATIONS` stream, so every start reconciles it; without this the start refuses a non-loopback `NATS_URLS`, naming the URL by its position (`NATS server URL 1 of 2 names another machine`). `compose/listener.compose.yml` sets it. |
| `NATS_NKEY_SEED_FILE` | no | A file holding the NATS nkey user seed this process connects as (trimmed); wins over `NATS_NKEY_SEED`. A set but empty, missing, unreadable, blank or non-user-seed value refuses startup naming the variable; a file that could not be read is named by the variable and the system's reason, never its path, and one that was read by its path too. Neither set connects without a credential. A NATS server that refuses the seed's user at start, as a hub does until its servers reload a new nkey, or whose grant refuses the `ENVOY_NOTIFICATIONS` stream's reconcile, is waited out for up to 180 seconds from the start's first try (each wait doubling from 1 to 10 seconds), at the main connect and at the role lane's and the session consumers' connects that follow it, while `/healthz` answers `503` naming the refusal and `/livez` `204`, until that connect gets in. A try in progress at 180 seconds may still succeed, and none begins after it on a refusal; when the last try begun by then is refused, the listener exits `1`, its last line naming the user's public key and the last refusal. A dial that fails for another reason still gets ten tries a second apart, however near the 180 seconds it starts. A reconcile that fails for another reason, or a step after a connect that got in, ends the start at once, and its last line names the step, and the user only when a server refused it. An edge listener (`ENVOY_EDGE_PROJECTS`) only reads the stream: it waits out a refused user, and a grant that refuses that read, the same way, and a stream the server does not hold, a read that times out or any other failure of the read ends its start at once. |
| `NATS_NKEY_SEED` | no | The NATS nkey user seed itself, when `NATS_NKEY_SEED_FILE` is unset. |
| `ENVOY_NATS_SOCKS5_PROXY` | no | A SOCKS5 proxy, as `host:port`, every NATS connection goes through (reconnects included), each server's host name handed to it unresolved. A value that is not `host:port`, or that holds an nkey seed, refuses startup naming the variable, without printing the value; a set proxy also needs `ENVOY_ALLOW_REMOTE_NATS=1`. Unset dials NATS directly. |
| `ENVOY_NATS_REPLICAS` | no | The deployment's replica count, a whole number from 1 to 5; defaults to `1`. The listener creates the `ENVOY_NOTIFICATIONS` stream and its key-value buckets with this many copies and raises one it finds with fewer, at start and every 30 seconds after (WARN `envoy nats keeper restored the stream` or `envoy nats keeper raised a bucket`). More than 1 needs a clustered NATS: a single server refuses it, and the start exits naming `ENVOY_NATS_REPLICAS=<n>`; a refused bucket raise also names the bucket (`raise KV_envoy_interests: ENVOY_NATS_REPLICAS=3: context deadline exceeded`, after 10 s when the grant lacks `$JS.API.STREAM.UPDATE.KV_<bucket>`). Any other value refuses startup naming the variable. Set the same value for every Envoy program of the deployment, every listener and Dispatch included: JetStream's stream update has no compare-and-swap, so a start with a lower or unset value can put the old copies back until the next 30-second pass. Lowering is `nats stream edit <stream> --replicas=<n>` after every program's value is lowered, or the next pass raises it back. |
| `ENVOY_STREAM_MAX_BYTES` | no | The `ENVOY_NOTIFICATIONS` stream's byte limit, a positive whole number of bytes. A full stream refuses every new publish and keeps every message it holds, which leaves only by age, after 72 hours. The sender gets an error it can retry, `stream ENVOY_NOTIFICATIONS is full: nats: maximum bytes exceeded`: a GitHub webhook is answered 503 and logged `github publish failed`, and Dispatch's redelivery sweep has GitHub send it again (five times, over about half an hour); Dispatch's outbox retries its event; `/v1/messages/send` and `/v1/messages/publish` answer `503` with `Retry-After: 1` and the body `envoy: the message bus refused the message because its stream is full: stream ENVOY_NOTIFICATIONS is full: …`, recorded with the outcome `stream_full` (not `bus_unavailable`, since the bus answered). nats-server v2.15.1 keeps no id of a message the full stream refused, so a retry under that id is refused the same way while the stream is full and stored once it has room, with no operator step. Size the limit above what the stream takes in 72 hours at its busiest, with headroom, and leave the NATS server's `max_file_store` room for it. Unset creates the stream with no limit and keeps a deployed one; set, the listener raises a smaller limit, or none, to it at start and every 30 seconds and never lowers a deployed one, so a raise of a full stream (`nats stream edit ENVOY_NOTIFICATIONS --max-bytes=<n>`) stands. Any other value refuses startup naming the variable, and a limit the NATS server cannot reserve stops the start naming `ENVOY_STREAM_MAX_BYTES=<n>`. Set the same value for every Envoy program of the deployment, every listener and Dispatch included: programs with different limits do not fight, and the largest stands. Lowering or removing one is `nats stream edit ENVOY_NOTIFICATIONS --max-bytes=<n>` (`-1` for none) after every program's value is lowered or removed. |
| `ENVOY_SENDER_MESSAGES_PER_MINUTE` | no | How many messages one agent session may send through this listener in a minute, `/v1/messages/send` and `/v1/messages/publish` together: a whole number from 0 to 60000. Unset, blank or `0` sets no limit, and the routes answer as they do without the setting. The listener keeps one count for each sending session. The count starts at the burst and gains one message every 60 seconds divided by the rate, up to the burst. The counts are this process's own: each listener, and each replica of one, keeps its own, and a restart fills each count again. A message that finds its sender's count at 0 is answered `429` before the listener reads a session, finds a role's holder, reports a wake or stores it. `Retry-After` gives the whole seconds, rounded up and at least 1, until the count holds one message again. The JSON body holds `reason: "sender_rate_limited"`, `retry_after_seconds` (the same seconds), `messages_per_minute`, `burst` and an `error` that is this sentence with the values filled in: `Your sending is rate limited. This message was not sent. This listener lets one session send <rate> messages a minute and <burst> at once. You can send it again after <seconds> seconds.` Where a value in the sentence is 1, its noun is singular: `1 message a minute`, `after 1 second`. The request's log line has the outcome `sender_rate_limited` and the field `sender`, the session the limit counted. The sender is the session a secrets-broker token proves, else the request's `source_session`. A caller that presents a token and names another session in the body gets `403`. A caller that the listener admits on a bearer, or with no credential where `/v1` is open, names the sender itself in `source_session`. Such a caller can send under another session's id and spend that session's count, which then takes up to `burst × 60 ÷ rate` seconds to fill again. That caller can already send messages as that session. A message with another `source`, such as `dispatch` or `envoy`, is not counted, with a token or without one, and neither is a message with no sender, which is how the Legion daemon sends its notices. The agents' own Envoy tools send the source `agent` and give the agent no argument for it, so the limit counts each of their messages that has a sender. A caller that writes its own request can give another source, so the limit is not a security boundary. A counted message costs one when the listener stores it, may have stored it (any answer after an earlier forward of the same role send, or a `503` after the listener sent the message to the stream and the write's acknowledgement did not arrive in time) or reports a wake for it. A role send's `504` costs one whether or not a forward went out, also when the window ended before the first forward. The listener does not tell a `504` that forwarded nothing from one whose forward the stream may hold. A refusal before any store or wake report, such as a `400`, `403`, `413` or a `503` before the listener sent anything (one while it waits for NATS to reconnect), costs nothing. A repeat the listener recognises costs nothing too: the stream's `duplicate` answer, a repeat of a role message kept for the role's next holder, and a repeat of a role forward the route made in the last 10 minutes. So does an echo, a role message from the session that holds the role. A `duplicate` that answers the listener's own second send, made after its connection to NATS closed under the first, costs one, since the first may have stored the message. A role send's echo, repeat or `403` costs nothing only while the send has made no forward, since an earlier forward may have stored the message. A repeat that finds the count at 0 is refused as a new message is. The clients show the sentence and do not send the message again by themselves, except the Legion stall notice, which waits the seconds and sends it again at most 3 times. The start log has one line: `listener sender limit: <rate> messages a minute, <burst> at once, for each agent session in this process`, or `listener sender limit: none`. Where the rate is 1, the line reads `1 message a minute`. Any other value refuses startup naming the variable and the value. |
| `ENVOY_SENDER_MESSAGE_BURST` | no | How many of those messages one session may send at once: a whole number of 1 or more. Unset, it equals the rate. Set with no `ENVOY_SENDER_MESSAGES_PER_MINUTE`, or with a rate of `0`, it refuses startup naming the variable, and so does any other value. |
| `ENVOY_LISTENER_PORT` | no | Defaults to `9020`. |
| `ENVOY_LISTEN_HOST` | no | Defaults to `127.0.0.1`. |
| `ENVOY_LISTEN_FD` | no | An inherited listening TCP socket, by descriptor number, the listener serves on instead of binding, for a process a test harness starts: the harness opens the socket on port 0 and holds the port the kernel chose until the listener serves on it. Not for a container, since Docker cannot pass a host descriptor into one. `ENVOY_LISTEN_HOST` and the listener's `PORT` (which the compose files set from `ENVOY_LISTENER_PORT`), when set, must name the socket's address (`PORT=0` never does); a descriptor that is not a listening TCP socket, or a setting that names another address, refuses startup naming the variable, with nothing bound in its place. The API auth rule below judges the socket's own address. |
| `ENVOY_PROXY_PORT` | no | A second port on the same listen address, with the same IPv6-only or dual-stack mode as the primary socket. Unset, the listener opens no second port. The second port requires a PROXY protocol v1 or v2 TCP header with a peer address. It serves the same routes and applies the same authentication as the main port. Restrict network access to trusted proxies before you enable it. |
| `ENVOY_KEEP_ROLE_WITHOUT_SOURCE_SESSION` | no | Set to `1` for older daemons that publish without `source_session`. If there is no live holder or successful handoff, an otherwise eligible publish without a `dispatch_post` can be kept for one hour and answered `202`. The listener skips the stopped-agent handoff for such a publish unless it explicitly requests one. Unset, an otherwise eligible publish with no live holder, successful handoff, source session or Dispatch post gets `404` with nothing kept. |
| `ENVOY_API_TOKEN` | conditional | Required when the listen address (`ENVOY_LISTEN_HOST`, or the `ENVOY_LISTEN_FD` socket's) is not loopback and neither the OIDC pair nor the Google pair is set; matching bearer token for Listener API requests. Empty no longer opens `/v1` while a verifier is configured. Each request it admits is counted as `credential="shared_token"` in `envoy_listener_requests_total` and logs `listener: request admitted on the shared token` at most once a minute. |
| `ENVOY_OIDC_ISSUER` | conditional | OIDC issuer whose projected service-account tokens authenticate to `/v1` beside `ENVOY_API_TOKEN`. Set with `ENVOY_OIDC_AUDIENCE` or not at all; half the pair refuses to boot naming the missing one. An issuer that does not answer discovery refuses no boot: the listener starts and serves, reads the issuer's discovery document in the background (at once, then again 5 to 30 seconds after each failure, logging `oidc: discover the issuer` at ERROR at most once a minute) and when a token needs it, and until it has read it answers a projected token `503` with `Retry-After: 1`, never `401`, while the shared token, `/healthz`, `/metrics` and the webhooks are served. A request waits for the discovery document and then the key set at most 4 seconds together, inside its 10-second write deadline and below Dispatch's 5-second call window; past that, a token with sound claims gets the same `503` (one its own claims refuse, such as for another audience or expired, still gets `401`), and a read it started carries on and is kept for the next request. When the cached key set is older than 15 minutes, by less than a minute, a token whose key it holds is answered from it at once while the set is read again in the background; an older set is read again first. So for a request that waits, while the issuer answers within its wait, a key the issuer has withdrawn is accepted for at most 16 minutes after the last good read. A request whose 4-second wait ends before the read of an older set lands is answered from the cached set until that read lands, at most 10 seconds later. A request whose client has hung up or half-closed is not answered from a set older than 16 minutes; younger sets answer it as they answer any request. While the issuer fails, the cached set answers the keys it holds. After a failed read of the key set, no other read is made for 5 seconds: tokens whose key the cached set holds are answered from it meanwhile. During a key rotation, a token signed by a key the listener has not yet read waits for the read under way, or gets the `503` for 5 seconds after that read failed and is then looked for again. When a read that a key id missing from the cached set prompted succeeded without that key less than a minute ago, the token is a `401` until the next such read, at most a minute after that one. So a roll completes while the issuer cannot be read (a wrong value, an issuer that is down, a pod with no egress to it), and every projected-token caller then gets that `503`: `/healthz`'s `oidc` field reads `false` and `envoy_listener_oidc_issuer_discovered{issuer="cluster"}` reads `0` until the listener has read it, `true` and `1` after, and neither decides `/healthz`'s status. Nothing this repository renders scrapes the listener's `/metrics`, so the deployment that runs the listener adds that scrape and an alert on the gauge reading `0`; without them nothing shows this state. |
| `ENVOY_OIDC_AUDIENCE` | conditional | Audience those tokens must carry (`envoy`). Set with `ENVOY_OIDC_ISSUER` or not at all. |
| `ENVOY_OIDC_ACCOUNTS` | no | `system:serviceaccount:<namespace>:<name>` subjects separated by commas or spaces: the only accounts whose projected tokens the OIDC pair admits. Unset or empty admits every account the issuer signs for, which is any pod of the cluster. A value that names no account (only blanks or commas) refuses startup naming the setting, and so does a comma that leaves an entry empty (a leading or trailing comma, or two in a row), naming which entry. Set without `ENVOY_OIDC_ISSUER` it refuses startup naming the pair it needs, and with an entry of another shape it refuses startup naming the entry; an unlisted account is answered 401 and logged `listener: service-account token rejected` with `reason` `not_listed` and the subject. |
| `ENVOY_OIDC_GOOGLE_AUDIENCE` | conditional | Audience a caller's Google identity token must carry, for a caller on Google Cloud that holds no Kubernetes token (a Cloud Run service). The issuer is Google's, read as `ENVOY_OIDC_ISSUER`'s is: an issuer that does not answer discovery refuses no boot, a roll completes, and a Google identity token is answered `503` until it is read; `/healthz`'s `google` field and `envoy_listener_oidc_issuer_discovered{issuer="google"}` report it as `oidc` and `issuer="cluster"` report the cluster's. Set with `ENVOY_OIDC_GOOGLE_ACCOUNTS` or not at all; half the pair refuses to boot naming the missing one. |
| `ENVOY_OIDC_GOOGLE_ACCOUNTS` | conditional | Service account addresses the Google pair admits, separated by commas or spaces and compared in lower case; the token must name one in its `email` claim with `email_verified` true, so the caller fetches it with `format=full`. An entry that is not an address refuses startup naming it, and so does a comma that leaves an entry empty. A refused token is logged `listener: Google identity token rejected` with its `reason` and, for a token that verifies, the account it names. |
| `ENVOY_DISPATCH_PRINCIPAL` | no | Dispatch's verified service account: a `system:serviceaccount:<namespace>:<name>` subject the OIDC pair admits, or a service account address the Google pair admits. A listener Dispatch sends through must name it, and Dispatch must present its own identity (`ENVOY_ACCOUNT_TOKEN_FILE`, or `ENVOY_ACCOUNT_GOOGLE_AUDIENCE` on Google Cloud), or Dispatch sends no direct message through the listener's send route; a message to a session that no store of the listener knows still goes, since Dispatch publishes it on the session's subject itself (`queueForUnknownSession`). Only that principal may send the source `dispatch`, which every Dispatch send carries, or `role` on `/v1/messages/send`, or `dispatch_post` on `/v1/messages/publish`. Other callers receive `403` naming the field. If this value is unset, all callers receive that refusal for each of them. Source `github` is refused `400` naming `source` from every caller, on `/v1/messages/send` and `/v1/messages/publish` alike, and `/v1/messages/publish` refuses source `dispatch` with `400` naming `source` on every topic but for a publish that carries `dispatch_post`. A refused send's `listener send` line records its source. A role-marked send follows the [Listener API's send contract](../docs/architecture.md#listener-api). Dispatch retries the same pending message or comment mention after `404 role_not_kept`, within an hour of the attempt's creation. A value of neither shape, or one no configured identity pair admits, prevents startup. The start-up log's `listener role marks:` line names this principal as the one caller whose send may carry `role` and source `dispatch`, or no caller while this value is unset. |
| `ENVOY_ALLOWED_HOSTS` | conditional | Comma-separated host names or addresses (no port) an unauthenticated listener serves `/v1` to beside loopback; required for each name clients reach it by when neither `ENVOY_API_TOKEN` nor an OIDC or Google pair is set and they do not dial loopback. Any other `Host` gets a JSON 421. Unused when a bearer is required. Each request such a listener admits with no broker token is counted as `credential="none"` in `envoy_listener_requests_total` and logs `listener: request admitted with no credential` at most once a minute. Such a listener with no broker settings serves a request that presents a broker token unverified, counted as `credential="none_broker_token"`, and logs `listener: request admitted with a broker token this listener does not verify` at most once a minute. |
| `ENVOY_API_ALLOW_UNAUTHENTICATED` | conditional | Set to `1` to start a listener whose address is not loopback with no `ENVOY_API_TOKEN`, OIDC pair or Google pair. Without it such a listener refuses to start. Set it only where something else fences the listener's port, because the flag itself admits every caller that reaches the port. The clustered hub's tailnet-only session listener (`envoy-infra:gcp:ClusteredNatsHub`'s `tailnet.listener` with no `clientNamespaces`) is the deployment that runs this way: it binds `0.0.0.0` in a pod of its own, and its NetworkPolicy admits TCP 9020 from the tailnet entry's pods alone. There that NetworkPolicy is what decides who may call `/v1`: the `Host` check admits a loopback name or address beside the names `ENVOY_ALLOWED_HOSTS` holds, so it stops a page that rebinds its own name and not a caller the policy already admits. This flag decides nothing. A hub listener that pods of the cluster reach sets the OIDC pair with `ENVOY_OIDC_ACCOUNTS` instead. |
| `ENVOY_EDGE_PROJECTS` | no | Project keys, separated by commas or white space, that make this listener the edge listener of those projects: it runs under the edge listener's NATS grant for them (`natsgrant.Edge`; the infra README's "Permission sets"), names every inbox under its machine's prefix, opens no role lane, keeps no role message for a role's next holder and publishes no Legion wake report, and its `/v1` admits only a broker token of those projects. That grant denies Dispatch's lane and GitHub's lane, as every listener's grant does but Dispatch's and the webhook listener's. A key that is not a project key, a key named twice or more than 16 keys refuses startup naming the variable. In edge mode `ENVOY_MACHINE_ID` may hold no wildcard, white space or control character: any other refuses startup with `edge listener grant refused`, naming both variables. A dotted id, such as a fully qualified host name, is taken: the edge's inbox prefix and relay receipts spell each dot as `%2E`, as its durable does. Each bucket must exist at the deployment's copy count before the edge starts, since its grant creates and raises none. No edge pod serves a session until the relay's check of each frame's topic is in its build; the same check holds each frame its relay sockets forward ([The relay socket](../README.md#the-relay-socket), "Rollout"). Unset or empty, the listener is no edge listener; a set value that names no project, such as a lone comma, refuses the start, naming the variable. [The edge listener](../README.md#the-edge-listener) says what it admits and refuses, and the settings it refuses to start beside. |
| `ENVOY_WEBHOOKS` | no | Comma-separated enabled webhook providers. Without `github` the listener opens no CI store and publishes no CI settlements. With `github` the listener publishes GitHub's lane (`notifications.github.>`). Two kinds of NATS user may publish on it directly: on a NATS whose users envoy-infra renders, a `listenerMachineId` user with `githubWebhook: true`; on a hub whose NATS auth service admits the listener, a `webhook-listener` entry of `BROKER_NATS_SERVICES`. Under any other user those publishes are refused (`packages/envoy/infra/docs/nats-hub.md`). A session on a host user that it shares with the host's listener (a `machineId` user) can still have a message stored under that lane, by a stream update that adds a subject transform, since that user keeps the stream's update. A session the auth service admits holds no stream update. For the host's sessions the gap stays open until dispatch://INFRA-840. |
| `ENVOY_GITHUB_WEBHOOK_SECRET` | conditional | Required when GitHub webhooks are enabled. |
| `ENVOY_GITHUB_MENTION_TRIGGER` | no | Defaults to `@legion`. |
| `ENVOY_REVIEWER_APP_ID` | no | Former name of `ENVOY_VERDICT_APP_ID`. The listener reads it only when the current name is unset or blank. A malformed legacy value matches no App and produces a warning. |
| `ENVOY_VERDICT_APP_ID` | with GitHub webhooks | Required unless the former name is set. The listener accepts `tester` and `architect` runs only from this App, excludes its check suites, and excludes `legion-verdict` runs from every App. The value must be a positive whole number with no leading zero. Set Dispatch's `DISPATCH_VERDICT_APP_ID` to the same id. Regardless of this setting, the listener and Dispatch record suites only from GitHub Actions (App 15368) or suites with no App id. The listener uses the suite's `app.id` from the signed body, not the delivery headers. Check runs from other Apps still enter the record. |
| `ENVOY_CI_VERIFY` | no | `on` or `off`, default `off`; read when GitHub webhooks are enabled. With `on`, the listener publishes a head's CI settlement only after Dispatch answers its GitHub read request (`internal/cistore/verify.go`). Use it only with a Dispatch server that holds the GitHub App key and serves the CI bucket. The listener writes one request for each claim on a head and keeps the claim while it waits for Dispatch's answer, unless a record change ends the claim or the head's last observation reaches the bucket's 7-day TTL, which ends the claim and wait for good until a new observation. An unanswered request logs `checks verify request unanswered` at WARN every 2 minutes, and `checks verify still unanswered` at ERROR every 10 minutes. When Dispatch deletes the request unanswered, having given its read up, the listener logs `checks verify gave up` once at ERROR and asks again after 5 minutes, doubling the wait at each give-up to at most 30 minutes, or at once on the next observation. The listener drops `status` webhooks. With `off`, only a recovery read can record commit statuses. Use `on` wherever the settlement must include required commit statuses. Any other value refuses startup naming the variable. The start-up log says which value it uses. |
| `ENVOY_GITHUB_REPOSITORY_RENAMES` | no | Comma-separated `<former owner>/<name>=<current owner>/<name>` pairs, read when GitHub webhooks are enabled: each GitHub envelope of a pair's current repository is published a second time under its former name, the copy differing only in its topic, so a session that subscribed before the rename keeps hearing about the repository. One-way. Spell the former name as GitHub spelled it, capitals included: a NATS subject is compared with case, so another spelling addresses every copy to a subject nothing subscribes to, and the start-up line names each pair's copy subject prefix. A value it cannot read refuses startup naming the variable (`internal/ghrename`). Keep it in step with the daemon's `repository_renames` in `legion.yaml`. |
| `ENVOY_SLACK_SIGNING_SECRET` | conditional | Required when Slack webhooks are enabled. |
| `ENVOY_WEBHOOK_BODY_BUDGET` | no | The bytes of webhook body the listener holds at once across every webhook route, a positive whole number; defaults to `67108864` (64 MiB). A body is charged as its bytes arrive and held until its handler returns; a delivery that finds no room within its route's wait (Slack 1 s, GitHub 5 s) is answered `503` with `Retry-After: 1`. The start logs the value (`listener webhook body budget: ...`), and any other value refuses startup naming the variable. |

Once it serves, the listener logs one JSON line `"msg":"envoy-listener listening"` whose `addr` is
the address it is bound to, in either mode: the port the kernel chose for `PORT=0` or for an
inherited socket, and `[::]:<port>` for a listener on every interface (`ENVOY_LISTEN_HOST=0.0.0.0`).
A harness reads its port there, with `jq -r 'select(.msg == "envoy-listener listening") | .addr'`.

A process is given a NATS nkey seed only after its NATS server has nkey users (the server's stage 1,
which keeps a `no_auth_user` fallback): a server with no users sends no nonce, and the Go client
refuses the nkey (`nats: nkeys not supported by the server`) instead of connecting without it.

## Recreating a listener's durable

Each listener reads the `ENVOY_NOTIFICATIONS` stream through one durable consumer of its machine,
`listener-<machine id>` (`bus.ListenerDurable`). A space in the machine id becomes `-`. Each other
character that NATS refuses in a consumer name is escaped as `%` and its byte in two upper-case hex
digits: `host.example.internal` names `listener-host%2Eexample%2Einternal`. Use the name that the
listener's error gives.

The listener refuses to bind a durable that has an idle heartbeat, or an ack policy other than
`explicit`, because NATS cannot change either in place. The start logs
`subscribe refused, shutting down` and exits 1. The line's `error` names the durable and each such
setting.

What a delete costs: a listener that finds no durable creates one at deliver policy `new`
(`startListenerSubscription` in `cmd/listener/durable.go`). That durable reads only the messages
the stream stores after the create. It never reads a message stored before the create, and that
includes each message the old durable had not acknowledged. Each session's own consumer still
delivers such a message to its session. But this listener's own decision on the message goes with
the old durable. For a message on a session's agent subject, that decision is the wake report of
a session with no record, which brings a released Legion pod back. Only another listener's
durable can still decide the message. Another listener leaves a message to a session whose
interest row names this listener (`session.AgentOwnedElsewhere`). With no other listener to
decide the message, its wake is lost, and the released pod that it would wake stays released.

To keep the durable's cursor, recreate it from its own config at one past its ack floor. Do it
while no listener runs for that machine. A listener that reads the durable between the delete and
the add, at its start or in its self-health rebuild, creates it again at deliver policy `new`
before the add can recreate it at its cursor.

```bash
d='listener-<machine id>'
nats consumer info ENVOY_NOTIFICATIONS "$d" --json > "$d.json"
jq '(.ack_floor.stream_seq + 1) as $next | .config | del(.idle_heartbeat, .flow_control) | .ack_policy = "explicit" | .deliver_policy = "by_start_sequence" | .opt_start_seq = $next' "$d.json" > "$d.recreate.json"
nats consumer rm ENVOY_NOTIFICATIONS "$d" -f
nats consumer add ENVOY_NOTIFICATIONS --config "$d.recreate.json"
```

The listener's next start applies the rest of its consumer policy to the recreated durable (its
filter subjects, ack wait, max ack pending, max deliver and inactive threshold) and binds it. It
keeps the durable's start. The durable then delivers again each message past the ack floor that
the old durable had acknowledged out of order.

## Dispatch configuration

Generate the agent token once and record it, with the external database URL, in
`compose/.env`:

```bash
cd packages/envoy/deploy
cp compose/dispatch.env.example compose/.env
sed -i "s|^DISPATCH_AGENT_TOKEN=.*|DISPATCH_AGENT_TOKEN=$(openssl rand -hex 32)|" compose/.env
$EDITOR compose/.env          # DATABASE_URL, logins, listen host
scripts/up-dispatch.sh
curl "http://$(tailscale ip -4):8766/healthz"
```

The Dispatch service reads its addresses (`DISPATCH_SERVER_URL` and the lists beside it) and NATS URLs from
`compose/.env`; it does not mount an agent's `envoy.json`. Set
`DISPATCH_NATS_DISABLED=1` when no NATS connection is available.

| Var | Required | Notes |
| --- | --- | --- |
| `DATABASE_URL` | yes | The external Dispatch Postgres URL (production: the Aurora `dispatch` database), as `postgres://<user>:<password>@<host>:<port>/<database>?sslmode=require`, with the password percent-encoded. The auto-deployer accepts only that form, with `connect_timeout` and `application_name` the other query keys it allows, and refuses any other (Auto-deployer, above). The compose runs no Postgres of its own. |
| `DISPATCH_SERVER_URL` | yes | Dispatch's canonical address: its public browser origin and a sign-in callback origin. It must be a URL people type into their browser. Dispatch's client at the sign-in issuer (the sign-in pool's app client, or the Google web client) must list `<DISPATCH_SERVER_URL>/auth/callback`, and the callback of each address in `DISPATCH_SERVED_ORIGINS`. Dispatch answers a request whose `Host` names none of its other addresses as this one. |
| `DISPATCH_SERVED_ORIGINS` | no | Comma-separated origins of the other addresses Dispatch serves beside `DISPATCH_SERVER_URL`, each an `http` or `https` URL with no path, written as a browser writes an origin (a lowercase scheme and host, no default port). A request whose `Host` names one is answered as that address: a browser write passes the origin check with that address's `Origin`, the Google sign-in comes back to `<address>/auth/callback`, and a broker token's proof may name it. A link at one is a reference. An entry spelt otherwise, two addresses on one host name, or the setting beside `DISPATCH_DEV_SIGNIN=1` refuses startup. `compose/dispatch.compose.yml` passes no such variable: add it to the `dispatch` service's `environment` first ([A second address](#a-second-address)). |
| `DISPATCH_FORMER_ORIGINS` | no | Comma-separated origins of the addresses Dispatch served before, written as `DISPATCH_SERVED_ORIGINS` is. A link at one is still a reference. A request at one, at any port, is not served: `/auth/start` and `/auth/callback` answer `404`, a write that carries a session cookie or an Identity-Aware Proxy assertion answers `403`, and a proof that names one is refused. An entry on the host name of another address of Dispatch's or of a `DISPATCH_PROOF_ORIGINS` entry refuses startup. `compose/dispatch.compose.yml` passes no such variable: add it to the `dispatch` service's `environment` first. |
| `DISPATCH_TRUSTED_PROXY_RANGES` | no | Comma-separated CIDRs of the proxies whose `X-Forwarded-For` Dispatch trusts, each written as its network, none `/0` and none an IPv4-mapped IPv6 prefix, which no peer is ever inside. Unset, it trusts none. From a peer in a listed range, Dispatch reads the caller address as the second entry from the right of the one `X-Forwarded-For` line, the client that a proxy such as Google's internal Application Load Balancer appends before its forwarding rule's address, an IPv6 client by the /64 that holds it, and answers `400 FORWARDED_FOR_INVALID` to a header that proxy could not have written. Every other peer keeps the rightmost entry. The access log and the broker token check's per-address limit use that address. `compose/dispatch.compose.yml` passes no such variable: add it to the `dispatch` service's `environment` first. |
| `NATS_URLS` | yes | Comma-separated NATS URLs for Dispatch. A URL after the first that carries a user name or password names its scheme (`nats://`, `tls://`, `ws://` or `wss://`), and a comma in a credential is written `%2C`; otherwise the start refuses the list, naming the URL by its position. |
| `ENVOY_ALLOW_REMOTE_NATS` | yes, for a shared NATS | Set to `1` to reach a NATS that is not this host's own. The server owns the `ENVOY_NOTIFICATIONS` stream, so it reconciles it on its first connection; without this the start refuses a non-loopback NATS, naming the URL by its position (`NATS server URL 1 of 2 names another machine`). `compose/dispatch.compose.yml` sets it. |
| `NATS_NKEY_SEED_FILE` | no | A file holding the NATS nkey user seed this process connects as (trimmed); wins over `NATS_NKEY_SEED`. A set but empty, missing, unreadable, blank or non-user-seed value refuses startup naming the variable; a file that could not be read is named by the variable and the system's reason, never its path, and one that was read by its path too. Neither set connects without a credential. |
| `NATS_NKEY_SEED` | no | The NATS nkey user seed itself, when `NATS_NKEY_SEED_FILE` is unset. |
| `ENVOY_NATS_SOCKS5_PROXY` | no | A SOCKS5 proxy, as `host:port`, every NATS connection Dispatch makes goes through (reconnects included), each server's host name handed to it unresolved. A value that is not `host:port`, or that holds an nkey seed, refuses startup naming the variable, without printing the value; a set proxy also needs `ENVOY_ALLOW_REMOTE_NATS=1`. Unset dials NATS directly. |
| `ENVOY_NATS_REPLICAS` | no | The deployment's replica count, from 1 to 5; defaults to `1`. Dispatch creates the `ENVOY_NOTIFICATIONS` stream and its webhook redelivery bucket with this many copies and raises one it finds with fewer, at start and every 30 seconds after; `envoy-dispatch redeliver-webhooks` reads it too. More than 1 needs a clustered NATS. Set the listener's value: the copies stay up only when every program carries the same one. |
| `ENVOY_STREAM_MAX_BYTES` | no | The `ENVOY_NOTIFICATIONS` stream's byte limit in bytes: a full stream refuses new publishes, which the outbox retries, and keeps what it holds until it is 72 hours old (the listener's row says how to size it); unset creates the stream with none and keeps a deployed one, and set, Dispatch raises a smaller limit, or none, to it at start and every 30 seconds and never lowers one. Set the listener's value: the stream holds the largest limit any program carries. |
| `DISPATCH_AGENT_TOKEN` | yes | Shared devbox fallback bearer token; per-person tokens minted in Dispatch Settings are preferred for individual agents. To rotate it, set the new value followed by the old one, separated by a space or a line feed, move every consumer, then set the new value alone (`cmd/dispatch/README.md`). |
| `DISPATCH_SIGNIN_ISSUER` / `DISPATCH_SIGNIN_CLIENT_ID` / `DISPATCH_SIGNIN_CLIENT_SECRET`, with `DISPATCH_SIGNIN_GROUP` or `DISPATCH_SIGNIN_DOMAIN` | cookie identity, to sign anyone in | The issuer people sign in through, Dispatch's client there and its secret, and exactly one of: the group a person must be in, through a Cognito sign-in pool; or the Google Workspace domain whose people may sign in, with the issuer `https://accounts.google.com` and a Google web client. Cookie identity takes them together or not at all: with the issuer, client ID, secret and one of the two it signs people in, and with none of them it boots, serves its agent-token API and signs nobody in, answering every request that needs a person `401 NO_IDENTITY` — a request carrying a `dsession` cookie issued while sign-in was on included, since `DISPATCH_SIGNING_KEY` goes on verifying that cookie for its thirty days and no membership check is left. Some without the others, both the group and the domain, a domain under another issuer, or a group under Google's refuse to boot. Header identity is for tests and local harnesses only, and refuses every one of these settings. `DISPATCH_ALLOWED_LOGINS` is removed and refused at startup. |
| `DISPATCH_LISTEN_HOST` | no | Defaults to `127.0.0.1`; for direct tailnet access, set it to `$(tailscale ip -4)`, never `0.0.0.0`. |
| `DISPATCH_PORT` | no | Defaults to `8766`; the healthcheck follows it. |
| `DISPATCH_IDENTITY` | no | `cookie` (default) is Dispatch's production identity. `header:X-Dispatch-User` is only for tests and local harnesses; no other header name is accepted. |
| `DISPATCH_IDENTITY_HEADER_TRUSTED` | test/local header identity | Set to `1` for every header-identity test or local harness. A missing flag refuses boot. |
| `DISPATCH_NATS_DISABLED` | no | Set to `1` to run database and live-socket paths without NATS. |
| `ENVOY_URL` | no | Envoy listener base URL for live agent titles; defaults to `http://127.0.0.1:9020` (set it when `ENVOY_LISTENER_PORT` changes). |
| `ENVOY_TOKEN` | conditional | Matching Listener API bearer token when `ENVOY_API_TOKEN` protects the listener. Beside Dispatch's identity (`ENVOY_ACCOUNT_TOKEN_FILE` or `ENVOY_ACCOUNT_GOOGLE_AUDIENCE`) it is sent only on a read or an unsubscribe that the listener refused `401` on that identity twice. No send is ever made on it: every send carries the source `dispatch`, which the listener takes from Dispatch's identity alone. |
| `ENVOY_ACCOUNT_TOKEN_FILE` | conditional | File holding Dispatch's own service-account token for the listener's audience, presented on every listener call in `ENVOY_TOKEN`'s place and read at each call, and once more after a `401` (a token whose own expiry is under ten seconds away is not presented). Every send is made on it alone, since every send carries the source `dispatch`, which the listener takes from the principal `ENVOY_DISPATCH_PRINCIPAL` names alone. A message or mention for a `role:` route also carries its role, which the listener takes from that principal alone too, so the session that takes the role from the one Dispatch sent to receives the message and may answer it. Set it or `ENVOY_ACCOUNT_GOOGLE_AUDIENCE`, and name Dispatch's principal on the listener, or Dispatch sends no direct message through the listener's send route: with neither set, Dispatch refuses every send before it calls the listener. |
| `ENVOY_ACCOUNT_GOOGLE_AUDIENCE` | conditional | On Google Cloud: the audience of the identity token Dispatch's machine's service account presents in `ENVOY_TOKEN`'s place, the listener's `ENVOY_OIDC_GOOGLE_AUDIENCE` (with that account's address in the listener's `ENVOY_OIDC_GOOGLE_ACCOUNTS` and its `ENVOY_DISPATCH_PRINCIPAL`). The metadata server mints the token. A machine no metadata server answers for has no identity, and every send is refused. Not with `ENVOY_ACCOUNT_TOKEN_FILE`: both refuse startup. |
| `DISPATCH_OIDC_ISSUER` | conditional | OIDC issuer whose projected service-account tokens authenticate as agents beside `DISPATCH_AGENT_TOKEN`. Set with `DISPATCH_OIDC_AUDIENCE` or not at all; half the pair refuses to boot naming the missing one. An issuer that does not answer discovery refuses no boot: Dispatch starts and serves, discovers the issuer in the background, and until then answers a JWT-shaped bearer `503 OIDC_ISSUER_UNAVAILABLE` (`/healthz` reports `service_tokens` false) while every other credential is served. |
| `DISPATCH_OIDC_AUDIENCE` | conditional | Audience those tokens must carry (`dispatch`). Set with `DISPATCH_OIDC_ISSUER` or not at all. |
| `DISPATCH_URL` | no | Host-adapter override for the Dispatch base URL; use with `DISPATCH_TOKEN`. |
| `DISPATCH_TOKEN` | host adapters | Bearer token paired with `DISPATCH_URL`. |
| `DISPATCH_APP_CLIENT_ID` | GitHub App | The GitHub App's client ID; with its private key (the `pem` in the data volume's `app.json`) Dispatch handles webhooks and architecture sources and reads GitHub for the web app. `DISPATCH_APP_CLIENT_SECRET` is removed and refused at startup. |
| `DISPATCH_VERDICT_APP_ID` | with the listener's `ENVOY_VERDICT_APP_ID` | Set it to the listener's verdict App ID so both programs accept `tester` and `architect` check runs from the same App. Compose reads this variable first, then `ENVOY_VERDICT_APP_ID`. An invalid value refuses startup. Set or unset, the pass records only the check suites whose App can hold a head, GitHub Actions' or one naming no App, as the listener does. |
| `DISPATCH_REVIEWER_APP_ID` | no | Former name of `DISPATCH_VERDICT_APP_ID`, read only when the current name is unset or blank. Compose takes it from `ENVOY_REVIEWER_APP_ID`. An invalid legacy value warns and matches no App. If neither name selects an App, Dispatch records no `tester` or `architect` runs and leaves out no App's suites by name. Use an ID without leading zeros: Dispatch accepts them, but the listener does not. |
| `DISPATCH_INSECURE_COOKIE` | HTTP | Set to `1` whenever browsers reach Dispatch over `http://` (the tailnet deployment); leave unset behind an HTTPS terminator. |

The Dispatch signing material is a named volume; the database is external.

## Dispatch's identity at the Envoy listener

The listener takes the source `dispatch`, which every Dispatch send carries, and the role a send is
for (its role mark) from Dispatch's own verified identity alone, and refuses them from the shared
`ENVOY_TOKEN` and from every caller of a listener that names no `ENVOY_DISPATCH_PRINCIPAL`
(`403` naming `source` or `role`). A session shows a message under source `dispatch` as
Dispatch's own delivery, and a send marked with its role reaches the session that takes the role
from the one Dispatch sent to. So Dispatch makes every send on its identity alone, a message or
mention to a `session:` route, one to a `role:` route and a broadcast alike, and with none it
refuses the send: the attempt fails at once, and its recorded error names these settings. A
Dispatch with no identity, or whose listener names no principal, sends no direct message through
the listener's send route. A message to a session that no store of the listener knows still goes,
since Dispatch publishes it on the session's subject itself (`queueForUnknownSession`).

- **On Google Cloud:** set Dispatch's `ENVOY_ACCOUNT_GOOGLE_AUDIENCE` to the listener's
  `ENVOY_OIDC_GOOGLE_AUDIENCE`, put the address of Dispatch's VM service account in the listener's
  `ENVOY_OIDC_GOOGLE_ACCOUNTS`, and set the listener's `ENVOY_DISPATCH_PRINCIPAL` to that address.
- **Elsewhere:** give Dispatch a service-account token from an issuer the listener verifies
  (`ENVOY_OIDC_ISSUER` and `ENVOY_OIDC_AUDIENCE`), in the file `ENVOY_ACCOUNT_TOKEN_FILE` names,
  rewritten in place before it expires (the compose file binds that one file, which keeps the file
  it found at start, so a writer that replaces it by rename needs the container restarted), and set
  the listener's `ENVOY_DISPATCH_PRINCIPAL` to its subject (`system:serviceaccount:<namespace>:<name>`
  for a Kubernetes token).

Every one of Dispatch's direct messages needs both, `session:` routes included. The listener's
start log names whom its send route takes source `dispatch` from on its `listener role marks:`
line: Dispatch's principal alone, or no caller while `ENVOY_DISPATCH_PRINCIPAL` is unset.

**Setting a verifier closes the listener to every caller with no bearer.** A listener with the
OIDC pair or the Google pair set answers `401` to a request that presents no token, so the host's
own agent sessions, which reach an open loopback listener with none, stop working unless they
present the listener's shared token. Set `ENVOY_API_TOKEN` with the verifier, and give each host
session that token: `ENVOY_TOKEN` in its environment, or `envoy.token` in its `envoy.json`.

With the compose files, the Dispatch container's start is refused (exit 78), naming both of
Dispatch's two settings, until one is set in `compose/.env`; under `restart: unless-stopped` the
container then restart-loops rather than stays down, while `docker compose up -d` itself exits 0.
So `scripts/up-dispatch.sh` refuses to run, and the auto-deployer refuses a deploy before its
backup and leaves the image that serves in place, when Compose resolves neither setting (both read
the settings from `docker compose config`, so `NAME=""` and `NAME="${UNSET:-}"` count as unset, as
the container would get them); started by hand,
the refusal shows only in `docker compose ps` and `logs`. `listener.compose.yml` (or
`single-node.compose.yml`) passes the listener's verifier, principal and shared token from the
same file. On a Google Cloud VM, whose service account is Dispatch's identity:

```bash
cd packages/envoy/deploy
account=$(curl -s -H 'Metadata-Flavor: Google' \
  http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/email)
token=$(openssl rand -hex 32)
cat >>compose/.env <<EOF
ENVOY_ACCOUNT_GOOGLE_AUDIENCE=envoy-listener
ENVOY_OIDC_GOOGLE_AUDIENCE=envoy-listener
ENVOY_OIDC_GOOGLE_ACCOUNTS=$account
ENVOY_DISPATCH_PRINCIPAL=$account
ENVOY_API_TOKEN=$token
ENVOY_TOKEN=$token
EOF
scripts/up-listener.sh
scripts/up-dispatch.sh
```

Then give the host's sessions the same token (`ENVOY_TOKEN=$token`, or `"token"` under `envoy` in
their `envoy.json`) before they next connect.

Elsewhere, set `ENVOY_ACCOUNT_TOKEN_FILE` to the host path of Dispatch's token file (the compose
file mounts it into the container, and refuses `up` when the path does not exist), and the
listener's `ENVOY_OIDC_ISSUER`, `ENVOY_OIDC_AUDIENCE`, `ENVOY_DISPATCH_PRINCIPAL` and
`ENVOY_API_TOKEN` instead.

## Backups and restore

The database's nightly logical backup is not this compose's job: the production
deployment's own scheduled backup task `pg_dump`s the `dispatch` database to object
storage and alerts when a day has no dump; restores go through that deployment's own
restore tooling. `scripts/autodeploy.sh` still takes its own pre-deploy dump of
`DATABASE_URL` before every image roll, kept locally; it never restores one itself.

## Sync to a remote host

```bash
./packages/envoy/deploy/scripts/sync-host.sh user@hostname
```

This ships only `deploy/`; the remote runs a pinned image and does not build
the listener or Dispatch image locally.
