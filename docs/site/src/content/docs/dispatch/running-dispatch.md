---
title: Running Dispatch
description: What the Dispatch server needs, how to run it, its health check, running more than one copy, and its migrations.
sidebar:
  order: 8
---

Dispatch is one Go program. It serves the web app, the HTTP API, live documents, and Google
sign-in. Its source is `packages/envoy/cmd/dispatch`, and the web app it serves is built from
`packages/dispatch`. The container image `ghcr.io/cybermonklabs/legion/envoy` carries it as
`/usr/local/bin/envoy-dispatch`.

Pin the image by digest. Each `ghcr.io/cybermonklabs/legion/envoy:<commit>` image that
`.github/workflows/release-envoy-listener.yaml` publishes carries a GitHub artifact attestation
from that workflow (images published before attestation began carry none), and a tag does not say
which run pushed it (a branch's run gets one too, pushed by `.github/workflows/image-candidate.yaml`
with no attestation), so accept a digest only when a run on `main` built it:

```bash
gh attestation verify oci://ghcr.io/cybermonklabs/legion/envoy@sha256:… --repo cybermonklabs/legion \
  --cert-identity https://github.com/cybermonklabs/legion/.github/workflows/release-envoy-listener.yaml@refs/heads/main \
  --source-ref refs/heads/main --deny-self-hosted-runners
```

`latest` is a separate image index with its own digest and no attestation. To start from it, read
the commit it names and pin that commit's image instead:

```bash
docker buildx imagetools inspect --raw ghcr.io/cybermonklabs/legion/envoy:latest \
  | jq -r '.annotations["org.opencontainers.image.revision"]'
docker buildx imagetools inspect ghcr.io/cybermonklabs/legion/envoy:<that commit>   # its Digest is the one to pin
```

## What it needs

| Need | Setting | Notes |
| --- | --- | --- |
| Postgres | `DATABASE_URL` | Required. Dispatch keeps everything here and applies its own migrations at start. Leave `pool_max_conns` out of the URL; Dispatch refuses it. Dispatch also refuses a URL holding an `@` after its user name and password, naming the variable alone: write each `@` in a password, a user name or a query value as `%40`, and a `/` in a password as `%2F`. A database name holding an `@` is refused however it is written. |
| A shared agent token | `DISPATCH_AGENT_TOKEN` | Optional. Unset or empty, Dispatch accepts no shared agent token, and every caller presents a credential of its own. A fallback credential for agents; agents normally sign in through the secrets broker, as a person's sign-in on a box (`agent-secrets login`) or a Dispatch sign-in its person approves for chosen scopes (`dispatch login --device --scope`), and otherwise use personal tokens made in Settings. To change it without locking agents out, set the new value followed by the old one, separated by a space, until every agent has moved, then the new one alone. |
| Google sign-in | `DISPATCH_SIGNIN_ISSUER`, `DISPATCH_SIGNIN_CLIENT_ID`, `DISPATCH_SIGNIN_CLIENT_SECRET`, and `DISPATCH_SIGNIN_GROUP` or `DISPATCH_SIGNIN_DOMAIN` | The OpenID Connect issuer people sign in through, Dispatch's client there and that client's secret, and exactly one of: the group a person must be in, through a Cognito sign-in pool; or the Google Workspace domain whose people may sign in, with Google itself as the issuer. Required for the default cookie sign-in. [Signing people in](#signing-people-in) covers both. |
| The browser address | `DISPATCH_SERVER_URL` | Dispatch's canonical address: the exact address people type, such as `https://dispatch.internal.example`. Dispatch's client at the issuer lists this address followed by `/auth/callback` as a callback URL, and does the same for each served address. Dispatch answers a request whose `Host` names none of its other addresses as this one. |
| More addresses | `DISPATCH_SERVED_ORIGINS`, `DISPATCH_FORMER_ORIGINS` | The other addresses Dispatch serves, and the addresses it served before and serves no more, each a comma-separated list of origins ([More than one address](#more-than-one-address)). |
| Sites that may frame the conversation page | `DISPATCH_CONVERSATION_FRAME_ORIGINS` | The `https` origins that may show an issue's conversation page in a frame, comma-separated, none by default; every other page refuses every frame ([Frames and the page policy](#frames-and-the-page-policy)). |
| A proxy in front | `DISPATCH_TRUSTED_PROXY_RANGES` | The proxies whose `X-Forwarded-For` Dispatch trusts, as comma-separated CIDR ranges, none by default ([Behind a proxy](#behind-a-proxy)). |
| The GitHub App | `DISPATCH_APP_CLIENT_ID`, `DISPATCH_APP_PEM_B64` | `DISPATCH_APP_PEM_B64` holds the App's private key as the PEM GitHub gives or the base64 of that PEM; a key that does not parse stops boot. Without the App the server starts, but the web app's GitHub reads answer `503` and architecture sources cannot be saved. |
| A stable session key | `DISPATCH_SIGNING_KEY` | Signs sign-in cookies and seals the issuer's refresh tokens Dispatch stores. It holds one key, or several separated by spaces: the first signs and seals, and every one is accepted, which is how the key is changed without signing anyone out ([Changing the session key](#changing-the-session-key)). When unset, Dispatch creates one under `~/.local/share/dispatch`; keep that directory on a volume, or every restart signs everyone out. Give every server the same keys when you run more than one: a server whose keys another running server does not share refuses to start ([Running more than one copy](#running-more-than-one-copy)). |
| An Envoy listener | `ENVOY_URL` | Where the Agents page finds live agent sessions. Defaults to `http://127.0.0.1:9020`. A user name, a password, an `@` after its host, a query or a fragment is refused, naming the setting alone, as for each model endpoint, `DISPATCH_AGENT_SECRETS_URL` and `DISPATCH_GITHUB_API_BASE`. |
| NATS | `NATS_URLS`, `NATS_NKEY_SEED_FILE` | Where Dispatch publishes its events for agents. The Agents page's live view also needs it. Dispatch refuses a NATS server on another machine unless `ENVOY_ALLOW_REMOTE_NATS=1`. A NATS that is down, or refuses Dispatch's credential, when Dispatch starts does not stop it: Dispatch serves, connects once NATS answers, and publishes what was written meanwhile. Set `DISPATCH_NATS_DISABLED=1` to run without it. |
| An address to listen on | `DISPATCH_LISTEN_HOST`, `DISPATCH_PORT` | Port `8766` by default. |
| Meaning search | `DISPATCH_EMBEDDER`, and for Azure the `DISPATCH_AZURE_*` settings | Search by meaning embeds text with Cohere Embed v4 on AWS Bedrock (the default, with the AWS SDK's region and credentials) or on Azure AI Foundry (`DISPATCH_EMBEDDER=azure`: the endpoint, the deployment's tokens-per-minute quota, and either the deployment's key or a keyless sign-in through a federated token). Without it, search answers by words alone and says so. The server embeds everything it already holds by itself, at start and every ten minutes; `GET /api/v2/search-coverage` shows how far it has got. |

These are the settings most deployments need, not all of them. The full list, generated from the
server, is in [Configuration](/legion/dispatch/reference/configuration/).
When neither `NATS_URLS` nor `DISPATCH_NATS_DISABLED=1` is set, Dispatch reads the NATS address
from `envoy.natsUrls` in `${XDG_CONFIG_HOME:-~/.config}/legion/envoy.json`, the file agents use,
whatever that file's `envoy.enabled` says, so set one of them explicitly.
A Dispatch that reaches NATS only through a SOCKS5 proxy, such as a tailnet sidecar's, sets
`ENVOY_NATS_SOCKS5_PROXY` to the proxy's `host:port` (for example `127.0.0.1:1055`) with
`ENVOY_ALLOW_REMOTE_NATS=1`, and every NATS connection then goes through the proxy, which is
handed each server's host name unresolved.
Dispatch's server creates and updates the `ENVOY_NOTIFICATIONS` stream as the Envoy listener
does, so give it the listener's `ENVOY_NATS_REPLICAS` and `ENVOY_STREAM_MAX_BYTES`
([Running the listener](/legion/dispatch/envoy/#running-the-listener)): it creates the stream and
its webhook redelivery bucket with that many copies, raises one it finds with fewer, raises a
smaller byte limit, or none, to its own, never lowers either, and with no byte limit of its own
keeps the one the stream has. The stream holds the most copies and the largest limit any Envoy
program of the deployment carries, so a clustered deployment sets both alike in every listener and
in Dispatch's server. Like the listener, it reads the stream again every 30 seconds and raises
copies and a limit a start with other settings lowered
([Keeping the stream](/legion/dispatch/envoy/#keeping-the-stream)).

People sign in through a Cognito sign-in pool or with Google directly by default, and Dispatch
names each person by their lowercase email. `DISPATCH_IDENTITY=iap` names people from the
assertion Google Cloud's Identity-Aware Proxy signs instead
([Behind Identity-Aware Proxy](#behind-identity-aware-proxy)).
`DISPATCH_IDENTITY=header:X-Dispatch-User` names people by the `X-Dispatch-User` header; it is for
tests and local harnesses only, needs `DISPATCH_IDENTITY_HEADER_TRUSTED=1`, and refuses every
`DISPATCH_SIGNIN_*` setting. Serve Dispatch over HTTPS. `DISPATCH_INSECURE_COOKIE=1` is only for
trying it over plain HTTP on your own machine.

## Signing people in

Dispatch signs people in with OpenID Connect's authorization code flow, in one of two ways, chosen
by which of `DISPATCH_SIGNIN_GROUP` and `DISPATCH_SIGNIN_DOMAIN` is set beside the issuer, the client
ID and the client secret. Setting both, or some of the settings without the others, refuses the
start, naming what is wrong.

- **Through a Cognito sign-in pool**, federating whatever identity provider the deployment
  chooses: `DISPATCH_SIGNIN_ISSUER` is
  the pool's issuer, the client is Dispatch's confidential app client in the pool, and
  `DISPATCH_SIGNIN_GROUP` names the pool group (`cognito:groups`) a person must be in. Dispatch
  names the person by the email in their pool username, never by the `email` claim, which a
  person can write.
- **With Google directly**, for one Workspace domain: `DISPATCH_SIGNIN_ISSUER` is
  `https://accounts.google.com`, the client is a Google OAuth client, and
  `DISPATCH_SIGNIN_DOMAIN` is the domain, a lowercase name such as `example.com`. A domain under
  any other issuer, and a group under Google's, refuse the start: only Google's ID tokens carry
  `hd`, and they carry no group. A person signs in when their ID token's `hd` (the account's
  Workspace domain) is the domain and Google has verified their `email`; Dispatch names them by
  that email, lowercased. Anyone else reaches a page saying why: not in the domain, email not
  verified, or no email. No AWS account is involved.

  Set `DISPATCH_SIGNIN_DOMAIN` to the organization's **primary** domain: Google puts the primary
  domain in `hd` for every account of the organization, whichever domain its address is on. A
  secondary domain in the setting admits nobody, and a member whose address is on a secondary
  domain signs in, named by that address.

The Google client to create, in the Google Cloud console of the organization whose Workspace it
is, is a **web application** OAuth client with `<DISPATCH_SERVER_URL>/auth/callback` as an
authorized redirect URI, and `<address>/auth/callback` for each served address ([More than one address](#more-than-one-address)).
Set its OAuth consent screen's user type to **Internal**, so that only the
organization's own accounts can complete the sign-in at Google. Google accepts an `https` redirect
whose host ends in a public suffix, or plain `http` to a loopback address such as
`http://127.0.0.1:8766/auth/callback` for a server on your own machine. Its client ID and secret
are `DISPATCH_SIGNIN_CLIENT_ID` and `DISPATCH_SIGNIN_CLIENT_SECRET`. Dispatch asks Google for
offline access, with consent on every sign-in, so each sign-in returns the refresh token Dispatch
confirms the person with, and names the domain to Google's account chooser as a hint; the check
that admits a person is Dispatch's own.

Either way, Dispatch keeps the issuer's refresh token, sealed, and confirms the person with it at
least hourly: the first request after the hour refreshes the sign-in and applies the same rule to
the refreshed ID token. A person the rule no longer admits loses every browser session, and so
does anyone whose refresh token the issuer refuses as expired or revoked. A refresh the issuer
does not answer, as in an outage at the issuer, signs nobody out: that request is refused with
`503 SIGNIN_UNAVAILABLE`, and the person's first request after the issuer answers again refreshes
and goes through. Logout ends Dispatch's session only, not the issuer's.

Dispatch does not need the issuer to start. It reads the issuer's settings in the background,
retrying until the issuer answers, and until then a sign-in answers `503 SIGNIN_UNAVAILABLE` while
agents, and people whose hour has not lapsed, are served. A sign-in whose ID token Dispatch cannot
check, because the issuer's key set cannot be read, answers `503 SIGNIN_UNAVAILABLE` too, never a
refusal, and the person's next sign-in after the keys can be read again goes through. A sign-in
started on one server completes on whichever server the issuer sends the browser back to, since
what it needs travels in a signed cookie, as long as every server has the same
`DISPATCH_SERVER_URL` and `DISPATCH_SERVED_ORIGINS`.

A person is their email address, so an address that passes from one account to another is one
person to Dispatch. With Google directly, Dispatch also records the Google account (its `sub`,
which Google never reuses) that signed in to each address: when another account signs in to the
same address, as when a Workspace admin gives a deleted account's address to a new one, Dispatch
ends every session of the address before it signs the new account in, and the hourly confirmation
ends them should the refreshed sign-in name another account. Through a Cognito pool there is no
such record: the old holder of a reassigned address keeps the sessions they already have until
their cookie expires, 30 days after it was issued, unless the pool user is removed from
`DISPATCH_SIGNIN_GROUP` or disabled.

Moving a deployment from the Cognito pool to a domain needs no session-generation bump: the first
sign-in under the domain records a subject the address's row did not hold before, which ends
every session of the address by itself (the same check that ends a reassigned address's sessions,
above). It still needs the refresh-token step: revoke everyone's refresh tokens at the pool (a
global sign-out, or disabling the app client), then clear any still stored in plain text —
`update people set refresh_token = null, confirmed_at = null where refresh_token not like 'v1:%'`
— before the cutover: domain mode's own retirement sends such a row's token to Google's
revocation endpoint instead, which cannot revoke a token Google never issued, and logs an ERROR
every boot until the row is cleared or its person signs in again. A person's own next sign-in
under the domain overwrites their sealed pool token anyway, but someone who never signs in again
keeps theirs in `people` indefinitely, still redeemable at the pool until it is revoked there.

Moving the other way, from a domain back to the Cognito pool, needs both steps: the group sign-in
path never records or compares a subject, so nothing ends the domain sessions on its own, and it
never clears the recorded subject either. Revoke the refresh tokens at Google (remove the
client's access), then clear them in Dispatch's database, clear the recorded subject along with
them, and end every browser session,
`update people set refresh_token = null, confirmed_at = null, sub = null; update user_sessions set generation = generation + 1`,
and start Dispatch with the new settings. Skipping the session step there leaves a cookie issued
before the switch valid: the first sign-in under the pool records a fresh confirmation for the
address, and that cookie's generation still matches. Skipping the `sub` clear leaves a later
return to domain mode unprotected: the same Google account signing in again finds its own
`sub` still on the row, so nothing ends sessions a pool-era cookie still held. Everyone then signs
in again under the new issuer; a refresh token left from the old one would be refused at the
first hourly confirmation, and is still redeemable at the old issuer until it is revoked there.

## More than one address

Dispatch serves a list of addresses.
`DISPATCH_SERVER_URL` is the first one, the canonical address.
`DISPATCH_SERVED_ORIGINS` lists the others, comma-separated, such as `https://a.example.test,https://b.example.test`.
Each entry is an `http` or `https` address with no path, written as a browser writes it: a lowercase scheme and host, and no default port.
Dispatch compares the `Origin` that a browser sends with an entry as written, so it refuses to start on any other spelling.

Dispatch picks the address a request came to by the request's `Host` alone.
It compares the host name without regard to case or a trailing dot, and the port as a number, where the scheme's default port (443 for `https`, 80 for `http`) is equal to no port.
A forwarded header, such as `X-Forwarded-Host`, picks nothing.
A request to a served address is answered as that address:

- A write from a page there must come from that address.

- Google sign-in starts there and ends at that address's `/auth/callback`, so the Google client lists the callback of the canonical address and the callback of each served address.

- A signed agent request may name that address.

- The session cookie is the canonical address's cookie, host-only on the served host, so a person signed in at one address is not signed in at another.

A request to the same host at another port, or to a host that no setting names, is answered as the canonical address.

`DISPATCH_FORMER_ORIGINS` lists, in the same way, the addresses Dispatch served before.
A link to a Dispatch page written at a served or a former address is a reference to that page, in the server and in the web app, and the web app opens it at the address the reader is on.
A former address takes no sign-in and no write made as a person.
At a former address, at any port:

- `/auth/start` and `/auth/callback` answer `404`.

- Every write that carries a session cookie or an Identity-Aware Proxy assertion, and no `Authorization` header, answers `403` "invalid request origin", whatever its `Origin`.

- A document socket (`GET /ws/doc/<id>`) opened with a session cookie or an Identity-Aware Proxy assertion answers the same `403`, because it carries edits as the person.

- A signed agent request that names the address is refused.

- A read, and an agent's write that carries an `Authorization` header, are answered as at the canonical address.

So a former address passes no cookie check, no sign-in and no proof check.

No two addresses of Dispatch share a host name: the canonical address, the served addresses and the former addresses, compared by name at any port.
Dispatch refuses to start on two addresses with one host name, on an entry spelt otherwise, on either list without `DISPATCH_SERVER_URL`, and on either list with `DISPATCH_DEV_SIGNIN=1`.
It also refuses a former address on the host name of a `DISPATCH_PROOF_ORIGINS` entry.
The web app reads the list from `GET /auth/whoami`, which names the canonical address, each served address and each former address, in that order.
The `dispatch` command reads the same list from `GET /api/v1/whoami`, so a link at any of them is the same reference.
Each line of the access log names the `Host` of its request in `host`, so you see which addresses callers still use before you remove one.

To move from one address to another, such as from a tailnet address to a load balancer's, serve both for a while and then the new one alone:

1. Serve both addresses.
   Set `DISPATCH_SERVER_URL` to the load balancer's address, which makes it the canonical address.
   Set `DISPATCH_SERVED_ORIGINS` to the tailnet address, which keeps it served.
   On `envoy-infra`'s `gcp:Dispatch`, set `publicOrigin` to the load balancer's address and keep the tailnet inputs: the tailnet name is then a served address.
   List the callback of each address in the Google client first.

2. Read the access log's `host` until no caller that matters uses the tailnet address.

3. Serve the load balancer's address alone.
   Move the tailnet address from `DISPATCH_SERVED_ORIGINS` to `DISPATCH_FORMER_ORIGINS`.
   On `gcp:Dispatch`, unset the tailnet inputs and list the tailnet name in `formerOrigins` (`packages/envoy/infra/README.md`, "Moving from the tailnet address to a load balancer's address").

A server closes its listener when its stop signal arrives, and then has 30 seconds to answer the requests it holds and stop.
So a connection that a load balancer opens after the signal is refused.
On `gcp:Dispatch`, two inputs set how the server's pod stops:

- `preStopSeconds`, 5 by default, is how long the pod waits before the signal.
  The server keeps answering during the wait, while the pod's removal from routing reaches every proxy and load balancer that sends to it.

- `terminationGracePeriodSeconds`, 35 by default, is the pod's grace period.
  It holds the wait and then the server's 30 seconds, so `gcp:Dispatch` refuses one under `preStopSeconds` plus 30.

A load balancer that takes longer than 5 seconds to stop sending requests to a stopping pod needs a longer wait, and a grace period raised with it.

## Frames and the page policy

Every page Dispatch serves carries `Strict-Transport-Security: max-age=31536000; includeSubDomains`, `X-Content-Type-Options: nosniff` and a Content-Security-Policy in report-only mode, and every file it serves carries `nosniff`.
The report-only policy allows Dispatch's own scripts alone: `'self'`, and each inline script of the page served by that script's SHA-256, the browser RUM configuration element among them when RUM is on, which Dispatch reads from the page it serves, so a new build of the web app needs no change to the server.
It blocks nothing: a browser sends each thing the policy would refuse to `POST /api/csp-reports`, and Dispatch logs the report's directive, the blocked origin and the page path, never a whole address, and counts it ([Metrics](#metrics)).
A later change enforces the policy once the reports show what Dispatch's own pages need.

Every page refuses to be shown in a frame of any site, with `Content-Security-Policy: frame-ancestors 'none'` and `X-Frame-Options: DENY`, but one: an issue's conversation page, `/issues/<key>/conversation`, which another site can show in a panel.
Dispatch matches that page on the path as the browser sent it, so a path that only cleans to it, with a trailing slash, an encoded slash, or dot segments behind an encoded slash, is another page and refuses every frame.
`DISPATCH_CONVERSATION_FRAME_ORIGINS` names the sites that may frame it, comma-separated, such as `https://evals.example,https://dashboards.example`.
That page then carries `frame-ancestors` with those origins alone and no `X-Frame-Options`, which can name no site.
Unset or empty, the conversation page carries no frame protection, as it did before any page carried one, and every other page still refuses every frame.
Dispatch refuses to start on an entry that is not an `https` origin written as a browser writes it, or that is on the host name, at any port, of one of its own addresses (`DISPATCH_SERVER_URL`, a served or a former address, a `DISPATCH_PROOF_ORIGINS` entry).
On `gcp:Dispatch`, the input `conversationFrameOrigins` sets it (`packages/envoy/infra/README.md`).

## Behind Identity-Aware Proxy

A Dispatch served behind a Google Cloud load balancer with Identity-Aware Proxy (IAP) turned on
lets IAP sign people in: `DISPATCH_IDENTITY=iap`. On each request it lets through, IAP adds an
assertion it signs, the `X-Goog-IAP-JWT-Assertion` header, and Dispatch names the person from that
assertion alone. It never reads IAP's unsigned `X-Goog-Authenticated-User-Email` or
`X-Goog-Authenticated-User-Id`, which a request that reached Dispatch around IAP can carry.

Dispatch checks each assertion as Google documents
([Securing your app with signed headers](https://cloud.google.com/iap/docs/signed-headers-howto)):
an ES256 signature by one of IAP's keys, which it reads from
`https://www.gstatic.com/iap/verify/public_key-jwk` on the first request and caches; the issuer
`https://cloud.google.com/iap`; the audience `DISPATCH_IAP_AUDIENCE`; and the expiry and issue
times, each with 30 seconds of clock skew. Set `DISPATCH_IAP_AUDIENCE` to the audience IAP shows as
the **Signed Header JWT Audience** of the load balancer's backend service,
`/projects/<project number>/global/backendServices/<backend service id>`.

Who may use Dispatch is the same rule as Google sign-in's: set `DISPATCH_SIGNIN_DOMAIN` to the
organization's primary Workspace domain, and a person is admitted when the assertion's `hd` is that
domain and it names a Google account, named by the assertion's `email`, lowercased. The other
`DISPATCH_SIGNIN_*` settings are refused: Dispatch runs no sign-in of its own, so `/auth/start`
answers `503 SIGNIN_UNCONFIGURED`. Grant IAP access to the people who should reach Dispatch as
well; Dispatch's own check stands behind IAP's, so a request that bypasses IAP, or carries an
assertion for another backend service, is refused.

IAP signs a fresh assertion for every request, so Dispatch keeps no session for it: a person IAP or
the domain stops admitting is refused from their next request, and Dispatch's logout signs nobody
out of IAP. A request with no valid assertion, or whose person the domain does not admit, is
answered `401 NO_IDENTITY`; one that finds IAP's key set unreadable is answered
`503 SIGNIN_UNAVAILABLE`, and the next one after the keys can be read goes through. A write from a
page of another origin is refused, as it is for a session cookie, since a browser sends IAP's own
cookie with it.

A page's live connections, its live socket and each open document's socket, are the one place an
assertion ages: they re-check the assertion they opened with every 15 seconds, and IAP gives an
assertion about ten minutes. When it expires, Dispatch closes the socket with a code on which the
page reopens it at once (`4001` for the live socket, `4412` for a document's), and the reopened
socket carries IAP's next assertion, which is checked again. So each of an IAP user's sockets
reopens about every ten minutes: the live socket shows nothing of it, and a document reconnects
as it does after any close the server makes, its sync restoring whatever was in flight. Only an
assertion IAP signed counts as expired: one IAP's keys no longer verify, or whose person the domain
no longer admits, is refused, and the socket closes as it does when its person signs out.

## Changing the session key

`DISPATCH_SIGNING_KEY` takes the new key beside the old one, so the key changes without signing
anyone out. Make the change in three steps, and restart every server after each before the next:

1. Add the new key second, after the current one: `<old key> <new key>`. Every server still signs
   with the old key and now accepts the new one.
2. Move the new key first: `<new key> <old key>`. Every server signs with the new key and still
   accepts the old one, so the sign-ins made under it keep working.
3. Remove the old key, no sooner than 30 days after step 2: a sign-in cookie lasts 30 days, and each
   stored refresh token is sealed again under the new key by its person's next hourly confirmation.

Each step keeps every server's keys shared with the step before, so a rolling restart passes the
check that refuses a server whose keys another running server does not share. Replacing the key in
one step fails that check beside a server still on the old key, and on a single server signs
everyone out.

Two rules come with it. The first release of Dispatch that takes several keys is never the release
you first change the key in, and while the setting holds two keys, never roll back to a release
older than that: such a release reads both keys as one, and signs everyone out. Removing a key
revokes no refresh token at the issuer: whoever holds a database backup and the old key can still
use the tokens sealed under it until they expire, so after a key leaks, sign people out at the
issuer too.

Separate the keys with one space or one line feed. Every whitespace character separates two keys,
so a key itself holds none, and two in a row, a CR LF among them, enclose an empty key, which
Dispatch refuses to start with.

On a deployment built by `envoy-infra`'s `gcp:Dispatch`, you write no key and edit no Secret:
each step above is one `pulumi up` of the component's `signingKeyGenerations`, the ordered list
of key generations `DISPATCH_SIGNING_KEY` holds. A deployment running one key is at `[0]`; step 1
is `[0, 1]`, step 2 is `[1, 0]`, and step 3 is `[1]`. The component generates each generation's
key, renders them in the list's order and replaces the app's pods on each apply, which is the
restart each step needs. Its README (`packages/envoy/infra/README.md`) holds the rest of the
procedure: which pods roll, what a dropped generation costs, and the two lists the component
refuses.

## Running it on your machine

To see Dispatch working, seeded with example issues, asks, agents and a broadcast and opened
already signed in, run `bun run dispatch:local` at the repository root. It starts Dispatch beside
stand-ins for an Envoy listener and GitHub, empties and reseeds its database every time it starts,
and prints the address to open; `packages/dispatch/README.md` ("Local instance") covers it.

To run Dispatch on a database that keeps what you put in it, from a checkout of this repository,
with Docker, Bun, and Go installed:

1. Start a Postgres:

   ```sh
   packages/envoy/scripts/dev-postgres.sh
   ```

   It runs a container named `dispatch-pg` on `127.0.0.1:55432` from a pinned image, pgvector on
   PostgreSQL 18 (Dispatch's migrations need its `vector` extension, and 18 is the version
   Dispatch's tests and dev databases run), and starts or reuses that container when it is already
   there. The migrations also need `btree_gin`, a contrib extension that PostgreSQL includes, and a
   migration creates each of the two extensions. A `dispatch-pg` made from another image or
   PostgreSQL major is refused, with the commands that dump its databases and restore them into a
   new container on the right one.

2. Build the web app:

   ```sh
   bun install
   (cd packages/dispatch && bun run build:web)
   ```

3. Start the server, still from the repository root:

   ```sh
   DATABASE_URL='postgres://postgres:dispatch@127.0.0.1:55432/dispatch?sslmode=disable' \
   DISPATCH_AGENT_TOKEN='<a long random string>' \
   DISPATCH_DEV_SIGNIN=1 \
   DISPATCH_SERVER_URL=http://127.0.0.1:8766 \
   DISPATCH_LISTEN_HOST=127.0.0.1 \
   DISPATCH_INSECURE_COOKIE=1 \
   DISPATCH_NATS_DISABLED=1 \
   DISPATCH_WEB_DIST="$PWD/packages/dispatch/web/dist" \
   go -C packages/envoy run ./cmd/dispatch
   ```

   `DISPATCH_WEB_DIST` is where the web app was built. `DISPATCH_NATS_DISABLED=1` keeps this run off
   any message bus. `DISPATCH_DEV_SIGNIN=1` lets you sign in without an issuer.

4. Open `http://127.0.0.1:8766/auth/_dev/signin?login=<your email>`. It signs in anyone by the email
   it names, with no issuer. Dispatch accepts it only on your own machine, with every address in the
   setup on that machine, and that server needs a database of its own.

To sign in for real instead, replace `DISPATCH_DEV_SIGNIN=1` in step 3 with the issuer, client ID,
client secret and group or domain settings, and list `http://127.0.0.1:8766/auth/callback` as a
callback URL of Dispatch's client: the sign-in pool's app client, or a Google web client, with
`DISPATCH_SIGNIN_ISSUER=https://accounts.google.com` and `DISPATCH_SIGNIN_DOMAIN=example.com` for
your domain. With Google directly, the server needs no AWS account or credentials. Search by meaning
needs AWS credentials for Bedrock, or the Azure settings ([What it needs](#what-it-needs)); without
either, the server logs that meaning search is unavailable and serves everything else.

## First steps after it starts

Sign in, then open **Settings**:

- **Projects**: create your first project, with a key such as `CORE` and a name.
- **Projects → Default assignee**: name the person each project's unowned work lands on, in the
  projects table's own column. An issue created with no assignee, by an agent on the shared token
  and under no parent that names one, goes to that person, and so does every question on an issue
  nobody holds. Every project names one, so the page moves a default from one person to another
  and clears none. A person moves it here, and an agent names a project's first one in the call
  that creates the project.
- **Projects → Default repository**: name the repository each project's work is done in, in the
  projects table's own column, as `owner/name`. An issue that names no repository, under no parent
  that names one, takes it. **Save** sets it, **Clear** removes it, and a project with none reads
  **None**. An import of a GitHub issue names its project, since Dispatch chooses no project from
  a repository.
- **Architecture sources**: add each repository branch holding part of a project's architecture
  model. A project can have several, one per repository, and its model is all of their components
  together. Saving checks that the GitHub App can read the repository.
- **Delivery timeline**: name the repository that deploys, its deploy and pull-request-check
  workflows, the job whose success is a production deploy, and whose merged pull requests count.
  Three job names are optional and feed the [Pipeline](/legion/dispatch/delivery/#pipeline) page:
  the deploy workflow's staging end-to-end job and staging deploy job (each left empty when the
  pipeline has no such step, and the page then omits its card), and the PR-checks workflow's
  roll-up job, which only reports the other jobs' result and which the failing-jobs table leaves
  out. Saving checks that the GitHub App can read the repository. Until it is set, the
  [Delivery](/legion/dispatch/delivery/) page shows the same form. Every save, of any field,
  starts the delivery import over: what is already stored stays on both pages, the freshness line
  reads "never checked" until the next five-minute pass, that pass lists the last 28 days from
  GitHub again, and two re-listings walk those 28 days a day per pass, about 28 passes in all:
  one of each run's branch and event, and one of each deploy run's creation time, which decides
  the deploy a pull request is credited to.
- **Agent tokens**: make a token for each agent you run.
  [Dispatch for agents](/legion/dispatch/for-agents/#connecting-an-agent) covers the rest.

## Rewrite and Define

Rewrite lets a person have an open question rewritten for them, and Define has the words they select defined ([Rewrite](/legion/dispatch/inbox-and-asks/#rewrite), [Define](/legion/dispatch/inbox-and-asks/#define)).
Both are off until you set their model group, and on whenever it is set.

| Setting | Values | Default |
| --- | --- | --- |
| `DISPATCH_REVIEWER_RULES`: the rule sets a rewrite and a definition apply | a comma list of `noslop`, `phrases`, `reader_words` and `ask_parts` | `noslop,phrases,reader_words,ask_parts` |

Their model group is `DISPATCH_REWRITE_DEFINE_MODEL_*`.
It takes `_KIND` (`azure` or `anthropic`), `_ENDPOINT`, `_DEPLOYMENT` and `_TOKENS_PER_MINUTE`, and `_API_VERSION` and `_SCOPE` for `azure` or `_KEY_FILE` for `anthropic`.
An `azure` group signs in with the same keyless Azure settings as the embedder.
An `anthropic` group's `_ENDPOINT` is https, or http to a host inside the cluster (localhost, a loopback address, or a Service name ending `.svc` or `.cluster.local`), since each call carries the group's key.
The group is unset by default.
A group set in part, a setting its kind does not read, and an http endpoint outside the cluster stop Dispatch from starting, naming the setting.

Every caller of one model deployment in a Dispatch process shares one quota, which `DISPATCH_MODEL_DEPLOYMENT_QUOTAS` sets as `name=tokens_per_minute,…`.
Each call holds its prompt's estimated tokens and its whole reply bound, 32,768 tokens, before it is sent.
Dispatch does not start when the group's `_TOKENS_PER_MINUTE`, or its deployment's quota, is not more than the least a call is charged: that bound and the shortest system prompt of a rewrite or a definition.
So set well more: the group makes at most about ceiling / (bound + prompt) calls a minute.
Nor does Dispatch start when `DISPATCH_AZURE_CHAT_TOKENS_PER_MINUTE`, or the quota of the answerer's deployment, is not more than the least an answerer call is charged: its rules and its search tool, which every call sends.

The full list of settings is in [Configuration](/legion/dispatch/reference/configuration/), and the server's guide (`packages/envoy/cmd/dispatch/README.md`, "Rewrite and Define") says what each part does.

## Health check

`GET /healthz` needs no credential. It answers `200` while the server can serve requests, which is
while Postgres answers:

```json
{"ok":true,"db":true,"nats":null,"files":null,"signin":null,"service_tokens":null,"github":null,"commit":null,"fleet_commit":null,"schema_version":121,"outbox_publisher":false}
```

It is a readiness check, not a liveness check: it fails while the database cannot be reached, so a
liveness probe on it would restart every server at once during a database failover. Point a load
balancer's or Kubernetes' readiness probe at it.

- `ok` is whether this server can serve requests, the same as `db`.
- `db` is whether Postgres answered within two seconds. When it does not, the answer is `503` with
  `db: false`.
- `nats` is whether NATS is connected, or `null` when NATS is turned off. A server serves while NATS
  is down, so it never decides `ok` or the status, and a NATS that stops answering without closing
  the connection reads `false` within three seconds.
- `files` is whether the file store's bucket (`DISPATCH_FILE_STORE_BUCKET`) answered within two
  seconds, or `null` when no bucket is set. It never decides `ok` or the status: a bucket that
  stops answering is `200` with `files: false`, so an outage of the bucket fails uploads and
  downloads and nothing else.
- `signin` and `service_tokens` are whether the sign-in issuer and the service-account token issuer
  have been reached, or `null` when that issuer is not set. Neither decides `ok` or the status.
- `github` names each GitHub read the server makes in the background, with how its newest attempt
  went, or is `null` when no GitHub App is configured. It never decides `ok` or the status.
  [GitHub reads](#github-reads), below, says what it holds.
- `commit` is the source commit this server's image was built from, or `null` in a build that was
  not stamped.
- `fleet_commit` is the commit every running server was last found serving, the latest announced
  build, or `null` before any was found. It is read from the database, so it is reported while NATS
  is down too. It can trail by a few seconds.
- `schema_version` is the newest database migration applied.
- `outbox_publisher` is whether this server is the one publishing notifications to NATS now. One
  server publishes at a time, so a healthy server can say `false`, and it always does when NATS is
  turned off. It never decides `ok` or the status.

A check that needs NATS, the bucket or sign-in asserts `nats: true`, `files: true` or `signin: true`
itself.

### GitHub reads

Four background loops read GitHub. Each runs under a lease, so one server makes each read in each
period. `github` holds one entry for each loop, in this order:

- `webhook_redelivery`: the sweep that asks GitHub to redeliver the webhook deliveries that
  failed, every 2 minutes.
- `architecture_import`: the import of every enabled architecture source, every 5 minutes.
- `delivery_reconcile`: the read of the pull requests and workflow runs that the
  [Delivery](/legion/dispatch/delivery/) page shows, and of the pull request heads that results
  are compared with, every 5 minutes.
- `ci_reconcile`: the read of each open pull request's checks, and of its head's commit statuses
  where the App's token for the repository holds Commit statuses, every 5 minutes.

Each entry is `{"state": …, "at": …, "cause": …}`:

- `state` is one of five words:
  - `succeeded`: the newest attempt sent requests to GitHub and met no failure.
  - `failed`: the newest attempt met a failure. The lists below say which failures count.
  - `no_attempt`: no attempt is recorded yet.
  - `unknown`: this server has not read the record of attempts yet.
  - `off`: this server does not run the read. All four are `off` without the App's private key,
    and `webhook_redelivery` and `ci_reconcile` are `off` without NATS too.
- `at` is when the newest attempt was recorded, as its pass ended, by the database's clock, in
  RFC 3339 UTC. It is `null` unless the state is `succeeded` or `failed`.
- `cause` is the text of the first failure of that attempt, at most 1,024 bytes. A longer text is
  cut, and ends with `… (cut from <n> bytes)`. It is `null` unless the state is `failed`.

`github` never decides `ok` or the status: a server serves everything but these reads while
GitHub fails. Each server keeps a copy of the record of attempts in memory, reads it again each
time any server records an attempt, and answers from that copy, so `github` sends the database
nothing and waits on nothing.

A cause can name a repository, because a GitHub error carries the address it asked. `/healthz`
needs no credential, so whoever reaches the server's HTTP port can read the cause. Serve Dispatch
on a private network.

The delivery intakes also read GitHub, for each webhook event, and have no entry of their own.
They report through `delivery_reconcile`: the reconcile reads the same pull requests and runs with
the same App every 5 minutes, so a GitHub failure of those reads shows there within one pass.

An attempt is one pass of a loop, on the server that holds the loop's lease. It is recorded when
the pass ends, in place of the attempt before it. A pass records nothing when it sent GitHub
nothing and met no failure: for example, the sweep before NATS connects, a CI reconcile with no
repository to read, an architecture import with no enabled source, or a delivery reconcile with no
delivery settings and no pull request to read again. A pass that the server's shutdown cut short
records nothing either. The same reads made by a route or a command record nothing.

An attempt is `failed` when it meets a failure of one of two kinds. The first kind is an answer
that the GitHub client counts on every request a pass sends:

- GitHub gave no answer: a network error, the client's own 20-second timeout, or a body the client
  could not read or that was past its size limit.
- GitHub answered with a 408, a 5xx status or 401.
- A rate limit: a 429, a 403 that carries a limit, a GraphQL answer that reports a limit (also
  with status 200), or a limit already recorded that held the request before it was sent.

The second kind is a part of its read that a loop gives up:

- The webhook redelivery sweep: the list of the App webhook's deliveries fails, GitHub refuses a
  redelivery request, or a rate limit stops the sweep.
- The CI reconcile: a repository it reads that it cannot read (it gets no token for it, GitHub does
  not answer for it or gives it a name that is not `owner/name`, or its open pull requests cannot
  be listed), a project's default repository that the App is not installed on, a pull request head it
  cannot read (an answer too large included), a failed read of a head's commit statuses, or a
  rate limit that ends the pass, also one already in force when the pass starts. A read that the
  pass's own time limit cut short is not one of these.
- The architecture import: the sync of a source fails at a step that reads GitHub, which is its
  installation token, its branch head, its directory listing or its files. That includes the App
  not installed on the source's repository, a missing Contents permission, and a branch that
  GitHub does not have.
- The delivery reconcile: the App's permission check of the deploy repository fails; a step that
  reads GitHub fails (merged pull requests, partial pull requests, pull request heads, the deploy
  and PR-checks workflow runs, or the attribution inputs of stored pull requests); or the pass
  gives up one row of such a step: a pull request head it cannot read again, a head it attributes
  without its commit messages, a partial pull request it cannot complete, or a stored pull request
  whose attribution inputs it cannot read.

At those points a failure counts whatever caused it, a database error inside the step included,
because that error also ends that part of the read. The cause is the loop's own error, which
names what failed and where.

These answers are not failures. The loop takes each one as data and goes on, so the attempt stays
`succeeded`:

- a delivery that GitHub no longer has (the sweep marks it expired);
- a pull request or a workflow run that GitHub says is gone, or whose repository the App is no
  longer installed on (the delivery reconcile marks it as one it cannot fetch);
- a pull request head that GitHub no longer has, or of a repository the App cannot read (the
  reconcile marks it as read);
- a directory of an architecture source that GitHub answers `404 Not Found` for at the commit
  (the import reads it as an empty model);
- a repository that only an issue names, which the App is not installed on (the CI reconcile
  passes over it);
- a `304 Not Modified`;
- a page that the delivery reconcile asks for again after a 502, a 504 or a timeout, and then
  reads;
- a CI reconcile query that fails when the reconcile then reads the same repository over REST;
- a sync of an architecture source that fails and finds that another sync or a settings save
  changed the source first, once the import syncs the source again and that sync reaches GitHub:
  it sends a request, or meets a failure such as a rate limit already recorded. When the import
  stops before a later sync reaches GitHub, because the time for the sync ran out or the database
  failed, the failure of the last sync that reached GitHub counts.

The GitHub client counts no other 403, and no 404, 409 or 422, because the same answer is data at
one point and a failure at another. It does not count a request that was cut off because its
caller's time ran out or the server shut down. A failure of the database or NATS outside the
points above is not a failure here: `db` and `nats` report those. What the files of an
architecture source say is not a GitHub read either: the source's own error records a note larger
than 1 MiB, a note that Dispatch cannot parse, or a model it refuses. The delivery reconcile's
re-listings of older runs never fail its pass, but a failure of the first kind that they meet still
counts.

## Metrics

`GET /metrics` needs no credential either, so whoever reaches the server's HTTP port can read it.
It answers in the Prometheus text format.
`envoy_dispatch_outbox_publish_failures_total` counts each destination of an event publish that
was not reached, labelled `reason`. `denied` is a publish NATS refused under the server's own
grant, `refused` one NATS refuses however often it is retried, `unanswered` a forward NATS took
whose stored copy the stream did not acknowledge - which is the whole of a forward's answer, for
every holder alike - and `failed` any other failure. A denied publish
also logs `dispatch outbox: publish event` at ERROR, naming the subject.

`envoy_dispatch_outbox_role_forwards_held_total` counts a role-routed event the outbox held
rather than sent, labelled `holder_state` with the state its holder was in: `unresponsive` for a
holder that stopped answering, `undated` for one nothing dates, `unresolved` for a claim or
session read that did not answer. A hold is a wait and not a failure - nothing was sent, the
holder keeps its claim, and the event is retried until the session answers - so it is counted
here rather than with the failures above, and its event's back-off is logged at INFO
(`dispatch outbox: event waits for its role's holder`). An event that reaches the dead-letter
threshold logs at ERROR however it was held.

A copy of a comment's mention waits until every earlier event of its issue that a session may
take first has been published, so the session takes them in order. The wait has no limit, so it
shows. `envoy_dispatch_mention_sends_held` counts the mention sends that wait, and
`envoy_dispatch_mention_send_held_oldest_seconds` is how long the oldest of them has waited.
`envoy_dispatch_outbox_fallback_copies_held` and
`envoy_dispatch_outbox_fallback_copy_held_oldest_seconds` are the same for the copies the outbox
holds for a mention whose send did not settle. The four carry no label: an issue key is private,
and anyone who reaches the port reads this endpoint. A copy that waits a minute logs one WARN
that names the owner, the earlier event and that event's last publish error. The cause is the
earlier event's failed publish, which logs `dispatch outbox: publish event` at ERROR at each
attempt and counts in `envoy_dispatch_outbox_publish_failures_total`.

`envoy_dispatch_csp_reports_total` counts each Content-Security-Policy report that `POST /api/csp-reports` took, labelled `directive`, the directive the report names, or `other` for a name the CSP standard does not have, and `format`, `csp-report` or `reports+json`, the form the browser sent it in.
`envoy_dispatch_csp_reports_refused_total` counts each request the route refused, labelled `reason`: `too_large` for a body over 64 KiB or of more than 100 reports, `not_a_report`, `content_type`, and `rate` past the route's limit of 10 reports a second with a burst of 100, for each server process.
A refused request writes no report line, so the two together say whether the count of reports is whole.
Both labels take a fixed set of values, though anyone who reaches the route writes them.

## GitHub rate reading

Each server with the GitHub App's private key reads the App's rate counters: at start, every 10
minutes, and in the last minute before each counter reset of any installation. A reading is due 45
seconds before a reset, or at once when the reading before it ended inside that last minute. Each
reading lists the App's installations, reads first the ones in a counter's last minute, and logs
one `github_rate_reading` line for each of them to stderr. The line is JSON, though the rest of the
log is text, so a log store such as Cloud Logging keeps its fields. A reading costs each
installation one REST core call, and one more when the server lists the installation's
repositories again: at its first reading, and after GitHub no longer has the repository it read
before. It holds:

- `program` (`dispatch`), `process` (the server's host name) and `project` (empty).
- `app_id`, `app_slug`, `owner` and `installation_id`, which name the installation, and
  `installations`, how many installations the list held. The App's id and slug come from the
  fresh installation list, which names both for each installation, so a renamed App does not keep
  its old slug until the server restarts. The server asks GitHub's `GET /app` only when the list
  names neither, and a failure there fails no reading.
- `permissions`: each permission the installation grants the App, with its access, as the
  installation list named them. It is `{}` when the list named none, and it is on the line of a
  reading that failed too. A permission the list names with a value that is not text is left out.
- `before_reset`, true when the line was written in the last minute before a reset of one of this
  installation's counters, including on a regular pass. A reading that failed there is a
  `before_reset` line too, with its `error`: that minute was tried and read nothing. Once a line of
  an installation is written in a counter's last minute, the server takes no other reading for
  that reset, even when GitHub's next answer names the reset a second later. If that line failed,
  the hour has no last-minute reading of that counter: the server does not ask GitHub again until
  the reset.
- For the REST core counter and the GraphQL counter: `core_used`, `core_limit` and `core_reset`,
  and `graphql_used`, `graphql_limit` and `graphql_reset`, with each reset in RFC 3339 UTC. The
  used count is the largest observed in the established window, not necessarily the latest answer.
- `core_own` and `graphql_own`: the calls this server made on that counter since its last reset,
  by the part of Dispatch that made them. Those are `architecture_import`, `delivery_reconcile`
  and `ci_reconcile` (three of the loops above), `webhook_intake` (the delivery intakes), `api`
  (the API and the GitHub proxy), `rate_reading` (the reading itself) and `other` (anything
  else). `webhook_redelivery` appears only if the sweep calls GitHub with an installation's token;
  today it calls with the App's own credential alone.

A reading of an installation that has used its whole budget still carries the counters. Its reads
are sent even while the server holds back its other reads of that installation, and GitHub names
the counter in a refusal too: about 6 + 2N core calls an hour of each such installation from each
server, N being the App's installations. A secondary limit is different: GitHub asks a client to
send nothing while one holds, and may ban an integration that goes on. So once GitHub answers one
of this server's calls with an installation's token with a secondary limit, the server sends that
installation's reading nothing until the end GitHub asked for (its `Retry-After`, else a minute,
at most an hour), and the line carries the hold as its `error`. A reading that fails carries
`error` in place of the counters: for example, when GitHub refuses the installation's token, does
not answer, or a counter resets before the server reads its own-call counts. A zero-used answer
is an idle counter: it starts no window and moves none. While a window is live, a non-idle reset
more than five minutes from its first reset produces a separate `github_rate_conflict` diagnostic.
For the reading's own conflicting answer, it carries `counter`, raw `core_used`, `core_limit`
and `core_reset` (or the `graphql_` fields), and the reading's `program`, `process`, `app_id`,
`owner` and `installation_id`. Its reason is in `conflict`; the diagnostic has no `error` field.
Include those raw used counts when measuring an owner's hourly peak: they can exceed the held
counters on the normal reading, which also has no error.
Accepted resets cannot extend the window beyond five minutes after its first reset. Each
accepted answer's own reset schedules its last-minute reading. A new window starts only after
the stored reset passes. An `error` holds at
most 1,024 bytes: a longer one is cut at a whole character and ends with the length it was cut
from. So a reading logs a line for each installation listed. A list that fails, or that holds no
installation, logs one line with its `error` and no `permissions`. A reading that fails keeps the
resets the server read before, so the reading before those resets is still taken.

GitHub counts every caller of an installation together. Its used counts are REST requests or
GraphQL points, while the server's own counts are answered calls. A GraphQL query can cost several
points, and a refused REST call can cost nothing, so subtracting the own counts does not measure
the use of the other servers or programs. A call that only the App's own credential makes, such as
the webhook redelivery sweep's, is charged to no installation and is in no count. Neither is a
call to GitHub's `GET /rate_limit` endpoint, nor an answer of `304 Not Modified`, which GitHub
does not charge. A read of a repository that is named `rate_limit` is counted.

## Behind a proxy

A page's live updates ride one WebSocket per tab, `GET /ws/live`. A browser keeps WebSockets apart
from the six connections it opens to a host for ordinary requests, so a socket that stays open
never takes one of them. That holds only while the load balancer or proxy in front of Dispatch
does not advertise HTTP/2 extended CONNECT (`SETTINGS_ENABLE_CONNECT_PROTOCOL`): a browser that
sees it runs the socket inside its HTTP/2 connection instead, and pages can hang until the tab is
reloaded. From a checkout of this repository with `bun install` run,
`bun scripts/e2e/lib/h2-settings.ts https://<dispatch>` prints the settings the proxy sends and
exits 1 when it advertises extended CONNECT, 0 when it does not or speaks no HTTP/2, and 2 when it
gets no answer. Run it after any change to the proxy.

An open document keeps a second WebSocket, `GET /ws/doc/<id>`, for as long as it is open. Each
socket carries a message while the page is quiet: Dispatch writes a heartbeat to `/ws/live` every
15 seconds, and on `/ws/doc` the page's document provider renews its presence every 15 to 18
seconds, which ygo sends back to it. A page connected read-only gets an empty presence reply
instead: a closed issue's document, and also a page on an open issue whose `schema_version` no
longer matches the server's, such as a tab left open across an upgrade. A proxy whose idle timeout
is longer than about 20 seconds therefore never closes either one.

`DISPATCH_TRUSTED_PROXY_RANGES` lists the proxies whose `X-Forwarded-For` Dispatch trusts: comma-separated CIDR ranges, each written as its network, such as `10.129.0.0/23`.
It is empty by default, so Dispatch trusts no proxy, and a range of length 0, such as `0.0.0.0/0`, refuses the start.
So does an IPv4-mapped IPv6 range, such as `::ffff:10.129.0.0/119`, which no peer is ever inside, since Dispatch reads each peer's address as the IPv4 address it holds: write it as an IPv4 range.
The setting decides the caller address of each request, which the access log names in `address` and the broker token check's per-address limit counts.
From a listed proxy, the caller address is the entry second from the right of the one `X-Forwarded-For` line: the client address that a proxy such as Google's internal Application Load Balancer appends before the address of its forwarding rule.
An IPv6 client is keyed by the /64 that holds its address, since one host or one site holds a whole /64.
Dispatch never reads an entry to the left of it, because the caller wrote it.
A request from a listed proxy whose header that proxy could not have written is answered `400` with the code `FORWARDED_FOR_INVALID`, before any credential is read.
Such a header is not one line, holds fewer than two entries, or has a second entry from the right that is no IP address.
So a proxy that appends the client alone cannot be listed.
A request from any other peer keeps the rightmost `X-Forwarded-For` entry as its caller address, or the connection's own address when there is none.
On `envoy-infra`'s `gcp:Dispatch`, `trustedProxyRanges` renders the setting.

Dispatch keeps an idle client connection open for 650 seconds.
An internal Application Load Balancer keeps an idle connection to a backend for 600 seconds, a value Google fixes, and asks for a backend idle timeout above it.
A server that closed an idle connection first could close it at the instant the balancer sent a request on it, and that request would fail with a `502`.

## Running more than one copy

Dispatch runs as more than one server against one database, so a new version rolls out without
taking Dispatch away from everyone: start the new version, let it take traffic, then stop the old
one. Three things have to be true first; Dispatch checks the first for you.

- **Give every server the same `DISPATCH_SIGNING_KEY`.** A sign-in made on one server is checked by
  whichever server answers next, so each server must accept the key the others sign with. Left
  unset, each server makes a key of its own in its own data directory. Each server records the
  servers that are running in the database, with a fingerprint of each key that reveals nothing of
  it, and a server whose keys a running server does not share refuses to start: it logs why,
  naming the other server and the steps of [changing the session key](#changing-the-session-key),
  and exits before it serves anything. Before it exits it waits up to 15 seconds and one more
  report (5 seconds) for the other server to stop reporting in, so a server started right after
  another was killed, which never removed itself from the database, starts once the killed
  server's record lapses; a server that is running keeps reporting in and keeps it refused. A
  rolling update to a changed key stalls the same way on the first new server while the old ones
  keep serving. A server that stopped reporting in for longer than 15 seconds (frozen, or cut off
  from the database) is not counted meanwhile, so it checks its keys again before it counts once
  more: beside a running server whose keys it does not share, it logs why, finishes the requests
  it is answering, and exits 1.
- **Give every server the same embedder settings.** Each stored vector records the embedder that
  made it, and each server drops the vectors another embedder made and embeds that text again, so
  two servers set up differently keep replacing each other's work. A rollout that changes the
  settings settles once the last old server stops. For the same reason, a new model on Azure goes
  under a new deployment name: the name, not the model, tells the vectors apart.
- **Every migration leaves the version before it able to read and write the database**
  ([Migrations](#migrations)), because a rolling update runs both versions against the one
  database while it lasts.

A second server also costs connections, and Postgres counts them per server. Each server opens up
to 64 connections for requests, up to 33 for the work it runs once across the servers, the
intakes' holds and the keyword fill's hold, up to 8 for saving what people type in documents,
up to 4 for loading
documents, up to 2 for compacting documents, up to 2 for the background fill of documents'
display trees, one for the health check, two for publishing
notifications, up to 2 for reading where the event log is safe to stream from (the event horizon),
and one for its entry in the list of running servers, which it renews every five seconds. It also
holds up to five more open for as long as it runs. Four of them wait on Postgres notifications:
one for delivery, one for the live socket's event-feed relay, one for publishing notifications,
and one that the server shares for everything else, its document sessions and the waking of its
background work when the rows that work reads change included. The other servers on the same
database find each server by the name of that shared connection. The fifth sends the cursors of
the server's document sessions and its questions and answers to the other servers about a
document. It opens the first time the server has one to send. A document edit's own notification
goes out in the transaction that writes the edit, and needs no connection of its own. That is 124
connections for one server at its ceiling, and twice that for two, past a default Postgres's
limit of 100. Check the database's connection limit before you start the second server: a limit
sized for one server, with whatever else uses that database counted in, is the thing that runs
out.

What a reader sees while two servers are serving:

- Nothing they write is lost, whichever server takes it. Every edit of a document is appended
  under that document's lock, edits made at the same time merge rather than overwrite, and the
  stored history holds all of them.
- Notifications are published by one server at a time, so a second server does not reorder an
  issue's notifications. When the publishing server stops, is killed or loses its connection to
  NATS, the other takes over within ten seconds; the health check's `outbox_publisher` says which
  server publishes. A publishing server whose NATS goes silent without the connection dropping,
  while it has nothing to send, is found out only by its next send, which waits five seconds for
  NATS to answer and then two for a probe of the connection: the other server then takes over
  within ten seconds of the next notification, not of the moment NATS went silent.
- Two people on one document see each other's typing, cursors and presence, whichever server each
  one is on. Each server tells the others through Postgres, so this works while the message bus
  is down. A read never returns text older than what is stored. An agent's edit sees what a
  person on another server just typed, when that server answers within half a second.
- A document session stays open while the other servers write. The server closes it, and its
  browsers reconnect, in these cases only:
  - The document's stored history is replaced, for example by a rebuild.
  - Its issue closes or reopens. The editors on every server reconnect read-only or editable to
    match.
  - The session fails on its server, which then reloads it.
  - Its server shuts down while an editor is connected.
- A server keeps an edit that it took before an issue's close was saved, or up to 2 seconds after
  that, even when the edit reaches the database after the close. An edit typed while the close is
  still being saved is kept too, however long the close takes. The server refuses an edit that it
  took later than that, and the session reconnects read-only.
- When a server's listener connection to the database drops, the server reconnects. Its first
  wait is 1 second, plus up to half again. Each next wait doubles, up to 30 seconds plus up to half
  again, so one wait can last 45 seconds. Until it reconnects, the editors open on that server do
  not receive the other servers' edits and cursors. They catch up when the connection is back. In
  that time a read through the API still returns the stored text. Nothing anyone writes is lost,
  except an edit to a document whose issue closed more than 2 seconds before (above).
- During the rollout that brings this version, a server of the earlier version behaves as before.
  It still closes a session that falls behind, and its browsers reconnect. It sends no cursors to
  the other servers and shows none of theirs. It does not act when an issue is closed or reopened
  through a server of this version, so its open sessions of that issue keep the access they had.
  A document that the close or reopen writes is the exception. A close writes the issue's open
  asks into their documents as resolved, and a reopen writes them open again. The earlier server's
  session of such a document falls behind, so it closes, and its browsers reconnect with the
  access the issue now allows.
- A page of either version keeps loading. Each server stores its version of the dashboard's files
  in the database when it starts, before it takes traffic, and serves the other version's files
  from there, so a page one server sent finds its files whichever server answers next. A server
  that cannot store them does not start, and the roll keeps the servers it would have replaced. A
  version older than the first that stores them stores nothing, so a roll away from one of those
  versions can still leave a page asking for files no server has.
- A document that a server of the earlier version removes or makes again during the rollout can
  leave this version's record of it out of step: `envoy-dispatch census --store` then names it
  `orphaned` or `gone`. An `orphaned` line says `no in-band cure, unless an older build's removal made it during a two-build roll: this build's block-index tick then states that node gone`.
- Once the rollout is done, run `envoy-dispatch backfill-graph-store`. It gives each run of the
  command bar recorded before this version its interaction node, and it clears each `gone` line.
- A comment that a server of the earlier version writes during the rollout, and a document block
  it indexes then, can keep a record that names no project: `envoy-dispatch census --store` then
  names it `unscoped`. Once every server runs this version, run
  `envoy-dispatch backfill-graph-store` again, which gives it its project.
- The dashboard's build check offers **A new version is available** only once every server runs
  one version, so while two versions are serving it tells nobody to reload. A page that receives
  an event it cannot read offers the same notice at once, even during the rollout; a Reload then
  can load the earlier version again, which offers it again at the next such event, and nothing
  is lost. A page that fails to load one of its files reloads itself, at most three times in five
  minutes.
- Every page names its version to Dispatch. Once every server has run one version for an hour,
  and no server of another version has run in that hour, Dispatch closes the live connection of a
  page of another version, which then offers the same notice, even if its reader dismissed it,
  and receives no live updates until it reloads. The hour counts from when the last server of
  another version stopped, so a rollout that took longer, a rollback, and a rollout stopped
  halfway and undone each give open pages their hour. A page in a background tab reloads itself
  instead, within the same budget of three reloads in five minutes, unless it has a change still
  being sent, an open dialog or a field with text in it. While two versions are serving, no page
  is closed for its version.
- Signing in works whichever server each step reaches, and a sign-in made on one server is good on
  the other.

Dispatch announces a new version on NATS (`server.started`) once every running server serves it,
not as each one starts: a rollout announces once its last old server has stopped, restarting
servers on the version already announced announces nothing, and rolling back announces the
earlier version again.

## Migrations

Dispatch applies its database migrations every time it starts, before it serves anything. Servers
starting together take turns, so a migration runs once. Each migration waits at most five seconds
for a lock. When something holds the table longer, the start fails and names the migration and
what it waited on; end the holder, or let it finish, and start again.

Dispatch records each migration it applies: the name and sha256 of the file the version first
shipped with, which a later edit of the file names in its first `-- replaces:` line, and the sha256
of the text it applied. At every start, before it applies anything, it compares each recorded
migration with the file of the same version in the release it runs. A migration recorded before
this check, with no name, takes the identity the release records of the file and is never
refused, so the first start of the release that brings the check refuses nothing. When the
database records another file under a version, or a text of it the release's file does not name,
as a database that ran another branch's edit does, the start fails before it applies any
migration, and the log names the version, what the database records and what the release's file
is. Dispatch judges every recorded migration again before each one it applies, so a start that
finds such a row only then, because another server recorded it meanwhile, stops before that
migration and keeps the ones it applied. A database that ran another branch's or an earlier
commit's migration, or an edit of one, such as a test or preview database, is reset: drop it,
create it empty, and start Dispatch, which migrates it from the first file. This includes a fresh
preview or development database that a newer build created and an older build then starts on:
the older build refuses it, and you reset it. It includes too a development or preview database
whose rows recorded no name when a branch's build first started on it under this check, where that
branch edits a migration in place and its file does not yet declare the main branch's identity of
it in a replaces line: that start recorded the branch's own identity, not the main branch's, and
the main branch's release refuses it. A branch whose edited file already declares the main
branch's identity, as the pre-merge check requires, records that identity, and the main branch's
release starts on it. A migration edited or renamed on purpose takes the
`-- replaces: <name> sha256:<hex>` line the refusal gives, after the replaces lines it has, and the
next start accepts the recorded row as it is. A release cannot accept a text it has never seen, so
it refuses a database whose migration a
later release applied from an edited text. On a production database, created once, that happens
only on a rollback by hand to a release the database never ran: roll back only to a release it
ran, as the auto-deployer does, which goes back to the image that was running. An edited text a
database ran before this check is not detected: the first start records its own file. To see
what a start would do, without changing the database, run
`DATABASE_URL='<your database URL>' envoy-dispatch versions` with the image you mean to roll
out, where the server would run, as you run its census. On the Kubernetes component
(`packages/envoy/infra/README.md`, "The pods"), both run in a one-off pod of that image under the
app's account, with the app's Cloud SQL Auth Proxy sidecar and its `DATABASE_URL`; the README
gives the commands.

Before you roll a new version out, you can see what its migrations will touch:

```sh
DATABASE_URL='<your database URL>' envoy-dispatch census
```

It reads the database without changing it, and reports each pending migration's tables, their
sizes, and any long-running transactions in the way. Run before a deploy, it is a gate: a census
that refuses, such as one counting rows a migration would rewrite, should fail the deploy before
any server moves. Dispatch repairs rows it already holds in code, at start, for that reason.

A new version rolls into the running one: every migration Dispatch ships is written to leave the
version before it able to read and write the database, so both can run against it while the roll
lasts ([Running more than one copy](#running-more-than-one-copy)). A change that cannot be
written that way is called out in its pull request, and that deploy stops the running server
before the new version starts (on Kubernetes, `strategy: Recreate`).

Once a new version has migrated, don't start the older one again: if the new version fails, fix
it forward. Dispatch does not refuse to start against a schema newer than its own, so an older
server keeps writing to the migrated database as if nothing changed. Some releases depend on that
never happening: the one that adds each issue's repository (migration `0113`) holds every issue to
32 links below its root in its API alone, and an issue an older server puts deeper fails to load
until you clear the parent of an ancestor that still loads. That release was deployed with the
running server stopped first, and no server older than it has run against the database since.

The release that moves live updates onto one WebSocket per tab and keys every write (INFRA-258)
is one of those changes: deploy it with no server of the earlier version running. An earlier
server ignores a write's `Idempotency-Key`, so while both run a write whose answer was lost can be
run once by each: the page and the `dispatch` command both retry such a write, and its retry can
reach the other version. At one replica the Deployment's `Recreate` already stops the old pod
first; above one replica, scale to zero before the new version starts. Releases after it roll
again. Rolling it back brings the hazard back the other way: a tab still open, and every
`dispatch` client, which sends a failed write again under its key and asks nothing first, retry a
write whose answer was lost against the earlier server, which runs it again. So fix it forward,
as above; if you must roll back, stop this version first, knowing a write in flight at that
moment may land twice. Rolling back to a build whose keyed layer passes a caller it cannot
resolve on to the handler, rather than answering that caller itself, brings the double write back
too, for as long as that build serves: a `dispatch` command that sends a failed write again
without reading `/healthz` can have that build run it once with no key and again under its key.
Once your sessions run such a command, do not roll Dispatch back past `b1c42d1d7d` (the first
build whose keyed layer answers that caller itself, cybermonklabs/legion#4350); fix forward instead.
Once a later release has dropped the broadcast send's old key table (migration `0141`),
rolling back past this version also stops broadcasts: the earlier version's broadcast send reads and
writes that table, so every broadcast send fails while the rest of that version keeps working. A tab opened
before the deploy needs a reload: its event route is gone and it shows
**Live updates unavailable**, and its broadcast body still carries a field the new server refuses.

From that release on, every page write that could otherwise happen twice carries an
`Idempotency-Key`, and Dispatch keeps each key's answer for 24 hours, so a change tried again after
a lost answer, a timeout or an outage is made once. `PUT`, `DELETE`, and the sign-out
(`POST /auth/logout`) carry no key; the first two are already idempotent and sign-out cannot create
content twice. The `dispatch` command keys every `POST` and `PATCH` it makes. A page that has not
heard back keeps trying and says so, and a script that calls the API itself can send a key of its
own ([For agents](/legion/dispatch/for-agents/#the-http-api)).

The release that lets a project import its components from several repositories (migration
`0117`) is deployed the same way: stop every server of the earlier version, or scale it to zero,
before the new version starts, and never start a version older than it again. An older server
cannot work with the new database: saving an architecture source fails with a server error, an
import that changes a project's components fails, and an import of an empty architecture folder
deletes the components of every source of the project. Its census refuses while any component
belongs to a project with no architecture source, which only a change made directly in the
database leaves behind; delete those rows on the version still running, then take the census
again:

```sql
delete from components c
where not exists (select 1 from architecture_sources s where s.project_key = c.project_key);
```

The first `legion-envoy` release that carries pull request #4274 serves `/api/v2` beside
`/api/v1`, while the web app and the `dispatch` command stay on `/api/v1`. It needs no migration
step of its own: the server serves both versions, so a page or a `dispatch` command of either
release works against either while the release rolls.

## The HTTP API

Dispatch serves two versions of its API side by side. `/api/v2`, from the first `legion-envoy`
release that carries pull request #4274, is the one to call: every list answers
`{items, total, limit, offset}`, a query key a route does not
declare is refused `400 QUERY_KEY_UNKNOWN`, and every write takes an `Idempotency-Key`.
`GET /api/v2/delivery/measures`,
`GET /api/v2/delivery/pipeline`, `GET /api/v2/delivery/timeline`, `GET` and
`PUT /api/v2/settings/delivery`, `GET /api/v2/projects/{key}/legion/board`, and `GET`, `PUT` and
`DELETE /api/v2/projects/{key}/legion/daemon` keep their `/api/v1` shape, so the OpenAPI document
lists no refusal codes for them, a query key they do not declare is not refused, and their `PUT`
and `DELETE` take no `Idempotency-Key`. The test hooks under `/api/v2/_test/`, which a server
serves only with `DISPATCH_TEST_HOOKS=1`, keep their `/api/v1` rules the same way.
`GET /api/v2` lists every route with its method, who may call it, what it serves and a
description, with no credential, and the [HTTP API reference](/legion/dispatch/reference/api/) is
the same list.

`/api/v1` is deprecated. `GET /api/v1` and the
[HTTP API v1 reference](/legion/dispatch/reference/api-v1/) list its routes, which keep the
answers they had but for a few fixes of this release (the `unsettled` member a document's text
read adds among them), and from that release on an answer
carries a `Deprecation` header and a `Link` header (`rel="successor-version"`)
naming the `/api/v2` route that answers for it, or `GET /api/v2`. The web app sets no `User-Agent` of its own: its requests carry its
browser's, so the access log does not name it.

`/api/v1` ends at the instant `DISPATCH_API_V1_END` names, an RFC 3339 time with its offset, such
as `2027-01-01T00:00:00Z`; `envoy-infra`'s `gcp:Dispatch` component sets it from its `apiV1End`
input. While the instant is ahead, an `/api/v1` answer carries a `Sunset` header naming it.
Once it has passed, a path under `/api/v1` answers `410 API_V1_ENDED`, pointing to
`GET /api/v2`. Dispatch reads the clock on each request, so the end needs no restart, and it
refuses to start on a value that is not an RFC 3339 time. Unset, `/api/v1` has no end: leave it so
until no client you run still calls `/api/v1`, since such a client fails every call once it ends.
