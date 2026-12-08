---
title: Run the broker locally
description: Start a whole Secrets Broker stack on your machine with one script and drive a machine login, a session and an approval by hand.
sidebar:
  order: 13
---

`packages/envoy/scripts/dev-broker.sh` creates a Postgres database of its own, builds the broker,
its clients, `dev-oidc-issuer` and `dev-airlock-stands`, and writes a memory secrets file and a
profiles file with the `github` kind, the `demo` namespace and the stack's declared profiles.
It starts `dev-airlock-stands` to serve GitHub locally for installation-token mints and proxied calls.
It starts `dev-oidc-issuer` as the cluster's ServiceAccount token issuer and the broker's sign-in provider.
The broker runs on a free port, trusts that issuer for both uses, and serves its proxy behind a TCP
front the script binds first. It needs Go, `jq`, `curl` and a
Postgres server: by default it
starts one in Docker through `packages/envoy/scripts/dev-postgres.sh` (a container named
`dispatch-pg`, reused when it is there; one made from another image than that script's is
refused, with the commands that move its data onto the right one). Without Docker, run Postgres
yourself and set `DEV_BROKER_POSTGRES_URL` to `postgres://<user>@<host>:<port>/<database>`, for a
role that may create databases; the script then creates and drops its database there with `psql`.

Set `DEV_BROKER_GCP_PREFIX` (`projects/<project number>/secrets/<id prefix>`) and
`DEV_BROKER_GCP_KMS_KEY_NAME` (a global Cloud KMS key) together to give the broker Google Cloud
Secret Manager as its store under them, with no memory secrets file.
The broker then reads the real Secret Manager under your
[Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials),
which need the roles the Google Cloud Secret Manager row of
[What it depends on](/legion/broker/operate/#what-it-depends-on) lists: with no application-default
login, or without `secretmanager.secrets.list` on the project, the broker does not boot.
It serves that prefix's secrets, `owner=shared` ones among them, to this stack's sessions, which
the stack's issuer signs in with no page, so point it at a scratch project that holds nothing
anyone needs kept.
`GET /v1/settings` then describes that store, so `agent-secrets secret` writes the real Secret
Manager under the credential you choose for it
([Manage a secret](/legion/broker/guides/manage-a-secret/#before-you-start)); none of the demo
secrets below is served, since they are the memory store's. Its profiles file names no profile,
so the broker binds no proxy port and the banner's `proxy:` line says `none`.
One of the two alone is refused (exit 2).

## Start the stack

With Docker the command is the script alone; this run used a Postgres server of its own:

```console
$ DEV_BROKER_POSTGRES_URL='postgres://<user>@<host>:<port>/<database>' bash packages/envoy/scripts/dev-broker.sh
dev-broker: workdir /tmp/agent-secrets-dev.nkqDjj
dev-broker: created isolated database dev_broker_nkqdjj
dev-broker: building broker, dev-oidc-issuer, dev-airlock-stands, agent-secrets, agent-secrets-helper and agent-secrets-devrelay...
dev-broker: built all six into /tmp/agent-secrets-dev.nkqDjj/bin
dev-broker: starting dev-airlock-stands (its GitHub stand mints the github-app secrets)...
dev-airlock-stands: stands listening records=http://127.0.0.1:42953
dev-broker: starting dev-oidc-issuer...
dev-oidc-issuer: /tmp/agent-secrets-dev.nkqDjj/account-token holds system:serviceaccount:example-ns:example-dispatch's token for audience legion-broker-pod (pod a783f456-e8c5-4333-b101-5f09e9bf5996)
dev-oidc-issuer: /tmp/agent-secrets-dev.nkqDjj/listener-token holds system:serviceaccount:example-ns:example-listener's token for audience legion-broker-pod (pod e976227d-37cd-4280-889d-f71b3dd6af38)
dev-oidc-issuer: /tmp/agent-secrets-dev.nkqDjj/exchange-token holds system:serviceaccount:example-ns:example-worker's token for audience legion-broker-exchange (pod eb9d903e-d8bb-404f-a9c7-d4e61fe28b75)
dev-oidc-issuer: /tmp/agent-secrets-dev.nkqDjj/read-token holds system:serviceaccount:example-ns:example-reader's token for audience legion-broker-exchange (pod c3313473-645a-4893-8aec-059e8f267625)
dev-oidc-issuer: /tmp/agent-secrets-dev.nkqDjj/pod-token holds system:serviceaccount:example-ns:example-worker's token for audience legion-broker-pod (pod eb9d903e-d8bb-404f-a9c7-d4e61fe28b75)
dev-oidc-issuer: /tmp/agent-secrets-dev.nkqDjj/registrar-token holds system:serviceaccount:example-ns:example-daemon's token for audience legion-broker-pod (pod dec75e69-97ec-49aa-81a5-9050046ba34c)
dev-oidc-issuer: code flow serves client dev-broker; an authorization with none queued at /_dev/sign-in-as signs in ada@example.com
dev-oidc-issuer: issuer listening url=http://127.0.0.1:45983
dev-broker: starting the proxy's front...
dev-airlock-stands: front listening addr=127.0.0.1:46523
dev-broker: starting broker...
{"time":"2026-11-22T18:14:08.696464357Z","severity":"INFO","message":"broker stop budget","drain":"0s","shutdown":"60s","total":"60s"}
{"time":"2026-11-22T18:14:08.696508928Z","severity":"INFO","message":"database sign-in","method":"password"}
{"time":"2026-11-22T18:14:08.696512855Z","severity":"INFO","message":"approval sign-in on","issuer":"http://127.0.0.1:45983","client_id":"dev-broker","domain":"example.com"}
{"time":"2026-11-22T18:14:08.82726499Z","severity":"INFO","message":"secret store","store":"memory","credentials":"memory secrets file"}
{"time":"2026-11-22T18:14:08.832569148Z","severity":"INFO","message":"broker: profiles applied","served":5,"refused":0,"file_digest":"43c09443bc35d5082de9e2e066e13e251c06b0370d57db3824657ed9bce57a73"}
{"time":"2026-11-22T18:14:08.845442154Z","severity":"INFO","message":"broker: listening for the other pods' secret rereads","channel":"broker_secret_reread"}
{"time":"2026-11-22T18:14:08.846128621Z","severity":"INFO","message":"broker listening","addr":"127.0.0.1:37577"}
{"time":"2026-11-22T18:14:08.846143554Z","severity":"INFO","message":"airlock proxy listening","addr":"127.0.0.1:40407"}
{"time":"2026-11-22T18:14:08.846152116Z","severity":"INFO","message":"broker metrics listening","addr":"127.0.0.1:42175"}
{"time":"2026-11-22T18:14:08.846257624Z","severity":"INFO","message":"model judge","state":"off","detail":"none of BROKER_JUDGE_MODEL_URL, BROKER_JUDGE_MODEL, BROKER_JUDGE_MODEL_AUDIENCE, BROKER_JUDGE_DISPATCH_URL, BROKER_JUDGE_DISPATCH_TOKEN_FILE is set, so every human-tier request waits for the person who decides it today"}
{"time":"2026-11-22T18:14:08.848199915Z","severity":"INFO","message":"project access check","state":"off","detail":"BROKER_PROJECT_ACCESS_URL is unset, so a token or a session naming no project is minted and enrolled as before, a restricted member's machine login as its person and held to no one project, a person's trade or session naming one is refused, a secret tagged with a project is refused project-unchecked, and no enrollment or secret request asks what kind of member its person is"}
{"time":"2026-11-22T18:14:08.848220488Z","severity":"INFO","message":"hold of refused people","state":"off","reason":"BROKER_PROJECT_ACCESS_URL is not set"}
{"time":"2026-11-22T18:14:08.848227791Z","severity":"INFO","message":"token exchange","state":"on","kubernetes":true,"github":false,"accounts":1,"read_accounts":1,"workflows":0,"machines":0}
{"time":"2026-11-22T18:14:08.848234227Z","severity":"INFO","message":"pod-session registrars","entries":1,"registration_audience":false}
{"time":"2026-11-22T18:14:08.848250011Z","severity":"INFO","message":"session account pairs","state":"off","detail":"BROKER_SESSION_ACCOUNT_PAIRS is unset, so an account is refused a session name another account holds"}
{"time":"2026-11-22T18:14:08.848394516Z","severity":"INFO","message":"machine login device grant","state":"on","verification_uri":"http://127.0.0.1/credentials/machine"}
{"time":"2026-11-22T18:14:08.84864145Z","severity":"INFO","message":"NATS auth service","state":"off","edge_listeners":0,"detail":"BROKER_NATS_URLS is unset, so the broker answers no hub; GET /v1/project-repositories reads the edge-listener entries of BROKER_NATS_SERVICES"}
{"time":"2026-11-22T18:14:08.864198922Z","severity":"INFO","message":"broker reread rate","replicas":2,"every":"1s","burst":10}
{"time":"2026-11-22T18:14:09.459006351Z","severity":"INFO","message":"broker: registered a pod to write under a session name","service":"legion-daemon","account":"system:serviceaccount:example-ns:example-worker","pod":"eb9d903e-d8bb-404f-a9c7-d4e61fe28b75","session":"example-worker-session"}
dev-broker: registered the exchange pod to write under example-worker-session

dev-broker: ready.

  export AGENT_SECRETS_URL=http://127.0.0.1:37577
  export AGENT_SECRETS_ACCOUNT_TOKEN_FILE=/tmp/agent-secrets-dev.nkqDjj/account-token
  export AGENT_SECRETS_APPROVER=ada@example.com
  export AGENT_SECRETS_HELPER_SOCK=/tmp/agent-secrets-dev.nkqDjj/helper.sock
  export AGENT_SECRETS_OPERATOR_FILE=/tmp/agent-secrets-dev.nkqDjj/operator
  export AGENT_SECRETS_MACHINE_FILE=/tmp/agent-secrets-dev.nkqDjj/machine.json
  export AGENT_SECRETS_STATE_FILE=/tmp/agent-secrets-dev.nkqDjj/sessions.json
  export AGENT_SECRETS_SIGNIN_DIR=/tmp/agent-secrets-dev.nkqDjj/signins
  export AGENT_SECRETS_MACHINE_IDENTITY=
  export DEV_BROKER_DIR=/tmp/agent-secrets-dev.nkqDjj
  export DEV_BROKER_METRICS_URL=http://127.0.0.1:42175/metrics
  export DEV_BROKER_POD_UID=eb9d903e-d8bb-404f-a9c7-d4e61fe28b75
  export DEV_BROKER_SERVICE=legion-daemon
  export DEV_BROKER_GITHUB_URL=http://127.0.0.1:35403
  export DEV_BROKER_GITHUB_RECORDS_URL=http://127.0.0.1:42953/records/github
  export DEV_BROKER_GITHUB_ANSWER_URL=http://127.0.0.1:42953/answers/github
  export DEV_BROKER_GITHUB_SECRET=DEMO_GITHUB_APP
  export DEV_BROKER_GITHUB_OWNER=acme-org
  export DEV_BROKER_GITHUB_INSTALLATION=7
  export DEV_BROKER_GITHUB_CASE_SECRET=DEMO_GITHUB_APP_CASE_PAIR
  export DEV_BROKER_GITHUB_CASE_OWNER=ada
  export DEV_BROKER_GITHUB_CASE_INSTALLATIONS=8,9
  export DEV_BROKER_GITHUB_HUMAN_SECRET=DEMO_GITHUB_APP_HUMAN
  export DEV_BROKER_GITHUB_READ_PROFILE=DEMO_GITHUB_READ
  export DEV_BROKER_GITHUB_ADMIN_READ_PROFILE=DEMO_GITHUB_ADMIN_READ
  export DEV_BROKER_GITHUB_PROXIED_URL=https://api.github.test
  export DEV_BROKER_GITHUB_TLS_RECORDS_URL=http://127.0.0.1:42953/records/github-tls
  export DEV_BROKER_GITHUB_COMMIT=5fd1c0a5a4e3b2c1d0e9f8a7b6c5d4e3f2a1b0c9
  export DEV_BROKER_PROFILES_FILE=/tmp/agent-secrets-dev.nkqDjj/profiles.json
  export DEV_BROKER_PROXY_URL=http://127.0.0.1:46523
  export PATH=/tmp/agent-secrets-dev.nkqDjj/bin:$PATH
...
```

The JSON lines are the broker's own log, which the script also keeps in
`$DEV_BROKER_DIR/broker.log` ([Read the log and the metrics](#read-the-log-and-the-metrics)). The
script reads the address the broker bound from its `broker listening` line, the address of its
metrics port from its `broker metrics listening` line, and the address of its proxy from its
`airlock proxy listening` line, which it points the proxy's front at: the front is what
`DEV_BROKER_PROXY_URL` names, bound before the broker so the broker can name it at boot.
`broker: profiles applied` says how many of the profiles file's entries the broker serves and
refuses, and the SHA-256 of the file it read.

With Docker, the script prints `dev-broker: Postgres via dev-postgres.sh...` before it creates the database.

Leave it running, and paste the exports into a second shell. They point the clients at this broker
and name the caller token, the ServiceAccount token with which Dispatch's server, and here
`agent-secrets-devrelay` in its place, decides a machine login for an approver
([Concepts](/legion/broker/concepts/#approvals)). No token decides a secret request: that is
decided on the broker's own page, by the person signed in to the broker. The broker lists that
token's account, `system:serviceaccount:example-ns:example-dispatch`, as its caller `dispatch`, and
`dev-oidc-issuer` rewrites the file before its token lapses, as a kubelet rewrites a pod's
projected token, so the exports stay good for as long as the stack runs. They also keep the
helper's socket, its operator file (the Dispatch login the helper's machine login names,
`ada@example.com`) and its
machine file (the login the helper keeps across restarts) in the stack's workdir, so the helper
never touches one already running for your user, or your own machine's login, and nothing lands in
your current directory. The exports name a sign-in store in the workdir (`AGENT_SECRETS_SIGNIN_DIR`),
which holds no sign-in, and no machine identity (`AGENT_SECRETS_MACHINE_IDENTITY` empty), whatever
your shell set before; an identity named in `~/.config/agent-secrets/config` is read all the same,
since `agent-secrets` takes the file's value where the variable is empty. `agent-secrets` takes a
person's sign-in before the helper, so with your own `agent-secrets login` the session below would
sign as you at this broker, which refuses it; and a helper given your machine's identity would
trade it here and keep its key in your own `~/.config/agent-secrets`. Check that
`type agent-secrets` names the workdir's `bin/`: a tool manager
that puts its own directories first on `PATH` at every prompt runs an installed `agent-secrets`
instead.

The broker lists a second caller too, and a caller's name decides which of its named-caller routes
that account reaches. `dispatch` reaches all of them: the approval, denial and listing routes
Dispatch's server calls, the machine-login and grant revocations beside them, and the two OAuth
routes below. `listener`, whose token is `$DEV_BROKER_DIR/listener-token`, reaches
`POST /v1/oauth/introspect` alone, since the Envoy listener reads a token back and relays nobody's
decision. On any other of those routes it is refused by name. `curl -H @-` reads the header from
standard input, so the token is in no command line another process can read:

```console
$ printf 'Authorization: Bearer %s' "$(cat "$DEV_BROKER_DIR/listener-token")" | curl -s -H @- "$AGENT_SECRETS_URL/v1/pending?approver=$AGENT_SECRETS_APPROVER"
{"code":"ACCOUNT_LACKS_POWER","error":"the caller \"listener\" may not call GET /v1/pending","answer_id":"56ac0276b8779f59e9bd98b44c6af47d"}
```

`answer_id` names the broker's one log line for that refusal, `broker: answer refused`, which the
broker writes before it answers ([Read the log and the metrics](#read-the-log-and-the-metrics)).

An account `BROKER_API_ACCOUNTS` does not list at all is `403 ACCOUNT_NOT_LISTED` instead, and an
entry naming a caller the broker does not know refuses the boot, naming that name and the names it
knows, so a typo never becomes a caller that reaches nothing.

The memory secrets file holds three secrets of `ada@example.com`'s, under the namespace
`example/agent-secrets/`: `DEMO_READ_TOKEN`, tagged `tier=agent`, which her
own sessions ([the kinds of session](/legion/broker/concepts/#sessions-and-enrollment)) get without
asking, and `DEMO_API_KEY` and `DEMO_GITHUB_APP_HUMAN`, tagged `tier=human`, which she approves.
The last of those is a `github-app` secret whose `github-owners` tag names `acme-org`, and it is
the one GitHub App secret of this stack a request for reaches a person: a secret the registered
service owns is granted to that service's own sessions and denied to every other, and put to
nobody. The registered service also owns `DEMO_SERVICE_TOKEN`, a stored value, and four
`github-app` secrets. A pod session enrolled under `legion-daemon` gets their profiles or access
words without asking. `DEMO_GITHUB_APP` and its tagged copy `DEMO_GITHUB_APP_PROXIED` name
`acme-org` in `github-owners`, as does the dotted App `github.demo`.
`DEMO_GITHUB_APP_CASE_PAIR` names `ada`, on which the stand's App is installed twice under
logins that differ only in case (`ada` and `Ada`). A release of its profile holds two
installation tokens. The exports name the three Apps that have profiles of their own name,
the stand's address, the route that reads back every call it was sent, and
the route that sets what it answers each token request from then on: `ordinary`, `refuse`,
`refuse-repository`, `refuse-permissions`, `widen`, or `fail-once`, which answers the next one
`503` and the rest as `ordinary`, so the broker's minter retries that one; `repository` names the
repository `refuse-repository` refuses. They also name the broker's metrics address
(`DEV_BROKER_METRICS_URL`), and the pod and
the registered service of the enrolment command the banner prints (`DEV_BROKER_POD_UID` and
`DEV_BROKER_SERVICE`), so a script enrols that same session from the exports alone. A grant lasts
for the `--ttl` its request names; with none, 15 minutes when any secret it names is human tier
and 12 hours otherwise
(until its session ends for a secret tagged `default-grant=session`), and never past its session. Every command below runs in that second shell.

The profiles file (`$DEV_BROKER_PROFILES_FILE`, from `BROKER_PROFILES_FILE`) names three Apps
as profiles of their own names, which release JSON objects of installations.
The tagged copy `DEMO_GITHUB_APP_PROXIED` supplies two profiles, `DEMO_GITHUB_READ` and
`DEMO_GITHUB_ADMIN_READ`: each is `acme-org`'s bare token behind the broker's proxy, bound to
`api.github.test` for `GET` and `HEAD` alone, the first with GitHub's eight reads and the second
with those and `administration`, `members` and `organization_administration`.
The broker asks GitHub for each profile's permissions cut to what the App's installation holds,
and names what the cut left out in each release's `github_left_out`. Its log names each entry
once, when a release starts leaving it out, `broker: a profile's permission was left out, since
the installation does not hold it`, and once more when a release stops leaving it out,
`broker: a profile's permission is no longer left out`. The broker refuses a release whose cut
leaves nothing but `metadata` of a profile that asks for more, `PROFILE_MINT_REFUSED`.
The stand's own map of what each installation holds leaves out `issues`, `workflows` and
`statuses` at write, so a release of `DEMO_GITHUB_APP` here names those three.

The file declares the `demo` namespace, because the service owns `github.demo` and an undeclared
namespace takes only a person's secret. `github.demo` serves its five access words, such as
`github.demo.read`, each cut to what the stand's installation holds, and the profile
`github.demo.app` (`"value": "app"`): the proxy replaces its placeholder with the App's JSON Web
Token on a `GET` or a `HEAD` under `/app` of `api.github.test`, the host
`BROKER_AIRLOCK_TEST_GITHUB_API_HOST` names in this stack, and refuses any other call that carries
it. The stand-in answers that call `200` only to a token signed with the stack's App key.

A command reaches the proxied profiles' host only where the GitHub stand can be served there: set
`DEV_BROKER_PROXIED_GITHUB_IP` to a loopback address (`127.0.0.9`, say), and the stand serves
`api.github.test` over TLS on that address's port 443, which the broker's proxy is told to dial.
The machine must then let this user bind port 443.
Without it, the proxy refuses a call to `api.github.test`, since the name resolves nowhere.
`DEV_BROKER_GITHUB_PERMISSIONS` (`<owner>=<permission>:<level>,...`, several separated by spaces)
sets what each installation holds in place of the stand's own map. `DEV_BROKER_BROKER_BIN`
names a broker binary the script starts in place of the one it builds.
`packages/envoy/scripts/github-profile-check.sh` sets the address and permissions and checks the
installation-token profiles, dotted access words and App token on a stack of its own.

## Run a helper and log it in

Start the helper in the background, with its log in the workdir, and log it in. It runs from this
shell rather than through `agent-secrets-helper install`, since installing would rewrite your own
helper's `systemd --user` unit to point at the development broker:

```sh
agent-secrets-helper serve 2>"$DEV_BROKER_DIR/helper.log" &
agent-secrets machine login
```

`machine login` prints a code and waits. In a third shell with the same exports, approve it as
Dispatch would:

```console
$ agent-secrets-devrelay machine-approve --code YE9L-5FM5
{"credential_id":"3bc28cd1-d04b-4481-92a8-ff10350fe795","grant_id":null,"state":"approved"}
```

and `machine login` exits 0. The helper's log, `$DEV_BROKER_DIR/helper.log`, says
`machine login issued; the helper holds a launcher credential`, and a helper you stop and start
again with the same exports resumes that login from `$AGENT_SECRETS_MACHINE_FILE`.

## Use secrets from a session

Start a shell as a registered session and use the secrets:

```console
$ agent-secrets register --wait 10 --exec -- bash
$ agent-secrets self
enrollment_id: 2b8627f4-9a2a-4c12-85bf-910144bc0b5c
kind: session
operator: ada@example.com
projects: -
lease_expires_at: 2026-10-03T03:36:40Z
source: the broker AGENT_SECRETS_URL names (memory)
$ agent-secrets DEMO_READ_TOKEN -- printenv DEMO_READ_TOKEN
agent-secrets: DEMO_READ_TOKEN from the broker AGENT_SECRETS_URL names (memory)
demo-read-token-value
$ agent-secrets DEMO_API_KEY --reason "Deploy the example service" -- sh -c 'echo "deploying with a ${#DEMO_API_KEY}-character key"'
```

Every line about a secret names where it came from: the broker this stack runs, and the kind of
store that broker reads. The local stack's store is the memory one, which
`BROKER_SECRETS_STORE=memory` and `BROKER_MEMORY_SECRETS_FILE` name, and whose kind the lines
call `memory`. No session's line names the broker's host or the store's account, region or
file, since an agent's output is often quoted; `agent-secrets secret show` names the store in full:
the file here, the account and region a key ARN carries on AWS, the project on GCP.

The last command waits for approval, and names who approves it and where (`waiting for
ada@example.com to approve it on the secrets broker: <broker>/approve/<record>`). Open that
address in a browser on this machine: the broker sends you to `dev-oidc-issuer`, which signs you
in as `ada@example.com` with no page to fill in, and brings you back to the request, where
**Approve** grants it ([approving a request](/legion/broker/guides/approve-a-request/#without-dispatch)
covers the page), and the command runs:

```console
deploying with a 18-character key
```

A request has two ids: the request id `agent-secrets` prints and takes, and the record id the
approval page's address ends in. `agent-secrets request NAME --json` prints both. **Deny** on the
same page denies the request, and `agent-secrets` then exits 77.

Each grant so far lasts as long as the default for a request with no `--ttl`: 15 minutes for
`DEMO_API_KEY`, which is human tier, and 12 hours for the agent-tier secrets (`agent-secrets self`
lists each expiry). A request may ask for another lifetime with `--ttl`, and the grant then ends on its own once that has
passed, while the session lives on:

```console
$ agent-secrets DEMO_READ_TOKEN --ttl 2m -- printenv DEMO_READ_TOKEN
agent-secrets: DEMO_READ_TOKEN from the broker AGENT_SECRETS_URL names (memory)
demo-read-token-value
$ agent-secrets self
enrollment_id: 7cf72ec3-d10f-46fd-984f-ddd856b229c2
kind: session
operator: ada@example.com
projects: -
lease_expires_at: 2026-10-11T01:51:13Z
source: the broker AGENT_SECRETS_URL names (memory)
grant: f81251ab-6552-450c-9eca-12a793a29f4c (request 86237327-1f78-4c79-82a5-4f71174e71c5, expires 2026-10-11T01:38:14Z)
```

Two minutes later that grant releases nothing (`GRANT_NOT_LIVE`), `self` no longer lists it, and
the same command asks again. `--ttl` is a whole number of seconds, `2m` or `90s`; anything else
exits 2 before asking. When the broker or the machine's helper is from before `--ttl`, which would
grant for longer, `agent-secrets` ends the grant it got (or cancels the request still waiting),
says so, runs nothing and exits 1.

## List and revoke from your own shell

In the third shell, which is outside every session, list your machine logins and the live grants
as Dispatch's pages would, under the helper's machine login
([revoke a session or a grant](/legion/broker/guides/revoke-a-session/#revoke-a-grant-from-your-shell)):

```console
$ agent-secrets machine list
CREDENTIAL_ID                         HOST                 APPROVED_BY      ISSUED                EXPIRES               STATE
a0324632-0cc0-4113-bb26-d4123fab9da6  example-host-devbox  ada@example.com  2026-10-10T15:01:31Z  2026-10-17T15:01:31Z  ok
Every row is a login to the broker AGENT_SECRETS_URL names.
$ agent-secrets grant list
GRANT_ID                              SECRETS          GRANTED    APPROVER  DECIDED_BY  SESSION                                       OPERATOR         EXPIRES
8fe92a26-b355-4c28-8679-60e8ce98b1d9  DEMO_READ_TOKEN  automatic  -         -           session/example-host-devbox:2856922:35395441  ada@example.com  session-end
Every row is a grant from the broker AGENT_SECRETS_URL names (memory).
```

Each list says on standard error which broker and store its rows are from, so the table on
standard output stays one row per login or grant for a script.

`machine list` shows your own machines' logins and your pods' logins alone; Dispatch's
machine-login page also lists every service's. `agent-secrets grant revoke <grant id>` ends a
grant there, and `agent-secrets machine revoke <credential id>` one of your logins.
`grant revoke` run in a session's shell is the session's own revoke, as `agent-secrets revoke`
is: it ends only a grant given to the broker identity (enrollment) the session signs as. Run
there, `machine list`, `machine revoke` and `grant list` are refused `IN_SESSION`, so the
session's own commands cannot act as you:

```console
$ agent-secrets machine list
agent-secrets machine list: IN_SESSION: pid 2857619 is inside a registered machine session, which acts on itself alone; run machine and grant commands from your own shell
```

The refusal covers the session's process tree only: a process the session sends out of it (with
`( cmd & )`, `setsid -f` or a tmux server it started) passes, and any process running as your user
can stop the helper. Through these commands such a process can list and revoke your own machine
logins, never a service's machine login, and your grants, which include every grant whose
approver is you — those you approved and those the model judge approved in your stead — and
every grant the judge approved in anyone's stead. `agent-secrets enroll --helper` is open to any
process of your user, so such a process can also enroll a box and read your agent secrets.

## Write a secret and see it served

The broker reads the memory secrets file again each time it lists the secrets, describes one or
reads a value, so a write to the file is what a write to the store is in production.
`agent-secrets secret` writes this file on this stack as it writes the cloud store a deployment runs
on ([manage a secret](/legion/broker/guides/manage-a-secret/)): the broker's settings name the file
(`memory_secrets_file`), and the memory store takes no sign-in, so the owner is named outright
(`--owner me` names no person there and is refused, exit 2). From the first shell's exports:

```console
$ printf 'demo-cli-token-value\n' | agent-secrets secret create DEMO_CLI_TOKEN --owner ada@example.com --tier agent
agent-secrets secret create: using memory store: /tmp/agent-secrets-dev.wO2D5i/memory-secrets.json
created DEMO_CLI_TOKEN in memory file /tmp/agent-secrets-dev.wO2D5i/memory-secrets.json (owner=ada@example.com, tier=agent)
broker: rereading DEMO_CLI_TOKEN from memory file /tmp/agent-secrets-dev.wO2D5i/memory-secrets.json
...
$ agent-secrets secret list
agent-secrets secret list: using memory store: /tmp/agent-secrets-dev.wO2D5i/memory-secrets.json
NAME                       OWNER            TIER   TYPE        PROJECT  PROJECT_CHANNELS  MAX_GRANT  DEFAULT_GRANT  VALUE  DELETED  EARLIEST_PURGE
DEMO_API_KEY               ada@example.com  human  -           -        -                 -          -              yes    -        -
DEMO_CLI_TOKEN             ada@example.com  agent  -           -        -                 -          -              yes    -        -
DEMO_GITHUB_APP            legion-daemon    agent  github-app  -        -                 -          -              yes    -        -
DEMO_GITHUB_APP_CASE_PAIR  legion-daemon    agent  github-app  -        -                 -          -              yes    -        -
DEMO_GITHUB_APP_HUMAN      ada@example.com  human  github-app  -        -                 -          -              yes    -        -
DEMO_GITHUB_APP_PROXIED    legion-daemon    agent  github-app  -        -                 -          -              yes    -        -
DEMO_READ_TOKEN            ada@example.com  agent  -           -        -                 -          -              yes    -        -
DEMO_SERVICE_TOKEN         legion-daemon    agent  -           -        -                 -          -              yes    -        -
Every row is a secret in memory file /tmp/agent-secrets-dev.wO2D5i/memory-secrets.json.
```

The path is this run's `$DEV_BROKER_DIR/memory-secrets.json`. This create ran in a shell outside
the session registered above, so its reread was not signed by a session of the stack and the line
says `rereading`; the line it printed after (`...`) says the broker's view was not checked, and
why. Inside that session the reread is signed and the line says `serving`. Every form, in order,
against a fresh stack of its own: `packages/envoy/scripts/store-forms-check.sh --store memory`
([scripts/README.md](https://github.com/cybermonklabs/legion/blob/main/packages/envoy/scripts/README.md#store-forms-checksh)).

An edit of the file by hand is a write too. Add a secret of `ada@example.com`'s to it, here with
`jq`:

```sh
jq '.secrets += [{"name": "example/agent-secrets/demo-new-token",
  "tags": {"owner": "ada@example.com", "tier": "agent"}, "value": "demo-new-token-value"}]' \
  "$DEV_BROKER_DIR/memory-secrets.json" >"$DEV_BROKER_DIR/memory-secrets.json.new"
mv "$DEV_BROKER_DIR/memory-secrets.json.new" "$DEV_BROKER_DIR/memory-secrets.json"
```

and ask the broker to reread it, as `agent-secrets secret` does right after each write
([Concepts](/legion/broker/concepts/#owner-and-tier-who-may-have-which-secret)). Signed as this
shell's session, the broker answers once the reread is done, with what it now serves; the same
call answered `{"name":"DEMO_NEW_TOKEN","served":false,"reason":"absent"}` before the edit. A
call with no proof is answered `202` with `"accepted":true` and one fixed `reason` at once,
whatever the name, and the reread runs after that answer:

```console
$ reread() { curl -s -X POST -H "Proof: $(agent-secrets sign --method POST --url "$AGENT_SECRETS_URL/v1/secrets/$1/reread")" "$AGENT_SECRETS_URL/v1/secrets/$1/reread"; }
$ reread DEMO_NEW_TOKEN
{"name":"DEMO_NEW_TOKEN","served":true}
$ curl -s -X POST "$AGENT_SECRETS_URL/v1/secrets/DEMO_NEW_TOKEN/reread"
{"accepted":true,"reason":"the reread was taken; this broker says what it serves only to a signed session, so upgrade agent-secrets to the broker's release (the write stands)"}
```

The registered session gets it at once:

```console
$ agent-secrets DEMO_NEW_TOKEN -- printenv DEMO_NEW_TOKEN
demo-new-token-value
```

Writing the file whole, as the `mv` does, keeps it readable throughout: while it does not parse,
each of those calls fails, naming the file.

The broker reads a type secret's value at the first load that lists it, so a value its minter
cannot mint from is refused before anyone asks for it. Here a copy of `DEMO_GITHUB_APP` whose value
has no `app_id` is added, and then read twice:

```console
$ jq '.secrets += [(.secrets[] | select(.name=="example/agent-secrets/demo-github-app") | .name="example/agent-secrets/demo-broken-app" | .value=(.value|fromjson|del(.app_id)|tojson))]' "$DEV_BROKER_DIR/memory-secrets.json" >"$DEV_BROKER_DIR/memory-secrets.json.new" && mv "$DEV_BROKER_DIR/memory-secrets.json.new" "$DEV_BROKER_DIR/memory-secrets.json"
$ reread DEMO_BROKEN_APP
{"name":"DEMO_BROKEN_APP","served":false,"reason":"value-malformed"}
$ reread DEMO_BROKEN_APP
{"name":"DEMO_BROKEN_APP","served":false,"reason":"value-malformed"}
```

The first reread wrote two `agent secret policy refused` lines. No profile names the uppercase
copy, so the load first refused it with `github-app-by-name`. The value read then found it
malformed and changed the reason to `value-malformed`. The line names the earlier reason in
`was` and the value error in `detail`. The second reread wrote no line because the reason did
not change ([the value read](/legion/broker/operate/#the-value-read)):

```json
{"time":"2026-11-20T12:19:01.593649576Z","severity":"ERROR","message":"agent secret policy refused","name":"example/agent-secrets/demo-broken-app","reason":"github-app-by-name","owner":"legion-daemon","first_load":false,"detail":"no profile names it, and an uppercase name has no access words"}
{"time":"2026-11-20T12:19:01.593772119Z","severity":"ERROR","message":"agent secret policy refused","name":"example/agent-secrets/demo-broken-app","reason":"value-malformed","owner":"legion-daemon","first_load":false,"was":"github-app-by-name","detail":"the stored value cannot be minted from: GitHub App secret needs an app_id and private_key"}
```

## Exchange a pod's token

The broker's RFC 8693 token exchange is on, for one account entry,
`system:serviceaccount:example-ns:example-worker`, writing the project `EXAMPLE` for
`ada@example.com`, for one read entry
([Exchange a read entry's token](#exchange-a-read-entrys-token)), and for two job entries
([Exchange a job's token](#exchange-a-jobs-token)).
`$DEV_BROKER_DIR/exchange-token` holds the account entry's pod token for the exchange's own
audience, `legion-broker-exchange`.

That account's entry fixes no session name, so its pods name their own — and a pod writes under a
name its deployment registered for it and no other. The registration is a route of its own,
`POST /v1/oauth/exchange/pod-sessions`, which the deployment's daemon calls as the service
`BROKER_SERVICE_LOGINS` lets it log in as, here `legion-daemon`
(`$DEV_BROKER_DIR/registrar-token`); its body carries that pod's own token for the broker's
audience (`$DEV_BROKER_DIR/pod-token`, the token a daemon enrolls the pod with) and the name the
pod may write under. The login alone registers nothing: the script sets
`BROKER_POD_REGISTRARS=system:serviceaccount:example-ns:example-daemon=system:serviceaccount:example-ns:example-worker`,
which pairs the registrar's account with the pod's, and the route refuses a registrar that no
entry pairs with the pod's account `403 POD_REGISTRAR_NOT_LISTED`, naming both accounts
([Operate](/legion/broker/operate/#what-to-run)). The script makes the registration call before it
prints `ready.`, which is the `registered the exchange pod to write under example-worker-session`
line above. Making it again extends the registration, which lasts 24 hours from each write, and
the same call with another name is how you add one. The body carries a token too, so it goes on
standard input (`--data @-`), and the header from a file curl reads (`-H @<(printf …)`, a bash
process substitution), which keeps both tokens out of every command line:

```console
$ printf '{"pod_token": "%s", "session": "example-worker-session"}' "$(cat "$DEV_BROKER_DIR/pod-token")" | curl -s -X POST -H @<(printf 'Authorization: Bearer %s' "$(cat "$DEV_BROKER_DIR/registrar-token")") -H 'Content-Type: application/json' --data @- "$AGENT_SECRETS_URL/v1/oauth/exchange/pod-sessions"
{"pod_uid":"87f7f873-65a4-47a7-b54d-abe68ac9db83","session":"example-worker-session","expires_at":"2026-10-31T00:20:03.764291Z"}
```

A `POST /v1/oauth/token` with `grant_type=urn:ietf:params:oauth:grant-type:token-exchange`,
`client_id=dispatch-token-exchange`, that pod's exchange token as `subject_token`,
`subject_token_type=urn:envoy:params:oauth:token-type:kubernetes-service-account` and
`session=example-worker-session`, signed with a DPoP proof of a key of the caller's own, mints a
DPoP-bound access token. A `session` no registration names is refused, and the refusal names it.
Its description begins `pod_session_not_registered:`, which both clients read as a refusal to
trade again on, since a pod's trade can reach the broker before its registration does:

```console
{"error":"invalid_grant","error_description":"pod_session_not_registered: No registration says this pod may write under the session name 'other-session'. A pod writes under a session name its deployment registered for it.","answer_id":"ff2fd8523c22d74ed9dffcb333ea004a"}
```

Either listed caller reads a minted token back (`POST /v1/oauth/introspect` with the token in the
form, sent the same way). Here the `listener` token, which may do that and nothing else:

```console
$ printf 'token=%s' "<access token>" | curl -s -H @<(printf 'Authorization: Bearer %s' "$(cat "$DEV_BROKER_DIR/listener-token")") --data @- "$AGENT_SECRETS_URL/v1/oauth/introspect"
{"active":true,"session":"example-worker-session","person":"ada@example.com","project_scope":"named","projects":["EXAMPLE"],"exp":1793320811,"client_id":"dispatch-token-exchange","jkt":"oufCNV-MCX2NLGXXB5yj7Pdnwumhbp1dGcxoxpSTyWk"}
```

`POST /v1/oauth/revoke` (RFC 7009) ends one before its expiry, and is the only thing that can: an
exchanged token names no machine login for a credential revocation to reach. Its form names the
token, the client it was issued to and, optionally, which kind to look for first. Ending one of the
broker's tokens relays a decision, so it takes the caller token, and the `listener` token is
`403 ACCOUNT_LACKS_POWER` here as on every other such route. The answer is empty, and
introspection says `active: false` from the moment it commits:

```console
$ printf 'token=%s&token_type_hint=access_token&client_id=dispatch-token-exchange' "<access token>" | curl -s -H @<(printf 'Authorization: Bearer %s' "$(cat "$AGENT_SECRETS_ACCOUNT_TOKEN_FILE")") --data @- "$AGENT_SECRETS_URL/v1/oauth/revoke"
$ printf 'token=%s' "<access token>" | curl -s -H @<(printf 'Authorization: Bearer %s' "$(cat "$AGENT_SECRETS_ACCOUNT_TOKEN_FILE")") --data @- "$AGENT_SECRETS_URL/v1/oauth/introspect"
{"active":false}
```

A token the broker never issued is answered the same empty `200`, since the request's purpose —
that the token not work — holds either way. A token issued to another client than `client_id`
names is `400`:

```console
$ printf 'token=%s&client_id=agent-secrets-helper' "<access token>" | curl -s -H @<(printf 'Authorization: Bearer %s' "$(cat "$AGENT_SECRETS_ACCOUNT_TOKEN_FILE")") --data @- "$AGENT_SECRETS_URL/v1/oauth/revoke"
{"error":"unauthorized_client","error_description":"The client is not authorized to request a token using this method. Make sure that client id and secret are correctly specified and that the client exists.","answer_id":"1b8f254014120af2c5d4442558531dd7"}
```

Ending an access token ends that token alone: only a caller presenting a machine login's own
refresh token ends that login and every token of its family.

## Exchange a read entry's token

The exchange lists one read entry too (`BROKER_EXCHANGE_READ_ACCOUNTS`):
`system:serviceaccount:example-ns:example-reader`, with the service `example-reader` and the
session `example-reader-session`. `$DEV_BROKER_DIR/read-token` holds that account's pod token for
the exchange's audience. The token request above, with that token as `subject_token` and either
`session=example-reader-session` or no `session`, mints a token that holds the OAuth scope `read`
alone. Its introspection answer carries `"service":"example-reader"`, `"project_scope":"none"` and
`"scope":"read"`, and no `person` and no `projects`. A request that names another session is
refused. A request that adds `scope=read` gets the same token under the project scope
`read-none`. The entry fixes its session, so the script registers no pod for it, and the
registration route refuses one with `409 SESSION_FIXED`.

Any other trade may ask for `read` too: add `scope=read` to the account entry's request above,
and its token keeps the person, the session and the project `EXAMPLE`, carries the project scope
`read-named` and holds `read`. It may add a cut, `as_of=<an RFC 3339 time>`, no later than the
trade. Such a token writes nothing.

Dispatch serves a read-only token on the GET routes it classes as reads, and answers it
`403 READ_ONLY_TOKEN` on every other route of its route table and on `GET /ws/live`. A read-only
token that carries a cut reads as of its cut on each `/api/v1` route that answers `as_of`, and
`GET /api/v1/whoami` and `GET /api/v2/me` name the cut. Every other read, each other `/api/v2`
read among them, and `GET /ws/live` answer it `403 AS_OF_TOKEN_NOT_SERVED`: no `/api/v2` route
answers `as_of`. `packages/dispatch/e2e/read-token-live.ts` shows some of these against this
stack. Leave the stack running.
`bun run dispatch:local` runs until Ctrl-C, so it takes a shell of its own: open a new one and
paste the dev broker's exports into it too, as you pasted them into the second shell. A shell
without them expands `$AGENT_SECRETS_URL` and
`$AGENT_SECRETS_ACCOUNT_TOKEN_FILE` to nothing, and Dispatch then starts with no broker. In that new
shell, from `packages/dispatch`, start a local Dispatch that reads this broker (where there is no
Docker, also set `DATABASE_URL` to a Postgres database of its own):

```console
$ DISPATCH_E2E_AGENT_SECRETS_URL=$AGENT_SECRETS_URL DISPATCH_E2E_AGENT_SECRETS_ACCOUNT_TOKEN_FILE=$AGENT_SECRETS_ACCOUNT_TOKEN_FILE bun run dispatch:local
```

Its `Run a spec against it` line prints the variables a command reaches it by. Leave it running
there, and run the script in the second shell, which already holds the exports, from
`packages/dispatch`, with those variables and the broker's `AGENT_SECRETS_URL` and
`DEV_BROKER_DIR`:

```console
$ <the variables that line prints> AGENT_SECRETS_URL=$AGENT_SECRETS_URL DEV_BROKER_DIR=$DEV_BROKER_DIR bun e2e/read-token-live.ts
seeded EXAMPLE: issue EXAMPLE-1
ok   GET /api/v1/issues/EXAMPLE-1 [read entry's token]: 200 - (want 200)
ok   POST /api/v1/issues/EXAMPLE-1/comments [read entry's token]: 403 READ_ONLY_TOKEN (want 403 READ_ONLY_TOKEN)
ok   GET /ws/live [read entry's token]: 403 READ_ONLY_TOKEN (want 403 READ_ONLY_TOKEN)
ok   GET /api/v1/issues/EXAMPLE-1 [example entry's read token]: 200 - (want 200)
ok   POST /api/v1/issues/EXAMPLE-1/comments [example entry's read token]: 403 READ_ONLY_TOKEN (want 403 READ_ONLY_TOKEN)
ok   GET /ws/live [example entry's read token]: 403 READ_ONLY_TOKEN (want 403 READ_ONLY_TOKEN)
ok   GET /api/v1/issues/EXAMPLE-1/comments [alice]: 0 comment(s) with this run's body (want 0)
ok   POST /api/v1/issues/EXAMPLE-1/comments [example entry's token]: 201 - (want 2xx)
ok   POST /v1/oauth/introspect [machine login's read token]: the answer machine-login (want machine-login)
ok   GET /api/v1/issues/EXAMPLE-1 [machine login's read token]: 200 - (want 200)
ok   GET /ws/live [machine login's read token]: 403 READ_ONLY_TOKEN (want 403 READ_ONLY_TOKEN)
ok   POST /v1/oauth/introspect [machine login's read token with a cut]: the answer machine-login-with-a-cut (want machine-login-with-a-cut)
ok   GET /api/v1/whoami [machine login's read token with a cut]: 200 cut 2026-11-18T09:30:00.123456Z (want 200 cut 2026-11-18T09:30:00.123456Z)
ok   GET /api/v1/issues/EXAMPLE-1 [machine login's read token with a cut]: 404 NOT_FOUND (want 404)
ok   GET /api/v1/issues/EXAMPLE-1/references [machine login's read token with a cut]: 403 AS_OF_TOKEN_NOT_SERVED (want 403 AS_OF_TOKEN_NOT_SERVED)
ok   GET /ws/live [machine login's read token with a cut]: 403 AS_OF_TOKEN_NOT_SERVED (want 403 AS_OF_TOKEN_NOT_SERVED)
```

The script creates the project `EXAMPLE` and an issue in that Dispatch. It trades the read entry's
token, then the account entry's token with `scope=read`, and sends each a read, a comment and a
`GET /ws/live`. It reads the issue's comments as alice, and then sends the same comment with the
account entry's ordinary token, which may write `EXAMPLE`. It logs a machine in, approved through
this stack, and trades that machine login's token with `scope=read`, then with `scope=read` and
the cut the golden answers name. It checks each answer of the broker's introspection against
`packages/envoy/internal/ciphertoken/testdata/narrowed-answers.json`, sends the first token a read
and a `GET /ws/live`, and sends the cut token its `GET /api/v1/whoami`, the issue read, a read of
the issue's references and a `GET /ws/live`. The issue read answers `404`, because the script
made the issue after the cut. The references hold no past answer. It prints one line for each
request, with its status and its code, and exits 1
when any answer is not the one it wants. Project `EXAMPLE` then exists, so a second run needs
`bun run dispatch:local` started again, which empties the instance.

## Exchange a job's token

The exchange lists two job entries too, each a job that writes for no person.
`BROKER_EXCHANGE_JOB_ACCOUNTS=system:serviceaccount:example-ns:example-job=EXAMPLE=example-job-session`
is a job pod: `$DEV_BROKER_DIR/job-token` holds that account's pod token for the exchange's
audience, and the token request above, with that token and no `session`, mints a token that names
the account as its service, no person, the session `example-job-session` and the project `EXAMPLE`
alone.
`BROKER_EXCHANGE_JOB_WORKFLOWS=example-org/example-repo=.github/workflows/example-job.yaml=refs/heads/main=public=example-workflow-session`
is a GitHub Actions workflow, whose run's token mints a token of the project scope `public` that
names `example-org/example-repo/.github/workflows/example-job.yaml@refs/heads/main` as its service
and the session `example-workflow-session`. Each entry fixes its session, so the script registers
neither.

`dev-oidc-issuer` stands in for GitHub as well. The script starts it with
`--actions-token example-org/example-repo=.github/workflows/example-job.yaml=refs/heads/main=$DEV_BROKER_DIR/actions-request-token`:
it writes a random request token to that file and answers the run's token request at the URL the
banner's `actions request URL:` line prints, `<issuer URL>/_actions/token/1?api-version=2.0`, to
loopback callers alone. A `GET` of that URL with `&audience=<audience>` and
`Authorization: bearer <request token>` is answered `{"value": "<token>"}`, a token in the claims
GitHub writes of that run (`repository`, `workflow_ref`, `job_workflow_ref`, `ref`), with a new
`jti` each time, since the broker takes each GitHub token once; with no `audience` the token is
for `https://github.com/example-org`, as GitHub's is. Any other bearer is `401`, in GitHub's shape.
The broker takes that issuer as `BROKER_EXCHANGE_GITHUB_ISSUER`, with
`BROKER_EXCHANGE_GITHUB_AUDIENCE=legion-broker-github`, so a client run with
`AGENT_SECRETS_MACHINE_IDENTITY=github-actions`, `ACTIONS_ID_TOKEN_REQUEST_URL` the actions request
URL, `ACTIONS_ID_TOKEN_REQUEST_TOKEN` the file's content and
`AGENT_SECRETS_MACHINE_AUDIENCE=legion-broker-github` trades as that workflow's run would on
GitHub.

`packages/dispatch/e2e/job-token-live.ts` drives both, with `dispatch api`, against a local
Dispatch that reads this broker, started as the read-token section starts it. The script creates
project `EXAMPLE` too, so start `bun run dispatch:local` again first if `read-token-live.ts` ran
against it. Then, from `packages/dispatch`:

```console
$ <the variables that line prints> AGENT_SECRETS_URL=$AGENT_SECRETS_URL DEV_BROKER_DIR=$DEV_BROKER_DIR bun e2e/job-token-live.ts
seeded EXAMPLE
ok   [job pod] GET /api/v1/whoami: exit 0 -, owner null, service system:serviceaccount:example-ns:example-job, session example-job-session, project EXAMPLE (want exit 0 -, owner null, service system:serviceaccount:example-ns:example-job, session example-job-session, project EXAMPLE)
ok   [job pod] POST /api/v1/issues (EXAMPLE, body on standard input): exit 0 -, key EXAMPLE-1 (want exit 0 -, a key)
ok   [job pod] GET /api/v1/issues/EXAMPLE-1/events: exit 0 -, issue.created by session:example-job-session, service system:serviceaccount:example-ns:example-job, owner none (want exit 0 -, issue.created by session:example-job-session, service system:serviceaccount:example-ns:example-job, owner none)
ok   [job pod] POST /api/v1/issues (OPS, body on standard input): exit 0 - (want the person entry's: exit 0 -)
ok   [job workflow] POST /api/v1/issues/EXAMPLE-1/comments (body from a file): exit 0 - (want exit 0 -)
ok   [job workflow] GET /api/v1/whoami: exit 0 -, owner null, service example-org/example-repo/.github/workflows/example-job.yaml@refs/heads/main, session example-workflow-session, project null (want exit 0 -, owner null, service example-org/example-repo/.github/workflows/example-job.yaml@refs/heads/main)
ok   [person entry] GET /api/v1/whoami: exit 0 -, owner ada@example.com, service null, session example-worker-session, project EXAMPLE (want exit 0 -, owner ada@example.com)
```

The script creates project `EXAMPLE` as alice, then runs this checkout's `dispatch api`
(`packages/envoy-client/bin/dispatch.ts`) once for each line, and once more for the example
entry's issue in `OPS`, in an environment that keeps only `PATH`, `HOME` and `TMPDIR` and sets
`DISPATCH_URL`, `AGENT_SECRETS_URL`, `PERSON_SIGNIN_TRADE=off` and the identity of the line. The job
pod (`AGENT_SECRETS_MACHINE_IDENTITY=kubernetes` with `job-token`) creates an issue in `EXAMPLE`
from standard input, and Dispatch records it under the entry's session with the account as its
service and no owner. The same issue in `OPS` gets the answer that the example entry's token, a
person's named token for `EXAMPLE`, gets there, and the line wants exactly that answer. `OPS` is
public, so both tokens create it as a token that names no project does: `exit 0 -`.
The workflow's run (`github-actions`, with the actions request URL and token and no
`DISPATCH_HOST` or session id) comments on that issue from a file. The example entry's token, the
control, names its person as the owner. It exits 1 when any answer is not the one it wants.
Project `EXAMPLE` then exists, so a second run needs `bun run dispatch:local` started again.

## Read the log and the metrics

The broker writes its log to the first shell and to `$DEV_BROKER_DIR/broker.log`, one JSON object
per line, so `jq` finds a line by any of its fields. Each refusal writes one line,
`broker: answer refused`, but a `429` and the two answers of a device login's poll, which the
broker counts and does not log. The line names the answer id, which the answer carries in its
`X-Broker-Answer-Id` header and, in a JSON body, as `answer_id`. A reread of a name no secret can
carry is one such refusal, to every caller, since its route needs no credential:

```console
$ curl -si -X POST "$AGENT_SECRETS_URL/v1/secrets/bad%20name/reread"
HTTP/1.1 400 Bad Request
Content-Type: application/json
X-Broker-Answer-Id: 1ec6d8793f9e78c8dab14204e2da8e69
Date: Fri, 20 Nov 2026 12:19:01 GMT
Content-Length: 275

{"code":"SECRET_NAME_INVALID","error":"not an agent secret name: it is neither an uppercase name (uppercase letters, digits and single underscores, starting with a letter) nor a dotted name (two or more labels joined by dots)","answer_id":"1ec6d8793f9e78c8dab14204e2da8e69"}
$ jq -c 'select(.answer_id == "1ec6d8793f9e78c8dab14204e2da8e69")' "$DEV_BROKER_DIR/broker.log"
{"time":"2026-11-20T12:19:01.16210693Z","severity":"WARNING","message":"broker: answer refused","answer_id":"1ec6d8793f9e78c8dab14204e2da8e69","status":400,"code":"SECRET_NAME_INVALID","method":"POST","route":"POST /v1/secrets/{name}/reread","caller_class":"public","caller":"","secrets":["bad name"],"secrets_count":1}
```

`agent-secrets` ends the broker's refusal with the same id, as `(answer <id>)`, for whoever was
refused to quote ([Refusals and the answer id](/legion/broker/operate/#refusals-and-the-answer-id)).

`$DEV_BROKER_METRICS_URL` is the broker's metrics port ([Metrics](/legion/broker/operate/#metrics)).
This scrape was taken on a stack that had answered only these calls since it started: the
listener token's refusal and the `bad name` reread above, the two rereads of `DEMO_BROKEN_APP`,
the enrolment of the pod session the banner's command makes (its key directory in `$KEYS`), and
one release of `DEMO_GITHUB_APP` to that session, with the GitHub stand set to `fail-once` first.
The release prints the installation id of each account it holds a token for, and no token;
`agent-secrets` names first what the token leaves out:

```console
$ curl -s -X POST -d '{"mode": "fail-once"}' "$DEV_BROKER_GITHUB_ANSWER_URL"
{"mode":"fail-once","repository":""}
$ AGENT_SECRETS_KEY_DIR=$KEYS agent-secrets DEMO_GITHUB_APP -- sh -c 'printf %s "$DEMO_GITHUB_APP" | jq -c ".installations | map_values(.installation_id)"'
agent-secrets: the profile DEMO_GITHUB_APP left out issues, statuses:write, workflows for acme-org, since the installation there does not hold them
agent-secrets: DEMO_GITHUB_APP from the broker AGENT_SECRETS_URL names (memory)
{"acme-org":7}
$ curl -s "$DEV_BROKER_METRICS_URL" | grep -v '^#'
broker_policy_store_reads_total{read="describe"} 2
broker_policy_store_reads_total{read="list"} 2
broker_policy_store_reads_total{read="value"} 4
broker_mint_attempts_total{type="github-app",outcome="ok",attempt="1"} 1
broker_mint_attempts_total{type="github-app",outcome="ok",attempt="2"} 1
broker_mint_attempts_total{type="github-app",outcome="upstream",attempt="1"} 1
broker_answers_total{outcome="refused",code="ACCOUNT_LACKS_POWER",caller_class="unauthenticated"} 1
broker_answers_total{outcome="refused",code="SECRET_NAME_INVALID",caller_class="public"} 1
broker_answers_total{outcome="served",code="HTTP_200",caller_class="public"} 2
broker_answers_total{outcome="served",code="HTTP_200",caller_class="service"} 2
broker_answers_total{outcome="served",code="HTTP_200",caller_class="session"} 4
broker_answers_total{outcome="served",code="HTTP_201",caller_class="launcher"} 1
broker_unservable_secrets{secret="example/agent-secrets/demo-broken-app",reason="value-malformed",owner="legion-daemon"} 1
```

The release made two calls to the stand. Its listing of the App's installations took one attempt,
and its token request two: the first answered `503`, `outcome="upstream"`, and the broker's second
attempt minted. `broker_unservable_secrets` holds the one secret the broker refuses now. It drops
that secret at the first scrape after a reread or a load reads a new version of its value, unless
the decoder refuses that value too. After an edit of the memory secrets file, that is the next
reread of the name (`reread <NAME>`, or a `curl -s -X POST "$AGENT_SECRETS_URL/v1/secrets/<NAME>/reread"`
with no proof, which the broker rereads after its answer) or the five-minute reload.

The same release, the first of `DEMO_GITHUB_APP` since the broker started, wrote one line for each
permission the cut of its permissions to what the stand's installation holds left out: `issues`,
which the installation holds none of, `statuses` at `write`, which it holds at `read` alone and the
release asked for at that level, and `workflows`:

```json
{"time":"2026-11-20T12:19:02.141142511Z","severity":"WARNING","message":"broker: a profile's permission was left out, since the installation does not hold it","name":"DEMO_GITHUB_APP","account":"acme-org","permission":"issues"}
{"time":"2026-11-20T12:19:02.141235956Z","severity":"WARNING","message":"broker: a profile's permission was left out, since the installation does not hold it","name":"DEMO_GITHUB_APP","account":"acme-org","permission":"statuses:write"}
{"time":"2026-11-20T12:19:02.141247275Z","severity":"WARNING","message":"broker: a profile's permission was left out, since the installation does not hold it","name":"DEMO_GITHUB_APP","account":"acme-org","permission":"workflows"}
```

A second release of `DEMO_GITHUB_APP` leaves out the same three and writes none of these lines
again, since the installation has not changed; its answer names them in `github_left_out` all the
same, and `agent-secrets` prints its line about them again. The broker writes them again only after
a restart, or after a release that no longer leaves one out has written `broker: a profile's
permission is no longer left out` for it.

## Reach a secret behind the airlock

`packages/envoy/scripts/dev-airlock.sh` starts the whole airlock, in a stack of its own. It runs
`dev-broker.sh` first, for Postgres, `dev-oidc-issuer` and the binaries, and then adds what the
airlock needs: `cmd/dev-proxy-stands`, which serves the stand-in services and records every
request each one is sent; a profiles file (`BROKER_PROFILES_FILE`) in the kinds form, whose
`kinds` list declares a test kind for each stand-in and the `anthropic` kind as the deployment
writes it, and a memory secrets file whose secrets each name their kind in a `proxy` tag; two
broker processes on one database, each with an API port and a proxy port of its own, behind one TCP
front over both API ports and one over both proxy ports; one enrolled pod session, whose key
directory the exports name and whose lease an `agent-secrets renew` keeps alive for as long as the
stack runs, as a Legion worker pod's is; and the model judge on both brokers
([let the judge decide a request](#let-the-judge-decide-a-request)). Each broker takes its
proxy's intermediate from the `ca` stand of `cmd/dev-proxy-stands`, which answers the certificate
request a pod sends Certificate Authority Service under a test root of its own, so every call
through the proxy verifies a chain of test root, test intermediate and leaf
([the proxy's chain](/legion/broker/concepts/#the-proxys-chain)). `AIRLOCK_CA_CERT_FILE` holds
that test root and the stands' own authority, which is what a client of the stack trusts;
`PROXY_ROOT_FILE` is the test root alone. The brokers and the `ca` stand read one clock file,
`PROXY_CLOCK_OFFSET_FILE`, a Go duration they add to the system's clock: `0s` at the start, and a
check that writes another moves their certificates' days on without a restart. Run it in place of
`dev-broker.sh`, from `packages/envoy`, and set the same `DEV_BROKER_POSTGRES_URL` where you have
no Docker. Each bound host listens on port 443 of a loopback address of its own (127.0.0.2 and up),
so the machine must let this user bind 443, and one such stack runs at a time.

`scripts/proxy-chain-check.sh` starts a stack of its own (`dev-airlock.sh --one-broker`), so stop
this one first, and runs the chain's checks on it: the renewal at 5 days, the leaf while the pool
fails, readiness and a new host (`k27`), a mounted intermediate (`k21`), and a client of the
release before the chain against a release of two roots (`compat`).

The `anthropic` kind's host is Anthropic's own name, `api.anthropic.com`, and
`BROKER_AIRLOCK_TEST_RESOLVE` sends it to the stack's stand-in of the Admin API on 127.0.0.6, so no
call of the stack reaches Anthropic. The stack stores two `anthropic-federation` secrets,
`AIRLOCK_ANTHROPIC_NARROWED`, tagged `proxy-narrowed=true` with one profile of the kind's three
`allow` rows, and `AIRLOCK_ANTHROPIC_KIND`, with no profile, each bound to a Google account of its
own in `BROKER_SERVICE_ACCOUNT_SECRETS` and approved by the stack's person. The broker mints their
tokens at two stand-ins, which two settings of the local stack alone name, and which a production
start refuses, as it refuses every `BROKER_AIRLOCK_TEST_*` setting:

- `BROKER_AIRLOCK_TEST_IAM_CREDENTIALS_URL`: the origin where the broker reads a bound account's
  Google identity token (IAM Service Account Credentials' `generateIdToken`), in place of
  `https://iamcredentials.googleapis.com`. The stand-in takes only the access token the stack's
  metadata stand answers as its bearer, and lists each token it minted, with its account and
  audience, at `AIRLOCK_IAM_TOKENS_URL`.
- `BROKER_AIRLOCK_TEST_ANTHROPIC_TOKEN_URL`: Anthropic's token exchange, in place of
  `https://api.anthropic.com/v1/oauth/token`. The stand-in takes only an assertion the IAM
  stand-in minted, answers an `sk-ant-oat01-` token with an `expires_in` of 3600, and lists each
  token at `AIRLOCK_ANTHROPIC_TOKENS_URL`. A POST of `{"expires_in": <seconds>}` to
  `AIRLOCK_ANTHROPIC_ANSWER_URL` changes the lifetime every later exchange answers: 3601 makes the
  broker refuse the token, as it refuses a federation rule's token that outlives its grant's hour.

`packages/envoy/scripts/airlock-check.sh k47` runs the `anthropic` kind's check on this stack.

This run used the same Postgres server as the first section. The lines `dev-broker.sh` prints are
the ones that section shows, and are cut here:

```console
$ DEV_BROKER_POSTGRES_URL='postgres://<user>@<host>:<port>/<database>' bash scripts/dev-airlock.sh
dev-airlock: workdir /tmp/agent-secrets-airlock.c0eVnK
dev-airlock: starting dev-broker.sh (Postgres, dev-oidc-issuer, its broker)...
...
dev-broker: ready.
...
dev-airlock: created isolated database dev_airlock_c0evnk
dev-airlock: starting dev-airlock-stands...
dev-airlock-stands: stands listening records=http://127.0.0.1:44887
dev-airlock: starting the API and proxy fronts...
dev-airlock-stands: front listening addr=127.0.0.1:43155
dev-airlock-stands: front listening addr=127.0.0.1:33921
dev-airlock: starting broker 1 of 2...
dev-airlock: starting broker 2 of 2...
...
dev-airlock: enrolling a pod session...
dev-airlock: enrolled pod session a93e631d-63db-4a60-8ca8-6000115bcb4c (pod f0859243-e89a-4735-815d-cd002e050ba1, service legion-daemon)
dev-airlock: renewing pod session a93e631d-63db-4a60-8ca8-6000115bcb4c's lease (agent-secrets renew, pid 2870110, log /tmp/agent-secrets-airlock.c0eVnK/renew.log)

dev-airlock: ready.

  export AGENT_SECRETS_URL=http://127.0.0.1:43155
  export AGENT_SECRETS_KEY_DIR=/tmp/agent-secrets-airlock.c0eVnK/session-key
  export AIRLOCK_PROXY_URL=http://127.0.0.1:33921
  export AIRLOCK_PROFILES_FILE=/tmp/agent-secrets-airlock.c0eVnK/profiles.json
  export AIRLOCK_MEMORY_SECRETS_FILE=/tmp/agent-secrets-airlock.c0eVnK/memory-secrets.json
  export AIRLOCK_S_URL=https://s.airlock.test
  export AIRLOCK_S_RECORDS=http://127.0.0.1:44887/records/s
...
  broker 1:            api 127.0.0.1:42527, proxy 127.0.0.1:44571, pid 2858689, log /tmp/agent-secrets-airlock.c0eVnK/broker1.log
  broker 2:            api 127.0.0.1:40315, proxy 127.0.0.1:38701, pid 2858704, log /tmp/agent-secrets-airlock.c0eVnK/broker2.log
  secrets:             AIRLOCK_DEMO_TOKEN and AIRLOCK_SCOPED_TOKEN (stored, kinds stest and scoped, bound to
                       s.airlock.test; AIRLOCK_SCOPED_TOKEN in authorization and x-key, GET /read alone),
                       AIRLOCK_GITHUB_APP (github-app, kind ghapp, installation 7 on
                       acme-org; AIRLOCK_PLAIN_GITHUB is a profile of AIRLOCK_PLAIN_GITHUB_APP, the
                       same App with no proxy tag, released as its value), AIRLOCK_GOOGLE_LOGIN
                       (google-login, kind glogin), AIRLOCK_AZURE_LOGIN (kind azure, human tier),
                       AIRLOCK_AWS_KEY (kind aws), and AIRLOCK_ANTHROPIC_NARROWED and AIRLOCK_ANTHROPIC_KIND
                       (anthropic-federation, kind anthropic, human tier, an administrator's;
                       AIRLOCK_ANTHROPIC_NARROWED proxy-narrowed with a profile of the kind's three
                       rows, AIRLOCK_ANTHROPIC_KIND with none), each behind the proxy by its proxy tag;
                       the kinds are in /tmp/agent-secrets-airlock.c0eVnK/profiles.json
...
```

Paste these exports into a second shell, as above, and check that `type agent-secrets` names the
stack's `bin/`. `AIRLOCK_DEMO_TOKEN`'s `proxy` tag in the memory secrets file names the kind
`stest`, which binds the stand-in service S, `s.airlock.test`, and names no headers, so its value
travels in `authorization`, the one header a kind with none takes. The command gets a placeholder of 58 characters in place of the
value, and its `HTTPS_PROXY` names the proxy front with that grant's proxy password, so the
command's call to S goes through the broker:

```console
$ agent-secrets AIRLOCK_DEMO_TOKEN --reason 'read the example service behind the airlock' -- sh -c 'printf "AIRLOCK_DEMO_TOKEN: %s characters, starting %s\n" "${#AIRLOCK_DEMO_TOKEN}" "${AIRLOCK_DEMO_TOKEN%%-*}"; printf "Authorization: Bearer %s" "$AIRLOCK_DEMO_TOKEN" | curl -sS https://s.airlock.test/read -H @-'
agent-secrets: AIRLOCK_DEMO_TOKEN from the broker AGENT_SECRETS_URL names (memory)
AIRLOCK_DEMO_TOKEN: 58 characters, starting agent
the s stand-in answered
```

What S was sent is at its recording route, `$AIRLOCK_S_RECORDS`. The header it read is not the
placeholder the command held: it is the value the memory secrets file holds for that secret, which
the proxy swapped in. The two SHA-256 digests below are of the whole `Authorization` header S
recorded and of `Bearer ` and that stored value, and they are the same. Neither command prints
either string:

```console
$ curl -sS "$AIRLOCK_S_RECORDS" | jq -r '.[-1] | .method + " " + .path + " host=" + .host'
GET /read host=s.airlock.test
$ curl -sS "$AIRLOCK_S_RECORDS" | jq -j '.[-1].header.Authorization[0]' | sha256sum
a2ecdfa9af6567f28055293e907aaec873a545fa2b0ee30c14e8e2a7b27aa149  -
$ jq -j '.secrets[] | select(.name | endswith("airlock-demo-token")) | "Bearer " + .value' "$AIRLOCK_MEMORY_SECRETS_FILE" | sha256sum
a2ecdfa9af6567f28055293e907aaec873a545fa2b0ee30c14e8e2a7b27aa149  -
```

`AIRLOCK_SCOPED_TOKEN`'s kind, `scoped`, binds the same host for `GET /read` alone, so the proxy
refuses a `POST /write` with it, names the rule that refused, and ends the refusal with its answer
id:

```console
$ agent-secrets AIRLOCK_SCOPED_TOKEN --reason 'a path its rule does not allow' -- sh -c 'printf "Authorization: Bearer %s" "$AIRLOCK_SCOPED_TOKEN" | curl -sS -o /dev/stdout -w " (%{http_code})\n" -X POST https://s.airlock.test/write -H @-'
agent-secrets: AIRLOCK_SCOPED_TOKEN from the broker AGENT_SECRETS_URL names (memory)
airlock: not allowed by rule (answer c7f4a80240ca972a4baa9eb47b6648f2)
 (403)
```

Each of those two calls wrote one line in the log of whichever broker the proxy front sent it to
(`$AIRLOCK_DIR/broker1.log` and `broker2.log`). The call the proxy carried wrote
`airlock proxy: a call to a bound host`, with its answer id, the enrollment, the grant, the
secret, the issue its reason named, the host, the method, the path, the answer's status,
`allowed` `true` and `way`, how its credential went in (`swap` for a stored value). The refused
call wrote the refusal's line, `broker: answer refused`, in place of
a call line, with the answer id its text ended with, the code `REQUEST_NOT_ALLOWED`, the caller as
`<grant>@<enrollment>`, the secret, the host, the path and the reason
([Refusals and the answer id](/legion/broker/operate/#refusals-and-the-answer-id)). This run's two
lines:

```json
{"time":"2026-11-20T12:35:17.476637769Z","severity":"INFO","message":"airlock proxy: a call to a bound host","answer_id":"05e5f069e32ac1fa68600ddcee570e28","enrollment":"a93e631d-63db-4a60-8ca8-6000115bcb4c","grant":"c9b297e4-84e9-464f-a82f-804ac2c123b1","secret":"AIRLOCK_DEMO_TOKEN","issue":"","host":"s.airlock.test","method":"GET","path":"/read","status":200,"allowed":true,"way":"swap"}
{"time":"2026-11-20T12:35:17.814965234Z","severity":"WARNING","message":"broker: answer refused","answer_id":"c7f4a80240ca972a4baa9eb47b6648f2","status":403,"code":"REQUEST_NOT_ALLOWED","method":"POST","route":"","caller_class":"airlock","caller":"93e1295a-292f-47b3-82bb-f86f2b453ef6@a93e631d-63db-4a60-8ca8-6000115bcb4c","secrets":["AIRLOCK_SCOPED_TOKEN"],"secrets_count":1,"host":"s.airlock.test","reason":"not allowed by rule","path":"/write","issue":""}
```

No line of either holds a value or a placeholder. Ctrl-C in the first shell stops every process
this script started, drops its database and prints the workdir it kept.

## Let the judge decide a request

The stack of the first section runs no model judge. The airlock stack runs one, on both broker
processes. Three more stand-ins of `cmd/dev-proxy-stands` serve it: a model endpoint, a
Dispatch holding one open issue, one done one and one answered ask, and a Compute Engine metadata
server, where the broker mints the identity token it presents to the model. Its memory store says
who decides each human-tier secret, in each secret's own tags:

| Secret | Its tags | Who decides a request for it |
| --- | --- | --- |
| `AIRLOCK_JUDGED_TOKEN` | `judge: 900` with `guidance`, owned by `ada@example.com` | The judge, against that guidance, for up to 900 seconds. |
| `AIRLOCK_SECOND_JUDGED_TOKEN` | `judge: 600` with `guidance` of its own, owned by `ada@example.com` | The judge, against that guidance, for up to 600 seconds; a request for it beside `AIRLOCK_JUDGED_TOKEN` is decided by the judge for both, each against its own guidance, for the shorter of the two. |
| `AIRLOCK_SHARED_TOKEN` | `judge: 900`, `owner=shared` | The judge, in the place of anyone who signs in. |
| `AIRLOCK_ADMIN_TOKEN` | `judge: 900`, `admin: "true"` | `ada@example.com` on the broker page: the judge never decides an administrator's key. |
| `AIRLOCK_UNJUDGED_TOKEN` | no `judge`, owned by `ada@example.com` | `ada@example.com` on the broker page. |

Each of them is behind the kind `judged`, which binds a host, by its `proxy` tag, so no value the
judge grants leaves the airlock. To give the judge another key, or change what it may grant, tag the key:
`agent-secrets secret retag <NAME> --judge 900 --guidance 'grant k14-grant'`, then ask with
`--ttl 15m`.

`agent-secrets secret show "$AIRLOCK_JUDGED_SECRET"` prints the same: its `decides:` line names the
judge, and its `guidance:` line the text the judge decides on, `$AIRLOCK_JUDGE_GUIDANCE`. Ask for it
with a reason that meets that guidance:

```sh
agent-secrets request "$AIRLOCK_JUDGED_SECRET" --ttl 10m \
  --reason "the stack check run k10 reaches s.airlock.test for $AIRLOCK_DISPATCH_OPEN_ISSUE" --wait 60s
```

While the judge decides, the request carries `judge_deciding` and no page, and it is on nobody's
list. `agent-secrets status <request id>` then names the judge as the decider,
`decided_by: judge:$AIRLOCK_JUDGE_MODEL`, and the broker that decided it logs one line,
`broker judge: wrote a verdict`, with the verdict — what became of the request: `granted`,
`refused` or `handed to the person` — each key's call (`calls=<key>:granted|denied|failed`), the
model's reason and, where a check stopped the run, the check that failed. The same verdict is one
`request.judged` row in the `audit` table
([Concepts](/legion/broker/concepts/#the-model-judge)). What the model was sent is at its
recording route, `$AIRLOCK_MODEL_RECORDS`, and what Dispatch was asked at
`$AIRLOCK_DISPATCH_RECORDS`: the issue the reason names and the ask it cites, read and never
written.

The model stand grants until something tells it otherwise. A `POST` to
`$AIRLOCK_MODEL_ANSWER_URL` sets what it answers from then on:
`{"verdict": "deny", "reason": "…"}` for the other verdict, which refuses the request for good,
`{"text": "…"}` for a reply that is no such object, and `{"delay": "30s"}` for an answer that
never arrives inside the judge's 20 seconds, alone or beside either of the others. A reply that is
no verdict, and one that never arrives, hand the request to `ada@example.com` once, as an ordinary
card.

Starting the stack with `--judge-skip-checks` sets `BROKER_JUDGE_TEST_SKIP_CHECKS`: the judge
still makes every check and records each, and none of them holds a request back, so the model is
asked about a request a check would have stopped. It is the negative control of those checks, and
a broker refuses it on a production start. `packages/envoy/scripts/judge-check.sh --help` lists
the checks that script drives end to end, each on a stack of its own, printing what it observed
beside what the check expected.

## Stop

1. In the first shell, press Ctrl-C: the script stops the broker, its proxy's front, `dev-oidc-issuer` and the stand-ins, drops its
   database, and prints the workdir it kept. A token the issuer minted verifies nowhere else, and no
   longer verifies once it stops.
2. In the second shell, leave the registered session (`exit`), then stop the helper: `kill %1`.
3. Remove the workdir, which holds the binaries, the memory secrets, the token files and the logs:
   `rm -rf "$DEV_BROKER_DIR"`.

## What is real and what is not

The broker, its database, its policy, its approval page and every client are the real ones. Four
things stand in for production: `agent-secrets-devrelay` plays Dispatch's machine-login relay
alone (it presents the caller token and names the decider itself; it cannot decide a secret
request, and neither can Dispatch); `dev-oidc-issuer` plays both the cluster's ServiceAccount
token issuer and the Workspace a person signs in to the broker at (the Go tests' own local issuer,
`internal/oidc/oidctest`, served on a loopback port: it publishes a key it holds in memory, mints
the stack's six token files, one pod uid per service account, so the exchange pod's two — one for
each audience — are one pod, and signs every authorization in as `ada@example.com` with no page to
fill in); the pod-session registration the script makes before it is ready stands in for the
deployment's own daemon, which makes that call as it starts a pod; and the memory store
(`BROKER_SECRETS_STORE=memory`, the development store, read from `BROKER_MEMORY_SECRETS_FILE`: each
secret's name, tags and value, as JSON) stands in for the secret store, with no key of its own. The
broker reads that file again on every call it makes to it, so editing it is how you write a secret
here.

The airlock's proxy, its profiles, its decision and its swap are the real ones too, and so is each
broker process the airlock stack runs. Five more things stand in there. `cmd/dev-proxy-stands`
plays every host a kind binds: S and T, which answer one line and record what they were sent,
the GitHub and Google endpoints a `github-app` and a `google-login` secret mint at, the Microsoft
token endpoint the `azure` kind exchanges at, which also plays the resource host that token is
spent at, an AWS service that verifies Signature Version 4, and Anthropic's Admin API at
`api.anthropic.com`. Each of S, T, the Microsoft and AWS stands is a `.test` name no resolver
answers, and the Admin API stand stands in for Anthropic's own name; `BROKER_AIRLOCK_TEST_RESOLVE`
and `BROKER_AIRLOCK_TEST_DIAL_ALLOW` point each at one loopback address of its own, so the proxy
reaches those and refuses every other private address, as it does in production. The judge's own
run — its six checks, its model call for each key and
what it writes — is real as well, and three more of that command's stands serve it, on loopback
addresses the broker reaches directly rather than through the proxy: a model endpoint that
answers whatever was last set for it, a Dispatch holding one open issue, one done one and one
answered ask on the open one, and a
metadata server that mints the broker's identity token and answers its access token. Two more,
also reached directly, are where an `anthropic-federation` secret is minted: IAM's
generateIdToken and Anthropic's token exchange. The profiles file the script writes stands in for
the deployment's own, which lives in the deployment's repository. The `ca` stand stands in for the
pool of Certificate Authority Service a deployment names in `BROKER_PROXY_CA_POOL`: it answers the
same request, under a policy of 7 days starting 5 minutes before its issue, path length 0,
`serverAuth` alone, and the names `dev-airlock.sh` gives it from the profiles file before the
brokers start, and with no credential sent to it. The two brokers behind one TCP front stand in for
two pods behind a Service, so a call reaches either process. And the pod session the script enrols
stands in for the Legion daemon's enrollment of a worker pod, which is why `agent-secrets self`
answers `kind: pod` there.
The two brokers start as processes outside any cluster even when the script runs in a pod: it
empties `KUBERNETES_SERVICE_HOST` for them, so neither needs `BROKER_AIRLOCK_CLUSTER_RANGES`,
which a deployed broker in a cluster whose profiles file declares a kind or holds a dpop block
refuses to start without.
