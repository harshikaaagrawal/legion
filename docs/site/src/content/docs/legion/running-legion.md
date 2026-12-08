---
title: Running Legion
description: What an operator needs to run the Legion daemon with its agents in Kubernetes, and how to configure, start, upgrade and watch it.
sidebar:
  order: 4
---

This page is for the operator: the person who runs the Legion daemon for a Dispatch project and
keeps it healthy. The daemon runs on a host (or in a pod) that the agents' pods can reach; each
issue it starts runs as one [Agent Sandbox](https://github.com/kubernetes-sigs/agent-sandbox) pod
in your cluster, from one published worker image, and every agent of that issue runs in it.

## What you need

| Piece | What Legion needs from it |
| --- | --- |
| A Kubernetes cluster | Agent Sandbox installed, a gVisor runtime class, a namespace and a storage class ([below](#the-cluster)). |
| A host for the daemon | Reachable from the pods on two ports: the API (`port`, 13370 by default) and the worker stream (`worker_stream_port`, the API port plus one). |
| Postgres | Two databases: one for the daemon's record (`postgres_dsn`, or `LEGION_POSTGRES_DSN` in its environment), and one for the agents' conversations, which every pod reaches directly (`runtime.kubernetes.session_store`, required, with its key: `postgres` with `session_dsn_secret`, or `cloudsql-iam` with `session_database`; an issue pod's disk is deleted with the pod, so a conversation kept on it would die with it). The second may be another database of the same server; its login needs `USAGE, CREATE ON SCHEMA public`, since Oh My Pi creates its own two tables there. |
| [Dispatch](/legion/dispatch/) | Its URL and a bearer token for Legion's agents, and, for the issues that name no repository, the project's default repository, set in Dispatch ([below](#the-projects-repositories)). |
| The Envoy listener and NATS | The listener's URL and API token, and the NATS URLs. The daemon reads Dispatch's issue events and each repository's GitHub events from Envoy's notification stream on NATS, and reaches agents through the listener. [Envoy](/legion/dispatch/envoy/) covers how a repository's webhooks reach the listener and the NATS subjects the daemon's user needs. |
| Three GitHub Apps | An **implement** App (the implementer's and merger's identity), a **review** App (every other role's) and an **Envoy** App (the webhook that feeds Envoy, and Dispatch's GitHub reads), each installed on the owner of every repository Legion works, with its private key ([below](#the-github-apps)). |
| The worker image | `ghcr.io/cybermonklabs/legion-worker`, pinned by digest. |
| A model route | An Oh My Pi provider file and settings overlay, and the credential they read ([below](#the-model-route)). |

## The project's repositories

`legion.yaml` names no repository of the project. Each issue targets the repository Dispatch
resolves for it: its own (the issue header's Repository picker, or `dispatch issue-update --repo
owner/name`), else its nearest ancestor's in its own project, else the project's default
repository, which is set in Dispatch. An issue may name any `owner/name`. The daemon records an
issue on that repository as Dispatch resolved it when the daemon read the issue (its event, or a
listing of the project), and its default branch as GitHub names it, when it first records the
issue.
A change of the issue's own repository sends an event, and once the daemon has applied that event, no listing read before it records the issue: when the daemon applies the edit's event before it records the issue, the edit is applied, and the issue is recorded where Dispatch resolves it at that event or later.
The daemon prepares an event, GitHub's answers for its repository included, before it applies it, so a listing read before the edit can still record the issue while the edit's event is being prepared.
Then the issue is recorded on the repository that listing showed, and the edit's own event, prepared while the issue had no record, carries no read of GitHub for the repository the edit names: when it applies, it moves the record nowhere and says nothing on the issue, and the daemon reads that issue again from Dispatch's listing and GitHub, as it does when GitHub does not answer a pass (below), with no other event of the issue and no restart, and applies the edit from what GitHub answers then.
The record follows Dispatch: a later change of the issue's repository is applied in the next pass that reads it,
which is a live Dispatch event of the issue, a hand-over, or the pass over every recorded issue
that runs once the daemon's boot is over. Each such pass reads both role Apps' installations on
the repository the change names and its name and default branch from GitHub at that moment, and
applies the change only from what GitHub answers then. Under `runtime: kubernetes` the daemon then
replaces the issue's pod, so its workspace, its GitHub token and its clone are of the new owner;
under `runtime: tmux` there is no pod to replace, and each pane works the repository the issue
left until its next launch, which provisions it a workspace of the new repository on the daemon's
host. When GitHub does not answer such a pass's reads (a failure, its rate limit, or no answer in
time), the pass applies nothing and says nothing on the issue, and the daemon reads that issue
again from Dispatch's listing and GitHub until GitHub answers, with no event of the issue and no
restart: the change is then applied, or waits as below.
That read comes at once unless one already owed covers the issue (one owed for it, or the read of
every recorded issue a boot asks for); otherwise, and after each read GitHub still does not answer,
it comes at the latest at the next run of one backoff all owed reads share, 30 seconds doubling to
10 minutes, which starts again at 30 seconds only once no read is owed.
A pass that read the record before another pass moved it applies nothing either, since two reads
of Dispatch at one sequence cannot be ordered (a hand-over, or an event that arrives late, after a
pass over the listing), and the daemon owes that issue the same read of Dispatch's listing and
GitHub, so the record ends on what Dispatch resolves then; a daemon that stops before that read
leaves it to its next boot, which reads again every recorded issue Dispatch resolves to another
repository than its record names. A change onto a repository a
role App is not installed on, or one GitHub does not have, is not applied; the record keeps what
it has, the daemon says so once on the issue, and the record carries the waiting change
(`repoChangePending` and `repoChangeReason` of `legion state --json`) until the issue's next
event or the daemon's next boot, the two passes that read the repository again: installing the
missing App starts no pass by itself. The daemon reads no repository
mapping from Dispatch, so nothing else reads such a repository again, and a change of the
project's default repository in Dispatch, which sends no event of the issues that inherit it,
moves such an issue at that issue's next event or at the next boot. An issue whose repository
resolves to none, or to one a role App is not installed on, is not admitted, and the daemon says
why on the issue. A claim an operator starts on an issue the
workflow does not record works the repository Dispatch resolves for that issue, read at the
claim's first launch and kept for as long as the issue holds its workspace. When that issue
resolves to no repository, the launch is refused: `<KEY> names no repository: set the repository
of <KEY>, or the default repository of project <PROJECT>, in Dispatch`. When Dispatch does not
answer, when a role App is not installed on the repository, or when GitHub does not answer its
read, that launch is refused too, naming the cause. The daemon stays up in each case.

The daemon boots for any project: one with no repository, one with no default repository, and
one with no record. The boot proves each role App's key with GitHub's read of that App's
installations: a refusal of that read stops the boot and names the App, and an App installed on no
account boots, with one log line that says so. The key proof under the App's JWT mints no token
for an owner; every other step of the boot that reads GitHub or writes a cache's credential mints
the token that step needs.
One such step fills a record that lacks its repository columns: one read per such record, bounded
at 15 seconds, and a read that fails leaves the record for the daemon to fill later. The one-time
rename pass of `repository_renames` (below) reads GitHub for a pair only while a stored row still
names the pair's `from`: then it reads both role Apps' installations on each of the pair's names
that the daemon holds no answer for (at boot, both) and, where the daemon holds no spelling of the
`to`, GitHub's spelling of it; once no row names a pair's `from`, the pass reads nothing of GitHub
for that pair. A boot of a project whose live
records name no repository, a fresh install's, logs one line at info: `workflow: no live record
of the project names a repository, so the daemon serves no repository until an issue names one`.
Once the API serves, the daemon prepares each repository its records name, beside the boot. It
also prepares a repository when the first issue on it is admitted, and when a launch works a
repository that no live record names. To prepare a
repository is to read both role Apps' installations on it, its name and default branch as GitHub
has them, and Dispatch's webhook App on it, and then to hear its GitHub events and, under
`runtime: kubernetes`, to keep its cache.

A repository that either App is missing from, or that GitHub does not have, changes no record:
`legion state` prints a `repository <owner/name>: <why>` line for it, `legion state --json` shows
it under `repositories.live` with its `apps` and `readError`, the log says it once, and an issue
on it is not admitted until the App is installed, when moving the issue to `todo` again admits
it. A repository whose installation GitHub does not answer for (any failure but a 404, a read
longer than 15 seconds included) is shown the same way, its `readError` naming the App, the
repository and GitHub's failure, and a repository GitHub answered for before keeps that answer.
The daemon reads each repository whose answer is bad again, 30 seconds doubling to 10 minutes
between reads, until GitHub answers, with no restart. While GitHub does not answer for the
repository of an issue the daemon does not record yet, an event of that issue is applied and
acknowledged with nothing said on it and nothing kept, so it holds up no other issue's
admission. Once GitHub answers for the repository, the daemon recovers it: it reads
Dispatch's project listing once and applies it as its boot does, to the issues it does not record
that are on that repository, under a parent on it, or whose event it applied silently for that
repository during the outage (one that took its repository from a parent or the project's
default, which changed meanwhile). Each ends where its events would have ended had GitHub
answered: a labelled root is admitted, a child of a live tree is recorded under it, parents
before children, and a person's issue is left as it is, with no one moving anything. A recovery
whose listing fails is tried again, 30 seconds doubling to 10 minutes; a restart's boot listing is
that recovery. While the repository is unread, `release_children` never stops a wave on a child it
cannot record for it: it answers the child released and goes on with the rest of the wave. When
every unrecorded issue up to the recorded one is `todo`, on any repository, no notice is sent
then: the recovery records the child, or, when a `todo` parent never gets recorded, names the
child in its one notice. Otherwise (a parent on that
chain is not `todo`) the architect gets a
`child-release-stalled` notice at once naming the parent to release first; a child the wave would
write `todo` under such a child is not written, and its notice says to release it again once that
child is recorded. When the repository is recovered, every child the release left to the recovery
that is still not recorded is named in one more `child-release-stalled` notice, with what to
release: a notice to the architect that owns the child's parent, or to the tree's architect when
that parent is not recorded in the tree. That notice waits while the recovery's listing is held
for the Dispatch consumer, but for five minutes at most from the first held read (the daemon times
its next recovery for it), however often the hold is released and made again
meanwhile: a hold that lasts or keeps coming back (an event that fails at every delivery, say) gets
the notice then, once, and the recovery still runs in full when the hold releases. If that read
fails, the daemon tries again on its usual backoff.

Beside the two role Apps, each preparation asks Dispatch whether its GitHub App, the Envoy App
whose webhook carries GitHub's events ([The GitHub Apps](#the-github-apps)), is installed on the
repository, and a read of the live records asks it of each repository the read adds that no
preparation checked. A repository it is not installed on is worked all the same, but GitHub sends
Legion none of its events and Dispatch has no delivery of it to redeliver, so nothing brings its
pull requests' changes in and its issues stand still. `legion state` names each such repository
on a `webhook App missing on <repo>: <reason>` line, and `--json` lists it with its `reason` under
`repositories.withoutWebhookApp`: the App is not installed, `the webhook App check failed:
<error>` (Dispatch holds no App key, `GITHUB_APP_UNCONFIGURED`, or its read of GitHub failed,
`GITHUB_UNREADABLE`), or `this Dispatch does not answer the webhook App check` (a Dispatch older
than the check). The check never leaves a repository out and never fails the boot. It reads only
the App's installation, so a repository whose events come through a repository webhook is listed
too. Install the Envoy App on the repository: the daemon asks Dispatch again with the other bad
answers, 30 seconds doubling to 10 minutes, and names the repository no more once Dispatch answers
that the App is installed.

## The GitHub Apps

Legion uses three GitHub Apps, each installed on the owner of every repository Legion works: an
implement App, a review App and an Envoy App. The daemon mints each agent's token from its role's
App, on one owner's installation and with the permissions its work needs. A token reaches every
repository that installation holds, which the account chooses when it installs the App, so the
installation decides what Legion's agents reach and the implement and review Apps' permissions
decide what they may do there:

| App | Write | Read |
| --- | --- | --- |
| **review** (planner, tester, reviewer, architect) | contents, pull requests, checks, actions, issues, code scanning alerts | metadata, packages, statuses, attestations |
| **implement** (implementer, merger) | contents, pull requests, issues, actions, statuses, workflows | checks, metadata, packages, code scanning alerts, attestations |

The implement App cannot create a check run, and a review never comes from the App that wrote the
change. `gh api /apps/<app slug> --jq .permissions` shows what an App asks accounts for, and
`gh api /app/installations/<id> --jq .permissions`, under the App's own JWT, shows what one
account granted it. The mint reads that second set before each token and asks for the role's
permissions cut down to it: a permission the account has not approved is left out of the
request, and the daemon says so once on its stderr, naming the App, the owner and the
permission. An App registered before a permission joined its manifest lacks that permission
until you add it in the App's settings on GitHub and each account that installed the App
approves it. The controller, which works no repository, holds a read lease of the review App on
each account instead: read access to contents, metadata, pull requests, issues, Actions, checks,
commit statuses and attestations (`appauth.readPermissions`), cut down the same way. The daemon
itself reads GitHub with the implement App too, at these moments and at no other: as the workflow
runtime starts, which covers what arrived while the daemon was down, and a start read that finds
GitHub's merge state `unknown` asks for the ladder below; once an agent's handoff has
been recorded, the moment the daemon next decides on that pull request's state; in the merge-state
ladder, five reads half a minute apart, which a review round whose approval waits on GitHub asks
for, a push to the head of an issue in the workflow, from `admitted` through `merging`, asks for,
and a push to the base asks for each such issue whose pull request is open on that base; after a
ladder whose five
reads all answered `unknown`, or a second read of a conflict whose five attempts answered no
state, again and again with waits of one, two, four and eight minutes and then ten, until GitHub
answers a state, the head moves or the pull request is no longer open, each
read logged with its wait; a minute after a read found the head conflicting with its base, to
read it once more before it acts on the conflict; and once after GitHub reports the pull request
out of the merge queue. For an issue in `merging`, or held from it but not for its children, a
push to its base and the daemon's start each ask for a single merge-state read, with no ladder or
follow-up on `unknown`.
Nothing else runs on a timer but the rate reading below, and it reads one
issue's own pull request rather than a listing of every open one. A read that finds the head
conflicting also reads the base branch's rules, its rulesets and its classic branch protection,
for the checks the base requires and whether it requires a current branch, since that decides
whether the conflict needs a merge forward now. It reads no check run and no
commit status: whether CI is red at a head reaches the daemon as Envoy's settled observation of
that head's check runs and commit statuses, which is also where it reads whether a required check
is green on a conflicting head. Dispatch's CI reconcile reads the
commit statuses of each open head from GitHub where the Envoy App's token holds the Commit statuses
permission, and the settlement names each one with its state.
Whether the merge happens is GitHub's to decide, under the rules that repository sets.

The read as the workflow runtime starts and the read after a handoff can bring the record up
to date when a GitHub webhook is still waiting behind the daemon's GitHub consumer or never
arrives — GitHub can fail to deliver one, and Dispatch's redelivery sweep gives up after five
attempts. Here is what those reads apply and what still needs a webhook or a separate read:

- **An opened or reopened pull request, in any phase.** An issue whose record holds no open pull
  request has its own branch, `legion/<KEY>`, looked up. A pull request on that branch that the
  daemon does not record open is applied as its opened webhook would be. This holds only for the
  repository itself, not a fork, and is a reopen when the record holds the same pull request. The
  workflow records it in whatever phase the issue is. An implementing issue whose implementer
  completed moves on to its task's next step, or to its merge and its retro where that step is the
  task's last (toward its retro, before its merge, on a run from before the retro moved beside the
  merge).

- **A close or a merge.** These reads apply neither. If the merge webhook never arrives, only
  the read after GitHub reports the pull request out of the merge queue can apply the merge.
  A merge into a non-default branch that the daemon records as the head of another Legion
  issue's pull request in the same project and repository closes nothing and tells the
  architect above a child, or the root's own architect, `pr-merged-into-base`. A merge into
  any other branch moves an issue waiting on it in `merging` to `verifying`, where its close
  waits for its checks and for the issues beneath it
  ([the close](/legion/legion/concepts/#the-close)), and tells the architect `pr-merged` if the
  issue is not yet waiting on the merge. A close without merging tells the architect
  `pr-closed-unmerged`.
  The daemon records whether the base is another issue's branch when it records the merge, so
  a later run of the base issue does not change that decision.
- **A head that moved.** When GitHub shows the pull request open at a head the record does not
  hold, the read applies the synchronize its webhook would have carried, under GitHub's
  `updated_at` as its clock, so the same fence decides it: a read older than the record's clock
  moves nothing. Every push that took the branch there is left to its own webhook, since any push
  may change code.
- **A mergeability and a merge state.** GitHub's own answer for the head is recorded. It is what
  a head conflicting with its base is read from, and what an approval waits on in `reviewing`.
- **A review.** A deciding review whose webhook never arrived is applied, whatever phase the issue
  is in.
- **A missing pull request.** An issue in `implementing` whose implementer completed, with no open
  or merged pull request recorded and none GitHub lists on its branch, is told to its architect as
  `pull-request-missing`, once per handoff commit
  ([Troubleshooting](/legion/legion/troubleshooting/#an-architect-is-told-pull-request-missing)).

Each fact the read applies carries an id built from what GitHub showed, never from the time, so
one observation is applied once however many reads see it, and the webhook arriving after it
changes nothing. These reads share the implement App's hourly limit with the `gh` of each
implementer's and merger's pane. A rate-limit answer ends the start's reads there, and each issue's
next handoff reads it. The
implementer's completion of implementing reads its branch's open pull request with the implement
App too, and is refused `HANDOFF_NO_PULL_REQUEST` when there is none and the record holds none
merged, or when the open pull request's head is not the completion's commit.

The daemon also logs a rate reading: one `github_rate_reading` line for each installation GitHub
lists for each App the daemon holds a key for (`GET /app/installations`), whichever owners the
project serves. Two roles of one App read it once, using whichever role holds a key. A pass runs
as the workflow runtime starts, and each next one ten minutes after the last, or earlier, 45
seconds before the earliest counter reset the reading knows of that no pass has read in its last
minute. A reset already in its last minute when a pass ends, because the pass began outside it,
makes the next pass due at once. So each installation is read once in each counter's last minute
whenever the reading holds that counter's reset, which any reading of the installation in that
hour names, a failed one's where it read the counter before it failed; an installation no reading
has read since the counter last reset has no reset held, and no pass is due for that minute. A
pass due in a last minute that reaches the installation only after the reset has passed gives that
hour no line from its last minute. Each line names its writer
(`program`, `daemon` here; `process`, the host's name; `project`, the daemon's project key), the
App (`app_id`, and `app_slug`, the slug GitHub lists the installations with at that pass), the
installation (`owner`, `installation_id`), the permissions GitHub lists that installation granted
(`permissions`, as `GET /app/installations` answers them to the App's JWT, on an error line too),
how many installations the list held (`installations`), whether that installation was read in the
last minute before one of its known counters' resets, the ones that reading read or, where it read
none, the ones the reading holds from before (`before_reset`), GitHub's used count, limit
and reset of the installation's REST core counter (`core_used`, `core_limit`, `core_reset`) and of
its GraphQL counter (`graphql_used`, `graphql_limit`, `graphql_reset`), and the daemon's own calls
on each counter since its reset, by the code path that made them (`core_own`, `graphql_own`:
`pull_request_reads`, `merge_state_reads`, `outbox`, `review_body`, `review_permission`,
`default_branch`, `handoff_pull_request`, `token_identity`, `leak_check`, `rate_reading`, and
`other` for every other call). An App on `token_command` is not read (below), so `token_identity`,
the kind of the checks a released token is held to, shows on no line today.

The used count is the largest observed in the established window, not necessarily the latest
answer. An answer with used zero is idle: it starts no window and moves none. A live window
accepts non-idle resets within five minutes of its first reset, so its stored expiry cannot move
beyond that bound. An accepted answer's own reset schedules its last-minute reading. Other
non-idle resets on the reading's own answers produce a separate `github_rate_conflict` diagnostic.
It carries `counter`, the raw `core_used`, `core_limit` and `core_reset` (or the `graphql_` fields),
and the reading's `program`, `process`, `app_id`, `owner` and `installation_id`. The reason is
in `conflict`, not an `error` field. Include those raw used counts in an owner's hourly peak,
even when the normal reading keeps lower held counters without an error. A new window starts
only after the stored reset passes.
The own counts include idle answers in the live window but exclude conflicting non-idle answers.
They count calls, not quota: GraphQL queries can spend several points, and GitHub can charge
nothing for a REST call, so subtracting own counts measures nobody's use. The reading mints a
read token of each installation and reads the
headers of `GET /repos/OWNER/REPO/actions/workflows?per_page=1` on the first repository the
installation lists, even when that call is refused; where the listing of its repositories names
no repository to read though GitHub answered it (a refusal, no repository, a name that is no
repository's, a body that is no JSON), it reads the counter from the listing's answer instead. It
reads the GraphQL counter from `GET /rate_limit`, which costs nothing. So each pass costs each
installation one core call, the workflows read, and two where the first repository is listed
first: on the installation's first pass, and on the pass after its repository answered 404; an
installation whose listing names no repository costs one, the listing, on every pass. The first
mint of each App also reads its bot user once under that installation's token. A reading whose
counter resets between the counter read and the read of the own counts is an error ("the reading
spans two rate windows"), since the two would be of different hours.

Each App's list has thirty seconds to finish, and each installation's mint and reads share a
separate thirty-second bound, so one stalled installation does not stop every later reading. An
installation whose token or read fails, or that GitHub lists as suspended, still has its line,
carrying `error` and no counter; its `before_reset` is true where the failed try was in the last
minute of a reset the reading knows of the installation, so that minute shows as tried and read
nothing rather than as a minute no line came from. A suspended installation that GitHub lists
with no account has its line with no `owner`; one listed with no id has no line, since no line
could name it, and is not counted in `installations`; neither fails the list. A permission GitHub
lists with a value that is not text is left out of `permissions`. An App whose list GitHub
refuses has one line with `error` for each installation the reading holds of it, with the
`owner`, the `permissions` and the count its last list gave, and `before_reset` as above, so an
owner whose list fails in a last minute still has that minute's line; with none held, and for a
list that names no installation (`GET /app/installations listed no installation of the App`), it
has one line with `error` and no installation, so no pass is silent for an App. A failed reading
or a refused list keeps the resets the installation's last readings read, a failed reading's own
where it read the core counter before it failed, so the pass before them still runs; an
installation the list no longer holds is forgotten with them. A reading that fails in a counter's
last minute still counts as that minute's reading, so a failing installation is read once there
rather than pass after pass. An installation that a secondary limit holds, because GitHub
answered one of the daemon's calls with that installation's token with one, is sent nothing until
the end GitHub asked for (its `Retry-After`, else a minute, at most an hour), and its line carries
the hold as its `error`; a primary limit holds no reading, since its refusal still names the spent
counter. A line's `error` holds at most 1,024 bytes: a longer one, such as a refusal carrying
GitHub's whole body, is cut at a whole character and ends with the length it was cut from. Each
pass lists every App before it reads any installation, then reads the installations of every App
in a counter's last minute first, the soonest reset first, then the rest. When the daemon holds an
App's key, it says once as the reading starts that it reads each installation of those Apps,
naming their ids and the interval. An App on `token_command` holds no key to list its
installations with, so it is not read, and the daemon says so once as the reading starts.

`scripts/github-apps/create.ts` registers all three from the manifests beside it:
`scripts/github-apps/implement.json` and `review.json` hold the permissions above and carry no
webhook, and `scripts/github-apps/envoy.json` is the App whose webhook carries GitHub's events to
Envoy. Its manifest grants read access to checks.
To run the merge window, the deployment needs separate approval for Checks write, Merge queues
read and the `merge_group` event on the App that serves the window.
The script serves a page on this machine's loopback address with one Create button per App.
You click each and confirm on GitHub, and the script writes GitHub's whole answer for each App
(its id, private key, client secret and webhook secret) to `<out>/implement.json`, `review.json`
and `envoy.json`, readable only by you:

```sh
bun scripts/github-apps/create.ts --out <new dir> --name-prefix <prefix>- \
  --webhook-url https://<listener host>/webhook/github [--org <org>] [--public] \
  scripts/github-apps/implement.json scripts/github-apps/review.json scripts/github-apps/envoy.json
```

`--org` registers them under an organization, which only its owners and App managers can do;
without it they belong to the account that clicks.
The Apps are private unless you pass `--public`, and GitHub lets a private App be installed only
on the account that owns it.
Register them under the one owner whose repositories Legion works, and keep them private.
Pass `--public` only when Legion works repositories under more than one owner: then any GitHub
account can install them.
An install of the Envoy App sends that account's repository events to your listener and adds an
installation that Dispatch searches.
An install of a role App counts as every other installation of it does, because the daemon
keeps no list of owners.
An account that installs the implement App gets a directory with that App's write token in the
gh bundle of every implementer and merger, from the next bundle the daemon builds.
An install of the review App gives every other role that App's token the same way, and the
controller its read-only one.
The account's name joins the owners that each later launch of that App's roles is told in the
`Legion addressing` line of its prompt.
Under the tmux runtime a running pane holds the new directory within a minute, at the daemon's
next refresh.
Under `runtime: kubernetes` the bundle is each role's Secret, and a pod projects the directories
of its creation, an issue pod only those that both role Apps' bundles hold.
So once both role Apps are installed on the account, each live issue pod keeps running without
that directory: an owner the pod lacks is drift that drains, which opens no update round, and the
issue's next pod, made after the pod's idle release, projects the new directory.
The controller's pod runs the review App alone and no round covers it: after the review App's
install it is replaced at its next launch.
An uninstall opens no round and replaces no pod: the next bundle holds no directory for the
account, a pane loses its directory at the next refresh, and a running pod keeps one that the
daemon refreshes no more.
The one exception is the account that holds the role's own issue repository: that directory cannot
be left out, and its token is that owner's cached lease, which stays in use until its expiry is no
more than `refreshWindow` (20 minutes) away.
Until then every bundle built for that role succeeds and the refresh keeps writing all of its
directories, that one holding a token GitHub would no longer mint.
The first build that mints that owner for real fails, naming the owner; from then every bundle built
for that role fails, no refresh writes any of its directories, and the pane or pod keeps its last
tokens until they expire.
The controller's default owner is refused at once instead, because `ControllerCredential` reads the
installations before it mints anything.
All of that is true of a daemon that mints with its own App key (`private_key`,
`private_key_command` or `private_key_secret`).
A daemon that takes its tokens from the secrets broker through `token_command` gets a token only
for the accounts the profile its command names lists, each an account of the secret's
`github-owners` tag, so an install by any other account gives nothing there.

`--webhook-url` becomes the Envoy App's webhook. That App's webhook secret is the listener's
`ENVOY_GITHUB_WEBHOOK_SECRET`, its client id is Dispatch's `DISPATCH_APP_CLIENT_ID`, and its
private key, as the PEM GitHub gives or its base64, is `DISPATCH_APP_PEM_B64`. The implement App
writes `legion-verdict`: its id, from `<out>/implement.json`, is the listener's
`ENVOY_VERDICT_APP_ID` and Dispatch's `DISPATCH_VERDICT_APP_ID`; set both to it so the listener and
Dispatch's CI reconcile pass accept `tester` and `architect` check runs from the same App.
Both exclude `legion-verdict` runs from every App and leave the verdict App's own check suites
out of the CI record. While either setting is unset, its program reads the former name,
`ENVOY_REVIEWER_APP_ID` or `DISPATCH_REVIEWER_APP_ID`, in its place. Whatever those settings hold,
both programs record only the check suites whose App can hold a head: GitHub Actions' (App 15368)
or a suite that names no App, by the suite's own `app.id`. Any other App's suite, the Envoy App's
own among them, is left out. Other check runs are recorded from every App. Store the private keys where
`github_apps.<role>` and
Dispatch read them, delete the files, then install every App from
`https://github.com/apps/<slug>/installations/new` on the same repositories.

## The cluster

- **Agent Sandbox.** The daemon refuses to boot unless the CRD `sandboxes.agents.x-k8s.io` serves
  the version it speaks and the Deployment `agent-sandbox-system/agent-sandbox-controller` has an
  available replica. The refusal names every missing piece.
- **gVisor or a microVM.** Every pod runs with `runtimeClassName: gvisor`, except an issue pod or
  the controller's pod that `runtime.kubernetes.sandbox` puts in a microVM, which runs under the
  RuntimeClass `runtime.kubernetes.sandbox.microvm.runtime_class` names, `microvm` by default
  (`docs/kubernetes.md` in the repository, "Pods in microVMs").
- **Placement on the cluster's nodes.** Legion's pods share the cluster's general nodes: a pod
  selects the node labels and tolerates the taints you set under `runtime.kubernetes.scheduling`,
  with its priority class, and a microVM pod also its ComputeClass's label and toleration. The
  selector may not set `legion.dev/pool`, the label of the retired Legion pool.
- **One reservation per pod, no affinity set by Legion.** An issue pod runs every role of the
  issue in one container, `roles`, each role's process in Linux namespaces of its own that keep
  its tokens out of its siblings' reads; the roles share the pod's own disk and network, so code
  one of them plants there can run in another with that one's credentials. Every container of a
  Legion pod carries a cpu and memory limit with a
  request no greater than it, and bounds its ephemeral storage — the node's disk: the image's own
  content and each role's home and `/tmp`, the issue's temporary directory, cache and data homes
  and bun install cache being one set its roles share on the pod's own disk instead, each role's
  state home a separate directory there, and the two Go caches one pair on that disk shared by the
  issue's roles — with a limit over a smaller request. `runtime.kubernetes.resources` takes two
  keys: `issue`, the one reservation of every issue pod (its `roles` container and both init
  containers), and `controller`, the daemon-launched controller's pod's (`controller: daemon`
  only). Each takes `cpu` and `memory` (the limits), `cpu_request` and `memory_request` (what the
  scheduler reserves of them), `ephemeral_storage` (the disk limit) and
  `ephemeral_storage_request` (what the scheduler reserves of it), each optional, each request at
  most its limit, and the daemon's defaults fill the rest: `issue` 2 CPU and 8Gi, request and
  limit alike, 80Gi of disk over a 6Gi request; `controller` 1 CPU and 4Gi, 10Gi of disk over 1Gi.
  A workflow role's key is refused (`runtime.kubernetes.resources.<role> is gone: an issue pod has
  one reservation, runtime.kubernetes.resources.issue`). Under gVisor every process of a pod already
  used whatever the pod had free, so the pod's peak must fit its reservation: an issue pod that
  still ran its own builds, measured at 1-minute resolution, used its whole 19Gi for minutes while
  its reviewer ran a review (2026-10-21). A cpu or memory request the file leaves out equals the
  limit, so a deployment that sets none runs only `Guaranteed` pods.
  A lower request — `issue: {memory: 32Gi, memory_request:
  8Gi}` for issues whose memory comes in bursts — makes the issue pod `Burstable`: more pods fit a
  node and a cluster that bills by requests bills less, but under node memory pressure the kubelet
  evicts a `Burstable` pod using more than its request before any `Guaranteed` one, or the kernel
  OOM-kills it, which stalls the tree until the pod is relaunched and its roles resume. The
  `resource-limits` row of `legion state --json` and `legion config check` both name the
  `Burstable` pods (`resources: Burstable (a request below the limit): the issue pod; every other
  pod is Guaranteed`). On GKE Autopilot's general-purpose, `Balanced` and `Scale-Out` pods, a
  request below the limit is honoured only in a cluster that supports bursting
  (1.30.2-gke.1394000 or later on cgroup v2, with the `efficiency-daemon` DaemonSet running), and
  otherwise each limit is set to the request; even then such a pod, alone on its node, bursts only
  to about its own requests (8Gi for the example above, never its 32Gi limit).
  A `Performance`-class pod bursts into its node's allocatable, but GKE sizes that node from the
  summed requests of its pods and DaemonSets, rounded up to a machine type, and bills that VM, so
  every Autopilot class sets the burst ceiling from the requests. To give an issue real headroom on
  Autopilot, raise its request rather than its limit alone. GKE Autopilot also caps ephemeral
  storage at 10Gi for a pod's main containers and 10Gi for each init container, and clamps a
  container's limit to its request, so a GKE deployment sets
  `issue: {ephemeral_storage: 10Gi, ephemeral_storage_request: 10Gi}`. See
  [Issue sizing](https://github.com/cybermonklabs/legion/blob/main/docs/kubernetes.md#issue-sizing-one-reservation-per-pod)
  for the sources. The image probe pod, which every
  boot runs before anything is served, carries a fixed reservation of its own:
  500m and 1Gi over 5Gi of disk and a 1Gi request, since `legion probe-image` starts one Oh My Pi
  at a time and runs no lane, and a larger probe could keep the daemon from booting on a full
  pool. Its 500m was set while the probe also ran a TLS check of the image's clients, which it no
  longer makes. The value is kept: no boot probe without the `pi.agents` probe, the session-storage
  probe and the Claude lane, which the boot probe no longer makes either, has been measured yet. A
  pool with no room even for that does not stop the daemon: its probe pod
  stays Pending Unschedulable, it logs `boot probe is waiting on capacity` with the scheduler's
  reason and tries again every 5 minutes, serving nothing until the probe passes, and the
  `pool-capacity` row of `legion state`'s capability report then records how many attempts waited
  and why, open until `capabilities.decided.pool-capacity` names a reason. An issue pod reserves
  2 CPU and 8 GiB at the defaults, with a disk limit of 80Gi over a 6Gi request. A container
  past its disk limit has its own pod evicted, the offending issue's alone, rather than the node
  reaching `DiskPressure` where another tree's pod can go; the 1Gi request reserves almost no disk,
  so a node's root volume can be oversubscribed by the pods' limits — an operator who knows the
  root volume raises `ephemeral_storage_request` toward the issue pod's expected use so the scheduler
  reserves disk and places no pod a full node could not hold. Legion sets no affinity on a pod (GKE
  Autopilot adds its own to an issue or controller pod): an issue pod carries a disk of its own and
  shares none, so the
  scheduler places it wherever a node has room and Karpenter adds nodes under its NodePool's
  limits. Concurrent issue pods are bounded by the nodes the NodePool's
  `limits.cpu` and `limits.memory` let Karpenter make, since Karpenter counts each node's whole
  capacity against those limits (three pods per 8-vCPU floor node, so about 96 on the 32 floor
  nodes of `limits.cpu: 256`, or three on each of `limits.memory` / 64 GiB floor nodes when that is
  smaller) once the probe pod and,
  under `controller: daemon`, the controller's pod are counted; `admission_cap` counts the issues
  the daemon has started rather than the pods. An issue can keep its pod with no slot through
  `accepting`, `retro` and `merging` if the effective review approval of its head does not bind
  a slot, in `verifying` from its merge on to its own close, or while it has given back its slot
  to wait on another issue
  ([Admission and the `legion` label](/legion/legion/concepts/#admission-and-the-legion-label)).
  An issue pod the pool cannot place stays `Pending` until
  the daemon reads it dead and, once its launch failures run out, fails the claim.
- **A namespace and a storage class.** Each issue pod's disk (`issue_volume`, 50Gi by default,
  raised from 20Gi with the shared scratch) comes from `storage_class`, which is required. That
  disk is the pod's own: Kubernetes creates its claim with the pod, names it `<pod>-issue`, and
  deletes it when the pod goes, so an issue's clone, workspace and caches live as long as its pod
  and no longer. What outlives a pod is what was pushed to the issue's branch and each agent's
  conversation, which the session database holds. The daemon releases an idle pod only when a read
  of its workspace finds no unpushed work, and saves and restores nothing. The daemon-launched
  controller's pod has a volume of its own, which its Sandbox owns and which does outlive its pods.
  A microVM issue pod under `runtime.kubernetes.sandbox.microvm.keep_volume: true` is the
  exception: its volume is a claim that the issue's Sandbox owns, so it outlives the pod, and it
  goes when the issue leaves the workflow or when the daemon resets it after a failed init
  container (`docs/kubernetes.md` in the repository, "A kept volume on a microVM pod").
- **Pod Security.** Pods run under the `restricted` profile: user 1000, no privilege escalation, all
  capabilities dropped, the `RuntimeDefault` seccomp profile, and no automounted API token.
- **A ServiceAccount for the agents' pods**, named in `runtime.kubernetes.pod.service_account`
  (the namespace's `default` otherwise). It needs no permissions of its own; the model route can
  use its projected token as a credential.
- **An identity for the daemon**, in the kubeconfig and context `legion.yaml` names, with exactly
  these permissions in the namespace:
  - `sandboxes`: create, get, list, watch, patch, delete; `sandboxes/status`: get;
  - `secrets`: create, delete, update, get (never list);
  - `pods`: get, list, watch; `pods/log`: get;
  - `services`: list, watch, so a launch checks its repository cache's Service is the cache's
    own before an issue pod is told its address;
  - `events`: list;
  - and a cluster-scoped get on the CRD `sandboxes.agents.x-k8s.io` and a get on the Deployment
    `agent-sandbox-controller` in `agent-sandbox-system`.

  The daemon never creates or deletes a pod and has no volume permissions: Agent Sandbox does
  both.

## The worker image

Every agent runs from `ghcr.io/cybermonklabs/legion-worker`, which carries Oh My Pi, Legion's two plugins
(`@sjawhar/pi-envoy` and `@sjawhar/pi-legion`), the `legion` CLI, a general toolchain (git, jj, gh,
mise, Go (with gcc for cgo and the race detector), Node, uv, the AWS CLI, the Google Cloud SDK's
gcloud and bq, azure-cli's az, kubectl, yq, unzip, patch, xz, bzip2, pigz, zstd, tmux, busybox, and
the host libraries Playwright's WebKit needs) and the client tools a role's own work needs (`psql`,
`redis-cli`, `sqlite3`, `nc`, `dig`): `apt` cannot write a system
prefix in an unprivileged container, unpacking
one by hand works for some tools and not others, and what rules out a client a role unpacks onto
its own `PATH` is the withheld `operator-setup` capability, not the unpacking itself.
`legion.yaml` accepts the image only by digest (`ghcr.io/cybermonklabs/legion-worker@sha256:…`). A digest
is published in the summary of each run that pushes the worker image and in the body of each `legion-v<version>`
GitHub release; for a `sha-` or release-version worker-image tag,
`docker buildx imagetools inspect ghcr.io/cybermonklabs/legion-worker:<tag>` prints its digest. Worker-image
tags are `sha-<the commit's first 12 hex digits>` for every build that pushes and `<legion version>` for a
release. The package also currently holds `sha256-<image digest hex>` OCI referrer indexes from
earlier proof runs; they hold attestations, not worker images, so inspecting one does not print a
worker-image digest. A merge group's build probes the image and pushes nothing. A tag does not say
which build published it, and a branch's dispatched build publishes a `sha-` tag too. Every build
that pushes, except a release build on `main` that links a plugin version which did not reach npm,
carries a GitHub artifact attestation, and
`docs/kubernetes.md` in the repository ("Pin by digest, never by tag") gives the `gh attestation
verify` command that accepts an image only when `main` built it from the commit its tag names.

If your repositories need more than the image carries, build your own image `FROM` it by digest,
put the extra commands in `/usr/local/bin` or `/usr/bin`, and pin `runtime.kubernetes.image` to your
image's digest.

## legion.yaml

The daemon reads one file, `legion.yaml`. Relative paths in it resolve against the file's own
directory. The repository's `deploy/kubernetes/daemon/legion.yaml.example`, rendered in the
[configuration reference](/legion/legion/reference/config/), is a complete file for a Kubernetes
deployment: copy it and replace every value that names your deployment (documentation addresses,
made-up App ids, an all-zero image digest, the example's `advertise_host`). `bind: 0.0.0.0` is
already real: a daemon whose own pod restarts onto a new IP binds every interface. As written, the
file passes the [configuration check](#check-and-start-the-daemon) once the three token files and
the kubeconfig it names exist and `LEGION_POSTGRES_DSN` (or `postgres_dsn`) names a Postgres.

What each part is for:

- **`project`** is the Dispatch project key, and it must also be a key of `projects`, which names
  each Dispatch project the daemon runs ([its repositories](#the-projects-repositories) come from Dispatch). A project's
  optional `slack_channels` lists Slack channel ids (`C…` or `G…`) whose
  mentions of the Legion Slack app reach the project's controller, which answers in the thread. It
  needs `controller: daemon` and `runtime.kubernetes.agent_secrets`, and the loader refuses it
  otherwise: the controller replies with the Slack bot token, which the secrets broker grants it
  only once the daemon enrolls it with the broker
  ([Envoy](/legion/dispatch/envoy/#how-slack-mentions-arrive-and-how-an-agent-replies) says how
  the mentions arrive and where the controller's reply token is stored). A channel belongs to one
  project: the loader refuses one named twice. A daemon restarted with a changed list relaunches the
  controller, which resumes its session hearing the new list, unless the session is older than
  `controller_session_max_age_hours`, when the relaunch starts a fresh session.
- **`projects.<KEY>.production_check`** (optional) decides whether the close of one of the
  project's issues waits for a
  [production check](/legion/legion/concepts/#the-production-check) after its merge, and which
  role works it. It
  takes `off` or `tester`, and a project that names no key gets `tester`:

  ```yaml
  projects:
    WIDGETS:
      production_check: tester
  ```

  With `tester`, the first read of the issue's checks after its merge hands the tester the check's
  first look in its session, a fresh one where the task had no tester step. The move to
  `verifying` at the merge suspends no claim of the issue. At the close, a child's claims are
  retired, and a root's are suspended with the rest of its tree for the linger and retired when
  the linger ends. With `off`, no check opens at all, and the close waits for none. The loader
  refuses any other value,
  naming the key and the value it read. The check's record carries the role, written when the
  check opened, so moving the key leaves an open check with the role it started under and a check
  opened before this release keeps the implementer.

  The checking agent names its own next look, with `wake_at` on each `pending` report but the
  check's last, and nothing else wakes a check. `projects.<KEY>.deploys` is still accepted and
  read for nothing: the loader warns once per project that sets it, `legion start` logs each
  warning as it boots, and `legion config check` prints each after its `Config OK` line
  and exits 0. Remove the key.
- **`projects.<KEY>.memory`** (optional) decides what each tree that project opens runs with.
  The block **is** the experiment named `memory` (`projects.<KEY>.experiments` below): the daemon
  reads it as an experiment of unit `tree` whose arms are `memory`, carrying the block's
  `config_files` and `instructions`, and `none`, carrying neither, at equal weight, with
  `on_variant: memory`.
  A project writes the block **or** `experiments.memory`, never both: the two are one experiment
  spelled twice, and a project that writes both is refused.
  The block itself is accepted and refused in no new way, so a file that passed before passes
  now, unchanged.
  `mode` is `off`, the default and what a project with no block gets, `on`, which gives every new
  tree a memory group, or `random`, a fair coin for each new tree:

  ```yaml
  projects:
    WIDGETS:
      memory:
        mode: random
        config_files: [/etc/legion-memory/memory.yml]
        instructions: /etc/legion-daemon/memory-instructions.md
  ```

  `config_files` are Oh My Pi settings overlays that every role of a memory-group tree names last
  in its `PI_CONFIG_FILES`, after the operator's own and the role's own, and at least one is
  required while the mode is not `off`.
  `instructions` is optional and names one markdown file on the daemon's own disk, which the daemon
  reads at boot, and again at each launch, and appends to such a role's system prompt after the
  deployment's own instructions.
  Both keys take absolute paths, and under `runtime: kubernetes` each overlay must be a file one of
  the operator's pod mounts carries.
  The draw is made once, when the tree's lifecycle row is first created, and is kept on the tree's
  root issue record with the mode it was drawn under and the time of the draw.
  A re-admission, a new generation and the next epoch after a cleanup keep it, and a child its root
  hands over as a tree of its own takes the answer of the tree it leaves at the hand-over: that
  tree's draw where it had one, and no draw at all where that tree had been opened with none.
  A tree first opened before this release has no group and runs without memory, nothing draws for
  it later, and a change of mode reaches only the trees opened after it.
  A child out of a tree the daemon never opened has run under nothing and the hand-over gives it
  nothing, so its own first open draws it like any other new tree.
  The launch follows the record, not the mode: a tree the daemon drew into the memory group keeps
  its overlays and its instructions while the block still names them, whatever the mode is now, so
  `mode: off` gives every new tree no arm and takes memory from no tree already running with it,
  and taking the files away is removing them from the block.
  That is why the overlay rules — the Kubernetes mount check, the readability check at boot, and
  the refusal of a block that names overlays while `worker_backends` puts an issue role on Claude
  Code — hold whatever the mode is.
  The controller is in no memory group, a tree drawn `none` runs exactly as it ran before the block
  existed, and a block with no `instructions` appends nothing.
  `legion state` prints one line per declared experiment, the `memory` line among them, counting
  the issues that hold each arm — every issue carries each answer that applies to it, and a child
  handed over as a tree of its own takes its old tree's draw verbatim, so a count of trees would
  count one draw more than once — and
  `legion state --json` shows each issue its tree's group, the mode it was drawn under and when.
- **`projects.<KEY>.experiments`** (optional) declares the experiments the project draws its trees
  and its issues into, by the name each draw records:

  ```yaml
  projects:
    WIDGETS:
      experiments:
        plan-length:
          mode: random
          unit: issue
          variants:
            - {name: long, weight: 1, config_files: [/etc/legion-experiments/plan-length.yml]}
            - {name: control, weight: 1}
  ```

  An experiment's name is 1 to 32 characters of `a-z`, `0-9` and `-`, and the project names it
  once.
  `mode` is `off`, `on` or `random`, and `off` is the default.
  `off` gives every new unit no arm, and the daemon records that unit at the empty arm, with the
  mode `off` and the instant.
  The record keeps that arm as `""`, and `legion state --json` shows `""` too.
  The plain `legion state` line prints it as `none`.
  `on` gives every new unit the arm `on_variant` names, and `random` draws among the arms by their
  weights.
  `unit` is `tree`, the default, which draws once for a whole tree and gives every issue of it the
  same arm, or `issue`, which draws for each issue on its own.
  `roles` lists the issue roles whose launches load the experiment's arms (`architect`, `planner`,
  `implementer`, `tester`, `reviewer`, `merger`, each once), and every issue role where the block
  names none. A launch of a role the list leaves out loads none of this experiment's overlays or
  instructions, while its unit keeps the arm it drew; the deployment's and the role's own
  settings, and the arms of any other experiment that reaches the role, still apply. So an
  experiment that changes how the work is done can leave the roles that judge the work, such as
  the reviewer, the tester and the architect who signs a merge off, out of its arms, and read
  their verdicts as its outcome; with every role in the arm, a merge rate or a count of review
  rounds is partly the treated roles' own verdict.
  `variants` are the arms it compares, and a mode other than `off` needs at least two of them,
  since a draw among one arm measures nothing.
  Each arm takes a `name` (the same characters, named once in its experiment), a `weight` (a whole
  number above zero, `1` where the arm names none), `config_files`, the Oh My Pi settings overlays
  a role of a unit drawn into it names where the experiment reaches that role,
  `instructions`, one markdown file on the daemon's own disk that the daemon reads at boot, and
  again at each launch, and appends to that role's system prompt, and `plan`, how the issues drawn
  into it are done (below).
  Both file keys are absolute paths, and neither is required: the arm that names no file at all is
  the control the others are measured against.
  A role of a drawn unit that the experiment reaches names each arm's `config_files` in its
  `PI_CONFIG_FILES` after the operator's own and the role's own, in the order the project's file
  declares the experiments, and ends its system prompt with each arm's `instructions` in that same
  order.
  The draw is made once, when the unit is opened, and is recorded with the arm, its `plan` where it
  names one, the mode in force and the instant; the launch then follows that record and not the
  mode, so moving a mode to `off`
  gives every new unit no arm and takes nothing from a unit already running.
  Under `runtime: kubernetes` each overlay must be a file one of the operator's pod mounts
  carries. A mount added for it opens no update round and replaces no issue pod: a role's
  overlays are drift that drains.
  Until each issue pod's idle release, a role started in a kept pod is told only the arm's files
  that pod holds, and a unit whose pod lacks some of them runs outside the arm, which the launch's
  one warning names in `notCarried`; the issue's next pod mounts the files
  ([Running Legion on Kubernetes](https://github.com/cybermonklabs/legion/blob/main/docs/kubernetes.md),
  "Operator configuration").
  Before you turn one on, write its [pre-registration](#pre-registering-an-experiment).
- **An arm's `plan`** says how the issues drawn into it are done, `owner` or `default`.
  An issue of `owner` takes the plan its owner gives with `register_plan`.
  An issue of `default` runs the project's `default_steps`.
  Legion takes from its owner only a version that changes nothing but the text of its running
  task `default`.
  Once the daemon records such an issue, every other `register_plan` and every `stop_task` of its
  owner are answered `409 PLAN_NOT_TAKEN`.
  A plan its owner gave before is passed over at its first step and told in a `plan-not-taken`
  notice.
  The draw records the arm's `plan` beside the arm, and the issue keeps it for its whole life,
  whatever the file says later.
  An experiment that names `plan` in one arm names it in every arm and is `unit: issue`, and at
  most one experiment of a project sets it; `owner-alone`, the owner doing the whole issue itself
  in one step, is refused, since this release does not carry it out.
- **`projects.<KEY>.commit_issue_trailer_repos`** (optional) names the repositories whose commits
  carry their issue key:

  ```yaml
  projects:
    WIDGETS:
      commit_issue_trailer_repos: [acme/widgets]
  ```

  A pane working one of them is told that key, and its jj appends a `Dispatch: <KEY>` line to
  every commit the pane makes in its own workspace, after the `Omp-Session:` and `Legion-Role:`
  lines every pane's commits carry, so a squash landing that branch carries the issue key in its
  message — which is what a base branch that requires the key in the commit it lands reads.
  A `git commit` gets the session and role lines from the pane's `git`, and no issue line.
  A pane stamps the commit when its launch's repository is one of the names.
  The daemon compares the list with nothing at boot, so a misspelled name stamps no commit and no
  line says so: compare the list with the repositories `legion state` lists.
  A pane of a repository the key does not name is told no key, and its commits carry the session
  and role lines alone, as does a commit that pane's shell makes in any other jj repository.
  The variable the pane is told is the runtime's own, so `runtime.kubernetes.pod.env` and
  `runtime.tmux.pane_env` are refused for setting it.
  The loader refuses a name that is no `owner/name` and a repository the list names twice,
  compared without case and through `repository_renames`, and a daemon that predates the key
  refuses it at boot, as it does any key it does not know.
- **`projects.<KEY>.watched_workflows`** (optional) names the workflows whose completed runs on
  their repository's default branch reach the project's controller:

  ```yaml
  projects:
    WIDGETS:
      watched_workflows:
        - acme/widgets/nightly.yaml@schedule,workflow_dispatch
        - acme/widgets/release.yml
  ```

  An entry is `<owner>/<repo>/<file>`: a repository, and the name of a file in its
  `.github/workflows/`, of letters, digits, `.`, `_` and `-`, ending in `.yml` or `.yaml`.
  It can end with `@` and the trigger events whose runs count, comma-separated, each written as a
  workflow's `on:` writes it
  ([GitHub's list](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows)).
  An entry with no `@` watches `schedule` runs alone, so `acme/widgets/release.yml` above hears its
  scheduled runs and no other.
  Write one entry a line, as above: in a flow list (`[…]`) a comma ends the entry, unless the entry
  is quoted.
  Write the owner and the repository as GitHub spells them, the repository's `full_name`
  (`gh api repos/<owner>/<repo> --jq .full_name` prints it): Envoy names a run's topic with that
  spelling, a topic is case-sensitive, and the loader cannot ask GitHub, so an entry spelled
  otherwise loads and hears nothing.
  Envoy publishes no run that a pull request names, so such a run never reaches the controller,
  and neither does a run on another branch, or one from a fork's branch that has the default
  branch's name.
  The loader takes every trigger event, and an entry that names only events that never start a run
  on the repository's own default branch — `pull_request`, `pull_request_target`,
  `pull_request_review`, `pull_request_review_comment`, `merge_group` and `workflow_call`, and
  `release` and `create` for a tag — hears nothing.
  The key needs no `controller` setting, no runtime and no secrets broker.
  The daemon gives the list to its controller when the controller registers, under either
  `controller` setting, and the controller's prompt names each entry with its events.
  A running controller keeps the list of its first registration for as long as its process
  lives: each later claim, after a `/new`, a `/resume`, a `/fork`, a `/branch` or a typed
  `/legion-claim-controller`, subscribes that same list for its own session, and a later
  registration that names another list is one log line and changes nothing.
  Every launch form takes a changed list at its next launch.
  Under the sandbox runtime a daemon restarted with another list relaunches its controller into
  its session, and the relaunched controller hears the new list.
  Under the tmux runtime, and under `legion controller start`, the next start of the controller
  takes it: its prompt, its subscriptions and the read of each entry's newest run at its start.
  The loader refuses an entry of the wrong shape, an `@` with no event, an empty event, an unrecognized event, a duplicate event, or the same workflow in two entries.
  It compares event and workflow file names with case, and owner and repository names without case.
  The refusal gives the key and the entry's place in the list.
  It includes the entry itself only if its parts have the shapes above and it contains no token-shaped run.
  A token-shaped run is 8 or more hex digits, or 10 or more letters or digits that contain a digit or span at least 16 bytes, ignoring case.
  `legion config check` prints the project's entries, each with its events, and prints no such
  line for a project that names none.
  A daemon that predates the key refuses it at boot, as it does any key it does not know.
- **`repository_renames`** (optional) tells the daemon that two names are one repository, for a
  repository that moved: after a transfer GitHub's events name the new repository while every tree
  Legion has already recorded names the old one.

  ```yaml
  repository_renames:
    - from: <old-owner>/<name>
      to: <new-owner>/<name>
  ```

  Both names are compared without case, wherever the daemon compares a repository name. The
  daemon also writes each pair's `to` over its `from` in its stored records, once: at boot, for
  every issue that has no live pod then (under tmux, no workspace under the old name), and when an
  issue's pod ends, for that issue. Under `runtime.kubernetes.sandbox.microvm.keep_volume: true`,
  an idle release keeps the issue's Sandbox and its volume for the issue's next pod. That pod
  mounts the volume, and the workspace on it is under the old name. So such an issue keeps its old
  name until no kept volume is left. The pass at the issue's close, or a later boot, writes it then.
  Until it does, the pass's `left` count can stay above 0.
  The daemon writes a pair only once GitHub shows the transfer, both role Apps installed on the
  `to` and neither on the `from`, and writes the `to` as GitHub spells it;
  until then it leaves the pair's records as they are and logs one `rename pass: left …` line, so a
  pair may still be configured before the transfer. Each run logs one `rename pass: …` line per
  table, with the rows it wrote, the rows whose write failed and the rows still `left` on each
  `from`. A record keeps the name it was recorded under until the pass writes it, so keep a pair
  in the file until no row is left on its `from`.

  The daemon calls GitHub under the name GitHub holds the repository under now: a recorded name
  resolves to the other name of its pair exactly when the recorded name is the pair's `from`, both
  role Apps are installed on the pair's `to`, and they are not both installed on the pair's
  `from`. The daemon reads both names of each pair from GitHub once its API serves, and until
  GitHub answers for a name, it counts the pair's `to` as served and its `from` as not. Every
  other recorded name, the pair's `to` included, is used as it stands. The rule asks GitHub about
  each of the pair's two repositories, one repository at a time, and never which owners the
  project's repositories have, so work in another repository of either owner leaves the pair
  resolving exactly as it did. A role's gh bundle still holds
  one directory per owner, named for the owner the record keeps, which a transfer does not move;
  the token in the directory a role writes through is minted for the owner whose installation
  holds that repository now.

  The loader refuses a pair whose two names are one repository, a
  repository renamed twice, a chain of two pairs (`a/b` to `c/d` with `c/d` to `e/f`), and one
  owner's repositories moved to two owners (`a/b` to `c/d` with `a/e` to `f/g`), since the daemon
  keys the owner a pair moved a repository away from to the owner it moved to, one key per owner,
  so the second pair would overwrite the first with nothing said; several
  repositories of one owner may move to one owner, and a rename inside the owner (`a/b` to `a/c`)
  counts as a move to that owner, so `a/b` to `a/c` beside `a/e` to `f/g` is refused.
  `legion config check` prints one line
  per configured pair, so you can read back what the daemon will treat as one repository before
  the transfer.
- **`daemon_url`**, **`envoy_url`**, **`dispatch_url`**, every **`nats_urls`** entry and the
  worker-stream host (**`advertise_host`** when set, **`bind`** otherwise) are handed to pods, so
  none of them may be a loopback or unspecified address. `advertise_host` (optional, Kubernetes
  only) is an IP address or an ASCII DNS name, such as the Service that fronts a daemon whose own pod
  restarts onto a new IP. Beside it, `bind` is only where the daemon listens: it may be `0.0.0.0`,
  but not loopback, where no pod reaches it.
- **`github_apps`**: each App takes exactly one of `private_key` (the PEM itself),
  `private_key_command` (a command whose output is the PEM), `private_key_secret` or
  `token_command`. With `token_command` the daemon holds no key and runs the command for each
  lease it needs. The daemon finds each App's installations itself. `installations` (owner to
  installation id) is optional, and an App with `token_command` takes none, since the command's
  release names each installation. The daemon refuses one App for both roles at boot, since the
  workflow tells the reviewer's reviews by the review App's login. `one_app_for_both_roles: true`
  lifts that refusal for a test deployment alone, such as the Claude Code test deployment in a
  Legion pod, which reaches GitHub as the implement App in both roles. Leave it unset in every
  other deployment.
- **`gates.design`**: the design gate steps, a list naming `criteria` (the root issue's Verification document) and `spec` (its primary document), in the order a person approves them.
  No phase of the tree starts, no released child starts and no merger merges until a person has approved the document of every step listed.
  A list that names `spec` and not `criteria` lets a root's architect also register the root's Verification document as `criteria`, and that tree then waits for that document too.
  The default is `[spec]`, which the word `root-issues` also means; the empty list `[]` skips the approval, which the word `off` also means.
  A list naming one step twice, and any other word, is refused at load.
  A list naming `decisions` is refused too: that step is gone, decisions are nodes of the spec, and the spec step holds them.
  There is no other way past the gate.
  `legion state --json` answers the resolved list at `settings.gates.design`, and the daemon publishes it onto the project's row in Dispatch, which `GET /api/v2/projects` (and the deprecated `GET /api/v1/projects`) answers as `gated_steps`.
- **`instructions`** (optional) names a Markdown file of your standing rules (required checks,
  deploy and smoke commands, scope) that is appended to every agent's system prompt. It must hold no
  secret. The daemon reads it at boot, and again before every launch, so an edit reaches the next
  launch with no restart; a role already running keeps what it launched with. An edit that leaves
  the file missing, unreadable or blank stops no launch: launches carry the text last read, and
  the daemon logs a warning naming the file.
- **`plan_guidance`** (optional) names a Markdown file of your guidance for the plans that owners
  write: which steps a task takes, which agent takes each, what a review and a test must be. It is
  appended to the system prompt of each owner (each architect) alone, after its addressing and
  before `instructions`; no other agent reads it. Legion requires none of it and refuses no plan
  that does not follow it. The daemon reads the file at boot and refuses to start, as
  `legion config check` refuses, when it is missing, unreadable or holds only blank lines
  (`plan guidance file <path> is empty`), and, naming `plan_guidance`, when the path is not a
  regular file (a directory, a FIFO or a device) or the file holds more than 64 KiB. Where the path
  is written with a character other than lower-case letters, digits, `.`, `_`, `-` and `/`, or
  holds a run of 8 hex digits, a run of 10 letters and digits that holds a digit, or a run of 16
  letters and digits, read in any case, no refusal prints it: each refusal names `plan_guidance`
  alone (`plan_guidance names a file that is empty`).
  It writes its copy to `<state_dir>/plan-guidance.md` under the line
  `# Plan guidance of this deployment (<project>)`. It reads the file again before every launch,
  as it reads `instructions`, so a changed file reaches each owner at its next launch with no
  restart; a running owner keeps the prompt it started with, and no pod is replaced. An edit that
  makes the file unusable (missing, unreadable, blank, no regular file, or over 64 KiB) stops no
  launch: owners launch with the text last read, and the daemon logs a warning naming the file.
  `legion state --json` answers the path at `settings.plan_guidance`. It must hold no secret.
- **`hooks`** (optional) is the list of prompts the daemon puts in front of the workers of an
  issue whose work keeps going back. Each entry carries `name`, its own and named once in the
  file; `on`, the event, and `work_back`, a move to an earlier phase, is the one event the daemon
  has; `every`, a positive whole number of those moves; `roles`, the roles the words are written
  to, one or more of `implementer`, `tester`, `reviewer`, `planner` and `merger` (`architect` is
  refused: the daemon's own wake to an architect is a notice); and the words, as `prompt` in the
  key or as `prompt_file`, a path, never both and never neither. On `work_back` a hook may also
  name `moves`, the moves it counts, each written `<from>-<to>` with two different workflow phases
  (`testing-implementing`, `reviewing-implementing`, `merging-implementing`, or any other of the
  28 moves back a task's line can make, such as `testing-reviewing` on a task whose reviewer step
  comes before its tester step), or the word `any`, which is also what a hook that leaves the
  key out takes. A pair that no line makes as a move back is refused, since the hook would never
  fire: a move from `planning`, `implementing`, `testing`, `reviewing` or `accepting` into `retro`
  or `merging`, or from `retro` into `merging`, since the merge ends every line, with the retro
  just before it on a run from before the retro moved beside the merge (`merging-retro` is a move
  back and is taken), and a move from `implementing` to `testing`,
  `reviewing` or `accepting`, whose steps come after the implementer's.
  So is a move into or out of `step`, the phase a role the deployment defines runs as
  (`step-implementing`), which no task of this release makes:
  `register_plan` and `default_steps` take Legion's roles alone.
  A hook fires
  when the move is one it counts and the counts of the moves it
  counts, added up, are then a whole multiple of its `every`
  ([what it writes](/legion/legion/concepts/#review-signalling)). Each refusal at load names the
  hook by its place in the list and the key at fault, as `hooks[0].every`. The daemon reads every
  `prompt_file` at boot, so an edited file reaches the workers at the next start of the daemon and
  the daemon does not come up while one of them is missing, unreadable or blank. A file that names
  no `hooks:` key runs one shipped hook: `work-back`, over any move, every 5 of them, to the
  implementer, the tester and the reviewer. `hooks: []` runs none.
- **`provider_keys`** (optional) maps a variable Oh My Pi reads to a key of the providers Secret
  ([below](#secrets-and-files)); each pod gets those keys alone, in Oh My Pi's environment.
- **`runtime.kubernetes.pod.env`** (and **`runtime.tmux.pane_env`** under the tmux runtime) holds
  your own variables for every agent, and `OTEL_RESOURCE_ATTRIBUTES` is composed rather than
  refused. Under Kubernetes it is the second such name beside `PI_CONFIG_FILES`, whose overlays
  each role's own are added after; under tmux `PI_CONFIG_FILES` is the runtime's own and refused
  in `pane_env` — the overlays there are `runtime.tmux.pi_config_files` — so the attributes are
  the one composed name. Set the OpenTelemetry resource attributes your deployment's spend is
  billed under (`acme.project=widgets`), and each launch carries them with its own
  `legion.issue` and `legion.role` after them, so each launch's attributes name the issue it
  serves. A launch in an arm of one of the project's experiments carries `legion.arms` after
  those: one `<experiment>:<variant>` for each arm it runs with all the overlays of
  (`legion.arms=memory:memory` once decoded), and none for an arm the pod it keeps holds only
  some or none of the overlays of, so each model call says which arm's files it ran with. The agent
  takes the last value a key is given, which is why Legion's pairs come last. A spend row names an
  issue, a role or an arm only where your spend collector keeps that key. A deployment's collector
  may keep a fixed list of attributes; include all three in that list to group spend by them.
  The project controller serves no issue and carries the role alone. The image probe's container
  runs no role and keeps your value exactly as you wrote it; the tmux boot gate's probe runs no
  role either and keeps it with its trailing commas and whitespace dropped and nothing added.
  Legion reads that value for its content as well as its name, and refuses a member the agent's
  OpenTelemetry detector would throw on: one that does not split on `=` into one key and one
  value, one with an empty key, one whose key or value does not percent-decode or runs past 255
  characters once decoded, and one naming `legion.issue`, `legion.role` or `legion.arms`, which
  Legion writes itself. The refusal names that one member and what is wrong with it, never the
  rest of your value, and `legion config check` gives boot's verdict before a restart.
  One such member would cost a launch every attribute of the variable, your own
  `acme.project` among them, because the detector's caller catches the throw with an empty
  hand. Like every other variable here, the attributes reach a role with the start command of its
  next launch and travel in no pod specification, so no pod is replaced and a role already
  running keeps what it started with.
- **`runtime.kubernetes.session_store`** is required, and must name a store that keeps every
  pod's Oh My Pi conversation in a database, with that store's key. There are two:
  `postgres`, whose `session_dsn_secret` names the key of the providers Secret
  ([below](#secrets-and-files)) holding that database's `postgres://…` URL, which every pod, the
  controller's and the image probe's included, mounts read-only; and `cloudsql-iam`, whose
  `session_database` names a Cloud SQL database each pod signs in to over IAM, with no URL held
  anywhere. Its `instance`, `name` and `user` are required. Its optional member
  `impersonate_service_account` names a Google service account that each pod's proxy impersonates
  with the pod's own credentials and signs in as. `user` must then be that account's IAM login:
  its email without `.gserviceaccount.com`. A pod under Workload Identity Federation for GKE
  needs this member, because its identity has no email address and so no Cloud SQL login. The
  paragraph "What a pod signs in as, and what a deployment grants for it" in
  [Selecting the store](https://github.com/cybermonklabs/legion/blob/main/docs/kubernetes.md#selecting-the-store)
  says when to set the member and lists what it needs. Its optional member `writer_audience`,
  which needs `impersonate_service_account`, is a workload identity provider's full resource
  name. With it, each pod's proxy impersonates the account with a token that only the pod's
  launcher reads, in place of the pod's own credentials, and the proxy's socket admits only the
  launcher and the role's Oh My Pi process. The paragraph "A token that only the launcher reads"
  in the same section lists what a deployment makes true for it, and the order to turn it on.
  Each kind refuses the other's key. An omitted `session_store` and `pvc`, the file store of
  earlier releases, are refused with the same line and its reason: an issue pod's disk is deleted
  with the pod, so a conversation kept as a file on it dies with the pod, and the next launch
  finds no session to resume, so the claim starts a fresh agent without that conversation. A kept
  volume does not change this: a reset or a suspension of the issue deletes that volume. Name the
  store and its key, and have the database reachable from the pods, before the daemon boots.
- **`nats_nkey_seed_file`** and **`nats_daemon_nkey_seed_file`** (optional) are the NATS nkey user
  seeds for the agents and for the daemon's own connection, each in a file only its owner can read.
- **`nats_daemon_service_token_file`** (optional) names the file of the daemon's own projected
  ServiceAccount token, which its NATS connection presents in place of a seed, as user `service`,
  to a hub whose connections the [Secrets Broker](/legion/broker/)'s NATS auth service admits.
  Mount the token for the broker's `BROKER_NATS_K8S_AUDIENCE`, for at most 3600 seconds, and list
  the daemon's account under a `daemon/-/*` entry of the broker's `BROKER_NATS_SERVICES`. The
  daemon reads the file again at each connect. The key outranks the variable
  `NATS_DAEMON_SERVICE_TOKEN_FILE`. Either one beside a setting of the daemon's own seed
  (`nats_daemon_nkey_seed_file`, `NATS_DAEMON_NKEY_SEED_FILE`, `NATS_DAEMON_NKEY_SEED`) refuses
  the start, naming both; the agents' seed stays allowed beside it. The daemon waits out a refusal
  of the token
  ([Configuration](https://github.com/cybermonklabs/legion/blob/main/docs/kubernetes.md#configuration)
  in docs/kubernetes.md).
- **`runtime.kubernetes.agent_secrets`** (optional) enrolls every pod with the
  [Secrets Broker](/legion/broker/): `url` is the broker, and `token_file` is where the daemon's own
  projected ServiceAccount token for the broker's audience is mounted. The daemon logs in with that
  token at every start and keeps logging in; no person approves it, provided the broker's
  `BROKER_SERVICE_LOGINS` names the daemon's ServiceAccount.
- **`runtime.kubernetes.setup`** (optional) is a command, as an argv, that every role, in its own
  namespaces, runs before each start of its Oh My Pi. It runs in the role's working directory with
  the role's environment, and its `git` answers `https://github.com` from the role's gh bundle:
  the role's own App token on every owner that App is installed on, with the role's own
  permissions, each reaching every repository that owner's installation holds, and the
  controller's read-only. Oh My Pi starts only once it exits 0; a failure is a failed launch, and
  its output is in the role's log. It may install an Oh My Pi plugin marketplace from GitHub. Such
  an install renames a directory in the role's home overlay, which stopped the pod's gVisor
  sandbox until legion-v19.18.1 mounted that overlay with `userxattr` (gVisor could not write its
  opaque mark on the renamed directory). For example:

  ```yaml
  runtime:
    kubernetes:
      setup:
        - /bin/sh
        - -c
        - |
          [ -z "${LEGION_CONTROLLER:-}" ] || exit 0
          cd "$HOME" || { echo "setup: cd $HOME failed" >&2; exit 0; }
          repo=acme/agent-skills marketplace=acme-skills plugin=agent-skills
          omp plugin marketplace remove "$marketplace" >/dev/null 2>&1
          if ! timeout 120 omp plugin marketplace add "$repo"; then
            echo "setup: omp plugin marketplace add $repo failed" >&2
          elif ! timeout 60 omp plugin install "$plugin@$marketplace" --force; then
            echo "setup: omp plugin install $plugin@$marketplace failed" >&2
          elif ! omp plugin enable "$plugin@$marketplace"; then
            echo "setup: omp plugin enable $plugin@$marketplace failed" >&2
          fi
          omp plugin marketplace remove "$marketplace" >/dev/null 2>&1
          exit 0
  ```

  This example skips the controller and exits 0 when a step fails, so a failed install stops no
  role.
- **`controller`** (optional) is who runs the project's controller: `operator` (the default), you,
  with `legion controller start`, or `daemon`, a pod the daemon launches and keeps running
  ([Start the controller](#start-the-controller)).
- Workflow limits, all optional: `linger_hours` (72), `production_check_hours` (336: how long an
  issue's production check runs, counted from its open, before its last look, 14 days by default,
  decimals allowed. The merge puts the issue in `verifying`, and the issue closes when its checks
  pass, as [the close](/legion/legion/concepts/#the-close) says), `pod_update_grace_minutes` (30: how many minutes after it opens a pod's
  update round ends and the pod is replaced, whatever the roles answered and unless the operator's or the controller's
  suspension holds the round, decimals allowed),
  `pod_update_max_open_rounds` (how many issues may hold an open pod-update round at once) and
  `pod_update_rounds_per_minute` (how many rounds one sweep opens), each a positive integer whose
  absent key is no limit at all, `stalled_tree_notice_hours` (6: how long a tree the daemon runs
  may be quiet — no issue of it moving and no agent of it stepping — before the project's
  controller is told once about that tree, decimals allowed; a tree with a role at work is never
  told, nor is one every quiet issue of which waits by design — on a person, on a `blocked_by`
  link, on its open children (before its first phase or in `awaiting_children`), or for a slot it
  needs and does not hold — while the project's line
  can still move — some issue of the project holds a slot and waits by no such rule, some claim of it is
  at work, or an issue of the line that waits on no other issue can start — nor, whether or not
  the line can move, one whose only quiet issues wait in `verifying` for the checks of their goal
  or gave their slot back to wait on work outside their tree: a `blocked_by` link to an
  unfinished issue of any project, or an open child the daemon has released. So a root that
  waits in `verifying` is never told, whatever else the project runs. Its tree is still told
  where an issue beneath it has stopped. A wait on a child an architect has not released is no such wait. Where
  the issue waited on is in this project and its own tree has stopped, that tree is told; a
  wait on a blocker no tree runs (parked, never admitted, in `icebox`) brings no stall notice,
  and the waiting issue stands in `admission.waiting`, its `waitingLine` kind `waiting_on_issue`,
  under `admission.blocked` and in the tick notice's `blocked` list.
  No value turns the notice off,
  so a deployment that wants fewer notices raises the number, to 596 at most),
  `review_round_cap` (3),
  `controller_wake_interval_seconds` (3600), and the supervision budgets `launch_failure_limit`
  (3), `prompt_failure_limit` (3) and `prompt_retire_limit` (2). `launch_failure_limit` also
  bounds the failed launches of one claim within an hour: a claim that reaches it is launched no
  more, and takes no turn of the wake pacing, until the oldest of them is an hour old, whatever the
  workflow retries, unless the agent comes up ready, a person or the controller retries the claim,
  or a person re-admits its issue, a move of it or its root back to `todo`
  ([Supervision](/legion/legion/concepts/#supervision)).
  `controller_wake_interval_seconds` also sets the period of the daemon's status repair, which
  puts back the Dispatch status of every issue it works whose status is not the status of the
  phase that issue stands in, so raising it to quiet the controller slows that repair with it.
- **`worker_wakes_per_minute`** (8) and **`worker_wake_burst`** (1) pace the wakes the daemon
  causes: the role processes it starts, and the tasks and notices it queues to wake a session that
  already runs. Each wake has its session read its whole context again, which the provider charges
  as uncached input: a mean of 576,083 tokens, a median of 493,636 and a ninetieth percentile of
  1,327,888. Without the pacing, a restart or a plugin wave puts all of that on one minute, and an
  Anthropic organization refuses the calls over its per-minute uncached-input cap. The rate is a
  ceiling, not the rate a wave keeps: each wake waits its turn and then a random part of up to one
  interval more, so a long wave sustains about two thirds of the rate, which is about 5 a minute at
  the default of 8. Each paced wake waits in one of two queues. The first holds the wake of a role
  that has an Envoy message waiting, which Envoy keeps for one hour, the relaunch of a role whose
  own process died, and the merger's start after an architect signs off an issue; the second holds
  every other paced wake, a later start of the merger in `merging` (a merge forward, a CI
  settlement) among them. The sign-off is recorded on the acceptance's step, and the task's first
  move into `merging` in that run takes it, so only that move's start of the merger is marked. The
  daemon stores the mark on the merger's claim, and it stands until the merger's session is ready
  or takes a turn, a later start of the merger runs, or the marked launch fails, its issue leaves
  the start or the claim retires, so a restart and a pause keep the merger in the first queue; the
  start a pause writes for the stopped launch keeps it only while the issue stands in `merging` on
  that start's work. A sign-off an earlier release made counts only where the store's records
  prove it outstanding; where they prove neither that nor its use, the merger's start gets no
  sign-off priority, though a waiting message or a charged death still puts it first, and the log
  names it at Warn (`workflow: the merger's start has no proved sign-off priority: ...`); each boot
  logs how many such sign-offs stand, zero included. At each turn the pacing
  lets out the head of the first queue, except that while both hold wakes the turn after three
  first-queue wakes in a row goes to the second, which so keeps one turn in four. No two wakes go
  out in one turn, so the queues change the order of a wave and never its rate. A launch that
  begins to wait writes `supervise: this launch waits for its turn in the wake pacing`, with its
  queue, the turns ahead of it, its due moment and both queues' lengths. The daemon's line
  `supervise: wake ran` names the `queue` each paced wake came from (`message` or `other`), the
  turns it waited (`turnsWaited`), the due moment it was given at its join (`dueAtJoin`), how much
  later than that its work started (`laterThanDue`, read as the work starts rather than at the
  pacing's let-out, and negative for a launch an operator ran before its turn), and the wakes that
  went ahead of it (`passedBy`) or left ahead of it (`leftAhead`) meanwhile; a wake of the first
  queue also names its `reason` (`sign-off`, `message` or `death`). A `catch-up` names the same
  fields, its work starting when the outbox publishes it. The line is a warning with
  `lateForMessage` for a message wake let out more than 45 minutes after the message that marked
  it. The arithmetic behind the defaults: 8
  a minute with a burst of 1 holds any
  minute to 9 paced wakes, which at the mean is 5.2M tokens, split over the two Anthropic
  organizations one gateway key reaches, against an acceptance bar of 8M an organization a minute.
  They also leave room beside the pod-update round rate: one round opening a minute costs up to
  about 3.4M, which with 5.2M of wakes and a median minute of about 0.55M is about 9.2M over two
  organizations. The rate is per daemon, so divide it when your contexts grow, and when two
  deployments run against one Anthropic organization. A rate of 0 turns the pacing off: nothing is
  paced then and no bound of this kind holds, which is what the repository's live proofs under
  `scripts/e2e` set. A rate below 0, a burst below 1 and a value that is not a whole number are
  each refused by name. What the pacing is holding right now is in the state's `wakesWaiting`
  ([Observe](#observe)).
- **`worker_backends`** (optional) runs a role on Claude Code instead of Oh My Pi:
  `worker_backends: {implementer: claude}`. Each key is an issue role or a role of `roles`, each value `omp` (the
  default) or `claude`. Claude Code runs the phase workers (`planner`, `implementer`, `tester`,
  `reviewer`, `merger`) under either runtime; the loader refuses `claude` for the architect, naming
  why, and refuses any other value. The controller always runs on Oh My Pi. A tmux daemon running a
  Claude Code role resolves `claude` from `LEGION_CLAUDE_PATH` (else `PATH`), the `bun` its MCP
  server runs on from `LEGION_BUN_PATH` (else `PATH`), and a built `packages/claude-envoy` from
  `LEGION_CLAUDE_PLUGIN_DIR`, and refuses to boot without any of them. A Kubernetes daemon
  resolves none of the three: the worker image carries the plugin and the `bun` it runs on at
  fixed paths, and Claude Code's pin but no Claude Code, whose licence grants no redistribution.
  Such a role's pod installs the pinned Claude Code at every launch, verifies it against the pin,
  and runs `legion claude-bridge -- claude -p …` with it in place of Oh My Pi; a fetch that fails
  or does not verify fails that launch, and the pod needs to reach the npm registry. Give that
  role its model route yourself, as you do Oh My Pi's: `ANTHROPIC_API_KEY` through `provider_keys`,
  and `ANTHROPIC_BASE_URL` and `ANTHROPIC_MODEL` in `runtime.kubernetes.pod.env`. The repository's
  `docs/deployment.md` ("Phase workers on Claude Code") and `docs/kubernetes.md` cover the rest.
- **`role_config_files`** (optional) gives one role Oh My Pi settings overlays no other role gets,
  for example a model fallback chain for the roles whose output a machine checks:

  ```yaml
  role_config_files:
    implementer: [/etc/legion-operator-roles/fallback.yml]
    tester: [/etc/legion-operator-roles/fallback.yml]
    merger: [/etc/legion-operator-roles/fallback.yml]
  ```

  Each key is a role (`architect`, `planner`, `implementer`, `tester`, `reviewer`, `merger`, or
  `controller` under `controller: daemon`), each value a list of absolute paths. The role's
  `PI_CONFIG_FILES` names them after the overlays every role names (`PI_CONFIG_FILES` in
  `runtime.kubernetes.pod.env`, or `runtime.tmux.pi_config_files`), so each outranks those; a role
  you leave out is told exactly what it is told without the key. The loader refuses an unknown
  role, an empty list, a relative path, a path named twice or one every role already names, and a
  role `worker_backends` puts on `claude`. Under Kubernetes each file must be in a mount of
  `runtime.kubernetes.pod.volume_mounts` (`legion config check` refuses one that is not),
  and the image probe reads each named role's overlays in the pod's mounts at boot, so a file the
  ConfigMap lacks, or one Oh My Pi cannot parse, stops the boot naming the role and the file, never
  that role's start. Under tmux boot and `legion config check` refuse a file the host does not have,
  and boot refuses one Oh My Pi cannot parse. The capability report's `model-fallback` row reads
  only the overlays every role names, so a deployment that turns fallback on for some roles alone
  records `capabilities.decided.model-fallback`. Only loading is per role: every role of a pod, and every pane
  under tmux, can read every role's overlay file, so never put a secret in one. Adding the mount
  to a running deployment replaces no issue pod: that drift drains, so no update round opens, and
  until an issue pod's idle release its roles are told the entries the pod was made with that it
  holds, and run without the new file; the issue's next pod mounts it. The controller's pod, which
  no round covers, is still replaced for a moved mount of a file its own `role_config_files`
  names: at the restart a running controller is reported stale at the boot's re-adoption and
  relaunched at once, uncharged, so its running turn is lost and it resumes its session in a new
  pod, and a controller pod with no role running is replaced at the first launch into it. So add a
  file for the controller when it is not mid-turn; no issue role loses a turn to it. The
  repository's `docs/kubernetes.md` ("Operator configuration") shows the overlay and its mount.
- **`worker_stall_backstop_hours`** (optional) is the daemon's own backstop under a worker whose
  turn has stopped: how long after a role's last recorded step the daemon ends the turn that step
  belongs to, so the task that turn was serving goes back to waiting and the session comes back
  and is sent it again. It is a mapping, the shape `worker_backends` and `role_config_files` give
  a per-role key:

  ```yaml
  worker_stall_backstop_hours:
    implementer: 6
    controller: 1.5
  ```

  Each key is a Legion role (`architect`, `planner`, `implementer`, `tester`, `reviewer`,
  `merger`, or `controller`) or a role of `roles`, each value a decimal number of hours, and `0` switches the backstop
  off for that role, which nothing else does. The last recorded step is the last the daemon
  received from that agent, or the turn's own start when nothing has come since the turn began; a
  claim whose record holds neither is judged from nothing and left alone, as is a claim in no turn
  and a claim in an open pod-update round, whose replacement that round owns. The stop re-reads
  the claim's own record before it acts, and charges nothing — neither a launch failure nor a
  death with work outstanding — so a worker it ends keeps its supervision budgets. The architect
  that owns the issue is told what the record held: how long the agent was silent, the bound it
  passed, when the turn began, and the call the record names, if any. The stall of a child's own
  architect is told to the architect above that child. A root architect's own stall is told to
  the controller as well only when the replacement failed that architect's claim.

  A role the file leaves out runs on twice its own worker's bound for a tool call no deadline
  judges — 8 hours for an implementer and a reviewer, 2 for every other role and the controller —
  so the worker acts first wherever it can act at all, and never on less than the floor under any
  bound you set: the whole stall ladder that worker's plugin runs, which on the shipped numbers is
  the shorter of the two, and which a bound below about 35 minutes makes the default itself. The
  ladder is the longest one of its calls can legitimately run — the larger of that bound and the
  hour the host clamps a deadline a call declares for itself to — plus the grace over it and the
  two gaps between the plugin's three recovery steps. The loader refuses a bound below it, naming
  the role and that arithmetic
  ([Troubleshooting](/legion/legion/troubleshooting/#the-daemon-will-not-start)), because the
  daemon cannot see that ladder running and a shorter bound would end a turn the plugin it backs
  up is still recovering, or a call still inside the deadline it declared for itself.

  Which calls that watch judges is the call's own business. One is overdue when it has been open
  past the deadline its arguments declared, or its tool's default where they declared none, plus
  the grace; a call no deadline judges — `eval`, whose deadline the host may pause, a call that
  declares 0, and a tool that takes no deadline, a subagent among them — is judged by the bound
  instead. An ordinary foreground shell call is judged by neither: Oh My Pi, as every Legion role
  runs it, hands such a call to its background job manager at 60 seconds (measured four times, at
  60.0 s), which closes the call's own record, and what runs on after it belongs to the session
  rather than to the call. The shell call this watch does reach is a `pty: true` one, which stays
  in the foreground and writes nothing at all after its start (measured twice, at 170 s and
  100 s); that is the shape the watch and this backstop were built for.

  The ladder's three numbers are no key of this file: the daemon reads them from its own
  environment and passes each one it holds to every session it starts, the controller's included,
  as one value for every role. `LEGION_STALL_CALL_BOUND_MS` is the bound for a call no deadline
  judges, whose default is the role's — 14400000 (4 hours) for an implementer and a reviewer,
  which wait inside one call on a subagent of their own, and 3600000 (1 hour) for every other role
  and for the controller — and `0` there switches that worker's call watch off altogether: no
  call of it is judged overdue and none of its recovery steps runs, and the daemon's own backstop
  then reckons its default and its floor from the role's default bound above, since a worker that
  runs no ladder leaves the daemon nothing to wait for.
  `LEGION_STALL_CALL_GRACE_MS` is the grace over a deadline a call declared for itself, 300000
  (5 minutes). `LEGION_STALL_STEP_MS` is the gap between the ladder's steps, 120000 (2 minutes).
  The worker checks its open calls every quarter of that gap, but never more often than once a
  second and never less often than every 5 seconds, so the default gap gives a check every 5 seconds.
  Four more variables of the same family set the worker's phase reminder rather than its call
  watch: `LEGION_STALL_REMINDER_MS` (300000, how long after a settle that earned a reminder the
  reminder is delivered), `LEGION_STALL_WAITING_MS` (900000, what a WAITING reply buys),
  `LEGION_STALL_RESUME_MS` (120000, after a resume, when the daemon answers that the claim owes
  work) and
  `LEGION_STALL_ARCHITECT_AFTER` (3: how many delivered reminders in a row change nothing before
  the architect is told, and never fewer than 2). A reminder goes out only while the daemon's
  record holds work open for the worker's role, and none goes out when the daemon's answer cannot
  be read: no variable changes that. Each of the six millisecond values is a whole number of 0 or
  more; a value that is not is ignored, the default stands, and the worker's log carries one
  `warn` line naming the variable.

The loader refuses any key it does not know, naming it, and refuses `omp_invocation` and
`omp_launch_prefix` under Kubernetes, since every pod runs the image's Oh My Pi.

**Every key in one place: `legion config reference --json`.** The command prints the loader's own
key table as JSON — one object per top-level key with its `name`, `default`, `required` and
`description`, and, under `nested`, the keys of the mappings that belong to it — and reads
nothing: no `legion.yaml`, no daemon, no cluster, so it answers anywhere the binary runs. JSON is
the one shape it prints, which is why `--json` is required rather than one choice among formats:

```sh
legion config reference --json | jq '.[] | select(.name == "projects") | .nested[] | select(.path | startswith("projects.<KEY>.experiments"))'
```

The [configuration reference](/legion/legion/reference/config/) on this site is built from that
output when the site is built, together with the example files the repository ships, so the page
and the loader can never disagree about a key.

## Pre-registering an experiment

Write this down before you move an experiment's `mode` off `off`, and keep it where the project
keeps its decisions. An experiment nobody wrote down before it ran is one whose result can be
chosen after it ran, and this fleet draws few enough units that the choice would decide the
answer. A pre-registration states seven things.

1. **The primary outcome.** One measure, named before the first draw, that the experiment is
   judged on: the share of issues merged with no fix by a person, say, or the median hours from
   an issue's start to its merge. Say how it is computed and which records it is read from. List
   secondary measures if you want them, and let none of them decide the experiment. Say which
   roles the arms reach (`roles`), and check that no reached role decides the outcome: where the
   task has those steps, a merge waits on the reviewer's approval and the architect's sign-off, and
   the tester's fail sends
   work back, so where the arm reaches those roles a merge rate or a count of review rounds is
   partly the treatment's own verdict, and a laxer reviewer reads as a better arm. Leave such
   roles out of `roles`, or choose an outcome no reached role decides.

2. **The unit it randomises, and whether mixing arms inside a tree is a danger for that
   outcome.** `unit: tree` draws once for a whole tree, so every issue of that tree runs in one
   arm. `unit: issue` draws for each issue, so two issues of one tree can run in different arms.
   Mixing inside a tree is safe when an arm cannot reach its siblings — an overlay that changes
   how one issue's implementer writes its own code, and nothing the tree shares. It is a danger
   when the arm can reach them: anything that changes what a role writes into the tree's spec,
   its branch, or its architect's context reaches the tree's other issues, so the control arm
   measures the treatment too and the difference you read is smaller than the true one. Where an
   arm can leak, draw for the tree.

3. **The smallest effect worth acting on.** The difference that would make you keep the arm, not
   the difference you hope for. Everything in part 4 follows from this number.

4. **The units each arm needs, at that project's measured volume.** The fleet runs about 2,200
   trees a month over four projects, and no tree belongs to two of them, so a project's volume is
   its own share of that. For one binary outcome at the tree level, a ten-point effect needs
   about 400 units in each arm, and a five-point effect about 1,600. Write the number your
   smallest worthwhile effect needs, and the weeks of that project's volume it takes to fill
   every arm to it. An experiment that cannot reach its number before the date in part 5 is one
   to widen — more projects, or a larger weight — or not to run.

5. **The date it stops.** A calendar date, fixed before the first draw. On that date read the
   outcome and set `mode: off`, which gives every new unit no arm and leaves every unit already
   drawn running as it was. Reading the numbers early and stopping because they look good is how a
   null result becomes a positive one, so if you will look early, say in the pre-registration what
   an early look may and may not decide.

6. **That the analysis groups by tree.** The issues of one tree are not independent draws: they
   share a repository, a spec, an architect and each other's work, so two issues of one tree
   carry much the same information as one issue does. An analysis of an issue-level experiment
   therefore groups by tree — a mean per tree, or a model with one random effect per tree — and
   never counts issues as if each had been drawn on its own, which would read a confidence it has
   not earned. A tree-level experiment is already one row per tree.

7. **The two ways an exposure can be wrong.** An assignment row says which arm a unit was drawn
   into. It does not promise the unit ran in that arm, and two things break the promise:

   - **A kept pod that does not hold the arm's overlay.** A launch into a pod the daemon keeps
     tells its role only the overlay files that pod can be shown to hold, so a pod built before
     the arm's mount existed starts its role without that arm's files, and the unit runs in
     neither arm: not the control, which names no file, and not the arm it was drawn into, whose
     file it cannot read. A pod that holds only some of the arm's files gives the role those, and
     the unit runs outside the arm too. Each launch that leaves out any overlay writes one warning
     (`the pod this launch keeps cannot be shown to hold these settings overlays, …`), and its
     `notCarried` field names each arm the role does not run in, as `<experiment>/<arm>`. Read
     `notCarried` in those lines and count the unit out of the exposure for that period.
   - **An arm the project's file no longer names.** The record keeps the arm, but a launch names
     only the files the file still holds, so from the moment the arm leaves the file its units load
     none of its files. Its `plan` is the one part that stays, since Legion reads each issue's
     group from the draw it recorded. So an issue of an arm whose `plan` is `default` still runs
     the project's default steps. Legion takes from its owner only a version that changes nothing
     but the text of its running task `default`. Take an arm out of the file only when the
     experiment is over, and record the date if you do it sooner, because every unit of that arm
     is unexposed to its files from then on.

A template to copy:

```text
Experiment: <name>            Project: <KEY>        Unit: tree | issue
Primary outcome: <measure, how it is computed, which records it is read from>
Roles the arms reach: <every issue role> | <the roles `roles` lists>; no reached role decides the outcome, because …
Mixing inside a tree: <safe, because …> | <a danger, because …; so the unit is the tree>
Smallest effect worth acting on: <points>
Units needed per arm: <n> (about 400 for ten points, 1,600 for five, at the tree level)
Weeks of this project's volume to fill every arm: <n>
Stops on: <date>     Early looks: <none> | <what one may decide>
Analysis: grouped by tree (<per-tree mean | random effect per tree>)
Exposure checks: kept-pod launches' notCarried arms from the launch log; the date any arm left the file
```

## Secrets and files

- **The operator token** authenticates `legion controller start`, `legion claims`,
  `legion project`, `legion intake` and `legion issue status <issue> <status> --sequence <last_seq>`
  from an operator's shell. Make one long random string in a file only you can read:

  ```sh
  openssl rand -hex 32 > operator-token && chmod 0600 operator-token
  ```

- **The Dispatch and Envoy tokens** go in the files `dispatch_token_file` and `envoy_token_file`
  name. The daemon hands each pod its own copy; no pod reads your files. With
  `dispatch_token_broker: true` in place of `dispatch_token_file`, the daemon trades its own pod
  identity at the secrets broker for a Dispatch token of its own, each role trades its pod's
  identity for one of its own session, and a launch into a pod that carries that identity carries
  no Dispatch token
  ([The daemon's own Dispatch credential](https://github.com/cybermonklabs/legion/blob/main/docs/kubernetes.md#the-daemons-own-dispatch-credential-dispatch_token_broker)).
  Under `runtime: kubernetes` with `runtime.kubernetes.agent_secrets.exchange_audience` set, you
  may leave out `envoy_token_file` the same way: the daemon presents the listener a broker token of
  its own, each role trades its pod's identity for one of its own session, and no launch carries an
  Envoy token
  ([The daemon's own Envoy credential](https://github.com/cybermonklabs/legion/blob/main/docs/kubernetes.md#the-daemons-own-envoy-credential-no-envoy_token_file)).
- **The providers Secret**, `legion-<project>-providers` in the namespace (`<project>` lowercased
  with everything but letters and digits removed, `legion-widgets-providers` here), holds, under
  `session_store: postgres`, the key `session_dsn_secret` names, with the session database's
  `postgres://…` URL; the keys `provider_keys` names; and `NATS_NKEY_SEED` (the agents' seed) when
  you use one. You create it; the daemon never does, and a key the kubelet cannot mount refuses
  the boot. Under `postgres` every pod mounts the session URL, so every agent can read it: give
  that login no rights beyond its own database.

## The model route

Legion names no provider, and no model but the `model` a role of `roles` names: how an agent reaches a model is yours. The repository's
`deploy/kubernetes/operator-route/` is a working example, rendered in the
[configuration reference](/legion/legion/reference/config/):

- `models.yml`, an Oh My Pi provider file whose API key is a command reading a mounted credential;
- `overlay.yml`, an Oh My Pi settings overlay that sets the model of each of Oh My Pi's model roles
  (`modelRoles`), holds every session to the route's models, and disables every provider the route
  does not use;
- `pod.yml`, the `runtime.kubernetes.pod` block that mounts both, and the credential, into every pod.

To stand it up:

1. Copy `models.yml` and `overlay.yml` into a directory of your own, and put your model endpoint's
   base URL in place of `${MODEL_BASE_URL}` in `models.yml`.
2. Write both into the ConfigMap `legion-operator-route` in the `legion` namespace:

   ```sh
   deploy/kubernetes/operator-route/apply.sh --context <kube context> <directory>
   ```

   `--context` is required, and the script names the cluster it wrote to. It refuses a
   `models.yml` that still holds the placeholder. It writes with a server-side apply that forces
   conflicts, so it takes the two keys over from a tool that wrote the ConfigMap before, and names
   that tool's field manager on stderr. A tool that still declares the ConfigMap acts at its own
   next apply: a forced one writes its copy back, and one without force fails on any key whose value
   differs and leaves yours. Either way, stop that tool declaring the ConfigMap first.
3. Put `pod.yml`'s contents under `runtime.kubernetes.pod` in `legion.yaml`, with your endpoint's
   token audience in place of `${MODEL_TOKEN_AUDIENCE}` and the ServiceAccount your pods run as in
   place of `${POD_SERVICE_ACCOUNT}`. `legion config check` refuses either placeholder
   unfilled.

Name every role Legion's agents use in `modelRoles` (`default`, `review`, `oracle`, `deep`, `smol`,
`slow`, and the rest the example names).
The task agents Legion's prompts dispatch take the models of `review`, `oracle`, `deep`,
`smol` and `slow`.
The daemon refuses to boot when one of those roles has no model, or its model's key does not work.
`smol` and `slow` left unset take the `default` role's model, which the daemon accepts.
Nothing refuses a missing `default`. An Oh My Pi session whose role names no model then starts,
silently, on one of Oh My Pi's built-in models.
Set every variable your route depends on in `pod.env`, which outranks a repository's own `.env`.

To change the model of one of Oh My Pi's model roles later, edit its line under `modelRoles` in your
`overlay.yml` and run `apply.sh` again.
Pods started after that use it; a running pod keeps its files until it is relaunched.
Those lines are Oh My Pi's model roles, not Legion's: every session of Legion's own roles runs on
`modelRoles.default`, and `review` is the model of the `@review` subagents, so no line of
`overlay.yml` moves one Legion role alone. To give one Legion role a model of its own (the reviewer
on another model family than the implementer, say), name under that role in `role_config_files` an
overlay that sets its own `modelRoles.default`: that role's `PI_CONFIG_FILES` names it after the
operator's overlays, so its `default` outranks theirs for that role alone. Under Kubernetes the file
must be in an operator mount, and an issue pod made before that mount has drifted: a role's overlays
are drift that drains, so the pod opens no update round for it and no launch replaces it, its roles
keep running in it on the overlays it holds, and the role stays on its old model until the pod's
idle release, when the issue's next pod mounts the file; the controller's pod alone is replaced for
it, at the restart where the controller runs and otherwise at its next launch (the
`role_config_files` item above, and `docs/kubernetes.md`, "Rolling it out").
A role whose settings name no model runs on the `default` line.
A role of `roles` that names a `model` runs on that `model` in `legion.yaml`, in place of the
`default` line.

## Check and start the daemon

Validate the file first. `legion config check` makes every refusal boot would make from the
configuration, the environment and the files it names, without starting anything, running a key
command or writing a file:

```sh
legion config check --config legion.yaml
# Config OK: project=WIDGETS design-gate-steps=spec
```

Then start it:

```sh
legion start --config legion.yaml
```

The daemon runs in the foreground and logs JSON lines to standard error. At every boot it checks
that Agent Sandbox is installed and runs the worker image's plugin load probe and capability check
in a probe Sandbox (`legion-probe-<project>-<digest prefix>`): the image's Legion plugin must
speak this daemon's contract and load with its Envoy plugin,
every agent's model must resolve, and every model key must work. Nothing restarts the daemon on its
own, so run it under a process supervisor you trust. `legion stop --config legion.yaml` stops it,
and `legion legions` lists the daemons registered on the machine.

The `legion` binary the daemon runs and the worker image must come from the same commit. The
image carries that binary, which embeds Legion's role prompts, at `/opt/legion/bin/legion` and
Legion's two Oh My Pi plugins at `/opt/legion/pi-envoy` and `/opt/legion/pi-legion`, so you can
take all three from the image you pinned:

```sh
image=ghcr.io/cybermonklabs/legion-worker@sha256:<digest>
id=$(docker create --platform linux/amd64 "$image")
docker cp "$id:/opt/legion/bin/legion" ./legion
docker cp "$id:/opt/legion/pi-envoy" ./pi-envoy
docker cp "$id:/opt/legion/pi-legion" ./pi-legion
docker rm "$id"
```

The binary is static and built for linux/amd64. Elsewhere, build `legion` from the same commit
with Go.

## Start the controller

The controller runs in one of two ways, as `controller` in `legion.yaml` says.
By default (`controller: operator`) it runs on your own machine, in your terminal.
Under `controller: daemon` the daemon launches it and keeps it running: as a pod in the cluster,
or as a pane under `runtime: tmux`.

### In the cluster

Set `controller: daemon` in `legion.yaml` (it needs `dispatch_url`) and restart the daemon. Under
`runtime: tmux` the daemon launches the controller as a pane in a window of its own, `controller`,
and supervises it the same way; the rest of this section is the Kubernetes runtime's.
It launches the controller at boot as an Agent Sandbox pod, `legion-<project>-controller`, with the
same model access as the workers and a volume of its own, which its Sandbox owns, relaunches it when it
dies, and resumes the same session, unless two launches of that session in a row end before it
finishes another turn, or the session is older than `controller_session_max_age_hours` (72 by
default) when the daemon relaunches it: then the daemon starts a fresh session instead. The
daemon's retry of a failed or retired controller also starts a fresh session when a name of the
recorded session is held for another claim, or for none. The daemon stops no live controller for
its age. You start nothing, and
`legion controller start` against this daemon is refused: one controller runs per project. Nobody
types into the pod: reach the controller through Dispatch (a message to its session on the Agents
page, a reply to an ask it opened, a mention) and read its session with
`kubectl logs <pod> -c controller`, its one container's log. A Send from the Agents page is
answered in the conversation that page shows.
`legion claims list` shows its claim.
Size its pod under `runtime.kubernetes.resources.controller`: with no requests it is the first pod
the kubelet evicts under memory pressure.
To hand the controller back to a person, set `controller: operator`, drop
`runtime.kubernetes.resources.controller` and `runtime.kubernetes.pod.controller_service_account` (the daemon refuses each of those keys unless `controller: daemon`)
and restart the daemon: at boot it stops its own controller's claim and releases the pod, deleting
the volume its Sandbox owned, and retires the claim with the session it recorded; you then start
the controller on your machine as below.
Switching to `controller: daemon` again relaunches the retired claim after the keeper's first
one-minute wait, on fresh budgets, in a pod with a new, empty volume: it resumes the session it
recorded, which the session database keeps, unless that session is older than
`controller_session_max_age_hours` or a name of it is held for another claim or for none, when it
starts a fresh one (above).

A daemon built before LEGION-592 cannot run against a database a `controller: daemon` daemon used:
it lists the controller's claim as an issue keyed `""`, which every agent's plugin refuses. So to
stop using the in-cluster controller, switch to `controller: operator` on this release rather than
rolling back the image. If you must roll back, do it in this order:

1. Remove `controller`, `runtime.kubernetes.resources.controller` and `runtime.kubernetes.pod.controller_service_account` from `legion.yaml`: the
   earlier release refuses each as an unknown key, and without them this release runs
   `controller: operator`. Restart this release once with that file. Do not skip this boot: only
   this release ends the stopped controller's registration. It is done when `legion claims list`
   shows `legion-<project>-controller` `retired`. If the boot is refused,
   stop and follow the refusal's entry in [Troubleshooting](/legion/legion/troubleshooting/).
2. Stop that daemon: the earlier release must not run beside it for the same project, and while it
   runs it still holds the claim in memory, so any write of that claim would put the row back.
3. `<project>` is your `project` lowercased with every character outside `a-z0-9` dropped
   (`project: LEGION` gives `legion-legion-controller`). Run
   `select token, state from claims where token = 'legion-<project>-controller';`, which must
   return exactly one row, `retired`; then
   `delete from claims where token = 'legion-<project>-controller';`, which must answer
   `DELETE 1`. Never delete by role: other projects' daemons may share the database. If either
   answer is anything else, do not start the earlier release.
4. Start the earlier release.

`docs/kubernetes.md` in the repository ("Daemon-launched controller") explains why.

### On your machine

The controller runs in your terminal as an interactive Oh My Pi session. It reads a small file of
its own, never `legion.yaml`; the repository's `deploy/kubernetes/daemon/controller.yaml.example` is
the complete shape (rendered in the [configuration reference](/legion/legion/reference/config/)):

1. Install Oh My Pi, then Legion's two plugins from the same image as the daemon
   (`omp plugin install ./pi-envoy && omp plugin install ./pi-legion`, copied out as above). Set
   `omp_invocation`, or `LEGION_OMP_PATH` to the absolute path of `omp`.
2. Copy the example, set `project` to the daemon's project and `daemon_url` to the daemon's API as
   your machine reaches it (through a port-forward or a tunnel if need be), and put the operator
   token, the Envoy token, the agents' NATS seed (optional) and a Dispatch token for the controller
   in files only you can read.
3. Start it:

   ```sh
   legion controller start --config controller.yaml
   # or, with the daemon behind a port-forward:
   legion controller start --config controller.yaml --daemon-url http://127.0.0.1:13370
   ```

The command checks the file and the plugins, reads the project's repositories from the daemon (the
controller is told them), fetches a fresh controller credential from the daemon
with your operator token, then fetches the review App's token for the controller's `gh` and keeps
it refreshed while the session runs (against a daemon with no GitHub App, it says so and the
controller's `gh` acts as nobody), and starts Oh My Pi in the foreground; its first turn runs the
controller's start procedure with nothing typed. Running it again replaces the previous controller.
Closing the terminal leaves the project without one, and the daemon logs
`controller not registered; run legion controller start` until someone starts it.

## Upgrade

1. **Pick the new image** and note its digest ([The worker image](#the-worker-image)), and take the
   `legion` binary and both plugins from it.
2. **Update `legion.yaml`**: set `runtime.kubernetes.image` to the new digest and run
   `legion config check --config legion.yaml`.

   **After the first upgrade to a release that takes each issue's repository from Dispatch,** a
   `legion.yaml` that still sets `projects.<KEY>.repo` is refused at load with
   `Unknown key "projects.<KEY>.repo": the daemon takes each issue's repository from Dispatch, …`.
   Upgrade Dispatch first, set the old `repo` as the project's default repository in Dispatch,
   then delete the key and upgrade the daemon: its first boot records each issue it already runs
   on the repository Dispatch resolves for it. An issue that resolves to none is logged and left
   without its repository, the daemon tries it again on its own, and each launch of it is refused
   until Dispatch resolves a repository for it.

   **After the first upgrade to a release without `review_workflows`,** a `legion.yaml` that still
   sets `projects.<KEY>.review_workflows` is refused at load with
   `Unknown key "projects.<KEY>.review_workflows"`, by `legion config check` and by the
   daemon's boot alike, so the daemon does not come up on it: delete the key before or with the
   image pin (an empty list is refused too).
   A review bot's red is now CI like any other, and it moves no phase.
   The daemon names it to the worker of the issue's phase, to the architect that owns the issue
   and, before `merging`, to the implementer; in `awaiting_children`, or in a tree that lingers,
   it tells nobody.
   Each decides whether to re-run it, wait for it or fix the code.
   The implementer answers each bot thread and pushes, and the bot runs again.
   Where the task has a review step, the implementer resolves the threads the reviewer names as
   accepted; otherwise, each thread it fixed or declined.
   Where the task has a review step, the reviewer also answers each bot thread, and a finding it
   cannot accept becomes its own.
   Where the bot's threads must be closed before a merge, make that the repository's own rule (a
   ruleset's "Require conversation resolution before merging").

   **After the first upgrade to the release where an issue's disk dies with its pod,** the
   `runtime.kubernetes` block must name a `session_store` that keeps sessions in a database, with
   that store's key — `session_store: postgres` with `session_dsn_secret` and the providers Secret
   holding that key, or `session_store: cloudsql-iam` with `session_database` — before the daemon
   boots: the loader refuses the file otherwise ([legion.yaml](#legionyaml)). Before rolling that
   change, follow
   [Copying file sessions before turning it on](https://github.com/cybermonklabs/legion/blob/main/docs/kubernetes.md#copying-file-sessions-before-turning-it-on).
   A later reaping of an older Sandbox-owned volume reads the retiring Sandbox's pod template.
   The providers volume's `OMP_SESSION_SQL_DSN` item under `postgres`, or the launcher's three
   Cloud SQL session flags under `cloudsql-iam`, proves that the Sandbox used the session database
   and permits the reap. Without either marker, it refuses when the matching claim records a
   session. To keep that session's contents, import it first. When `issue_close` already cleared
   the resume path, the importer finds the retained session id under the volume's sessions
   directory. Then run `legion claims forget-session` on the stopped claim with its recorded
   session id; only that clears the reap guard. Its next generation starts fresh, while the
   imported row remains in the database. An issue whose
   Sandbox still owns the volume of the earlier shape keeps it until its next launch, which deletes
   that Sandbox and the volume with it and starts the issue on a pod-owned disk, so stop each issue
   with its work pushed and start it again rather than letting a relaunch choose the moment. The
   repository's `docs/kubernetes.md` ("Cutting over to the pod-owned disk") has the procedure, the
   audit that finds any claim left behind, and what rolling the image back needs.

3. **Restart the daemon** with the new binary: stop it through your supervisor (or
   `legion stop --config legion.yaml`) and start it again. `legion restart <PROJECT>` does both in
   the shell it runs in, from the configuration the stopped daemon recorded. The new daemon probes
   the new image before it serves.

   **After the first upgrade to a release that counts the moves back by kind,** every issue starts
   at no counts: the migration fills none in from the past. An issue's counts add up to no more
   than its `pass`, which counts every move back, while its `rounds` counts review rounds alone,
   a conflict round included. They can add up to less, for example where a move was made while
   the daemon's request to merge the base forward onto the current head was open and not withdrawn,
   which raises `pass` and no pair, or where the issue was already in flight at the upgrade. A move
   at a head that only conflicts with its base raises its pair as any other. A hook of `hooks:`
   counts from the first move back after the upgrade.
4. **Running agents carry on.** The restarted daemon re-adopts every running pod and its session. A
   pod keeps the image it started with until it is replaced. A new image opens no update round and
   replaces no issue pod: an issue pod on another image keeps working, and a launch into it keeps
   it. The issue's next pod, made after the pod's idle release or after an update round opened for
   another reason replaced it, runs the new image, and each agent comes back on it in its own
   session. A release whose daemon can no longer serve an older pod raises the floor, and the round
   that the floor opens replaces each pod below it (`docs/kubernetes.md` in the repository,
   "Pinning a release that drops what a running pod still uses"). At a release that moves the
   daemon API contract, the daemon moves its own controller (`controller: daemon`) for you where it
   knows a plugin pair to install: it relaunches the controller at once onto the release's plugins,
   and that relaunch replaces the controller's pod when the pod runs another image. `legion config
   check` prints the gap that leaves it relaunching none. To install the release's plugins in a
   long-running agent, suspend and resume its claim:

   ```sh
   legion claims list    --config legion.yaml --operator-token-file operator-token
   legion claims suspend --config legion.yaml --operator-token-file operator-token --claim <token>
   legion claims resume  --config legion.yaml --operator-token-file operator-token --claim <token>
   ```

   An operator's suspension of an agent in a turn waits for that turn to land, at most
   `worker_stop_timeout_seconds`, and the cut-off task is re-sent on the resume. One that reaches
   a claim whose start is still running stops that start — which is charged nothing — and suspends
   the claim at once, rather than waiting out a launch that can take minutes. Every `legion
   claims` subcommand takes a `--wait`, one minute by default, that bounds the whole call: a call
   that reaches it is refused with a line naming the bound, and the daemon goes on with what it
   began under its own deadlines. Until the stop lands the hold lives only in the daemon's memory,
   so before restarting
   the daemon wait until `legion claims list` shows the claim `suspended`, not merely
   `suspensionHeld`. The resumed agent continues the same conversation. It comes back in the
   issue's pod where that pod is still there, with the workspace as the issue's roles left it. Let
   the agent push before you suspend it.

   **An operator's suspension holds until the operator resumes the agent.** The daemon keeps every
   role of an open issue live and idle between phases and while the root waits on a person, until an
   idle release of the issue's pod suspends them. A child that left the workflow and is set back to
   `todo` gets its own architect and the agent of its first step back, on their kept sessions, at
   its next first phase start, and each other role at the start of its phase. A claim whose session
   supervise's `forgetSession` has dropped comes back in a new session instead. The daemon suspends
   or ends claims when an issue leaves the workflow, when a claim moves to another tree, or, for the
   checking role, when a look of a production check ends. Project pauses, task stops, root agent
   exits, the controller's suspension, boot session-name conflicts and `fresh_session` also suspend
   claims. A phase start gives its task to that live claim. The daemon also suspends each live claim
   of an issue pod it releases as idle, and the next wake for that role resumes it. At boot the
   daemon resumes by rule a suspended worker that still owns its issue's phase and that the daemon
   suspended (`daemon` or `exit`), never one whose idle pod it released, which its role's next wake
   resumes, and never an agent the operator or the project's controller suspended: a start for an
   agent either of them holds waits instead, until a resume lifts the hold. The operator's resume
   lifts either, and the controller's only its own. A notice for a root's architect that the
   operator or the controller suspended waits until a resume lifts that suspension. A notice for a
   child whose own architect is suspended, whoever suspended it, goes to the architect above that
   child, unless the daemon only released that architect's idle pod, which the notice wakes. A drain
   therefore ends with the operator resuming every agent they suspended, one `legion claims resume`
   each; `legion claims list --json` names each one's `suspendedBy` (`operator`, `controller`,
   `daemon`, `exit`, `released` for one whose idle pod the daemon released, or `unknown` for one
   suspended before this release). A daemon suspension of a claim whose issue left the workflow
   waits for its current turn to finish, with no stop timeout: a child parked in Dispatch (`backlog`
   or `icebox`) stops its worker only once the worker's current turn ends, and a lingering tree's
   claims stay suspended until the tree is re-admitted.

   **After the first upgrade to a release that records `suspendedBy`,** every claim already
   suspended reads `unknown`. The next phase start, re-admission and the controller keeper
   resume those as before. The boot's own sweep does not, but a start already queued before the
   upgrade still resumes one at the first boot, as the earlier release would have. To keep a
   claim you drained before the upgrade held against every trigger, run `legion claims suspend`
   on it once the new daemon is up: that records the suspension as yours. Act only on the claims
   the state names as nothing will wake (`legion state`'s `claims nothing will wake` line, or
   `strandedClaims` in `--json`), and skip those you drained on purpose: resume a suspended
   architect, retry a failed one (`legion claims retry --claim <token>`, which relaunches its
   session with fresh budgets, or a new one once supervise's `forgetSession` has dropped it;
   `legion claims retry --failed` retries every failed claim, and a
   failed phase worker whose issue is held for its own role retries that phase), and bring a
   suspended phase worker back as [A tree does not move after a
   restart](/legion/legion/troubleshooting/#a-tree-does-not-move-after-a-restart) shows for its
   `suspendedBy`. A claim the state names `retired` takes no resume. `legion claims retry --claim
   <token>` starts it again, because the retry reaches a retired claim as well as a failed one:
   an architect is relaunched on its kept session, as above, and a phase worker whose
   issue stands in its phase has that phase started again (`--failed` passes over a retired
   claim). Otherwise it comes back on a workflow start, for example a start of the phase it owns
   or, for an architect, a start of its issue's run (its tree's admission for a root's, its child's
   first phase start for a child's own), as that page's `needsWorkflowStart` shows. Never resume
   or retry by hand a claim of a lingering tree or of an issue parked out of the workflow:
   re-admission or the issue's return to `todo` starts it.

   **Rolling back across this release.** The earlier daemon boots on this schema but never writes
   `suspendedBy`, so a value this release wrote survives the earlier daemon's own suspends and
   resumes, an operator's included. Before starting this release again, run against the daemon's
   database, with no daemon of the project running, where `<project>` is your `project` lowercased
   with every character outside `a-z0-9` dropped (`project: LEGION` gives `legion`). Never run it
   without the project filter: other projects' daemons may share the database, and their own
   operator holds would turn `unknown`.

   ```sql
   update claims set suspended_by = 'unknown' where state = 'suspended' and project = '<project>';
   ```

   The boot sweep then resumes none of the claims the earlier daemon left suspended.
5. **Restart the controller** with the new binary and plugins.

## Observe

- **Is it running?** `legion status <PROJECT>` reads the machine's registry and the daemon's
  health endpoint:

  ```text
  legion WIDGETS: running — pid 41210, port 13370, healthy, started 2026-10-03T09:12:40Z
  ```

- **What is it doing?** `legion state --config legion.yaml` prints a summary:

  ```text
  legion WIDGETS on http://192.0.2.10:13370 — schema 12, boot 7 started 2026-10-03T09:12:40Z (first boot 2026-09-20T15:02:11Z)
  admission: 3 issues hold a slot, cap 4, 2 waiting; 2 live trees; 9 issues
  slots: 3 of 4 in use (0 P0): 1 working (oldest 2026-10-03T10:12Z), 0 stopped, 1 person (oldest 2026-10-02T16:20Z), 0 issue, 1 idle (oldest 2026-10-03T09:30Z). Started work without a slot: 1 wait only for a slot (oldest 2026-10-03T09:58Z), 1 in all (oldest 2026-10-03T09:58Z). 2 holders rank below WIDGETS-14, which waits for a slot.
  P0: 0 of the 3 issues holding a slot are P0 and hold it outside the cap of 4; P0 bound none in force, none in legion.yaml; none set while the daemon runs
  rank: priority first, read 2026-10-03T10:00:00Z
  waiting line: 2
    WIDGETS-14 1 of 2, returned: Its work came back at 2026-10-03T09:58:11Z. It waits at P1, its own priority. It is 1st of 1 issue at P1 whose work came back, and it takes the free slots before the issues at P1 that have not started.
    WIDGETS-15 2 of 2, starting: It has not started. It waits at P1, its own priority. It is 1st of 1 issue at P1 that has not started, in Dispatch's delivery rank, and 1 issue at P1 whose work came back stands ahead of all of them.
  blocked on Dispatch links: none
  admission.held: none
  memory: 6 issues — 3 memory (random), 2 none (off), 1 none (random)
  plan-length: 4 issues — 2 control (random), 2 long (random)
  roots waiting on a person: 1, 0 answered and standing in the admission line — WIDGETS-9 waits on ask 7f3c2a10, unanswered
  open production checks: 1; the oldest, WIDGETS-12 #42 at 4b7d2a1, worked by the tester, look 1 woken by merge at 2026-10-03T10:15:02Z, next look 2026-10-17T10:15:02Z
  merge waits: 2; the oldest head, WIDGETS-11 #38, head 9c1f0be, GitHub said blocked, read 2026-10-03T10:40:11Z
  open update rounds: none
  agents in a tool call: 1 — WIDGETS-12 tester "bash toolu_01F3 since 2026-10-03T10:41:07Z"
  pending Dispatch status writes: none
  held lifecycle rows: none
  refused issue branches: none
  claims nothing will wake: none
  webhook App missing: none
  consumer legion-go-WIDGETS-dispatch: 0 waiting
  consumer legion-go-WIDGETS-github: 3 waiting, oldest 2s
  consumer legion-go-WIDGETS-wake: 0 waiting
  intake give-ups legion-go-WIDGETS-dispatch: 1 open, newest seq 48213
  intake give-up 412 legion-go-WIDGETS-dispatch notifications.dispatch.issue.WIDGETS-14.issue.updated seq 48213 gave up 2026-10-03T08:55:02Z after 1 deliveries (undecodable): Envoy envelope payload is not JSON
  ```

  The `refused issue branches` block names each issue whose branch row GitHub refused for good.
  Each line gives the row, what it wrote, the refusal's kind, when, and the row's error.
  Legion does not run that row again, starts the issue's roles without the write, and tells the
  owning architect once for each generation. A later row whose write GitHub takes clears the line.

  The `admission` line counts every issue that holds a slot, a root or a child, beside the cap.
  An issue takes a slot when the daemon starts it and gives it back as the admission rule says
  ([Admission and the `legion` label](/legion/legion/concepts/#admission-and-the-legion-label)).
  A tree of four issues holding a slot holds four of them, and `live trees` counts the trees that
  run whether or not any issue of theirs holds a slot.
  The regular cap counts only holders that are not P0: a P0 issue needs no free regular slot and
  starts outside the regular cap while below any P0 bound (the `P0:` line shows P0 holders and
  the P0 bound).

  The `slots` line under it says what each slot in use is spent on.
  After the slots in use and the cap, the line says in brackets how many of those holders are P0, `(3 P0)`, and `(0 P0)` when none is.
  A P0 issue holds its slot outside the cap, so the slots in use can be more than the cap: `160 of 157 in use (3 P0)` is 160 holders, 3 of them P0.
  A holder is P0 where Dispatch resolves its priority to P0, its own or the one it takes from the nearest issue above it that has one, and, with a Dispatch release that resolves none, where its own priority is P0.
  That is the count of `admission.p0Holders` and of the `P0:` line, so the three numbers agree.
  Each holder of a slot is counted in one state, the first of these five that is true of it.
  `working`: a claim of the holder is in a turn, a start of one of its roles is on its way, or a claim of it holds a task that no turn has taken yet.
  A start is on its way while the outbox holds it, whether a lane runs it, it waits to try again or a pause holds it, while a claim it started is not yet ready, and while a released pod is coming back for one of its roles that has not taken its first turn; a start of a claim that nothing will wake is not.
  `stopped`: its phase is held, or a claim of it is one that nothing will wake, which the `claims nothing will wake` line names.
  `person`: it is a tree root that waits on a person, on an ask or on its design gate.
  `issue`: it waits on another issue, an unfinished Dispatch blocker or an open child, and keeps its slot through the wait.
  `idle`: none of the four is true, and its last turn has ended or it has had no turn yet.
  A P0 holder is counted in one of them like any other, so the five states add up to the slots in use.

  The time after `oldest` is the earliest moment a holder of that count entered its state, in UTC to the minute.
  A `working` holder entered it at the start of its oldest open turn, else when its oldest start was queued or its pod was woken, else when its oldest pending task was queued.
  A `stopped` holder entered it at the start of its hold or of its stop, and a `person` or an `issue` holder at the start of its wait.
  An `idle` holder entered it at the end of its last turn, or at the moment it took its slot where that is later.
  A count prints no `oldest` when the daemon knows no such moment, which is the case for a state that began before the release that added this line.

  The second sentence counts the started work that waits without a slot.
  `wait only for a slot` counts the issues whose work came back, that hold no slot, and that `blocked on Dispatch links` does not name.
  `in all` counts every issue whose work came back and that holds no slot, an issue that still waits on a link among them.
  It also counts each started parent in `awaiting_children` that holds no slot, from the moment its wait on its children began.
  `wait only for a slot` counts no such parent, since its next start waits on its open children.

  The last sentence names the first issue of the waiting line that waits for a slot and for nothing else, as Dispatch's current delivery rank decision names it.
  A holder counts when that decision says that this issue ranks above the holder.
  A holder with no order against that issue does not count.
  It reads `The count of holders below the first waiting issue waits for Dispatch's delivery rank decision.` while no current decision orders the line, and `--json` then carries no `belowFirstWaiting`.
  Otherwise it reads `No issue waits for a slot.` when no issue of the line waits for a slot alone.
  When an issue starts or stops waiting for a slot alone, the decision is no longer current, and the daemon reads it again.
  `--json` carries the same reading as `admission.slots`, with the number of P0 holders as `p0`, and each holder's state and the moment it entered it on its slot (`state`, `since`).
  The controller's tick notice carries the reading as `slots`, and the `legion` tool's `read_state` summary prints the line.

  The daemon also holds the definitions of five signals that admission can read below P0, in `packages/daemon/internal/signals`.
  Admission by signals is off: the daemon gives its admission pass no reading of the signals, so the pass admits below P0 under the cap, and no line of `legion state` prints a signal.
  Each signal is computed at a moment from what the daemon records, and a signal that has no record at that moment, or no limit, holds no start.
  Lower is better for each, and a signal holds a start where its value is at or above its limit.

  - `idle`: the share of the slot holders whose state is `idle` and whose idle time began at least d before the moment, where d is one hour by default (`signals.DefaultIdleAfter`).
    The holders it counts are among the `idle` count of the `slots` line, and `legion state --json` gives each one as a slot whose `state` is `idle`, with its idle time as `since`.
    With no holder, the share is 0.

  - `queue`: the larger of two waits in the merge queue, in hours: the median wait of the project's pull requests that left the queue in the 6 hours before the moment, and the wait so far of the pull request that has been in the queue longest.
    A wait runs from the entry of a pull request into the queue to the merge or the removal that ends it, so a removal and a new entry are two waits.

  - `provider`: the share of the project's limit that its uncached input tokens used in the last whole minute before the moment, over the limit in force in that minute.
    The provider's refusals hold no start.

  - `kills`: the number of the memory guard's kills of the project's issue pods in the hour before the moment.

  - `approvals`: the number of open asks, approval requests among them, that wait on the project's default assignee at the moment.
    An ask waits on the person it is asked of, else on its issue's assignee, else on the project's default assignee.

  A limit is legal where it is above 0 and at most 1 for `idle`, at most 168 hours for `queue` and at most 10 for `provider`, and where it is a whole number from 1 to 1,000,000 for `kills` and `approvals` (`signals.CheckLimit`).
  When admission by signals is on, an admission pass that is not the controller tick's starts an issue below P0 while each signal that has a limit is under it and the holders below P0 are fewer than the cap, which is then a ceiling only (`signals.Decide`); the tick's pass starts no issue below P0.
  A P0 issue starts outside the cap as it does now, and no pass takes a slot from a holder because a signal is over its limit.

  The `rank:` line reports the setting and when the daemon last read the decision from Dispatch.
  If the daemon cannot use the decision, that line gives the reason instead.
  The `waiting line` block lists `admission.waiting`.
  Dispatch decides its bands: priority bands under priority first, or one band under board rank alone.
  Within each band, returned work stands before new starts, oldest first.
  Dispatch orders new starts within the band.
  The daemon passes over an issue that still waits on another issue.
  The daemon starts no issue from the line without a current decision.
  The one exception is a Dispatch with no delivery-rank route, a release before the reader release.
  There the `rank:` line gives `Dispatch has no delivery-rank route: it runs a release before the reader release`, and the daemon starts the line in the order it used before the reader release, priority first.
  Each such read logs `delivery rank fallback` with the project, and each issue's reason says that Dispatch serves no delivery-rank route, so the line takes the order before the reader release.
  Each line gives the issue's key, place in the list, part and reason.
  The block names ten issues at most and then `and <N> more`, because a busy deployment
  queues hundreds of them; `--json` carries the sentence of every waiting issue. It reads
  `waiting line: none` while nothing waits, and
  `waiting line: the daemon sent no reasons at this caller's contract` where the daemon served
  this caller no sentence at all, which is what a daemon older than the sentence serves.

  Before deploying a release that changes the delivery rank setting, run `legion rank-readers --since <deploy-time>`.
  Give the deploy time of the reader release in RFC 3339 format.
  Use a Dispatch bearer that can list all configured projects.
  The command reads `dispatch_url` and `dispatch_token_file` from `--config` unless you supply `--dispatch-url` and `--dispatch-token-file`.
  Continue only if the command prints `CLEAR`.

  **The experiment lines.** There is one per experiment the project declares, counting the issues
  drawn each arm of that experiment under each mode it was drawn in:
  `memory: 6 issues — 3 memory (random), 2 none (off), 1 none (random)` above. Each count reads
  `N <variant> (<mode>)`, the arm's own name and the mode in force when that unit was drawn;
  `none` stands for the empty variant a draw under a mode gives, which is what an experiment at
  mode `off` draws. A unit a hand-over settled at no arm, because the tree it left held no row
  for the experiment, records no draw and is counted in no line, as its `memoryGroup` is absent
  for the `memory` experiment; `--json` still shows its row. The counts
  of one line are in the order of the name they print and then of the mode; the lines are in the
  order the daemon declares the experiments, which is the `memory` block's experiment first and
  then the order `projects.<KEY>.experiments` names the rest in. A project that declares
  `experiments.memory` writes no `memory` block, so its `memory` line stands at that experiment's
  own place in the `experiments` order. An experiment no issue holds yet is `none` after
  its name. Every project declares the `memory` experiment, a project that writes neither the
  `memory` block nor `experiments.memory` declaring it at mode `off`, under which every new tree
  is drawn at no arm, so such a
  deployment reads a `memory` line too — `memory: none` until a tree is drawn, and counts of
  `none (off)` after, which is the line such a deployment read before any experiment was
  declared.
  The lines count issues rather than the trees a tree experiment is drawn for, because each issue
  in the state carries every answer that applies to it: its tree's for a tree experiment and its
  own for an issue experiment, so one count serves both kinds. A count of trees would fit a tree
  experiment alone, and even there it would not count draws: a child handed over as a tree of its
  own takes its old tree's draw verbatim, so two trees hold one draw.
  A daemon older than contract 141, which is the daemon the documented rollback leaves, serves
  no `assignments`, so the `memory` line counts an issue that carries none from its
  `memoryGroup` and `memoryDrawMode`, wherever `memoryGroup` is set, and reads as the
  earlier release's own `legion state` prints it.

  **The same answers in `legion state --json`.** Each issue carries `assignments`, one
  `{experiment, variant, mode, drawnAt, plan?}` per answer that applies to it, in that same declared
  order and then any experiment the file no longer names, in the order of their names; the
  declaration each answer of a declared experiment was drawn from is in the settings, under
  `settings.projects.<KEY>.memory` for the block's experiment and
  `settings.projects.<KEY>.experiments` for the rest. An issue carries its tree's answer for a
  tree experiment and its own for an issue experiment, `drawnAt` is absent where no draw was
  made, `plan` is the group the arm set at the draw (`owner` or `default`), which the issue keeps
  whatever the file says later, and is absent where the arm set none, and the key itself is absent
  from an issue no experiment holds an answer for. The three
  fields the `memory` experiment fills — `memoryGroup` (`memory` or `none`), `memoryDrawMode`
  (the mode in force at the draw) and `memoryDrawnAt` — are still on every issue and answer
  exactly as they did, absent together where nothing was drawn for that tree. Read
  `assignments` for a measurement: no other field of an issue in the state names its answer for
  a declared experiment that is not `memory`.
  Dispatch holds that answer too where the draw put the issue in the experiment's group, by an arm
  that sets `plan`: each step record of the issue names the experiment and the variant, so
  `dispatch steps --issue <KEY>` prints `Experiment <experiment>: variant <variant>.` above its
  runs, the issue's **Steps** tab shows that line, and `dispatch plans --project <KEY>` ends the
  issue's line with `variant <experiment>/<variant>`.

  The `roots waiting on a person` line counts the roots in phase `awaiting_person`, each holding
  the slot it took when the daemon started it, how many of them a person
  answered and the published line still names — each standing within its band of Dispatch's delivery rank,
  among the issues whose work came back, oldest first, until the pass that resumes it — and each by key
  with what it waits on (`none` when no root waits). A daemon older than contract 58 serves no
  `waitingLine`, so that count reads 0 against one, which is the true answer for a caller that
  cannot see the line, and a root of another Dispatch project, whose line this daemon does not
  publish, is counted by nobody. An
  unanswered one is in `admission.active` and in no line; an answered one is in both lists until
  the pass that reads the answer resumes it, so this line is where the wait itself is named.
  While an answered root stands in the line, nothing is sent to its architect about the wait:
  the `waitingLine` of the root's own issue, with the daemon's sentence in it, is the whole of
  what is recorded, and the daemon resumes
  the architect itself on the pass that reads the answer, taking no further slot for it.

  The `open production checks` line counts the production checks still open and names the
  oldest: its pull request, merge commit, the role working it, which look it
  is on, what woke that look (`merge`, `check wake` — the time the checking agent named for
  itself, or the retry of a look nobody reported — or `bound`) and when, and when its next look
  is due (`none` when no check is open).
  The role is on the line because a check opened before the release that gave the project
  `production_check` is worked by the implementer, and one opened after it by the role that
  setting names.

  The `merge waits` line counts the review rounds whose approved head waits on GitHub's merge
  state and names the oldest head: its issue, its pull request, the head, and what the record holds
  of the daemon's last read of that head (`merge waits: none` when no round waits). The part after
  the head reads one of four ways, each saying what the record holds; only a reading with a state
  on record says `GitHub said`. `GitHub said blocked, read 2026-10-19T09:00:00Z` is the state GitHub
  gave for this head and the moment of the daemon's read that gave it. `GitHub said blocked, read
  time not recorded` is a state GitHub gave for this head with no moment of the read beside it:
  the time is what is missing, never the read, and the daemon's next read of the pull request
  records it. `read 2026-10-19T09:00:00Z with no merge state` is a read of this head whose answer
  carried no merge state, which is rare. `no read recorded for this head` says the record holds no
  read of this head yet, and the daemon's next read of the pull request fills it. The line says "the oldest head" because that is
  what it is oldest by: the head that has stood longest, the smallest `headUpdatedAt`, and not the
  round read longest ago, although the read is the only moment the line prints — the wait an
  operator acts on is the one a head has sat through.

  The `agents in a tool call` line names every working claim whose agent is in a tool call the
  daemon has seen the start of and no end of: how many, and each by issue and role with the tool,
  the call id the stream's start and end frames pair by, and when the daemon received that start
  (`none` when no agent is in one). A retired or suspended claim keeps the call it was last in on
  its record, and the line leaves it out, since no turn of that claim is in flight. It is the
  shape a stalled turn leaves behind, which is what `worker_stall_backstop_hours` above acts on,
  so a call that has been open for hours is the one to look at. The call's arguments are in no
  column of this surface or any other: the daemon keeps their length and a fingerprint alone,
  because a shell command routinely holds a credential. The project controller's claim is on no
  issue and so on no part of this line; `legion claims list` prints each claim's open call in the
  same shape, in its last column, the controller's included.
  A shell command Oh My Pi backgrounded (a plain one still running after about a minute, or at
  once when a message is steered into the turn) is an ended call here while its process runs on:
  `none` says no agent is parked in a call, not that nothing runs on its machine.

  The `refused issue branches` block names each issue whose branch row was refused for good.
  Each line gives the row, what it wrote, the refusal's kind, when, and the row's error.
  The block says none when none stands.

  The `webhook App missing` lines name each served repository Dispatch's GitHub App is not known
  to be installed on, one line each with why (`webhook App missing on <repo>: <reason>`), or say
  `none` ([The project's repositories](#the-projects-repositories)).

  The `wakes waiting` line appears only while the daemon's pacing is holding a wake
  (`worker_wakes_per_minute`, above): how many wait, and
  each by claim token with the kind of wake it is — `launch`, a role process about to start;
  `plugin-refresh`, the relaunch of a session whose plugin speaks an earlier daemon contract, which
  the daemon replaces at that one wake and asks nothing of first; `catch-up`, the notice a start
  writes to an architect that is already running — and the
  pacing's estimate, at the read, of the moment it lets that wake out, by its place in the queues
  (`wakes waiting: 2 —
  legion-widgets-widgets-12-implementer launch due 2026-10-03T09:13:08Z; …`). A waiting wake
  holds a place and no moment of its own. A change to the queues or to the pace can move that
  moment earlier or later, so two reads can name two moments: for example, a wake ahead of it in
  its own queue that leaves moves it earlier, and a wake that joins and is let out ahead of it
  moves it later.
  Nothing else waits outside a restart, a re-admission or a stale-plugin wave, which is why an
  ordinary read has no such line.
  It is what says whether a wave is still going out, and the latest `due` of its paced wakes is
  the pacing's estimate of when the last of that wave goes.
  A launch the daemon holds out of the pacing because its claim's launches failed
  `launch_failure_limit` times within the hour is not on the line: it holds no place and takes no
  turn. Its claim's `wake` in `legion state --json` names it as `launch-held`, with `dueAt` the
  moment the oldest of those failures is an hour old, when the daemon launches the claim again; a
  retry by a person or the controller (`legion claims retry`), or a person's re-admission of the
  issue, launches the claim sooner.

  The plain line does not say how much of a stale-plugin wave is still to come, and the JSON body
  does: `legion state --json | jq .claimsToRefresh` is how many sessions the lane still has to
  relaunch onto this daemon's plugin.
  The lane holds at most one minute of the pacing at a time, so its `plugin-refresh` wakes are the
  share of that count the pacing holds now, not a second number beside it: a claim keeps its place
  in the count until the wake it is reserved for has run.
  It is 0 whenever no session is on an earlier plugin, which is every moment but the minutes
  after a boot onto a new plugin contract.

  The `consumer` lines are the lag of the daemon's durable consumers on the
  `ENVOY_NOTIFICATIONS` stream: `legion-go-<project>-dispatch` (Dispatch's issue events),
  `legion-go-<project>-github` (the GitHub events of the project's
  repositories) and `legion-go-<project>-wake` (the Envoy listener's wake reports). Each says how
  many messages wait for the consumer, delivered and not yet handled or not yet delivered, the
  events the daemon will acknowledge without acting on included, and how long ago the oldest of
  them was stored (`oldest unknown` when that message could not be read). A message is handled
  once the daemon acknowledged it, or terminated it once it gave the message up; a message put
  back to retry is not.
  `STALLED: none handled for <d>` ends the line when messages wait and the daemon has handled
  none of that consumer's for 60 seconds, since the last it handled (named) or, before the first,
  since the daemon started. `unavailable: <error>` names what NATS did not answer in time (two
  seconds for the consumer, one of them for its oldest message), or refused: alone on the line
  when the consumer's info could not be read, since nothing else is known then. A daemon with no
  workflow prints `durable consumers: none`.
  [GitHub events wait](/legion/legion/troubleshooting/#github-events-wait) says what each means
  and what to check.

  The `intake give-ups` lines count, for each durable consumer, the messages the daemon gave up on
  that no replay or discard has closed, with the newest stream sequence among them: that sequence
  is the `--through-seq` with which `legion intake replay` and `legion intake discard` take all of
  them ([below](#replay-or-discard-a-message-the-intake-gave-up)). Under them each of the ten
  newest give-ups has a line: its record's id, which `--give-up` takes, its consumer, subject and
  stream sequence, when the daemon gave it up, after how many deliveries and why, and the first
  line of its last error. With none open the one line reads `intake give-ups: none`.
  [A message the intake gave up](/legion/legion/troubleshooting/#a-message-the-intake-gave-up)
  says what each reason means and what to do.

  `--json` prints everything the daemon records: `admission` (`cap`, `p0Holders` how many slot holders are P0 and outside `cap`, `p0Bound` the P0 bound in force with configured and live values, `active` the issues holding a slot, `waiting` the issues in the line, `trees` the roots of the live trees, and `blocked`), each
  issue under `issues` with its `phase`, `status`, `tree` (the root of its tree), on a root
  `treeRuns` (true when the root's tree runs: its lifecycle is open, the root does not linger, and
  the root does not wait in the line for its tree to open), `repo` and `defaultBranch`, `holdReason`,
  `priority` (the issue's own Dispatch priority, 0 for P0 to 3 for P3, or null for none; absent on an
  issue the workflow does not record, and absent, with the `priority` of each member of the line
  below, for a caller below contract 250), `resolvedPriority` (the priority Dispatch resolves for
  the issue, 0 to 3 or null; absent when Dispatch sent none), `priorityFrom` (the issue key
  `resolvedPriority` comes from; absent when own or none),
  `architect` and `workers` (each claim's `state`, and on the implementer `backwardMoves`, one
  count for each kind of move back the issue has made, keyed `<from>-<to>`, left out where it has
  made none), `pullRequest` (`repo`, `number`, `head`, `state`, `mergeState`, `reviewDecision`),
  `designGate` (`currentVersion`, `approvedVersion`) with `gatedSteps` beside it
  (one entry per gated step: `step`, `artifactId`, `currentVersion`, `approvedVersion`, `status`
  — `unregistered`, `waiting`, `approved`, `changes_requested`, `open_on_basis` or
  `pending_on_basis` — `changesReason`, and on the last two words `basis`: the ancestor `issue`,
  its `artifactId`, the `version`, and `approver` and `approvedAt` for an approval or `askId` for a
  request; `open_on_basis` is a step open on a person's approval of an ancestor's document, and its
  `approvedVersion` is the root's version that its architect registered, which no person approved;
  `pending_on_basis` is a step closed until a person approves the ancestor's version that the open
  request names; a pod whose plugin is older than these fields gets no `treeRuns`, and no
  `gatedSteps` on an issue with a step on a basis), for a root in `awaiting_person`
  `waitingOn` (`kind` `ask` with its `ask`, or `gate` with `gateVersion` and `artifactId`; `since`; and
  `answeredAt` with `answeredBy` once it was answered), for an issue `admission.waiting` names
  `waitingLine` (`place`, 1 being first in the line, and `length`, the line's length at this
  read; a daemon below contract 58 serves none), beside which the line's own members say where
  that place came from and what it means for the slot the issue waits for:
  `part`, `returned` for an issue whose work came back or `starting` for one that has not
  started; `kind`, `returning`, `answered`, `queued_root`, `first_phase` or `waiting_on_issue` (a started
  issue that gave its slot back to wait on another issue,
  [Admission and the `legion` label](/legion/legion/concepts/#admission-and-the-legion-label)).
  `priority` gives the band under priority first: 0 for P0 through 3 for P3, or null for none.
  Under board rank alone there is one band, and `priority` is absent.
  `partPlace` and `partLength` count within the same band and part.
  `holdsSlot` is true when the issue already holds an admission slot.
  Returned work carries `since`, when it came back.
  A new start carries `ownRank`, its own board rank, and `rootKey`, its tree root.
  `reason` is the sentence the block above prints. Beside them, on every issue that is not working now,
  `why`, one answer with a `state` — `claim_stopped`, a claim nothing will wake; `waiting`, an issue
  in the admission line, a merged issue in `verifying` whose close waits, or an issue of `admission.active` whose next change's start waits for the head its last pull request merged; `blocked`, a Dispatch link or an open child below it; `unlisted`, an issue the record
  holds in the workflow that stands in none of the three lists — and a `reason` sentence; an
  issue holding an admission slot carries no `why` unless it also stands in `admission.waiting`
  or `admission.blocked`, a stranded claim names it, or its next change's start waits for the
  head its last pull request merged: an answered root reads `waiting`, a next change whose record
  names no merged head reads `waiting` until the record names the merged head (a merge recorded with its head, or GitHub's answer written onto the merge snapshot) or its start at the branch has run, and an issue at work whose
  worker runs, one `held` and a root whose ask a person has not answered yet, which `waitingOn`
  answers for, read nothing. Neither does an issue the record does not hold in the workflow. A caller from a pod whose claims record a contract below 85 is
  served every issue without `why`, and the `waitingLine` of each member of the line with its
  `place` and its `length` alone, and no `partPlace`. Then, for a closed
  issue whose
  production check is open, `check` (`repo`, `pullRequest`, `mergeCommit`, `openedAt`, `role` —
  the role the check recorded as the one that works it — `looks`,
  `lookOpen`, `lastWake` with its `kind`, `detail` and `at`, `nextWakeAt`, when the next look is
  due, and `last`), the
  `controllerLocator`, `pendingStatusWrites`,
  `heldOutboxRows` ([An issue's stop or start waits behind its own launch](/legion/legion/troubleshooting/#an-issues-stop-or-start-waits-behind-its-own-launch)),
  `strandedClaims` ([A tree does not move after a restart](/legion/legion/troubleshooting/#a-tree-does-not-move-after-a-restart)),
  `wakesWaiting` (each wake the pacing holds until its turn, in claim order: `claim`, `issue`,
  `role`, `kind` and `dueAt`, the pacing's estimate, at the read, of the moment it lets the wake
  out, which a later read can name earlier or later; an array, never null, and empty at every
  moment outside a wave; a launch held out of the pacing for its claim's failed launches is not
  in it, and its claim's `wake` names it as `launch-held`, with `dueAt` the moment that hold
  ends),
  `repositories` (`live`, one entry for each repository the project's live records name, sorted:
  its `repo`, as the records keep it; `servedAs`, the other name of its `repository_renames` pair
  where the daemon calls GitHub under that one; `apps` — `{"implement": bool, "review": bool}`,
  each role App's installation on it, once GitHub answered both reads; `readError`, why GitHub's
  last read did not name it; and `cache`, its repository cache under the Kubernetes runtime, each
  left out while it holds nothing — `withoutWebhookApp`, `{repo, reason}` for each of those
  repositories Dispatch's GitHub App is not known to be installed on, in `live`'s order and in
  contract 152's shape, the block's one report of the webhook App, which `legion state` reads its
  `webhook App missing` lines from, this release's and one of contract 152's alike — and `caches`,
  the caches of repositories no live record names, each kept until its `retainedUntil`; a plugin
  of an earlier contract is served the block in the shape it reads),
  `consumers` (each durable consumer's `name`; `waiting`; `oldestAt` and `oldestAgeSeconds`, the
  stream time of the oldest waiting message and its age in whole seconds, both null when nothing
  waits or that message could not be read; `lastHandledAt`, null before the first; `stalled`; and
  `unavailable`, present only when a NATS read failed),
  `intakeGiveUps` (`consumers`, each consumer with an open give-up as `name`, `open` and
  `newestSeq`, and `newest`, the 50 open give-ups given up last, latest first, each with `id`,
  `consumer`, `subject`, `streamSeq`, `storedAt`, `eventId`, null for a message that did not
  decode, `deliveries`, `gaveUpAt`, `reason` and the first 300 characters of `lastError`; both
  lists empty, never null, while none is open),
  `settings` (the daemon's resolved `legion.yaml` — `review_round_cap`, `worker_boot_timeout_seconds`,
  `hooks` with each hook's `name`, `on`, `moves`, `every`, `roles` and `prompt_file` but never its
  words, and the rest as the daemon runs them — with every credential, credential source and credential
  file path left out, and a URL with userinfo shown as its scheme and `[a URL with credentials]`), and `agentSecretsLogin` when the
  broker is configured:

  ```sh
  legion state --config legion.yaml --json | jq '.issues["WIDGETS-12"] | {phase, status, holdReason, pullRequest, designGate, gatedSteps}'
  ```

- **The daemon's log** (standard error) names every launch, death, refusal and relaunch; the lines
  [Troubleshooting](/legion/legion/troubleshooting/) quotes are the ones to search for.
- **Dispatch** shows each issue's status, the architect's questions and messages, and the
  controller's daily report on the project's `Legion daily report` issue.
- **The controller's terminal** is where the controller says what it did each turn. You can type to
  it at any time; a message from you is always handled first.
- **The cluster** shows each issue as a Sandbox and a pod labelled with its tree and issue, with one
  container, `roles`, whose log prefixes every line with its role:

  ```sh
  kubectl -n legion get sandboxes,pods -l legion.dev/tree=WIDGETS-12
  kubectl -n legion logs <pod> -c roles | grep '^implementer: '   # that role's launcher, its shim and Oh My Pi
  kubectl -n legion logs <pod> -c workspace-init    # the workspace provisioning
  ```

### Read a wait on a delivery issue

From a worker's shell, run `legion tree-waits` with the root issue, the issue that carries the next usable result, and the Dispatch comment that records that result.
The comment must belong to the root or the delivery issue.
The command reads up to 12 issue records per membership check, including the starting issue, to bound the number of requests.
If it reaches that limit before finding the root, it reports `unknown` and explains why.

```sh
legion tree-waits WIDGETS-12 WIDGETS-13 \
  dispatch://WIDGETS-13/comment/ace2045a-ae93-4318-ae9a-e76a567631a1
```

The command prints JSON with source links and read times.
It uses the worker's existing Dispatch and GitHub clients and writes nothing to either service.
It reports open direct prerequisites recorded on the selected delivery issue.
Pass `--pr https://github.com/OWNER/REPO/pull/NUMBER` to check an unfinished delivery issue's pull request.
The command reads GitHub only if it verifies the delivery and comment, reads all direct prerequisites, and finds none open.
It checks for a merge conflict and for a pending check that a ruleset on the base branch requires from a named GitHub App.
It does not read classic branch protection.
Select the pull request that delivers the result, not a newer pull request for the same issue.
Use a pull request on the issue's Legion branch in its resolved repository, or one listed in the issue's external links.
If the branch names another issue, the command reports `unknown`.
Without `--pr`, the command does not read GitHub.
Use `--compare <issue>` to check recorded direct links to another issue in the same tree.
`unknown` means the sources did not establish a wait, not that the issue is clear.
The command does not infer indirect waits or verify production delivery.

## Take a tree out

From an operator's shell, `legion issue status` sets a root's Dispatch status through the daemon, as
the controller does through its `legion` tool's `set_status`. Read the issue first, decide on that
reading, and pass its `last_seq` as `--sequence`:

```sh
dispatch api --path /api/v1/issues/WIDGETS-12 | jq '{status, last_seq}'
legion issue status WIDGETS-12 backlog --sequence <last_seq> --config legion.yaml --operator-token-file operator-token
```

The daemon writes the status at that sequence, so it does not write over a change that Dispatch
recorded after your reading, such as a person's move. `--sequence` is required and at least 1:
without it the command exits 2 and sends nothing. When the issue changed after your reading, the
daemon answers `409 ISSUE_CHANGED`, writes nothing, and the command exits 1: read the issue again,
decide again, and run the command with the new `last_seq`. An issue of another Dispatch project is
refused with `403 ISSUE_OF_ANOTHER_PROJECT`, and nothing is written.

A root on the backlog or in icebox stops its tree: its agents are suspended and the slots
its issues held go to the next issues in line. `todo` admits a labelled root again, as a new
generation that starts from its architect.

## Replay or discard a message the intake gave up

The daemon gives up on a message whose handling keeps failing, keeps it whole and tells the
controller; [A message the intake gave up](/legion/legion/troubleshooting/#a-message-the-intake-gave-up)
says when, how to find the cause, and when to replay and when to discard. From an operator's
shell, two commands act on those records, as the controller does through its `legion` tool's
`replay_give_up` and `discard_give_up`:

```sh
legion intake replay  --config legion.yaml --operator-token-file operator-token --give-up 412
legion intake replay  --config legion.yaml --operator-token-file operator-token --consumer legion-go-WIDGETS-dispatch --through-seq 48213
legion intake discard --config legion.yaml --operator-token-file operator-token --give-up 412 --reason 'the payload is not JSON, so no release can apply it'
```

Each takes `--operator-token-file` (required), `--config`, `--port`, and one selection:
`--give-up <id>`, one record by the id `legion state` lists, or `--consumer <name>` with
`--through-seq <seq>`, every open record of that consumer at or below that stream sequence. The
newest sequence on the consumer's `intake give-ups` line takes all of them. A command that names
neither selection, both, or only one of `--consumer` and `--through-seq` exits 2 and sends
nothing.

- **`legion intake replay`** prints one line for each record it took,
  `<id> <consumer> seq <n>: <outcome>`, with the error after a `failed` one, then
  `remaining <n>`. It exits 1 when a record failed.
- **`legion intake discard`** also takes `--reason <text>` (required). It prints
  `discarded <id>` for each record it closed, or `discarded none`.

What each outcome does to its record, how many records one call takes, what `remaining` counts
and how a replay undoes a wrong discard are in
[A message the intake gave up](/legion/legion/troubleshooting/#a-message-the-intake-gave-up).

A refusal of the daemon, such as `409 GIVE_UP_CLOSED` for a discard of a closed record, is printed
with its status and sentence, and the command exits 1.
