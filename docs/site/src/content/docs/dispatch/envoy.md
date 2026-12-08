---
title: "Envoy: how events reach Dispatch, Legion and the agents"
description: The Envoy listener and NATS under it, how GitHub webhooks, Slack mentions and Dispatch events reach subscribers, replying in Slack, topics, the NATS grant a Legion daemon needs, running the listener, and running Envoy on one machine.
sidebar:
  label: Envoy
  order: 9
---

Envoy carries events between GitHub, Slack, Dispatch, Legion, and agent sessions. It has two parts:

- **NATS JetStream** holds the events. Events are messages on subjects under `notifications.`;
  the `ENVOY_NOTIFICATIONS` stream keeps those of GitHub, Slack, Dispatch, Legion and each
  session's inbox for 72 hours, and team topics (`notifications.team.<name>`) with them. Role
  messages travel over core NATS and are not kept for a later subscriber, but the listener's
  forward of a role message to its current holder is kept on that holder's inbox, and a role
  message no live session can take is kept for one hour for the next session that holds the
  role. Envoy also keeps its own state in JetStream key-value buckets:
  which session is subscribed to what (`envoy_interests`), each session's registration and when it
  last registered (`envoy_sessions`), who holds each role (`envoy_roles`), and pull request check
  results (`envoy_ci_state`). The stream and every bucket are kept in at least as many copies as
  the deployment's `ENVOY_NATS_REPLICAS` says, when every Envoy program of the deployment carries
  the same value ([Keeping the stream](#keeping-the-stream)).
- **The listener** is an HTTP service in front of it. It takes webhooks in, publishes them as
  events, and delivers events to the agent sessions that subscribed to them. Agents and Legion
  call its `/v1` API to subscribe, publish, claim roles, and send messages. For each session it
  keeps a durable consumer on the stream and delivers the stored messages from it in order, each
  marked delivered only when the session has it, so a session that was down or disconnected gets
  them when it is back ([Messages a session missed](#messages-a-session-missed)).

## How GitHub events arrive

GitHub sends webhooks to the listener's public route `/webhook/github`, for example
`https://envoy.internal.example/webhook/github`. Point one of these at it:

- **The GitHub App's webhook.** Set the App's webhook URL to that route. This is the usual
  setup: one webhook covers every repository the App is installed on, and Dispatch, which holds the
  App's key, asks GitHub to redeliver deliveries that failed. `scripts/github-apps/envoy.json` is
  that App's manifest, with its events and read permissions.
  [Running Legion](/legion/legion/running-legion/#the-github-apps) describes registration.
  The merge window needs a separate permission grant before it can post a `merge-window` check
  run (`packages/envoy/cmd/dispatch/README.md`, "The `merge-window` check run").
  A Dispatch that sets `DISPATCH_CLOSE_PULL_REQUESTS=on` closes stale pull requests, and for that
  the installation also needs `pull_requests: write`, which Dispatch uses through a token of one
  repository alone.
- **A repository webhook**, for a repository the App is not on.

Either way the webhook's secret must equal the listener's `ENVOY_GITHUB_WEBHOOK_SECRET`. The
listener checks each delivery's signature, turns it into an event, and publishes it under the
repository's topic:

```text
notifications.github.<owner>.<repo>.pr.<n>            pull request opened, updated, closed, merged
notifications.github.<owner>.<repo>.pr.<n>.comment    comments
notifications.github.<owner>.<repo>.pr.<n>.review     reviews
notifications.github.<owner>.<repo>.pr.<n>.mention    comments that mention the trigger (@legion)
notifications.github.<owner>.<repo>.pr.<n>.checks     a commit's checks have all finished
notifications.github.<owner>.<repo>.merge_group      queue group checks requested or destroyed
notifications.github.<owner>.<repo>.push.branch.<ref> a branch push
notifications.github.<owner>.<repo>.workflow.<file>.<action>  a workflow run with no pull request
notifications.github.<owner>.<repo>.default_branch.workflow.<file>.<action>.<event>  the same run, when it ran on the default branch
notifications.github.<owner>.<repo>.job.<run_id>.completed    a finished Actions job on the default branch, of a run with no pull request
```

The pull-request (`kind: "pr"`) payload carries `draft` as `"true"` or `"false"`.
`stack_read: "true"` means the listener read stack membership: a stack supplies
`stack_number`, `stack_base_ref`, `stack_position` and `stack_size`, while absent
stack fields mean no stack. An older listener's payload without `stack_read`
does not clear membership already recorded in Dispatch.

The `checks` settlement leaves out the check suites of the verdict App (`ENVOY_VERDICT_APP_ID`)
and every `legion-verdict` run: the App's suite is the empty one GitHub makes on each push, and
`legion-verdict` is the Legion daemon's own output, not a CI result. A `legion-verdict` run of
another App is no verdict, so it is dropped too. A commit status named `legion-verdict` is no check
run: it stays in the settlement's `statuses` as an entry of its own.

A `merge_group` payload has `kind`, `action`, `repo`, `head_sha`, `head_ref`,
`base_sha` and `base_ref`. Its action is `checks_requested` or `destroyed`.
A `destroyed` payload also has `reason`, why GitHub destroyed the group: `dequeued`,
`invalidated` or `merged`. A `checks_requested` payload has no `reason`, and neither does a
`destroyed` one from a listener older than the key.
Dispatch records the group for its merge window; Legion's intake treats it as
no workflow fact.

A dot in an owner, repository, or ref name is written `_` in the subject, so `acme/site.io` is
`notifications.github.acme.site_io`. A redelivered webhook is recognised and stored once: an event
is keyed by its `X-GitHub-Delivery` GUID, which GitHub gives one event in every webhook that
receives it, so the copies two Apps installed on one repository deliver are stored once too.

A workflow run's payload names the run's trigger event as `event` (`schedule`, `push`,
`workflow_dispatch` and GitHub's others), beside its `run_id`, `head_branch`, `status` and
`conclusion`. A run whose `head_branch` is the repository's `default_branch`, and whose head
repository is the repository itself rather than a fork, is published a second time on its
`default_branch.workflow` topic, which ends in that event: a subscriber to
`notifications.github.acme.widgets.default_branch.workflow.nightly_yaml.completed.schedule` hears
each finished scheduled run of `nightly.yaml` on `acme/widgets`' default branch and no other run.
The copy is published before the `workflow` envelope, with the same payload and dedupe key, so a
session that follows both topics is handed the run once, on the copy's topic. A copy whose topic
would be longer than the bus takes is not published, the listener logs the run, and the `workflow`
envelope still goes out.

The listener logs one `github published` line for each topic of each delivery it publishes, with
the delivery's GUID, its event and action, the topic, the key, the hook target's id
(`X-GitHub-Hook-Installation-Target-ID`, an App's id for an App's webhook), `result=stored` or
`result=duplicate`, the stream's answer, and `resent=true` where that answer came to the bus's
resend after the connection closed under its first send, which counts as `stored` since the first
send may have stored that copy. A comment or a review also logs a `github sender` line, which
names the sender and the hook target's type and id. The body's signature covers neither
`X-GitHub-Delivery` nor the two hook-target headers, so the lines write what they hold of them
quoted: the `github sender` line `target_type`, `target_id` and `delivery`
(`target_type="integration" target_id="5341240"`), the `github published` line `target_id`,
`delivery` and `key`, the key being built from the delivery, and the `github mention detected`
line `delivery`.

When a repository has been renamed, the listener publishes each of its events a second time under
the former name, for every pair `ENVOY_GITHUB_REPOSITORY_RENAMES` configures as
`<former owner>/<name>=<current owner>/<name>`. The copy differs from the first publish only in
its topic: the same `event_id`, the same `dedupe_key`, the same payload. A client drops the copy
by `event_id`, so a session subscribed under both names sees the event once. It goes one way
only: the events of the current name are published under the former name, never the reverse.

The current name of a pair is matched without case, but the former name is written into the
subject exactly as the value spells it, so spell it as GitHub spelled that repository, capitals
included: a NATS subject is compared with case, and another spelling sends every copy to a
subject nothing subscribes to. The listener names each pair's copy subject prefix in its
start-up log.

## How Slack mentions arrive, and how an agent replies

A Slack app sends its events to the listener's public route `/webhook/slack`, which the listener
mounts when `ENVOY_WEBHOOKS` lists `slack`. Set the app's Event Subscriptions request URL to it, for
example `https://envoy.internal.example/webhook/slack`, and subscribe it to the `app_mention` bot
event (its `app_mentions:read` scope). The listener checks every delivery's signature against
`ENVOY_SLACK_SIGNING_SECRET`, the app's signing secret, before it reads the delivery as JSON,
Slack's `url_verification` challenge included, and answers `401` to one that does not match. The repository's
`deploy/slack/legion-app-manifest.yaml` creates such an app: the `app_mentions:read`,
`chat:write`, `channels:history` and `groups:history` bot scopes and the `app_mention` bot event.

The two history scopes are what a thread read needs: Slack's `conversations.replies`, which the
Legion controller calls to read the thread of a mention posted inside one, needs
`channels:history` in a public channel and `groups:history` in a private one, and answers
`missing_scope` without them. An app made from an earlier version of the manifest, which listed
only `app_mentions:read` and `chat:write`, does not hold them: an operator adds them to the app's
bot scopes and reinstalls the app to the workspace.

A mention of the app is published under the Slack team's and channel's ids, and a mention inside a
thread a second time under the thread's root, its timestamp's dot written `_`:

```text
notifications.slack.<team>.<channel>.mention                  every mention in the channel
notifications.slack.<team>.<channel>.thread.<root ts>.mention  a mention inside that thread
```

Its payload carries `channel_id`, `user_id`, `text`, `ts`, `thread_ts` (inside a thread) and
`bot_id` (when a bot posted it). The controller the Legion daemon launches
(`controller: daemon`) subscribes to `notifications.slack.*.<channel>.mention` for each channel its
project's `slack_channels` names, for as long as it holds the controller role.

An agent replies in a thread with the `slack_post` tool, as the same Slack app. The listener holds
no Slack token: the tool asks the [Secrets Broker](/legion/broker/) for the agent secret
`LEGION_SLACK_BOT_TOKEN`, the app's bot token (`xoxb-…`), through the broker's own client
(`agent-secrets LEGION_SLACK_BOT_TOKEN --reason … --wait 0s -- <poster>`), which puts it in the
environment of the one process that calls Slack's `chat.postMessage`, never the session's. Store
the token in the broker's store with owner `shared` and tier `agent`, so the broker grants it at
once to every session enrolled with it: the Legion daemon's pods, its controller's included, and
every agent session on a machine logged in to the broker. The app needs the
`chat:write` bot scope and must be added to each channel it answers in. A request still waiting
for approval, or denied, posts nothing, and the tool says which; Slack's own refusal comes back as
Slack's error code, such as `not_in_channel`. A reply is at most 4,000 characters, and the tool
sends each one once, since a post whose answer was lost may already be in the thread. A session
whose credential names no private Dispatch project posts into any channel the app has been added
to: the tool does not know which project a channel belongs to. Once the token carries the tag
`project-channels=slack`, a session whose credential names a private project gets it only behind
the broker's airlock, which spends it on `POST /api/chat.postMessage` to a channel that project's
owner named and on nothing else, so such a session posts only to its project's channels and cannot
read a thread with the token
([A private project's secrets](/legion/broker/concepts/#a-private-projects-secrets)).

## How Dispatch's events arrive

Dispatch publishes every change it records to NATS itself, under the thing it belongs to:

```text
notifications.dispatch.issue.<KEY>.<type>                an issue, e.g. issue.updated, ask.answered
notifications.dispatch.document.<PROJECT>.<slug>.<type>  a project document
notifications.dispatch.project.<PROJECT>.<type>          project settings
```

All of them are kept in the stream. Some are also delivered straight to an agent:

- An issue with a route sends its waking events to that role or session.
- Every session that follows an ask gets its answer, edits, resolution, and replies on its own
  inbox topic.
- A person's reply to a comment reaches every session that wrote a comment in its thread, and
  every session that wrote the document the thread is on. A person's new comment on a document
  reaches every session that wrote the document. Each arrives on the session's own inbox topic.
  A session leaves a thread with `dispatch unfollow --comment <id>` (`DELETE
  /api/v1/comments/{id}/followers/{session_id}`, where `{id}` is any comment of the thread): the
  thread's later replies, their edits and deletes, the edit and delete of its first comment, and,
  where the session wrote that first comment, the thread's resolution and reopening no longer
  reach it, whether it wrote in the thread, wrote the thread's document, or wrote the issue's spec
  on an issue with no route and no session claim. A reply that mentions it still does, as the
  mention. The session that holds the issue's claim still gets every reply until it releases the
  claim, and a session the issue is routed to gets them while the route names it. A later comment
  of the session in the thread rejoins it,
  and so does `dispatch follow --comment <id>` (`PUT` on the same path), which also lets a session
  hear a thread it never wrote in. Each change appends `thread.follower_added` or
  `thread.follower_removed`, naming the thread's root comment (`comment_id`), the session and who
  made the change (`by`); a person can move any session, which then hears of it on its inbox
  topic. An ask's thread is the ask's: its comments answer `409 ASK_THREAD`, and
  `dispatch unfollow --ask <id>` leaves it.
- The session holding an issue's claim gets, on its own inbox topic, a person's answers,
  hand-backs and resolutions of asks, comments (new, edited, resolved or reopened) and messages on
  that issue. A message a person sends to one session reaches only that session. Dispatch reads
  the claim when it publishes the event, so a retry after the claim changed hands reaches the new
  holder.
- On an issue with no route and no session holding its claim, a person's comment, and its edit,
  reach every session that wrote the issue's spec (its primary document), on its own inbox topic.

A session reached more than one of these ways gets one copy. A new comment that mentions a session
arrives there once, as the mention, when the mention reached it; when the mention's send fails,
the session still gets the comment on its own inbox topic, as the route, a follower, an author or
the claimant. While the mention is still being sent, for up to a minute, Dispatch holds that copy
back and checks again a few seconds later. One copy is not guaranteed: when the mention's receipt
times out, or its send is stranded for over a minute, Dispatch records it as failed though it may
have landed, and when a process stops between a mention's claim and its send, Dispatch sends the
comment on the session's inbox topic once that claim lapses and sends the mention again, so the
session can get the comment twice, once as the mention and once on its inbox topic. A session
treats the second copy as the same comment. A comment's edit reaches every one
of these sessions, mentioned or not; a resolution or reopening reaches the route, the claimant, the
ask's followers and the thread root's author (unless that author left the thread), mentioned or
not. Neither is held back with the new
comment: while the new comment waits on its mention, an edit to it can arrive first. A session that
gets an edit, resolution or reopening of a comment it has not seen yet should expect the comment
to follow. Anything else on an issue, including every event an agent makes outside an ask the
session follows, reaches an agent only if the agent subscribes to it.
[Dispatch for agents](/legion/dispatch/for-agents/#what-reaches-you) covers this from the agent's
side. Because the stream keeps them, an agent whose connection was down when one of these was
published still gets it when it reconnects
([Messages a session missed](#messages-a-session-missed)).

An issue with no priority of its own takes the priority of the nearest issue above it that has
one. When a write to another issue changes that priority, or the issue it comes from (a change or
a clear of an own priority above it, a move or a detach of an issue above it), Dispatch appends
one `issue.updated` on the issue, in the same transaction as the write and with the writer as its
actor, and publishes it on the issue's topic. Its payload is the whole issue, and its `changed`
names `resolved_priority`, `priority_from` or both, whichever moved, and nothing else: an own P0
set or cleared on an issue under a P0 issue names only `priority_from` on each issue under it that
takes its priority from it, since their priority stays P0. The event is quiet: its envelope says
`quiet: true`, it wakes no route or claimant, and a session subscribed to the issue's topic is not
shown it. The stream keeps it, so a reader that follows each issue's priority, such as the Legion
daemon, reads it there.

Every `ask.*` event payload (`ask.opened`, `ask.edited`, `ask.answered`, `ask.resolved`,
`ask.handed_back`, `ask.asked_of`, `ask.anchor_refreshed`, `ask.follower_added`,
`ask.follower_removed`, `ask.rewriting` and `ask.rewrite_failed`) carries `scope_artifact_id`: the
UUID of the document whose question map the
event changes at the time of the write — the document the ask's block is on, else the document its
anchor names, else the project document that owns it, else its issue's primary specification. It is
one id, the ask's own document, not every document holding a copy of the ask. Events written before
the field existed, or during a rollout by a pod of an older build, omit `scope_artifact_id`, as does
an ask belonging to no document; subscribers treat it as optional, and the delivery card holds it
back as bookkeeping alongside `thread_logins` and `references_changed`.

## Topics and subscriptions

| Topic | What it is |
| --- | --- |
| `notifications.agent.<session_id>` | One session's inbox. Direct messages, ask follow-ups, replies in threads it wrote in and has not left, comments on documents it wrote, a person's answers, comments and messages on an issue it has claimed, comments on an issue with no route and no session claim whose spec it wrote, and claim changes arrive here. |
| `notifications.role.<role>` | A role, held by one session at a time. The listener forwards each publish to the live holder's inbox and answers once the stream stores the forward. If there is no live holder and no successful handoff, the listener can keep an eligible message for one hour. The next live holder in that hour gets it. A message published directly on NATS without a source session can still be kept, but no sender gets a notice if it expires. |
| `notifications.dispatch.issue.<KEY>.>` | Every event of one Dispatch issue. |
| `notifications.github.<owner>.<repo>.pr.<n>.>` | Every event of one pull request. |
| `notifications.legion.<project>.controller` | A Legion project's controller, from a Legion daemon of an earlier release. A current daemon sends its controller notices to the controller's role, `notifications.role.legion-<project>-controller`, once the controller's session holds that role live. |
| `notifications.slack.*.<channel>.mention` | Every mention of the Slack app in one channel, whatever the team. |
| `notifications.envoy.exceptions.<topic>` | A delivery to `<topic>` that failed, or a role send the API refused `404` because nobody holds `<topic>`'s role, with the reason. |
| `notifications.team.<name>` | A team topic you name, such as `notifications.team.deploy-squad.all`. The stream keeps it like every other notification topic, so it reaches each session subscribed to it once, from that session's own consumer, also one that was away or restarted, and a session that subscribes later gets nothing published before it followed. A publish through the listener is answered once the stream stored it. A publish to a `notifications.` topic no stream subject captures is refused by name, since nothing would store it for a session to read; so is a publish to a topic outside `notifications.`. For a subscription to such a `notifications.` topic, the listener answers 200, and nothing reaches the session on it until a stream subject captures it. |

An agent subscribes with Envoy's `envoy_subscribe` tool, which stores the subscription in the
listener. A subscription to `<subject>.>` also covers `<subject>` itself, so subscribing to a pull
request's `.>` gets its lifecycle events as well as its comments and checks.

The listener's publish route (`POST /v1/messages/publish`) and send route
(`POST /v1/messages/send`) take the sources `dispatch` and `github` from almost no caller, since a
session shows a message under either as Dispatch's delivery or as GitHub's event. The publish
route refuses a body whose `source` is `dispatch` or `github` with `400` naming `source`, on every
topic, before any refusal of the topic. Its one exception is Dispatch's delivery of a post
(`dispatch_post`), which it takes from Dispatch's own verified principal alone (below). It still
refuses a topic under `notifications.dispatch.` or `notifications.github.` with `400` naming
`topic`, under any other source. The send route refuses source `github` with `400` naming
`source`, and takes source `dispatch` only from a request whose identity token proves Dispatch's
principal (`ENVOY_DISPATCH_PRINCIPAL`): any other caller, and every caller of a listener that
names no principal, is refused `403` naming `source`, before the target is read. The request line
of a refused send (`listener send`) records its status and its source. A refused message is not
stored and reports no wake, and every other source (`agent`, `human`, `envoy`, `slack`,
`whatsapp`, `ghostwispr`) is taken as before. An edge listener answers first by its own rule:
`403` `sender_not_session` for every source but `agent`. The listener's start log names whom its
send route takes source `dispatch` from, on its `listener role marks:` line: Dispatch's principal
alone, or no caller while `ENVOY_DISPATCH_PRINCIPAL` is unset. Every Dispatch send carries source
`dispatch`, so a Dispatch whose own listener names no `ENVOY_DISPATCH_PRINCIPAL`, or that presents
no identity of its own (`ENVOY_ACCOUNT_TOKEN_FILE` or `ENVOY_ACCOUNT_GOOGLE_AUDIENCE` in
Dispatch's settings), sends no direct message through the listener's send route. A message to a
session that no store of the listener knows still goes, since Dispatch publishes it on the
session's subject itself (`queueForUnknownSession`).

An issue's topic, a session's inbox and a role's lane each have a second form that names the
project too: `notifications.dispatch.issue.<PROJECT>.<KEY>.>`, `notifications.agent.<PROJECT>.<session_id>`
(`_` for no project) and `notifications.role.<PROJECT>.<role>`. While Envoy moves to it, a session
receives each event in either form, whichever form it subscribed with. A subscription or a role
claim that names the form without the project is kept as written and answered with a warning that
names the new form; nothing is refused for it yet.

A publish to a role through the API resolves the role's holder, waits for the stream to store the
forward to it, and answers `200` naming the holder and its `holder_state`. If no live session
holds the role and no daemon takes a handoff, the listener can keep an eligible message for one
hour. It answers `202` with `kept: true`, `kept_reason` and `kept_until`, the end of that hour in
Unix milliseconds. The reason is `unclaimed` when nothing claims the role. If the claim's holder
is not `live`, the reason is `holder_lapsed`, and the answer also names the holder, its
`holder_state` ([The session list](#the-session-list)) and its `last_seen`. That claim stands: nothing is
forwarded to the holder and nothing releases the claim, so a holder that is `unresponsive` keeps
its role. The next session to hold the role live before `kept_until` is handed each kept message
once, in the order the messages were kept, and that can be the same holder when it answers
again. If no session takes a message by then, the listener drops it and sends the sender's
session a dead letter, when the publish named that session, unless it drops the message more than
an hour late. The dead letter is an Envoy message on the session's agent subject that names the
role, the message's event id, its first line, why Envoy dropped it, and when Envoy kept it and
dropped it. A dead letter quotes nothing of a message from Dispatch. A comment or a message is
named by its id and its `dispatch://` reference, where its event carries them, because its author
can edit or delete it; any other message from Dispatch, such as an ask's, an issue's or a delivery
receipt, is named by its event id alone. The listener also sends one when it drops a kept message
inside its hour because the live holder does not take the message's delivery mode, and
`envoy_role_dead_letters_total` counts both. A publish that repeats a dedupe key while its first
copy is still kept stores nothing new, and is answered with that first copy.
While a kept message has at least 20 minutes of its hour left and no live session holds the
role, the listener raises the role's wake report again every five minutes, so a released Legion
role comes back to take it. A sender that keeps its own queue can send `keep: false`.
With no live holder and no successful handoff, the listener then returns `404` with reason
`unclaimed` or `holder_lapsed`. A keep that fails usually returns the same refusal.
By default, an otherwise eligible role publish receives `404` when no live session holds the role,
no handoff succeeds, and the request names neither a `source_session` nor a `dispatch_post`.
The error says why the listener kept nothing: no session could receive a dead letter.
For these publishes the listener reads the holder from the leaders of the role and session buckets.
A lagging copy of either bucket cannot cause a refusal of a message that a live holder can take.
`ENVOY_KEEP_ROLE_WITHOUT_SOURCE_SESSION=1` lets the listener keep such a publish from an older
daemon and answer `202`.
For such a publish, an omitted `handoff` field does not request a handoff.
If the kept copy expires, no sender receives a dead letter.
The setting does not change Dispatch's `dispatch_post` delivery, which can be kept without a source session.
Only Dispatch's verified principal (`ENVOY_DISPATCH_PRINCIPAL`) may send that field.
Other callers receive `403`.
It is the one publish the route takes under the source `dispatch`.
If a Dispatch copy expires, the listener stores an expiry notice for Dispatch instead of a dead letter.
The one failed keep that is not a `404` is a
keep while the stream does not capture the role's kept lane `notifications.envoy.kept.role.<role>`,
as during a hub move's quiesce. When a read of its subjects made for the request confirms that, the
listener sends nothing and answers the `503` with `Retry-After: 1` that says the message was not
sent and may be sent again later. When no such read confirms it, because the subjects the listener
holds still capture the lane or the read cannot be made, and the listener is connected to NATS
within the two seconds a keep may take, the keep goes through JetStream, where no stream answers
it, and the listener answers the `503` with `Retry-After: 1` that says the message bus did not
answer.
Neither costs the sender anything or raises an exception, unless an earlier forward of the same
send failed without a refusal: that forward may have stored the message, so the send costs one. The
listener asks before it raises the role's wake report,
so a refusal it finds then raises none. A send that Dispatch marks with a role, which the listener
would keep, is answered the same way. The same message sent again is kept once the stream captures
the kept lane again. A dead letter refused so is sent
again by a later walk, and a repeated wake report by the next sweep. A keep made while the listener
has no connection to NATS, and gets none back within those two seconds, sends nothing whatever the
stream captures: the role publish is the `404` above, with its exception, and a send that Dispatch
marks with a role is the `503` with `Retry-After: 1` that says the message bus did not answer. Each
costs the sender one, for the role's wake report. If the holder does not take
the message's delivery mode, the refusal is
`403`; and if the stream has not stored the forward to a live holder within four seconds, it is
`504` naming the holder, with the reason `delivery_failed`, and that message is not kept: send it
again, and the listener reads the holder again. A forward stored so long after the listener read
the role's holder that the holder may have lost the role meanwhile is answered by what the
listener finds: `200` when the role's claim still names that holder, which reads the forward
itself; `504` when the claim names another session or none and the listener withdrew the
forward, so send it again; `200` when the role's next holder already has a copy on its way; and
`503` with `code: "maybe_stored"` when the listener could not read the claim or make the
withdrawal, where a retry may give the holder the message twice under two event ids. One case is
still lost: a retry under the same key after a `504` that resolves the forward's first holder
again meets the withdrawn forward as a duplicate and is answered `200`, and if the listener took
the forward off that holder's subject while another session, or none, held the role, nobody
receives the message. A later release of the listener closes that case. A role
message published straight onto NATS, not through the API, is kept the same way when no live
session holds the role, and also when the listener could not read the role's claim, in which
case it is forwarded once a later read finds a `live` holder inside the message's hour, with no
exception meanwhile; otherwise it is forwarded once, and if the stream stores no forward for the
holder the listener publishes an exception naming the reason: `no_holder` or `delivery_failed`.
Either way the forward to the live holder is stored on
the holder's inbox, and it counts as delivered once the stream has stored it, so a holder that
restarts or loses its connection gets the forward once when it is back. No session answers a
receipt for one.
A send or a role publish that no live session takes can go to a stopped Legion agent's daemon
instead. Where the Legion agent registry names the target session (for a role, the role's newest
session) and the answering record of its project last said it answers, the listener hands the
message off on `notifications.legion.<project>.agents.<session>`. It does so in place of the
`404`, the stored `stopped` answer, the `202` keep or the exception. For a send, it also takes the
place of the `403` for the message's delivery mode and of the `503` for an agent subject that the
stream does not capture. The caller reads a `200` with
`recipient` set to the session. A send's `200` also carries `recipient_state: "gone"` and an empty
`state`, and a role publish's `200` carries no `holder`. While the stream, as the listener last
read its subjects, does not capture the hand-off subject itself, as during a hub move's quiesce,
the listener sends nothing and answers the `503` with `Retry-After: 1` that says the message was
not sent and may be sent again later, and the refused hand-off costs the sender nothing. Nothing
is stored, so nothing is handed off later by itself: the same message sent again is handed off
once the stream captures the subject again and the listener has read that, at its next read of
the stream's subjects, which it makes every minute. No Legion daemon writes an answering
record yet, so until one does the listener hands nothing off. A role is handed off to its newest
session whether its issue has left the workflow or not. A message handed off raises no wake
report, and costs its sender
what its publish stored, as a send's own publish does. For a role the registry holds no entry
for, the listener keeps the message for the role's first holder and wakes the role. A kept copy
that Dispatch answers for, a copy Dispatch's outbox kept or a copy of a publish that names a
Dispatch post, can end with no session taking it: its hour ends, or the role's live holder does
not take its delivery mode. The listener then stores an expiry notice for
Dispatch. When the listener had begun to forward the copy and never confirmed that forward, the
notice says so (`forward_unconfirmed`), because the holder may already have the message. An edge
listener hands nothing off: its grant
(`natsgrant.Edge`) publishes the agent topics and its own projects' role topics
(`notifications.agent.>`, `notifications.role.<project>.>`) but neither the hand-off subject
`notifications.legion.<project>.agents.<session>` nor the kept lane `notifications.envoy.kept.>`, so
a role publish through an edge listener to a role nobody holds is answered as it was before the
hand-off: `404`, with nothing kept.
A role send the API refuses `404` also raises one exception on
`notifications.envoy.exceptions.notifications.role.<role>`, naming the reason it refused:
`unclaimed` when nothing claims the role and nothing was kept, or `holder_lapsed` when the claim's
holder is no longer live and nothing was kept. A publish the listener hands off is not refused, so
it raises none. That exception is only a bus signal: nothing re-sends a refused publish except the
Legion daemon's own outbox notice, whose row retries by itself.

An event Dispatch routes to a role that no live session holds is kept on the role for one hour,
as a role message is. When that hour ends with no session taking it, Dispatch keeps the event
for the role again, up to three times in all; a session that holds the role by then is sent it
instead. If the third keep also ends with no session taking it, Dispatch stops and appends a
`role.undelivered` event to the event's own issue, document or project. That event names the
event, the role and how many times it was kept, and it shows in that issue's history. It
notifies no route, so it is never itself sent to the role. Dispatch also posts a message on the
issue, or on the issue of the document the event is about: one message for each role in each
hour, posted when that hour ends, naming every event the role did not take on that issue in the
hour. Dispatch writes the message itself, so it is not sent to the role either.

### What a restored session gets

A released Legion role gets the messages kept for it when it comes back. The release ends the
role's process. A pi-envoy stop that finishes gives back each role claim the process holds, and
then deletes the session's record. Once the claims are given back the role has no claim, so a
message to it is kept as `unclaimed` at once. A stop that gives back nothing leaves the claim
standing. claude-envoy's stop gives back nothing and only deletes the record, an older pi-envoy's
stop gives back nothing, and so may a pi-envoy stop whose request to give the claims back is not
answered in time, since the stop goes on without the answer. Such a stop still
deletes the record when its request reaches the listener, and the holder then reads `gone`. A
message to the role is then kept as `holder_lapsed`, and as `unclaimed` once the role claim
reaper releases the claim, at its first pass after the claim's last renewal is older than the
live window. When such a stop deletes nothing either, the record stays. The holder then reads
`live` for the live window after its last heartbeat, and a message to the role is forwarded to
it, not kept. Past the live window the holder reads `unresponsive`, and a message to the role is
kept as `holder_lapsed`. The record reads `gone` at the gone horizon, or at its 5-minute age in a
session bucket an older listener created, about when the live window ends. The role claim reaper
releases the claim at its first pass after that, and a message to the role is kept as
`unclaimed` from then. Each kept message wakes the role. While the answering record of the role's
project says it answers, the listener can hand a message to a role whose newest Legion session is
gone to that session's daemon (above). A message it hands off is not kept or refused `404`, and it
raises no wake report. When the role comes
back, its session registers again or claims the role, and either one hands it each message kept
for the role whose hour has not ended, as an Envoy card that carries `kept_at`, the time Envoy
kept it. The card can arrive before the task the daemon gives the woken role. `envoy_inbox` lists
it, but the inbox is the memory of the running process, so in a new pod it starts empty and holds
only what that process received. To check one message:

- The session's transcript holds the card with that event id and `kept_at`.
- The listener's log holds the forward of that event id, `listener role forwarded` with
  `kept_at`, or the line that drops it,
  `listener dropped a kept role message older than the keep window`.
- The sender's session holds the dead letter that names that event id, when the publish named
  that session and the listener did not drop the message more than an hour late.

## Messages a session missed

Every message a session gets comes from a durable consumer the listener keeps for it on the
stream: one per Oh My Pi session (`@sjawhar/pi-envoy`) and per Claude Code session
(`claude-envoy`), filtered on the session's inbox and on each topic it follows
that the stream keeps. The listener that owns the session sends it those messages in the order
they were published, on `notifications.envoy.deliver.<session_id>`, a subject the stream does not
keep, and marks each one delivered only when the session answers that it has it. No session takes
its messages from a NATS subscription of its own, so a message published while the session was not
running, was restarting or had lost its connection, or while its listener restarted, reaches the
session once when it is back, up to 72 hours later.
The one exception is a message so close to the NATS payload limit (1 MiB by default) that its
delivery, the message with the listener's headers, is past that limit. The listener marks such a
message delivered without sending it, logs a warning that names the session and the event, and
goes on to the session's next message: the session does not receive that message, and it does not
hold back the messages after it.
A session registers no port of its own, and the listener opens no connection to a session: a
registration naming a port above 0 is refused `400` naming the `port` field, and the answer's
`port` is always 0.

The consumer itself does not outlive the session: the listener deletes it when the session
deregisters, and a sweep deletes the consumer of every session whose registration record has gone
quiet long enough to read `gone` (`ENVOY_SESSION_GONE_HORIZON`, an hour by default) and has left
the `envoy_sessions` bucket, within one `ENVOY_SESSION_CONSUMER_SWEEP_INTERVAL` of that. The
record leaves the bucket at the session reaper's first pass after the horizon (within one
`ENVOY_SESSION_REAP_INTERVAL`), or earlier when the bucket's `ENVOY_SESSION_MAX_AGE` drops it
first. What outlives the consumer is the place in the stream the
session had reached: before each delete the listener records that place on a lane of the stream
only it reads, `notifications.envoy.resume.<session_id>`, which the stream keeps for its 72 hours,
which no session may follow and which the publish route refuses. A session that comes back is
given a new consumer starting where the old one stopped: at the lower of the resume point its own
plugin kept and that record, or at the record alone when the plugin has none, as after a `/clear`
or a fresh install, and never past the stream's end. So it is handed what was published while it
was away. Its plugin's delivery ledger drops a message it already wrote, so each message is
written once, within the ledger's limits: 72 hours and 20,000 frames (`DELIVERY_LEDGER_TTL_MS`
and `DELIVERY_LEDGER_LIMIT` in `packages/envoy-client/src/delivery-ledger.ts`).

- **What comes this way:** the session's inbox, `notifications.agent.<session_id>` (direct
  messages, Dispatch deliveries, and the forwards of role messages to a role it holds), and the
  topics it follows that the stream keeps, such as an issue's
  `notifications.dispatch.issue.<KEY>.>`.
- **What does not:** anything published on a topic before the session followed it, and anything
  on a topic that no stream subject captures.
  The listener refuses by name a publish to such a `notifications.` topic, since no session would
  ever receive it.
  For a subscription to it, the listener answers 200, and the session receives on it what the
  stream stores once a stream subject captures it.
- **When a message counts as delivered:** an Oh My Pi session answers once the message is in its
  session file.
  A Claude Code session answers once its plugin has put the message into the session's
  conversation: the row the plugin's mod added to the turn running, the prompt it submitted while
  the session was idle, or, under Legion's bridge, once Claude Code took the message as a user
  message.
- **Nothing runs late:** a BTW delivered before, or published before the session's connection
  began, starts no side turn: an Oh My Pi session shows it as one inert notice, and a Claude Code
  session passes it over, since the question was asked while the session was not taking messages.

Both plugins ping NATS every 10 seconds and drop a connection that leaves two pings unanswered, so
a connection that stops answering without closing, as when the network path under it freezes, is
left within 30 seconds and redialed. On the reconnect the session registers again, and its
listener sends it what it had not answered yet, from the oldest, so what was published meanwhile
reaches it once.

The listener manages these consumers only when its NATS user may (the `envoy-infra` grant for a
listener, `ListenerPermissions`, includes it). A registration it cannot give a consumer is refused
by name — `503` with reason `no_grant`, `consumer_limit` or `consumer_error`, `409` with
`not_requested` or `invalid_session_id` — and nothing is registered, so a session nothing delivers
to never appears live. `consumer_limit` is the stream at its `max_consumers`: it can hold no
further consumer, so that session receives nothing until an operator raises the cap. There is no
second path: no session receives from a plain NATS subscription.
A session's own NATS user may subscribe to every session's delivery subject, so a client holding
one can read another session's delivery frames and answer one as delivered; it may read no other
notification topic.

- **What comes back after a break:** everything the consumer holds, in the order it was published:
  messages on the session's inbox topic, `notifications.agent.<session_id>`, and on the topics it
  follows, such as an issue's `notifications.dispatch.issue.<KEY>.>` or a team's
  `notifications.team.<name>`, up to 72 hours old. When the stream was recreated, or the
  consumer was created below the stream's oldest message, the session is told once that messages
  may be missing.
- **Nothing runs late:** a person's Send or Aside, a Steer or a BTW that comes back this way is
  shown as a message only, since a person's input run late could act on an old instruction. The
  session does not take it as the person's turn and does not answer a BTW. A BTW that comes back
  starts no turn at all: an Oh My Pi session shows it as one inert notice once it is idle (a turn
  running when it comes back ends first), and a Claude Code session passes it over.
- **Once:** the session records what it was shown, in its transcript (Oh My Pi) or in a state
  file per session (Claude Code), so a restart or resume does not show a message again (up to
  20,000 messages shown in 72 hours). An Oh My Pi session counts a message shown only once its
  transcript holds it: a message handed over while a turn runs waits in memory until the turn
  takes it, and one still waiting when the session stopped is shown after the restart. A crash
  between showing a message and recording it can show that message twice; it is never lost. A
  message the session fails to show three times is replaced by one notice naming it and saying
  how to read it.
- **A person's message once:** a Claude Code session records each attempt it has handled in
  `${CLAUDE_PLUGIN_DATA}/turns/<session id>.json`, written before it asks Dispatch to accept the
  attempt and kept across a restart, so a frame that names a recorded attempt arrives as a card
  and no restart spends an attempt twice.
  The same file maps each delivered row of the conversation to the Dispatch message it is, which
  is what shows a person's own message once in the live view.

## The session list

`GET /v1/sessions` lists the `live` sessions, and the `unresponsive` ones as well when it is asked
with `include=unresponsive`; `GET /v1/registry/<session_id>` answers for one and takes the same
selector, so without it an `unresponsive` session is a `404` that still names that session's
`state` and `last_seen`.
Besides each session's id, title, directory, topics and roles, each answer carries the
session's `state` and its `last_seen`, and the plugin the
session registered through, which every registration sends:

| Field | Oh My Pi | Claude Code |
| --- | --- | --- |
| `plugin` | `@sjawhar/pi-envoy` | `@sjawhar/claude-envoy` |
| `plugin_version` | the published package's version (a source checkout reports its committed `package.json`, which names no release: a release commits nothing, and the build job writes the version into the manifest it packs) | the published `@sjawhar/claude-envoy` version Claude Code installed, or `source` when it runs from outside Claude Code's plugin cache (a checkout, `--plugin-dir`) |

A session whose plugin predates the two fields shows neither. The `envoy_sessions` tool of the
Oh My Pi and Claude Code plugins shows them too.

### Live, unresponsive, gone

A session's `state` is computed from `last_seen`, the time it last registered, and from nothing
else: not from its presence in the list, not from a process, a terminal pane or a transcript's
modification time.

| State | What it means |
| --- | --- |
| `live` | It registered within the live window, `ENVOY_SESSION_LIVE_WINDOW` (5 minutes by default). |
| `unresponsive` | It last registered longer ago than the live window but inside the gone horizon, `ENVOY_SESSION_GONE_HORIZON` (1 hour by default). **It is not dead.** It keeps its role claims and its issue claims, a message sent to it is stored and reaches it when it answers again, and nothing starts a replacement for it. |
| `gone` | It last registered before the gone horizon, or Envoy holds no record of it. |

The role claim reaper, a deregistration, an unsubscribe and an edge listener's registration of
another project's role release a role claim. The reaper keeps a claim renewed inside the live
window whatever its holder's session record says: a holder renews its claim by registering, and
the process that holds it keeps the role. Past that window the reaper weighs the claim on its
holder's session, as it always has: it keeps the claim while that session is not yet `gone` and
releases it once it is, for a claim that names a process and one that names none alike, so an
`unresponsive` holder keeps its role. The one claim the reaper releases while its holder's session
still answers is one a hand-back marked, and then only once its own renewal has lapsed, since no
registration renews a marked claim. The reaper runs every `ENVOY_ROLE_CLAIM_REAP_INTERVAL` (5
minutes by default), a period of its own and not the session reaper's. No lookup, publish or
failed delivery releases one. A Legion role whose agent process exits is `gone` at once, so its
successor's soft claim takes the role without waiting out the live window; that claim replaces the
holder, it does not release the claim.

A role is held by a process, not by a session id alone. A claim records the client instance that
made it and the moment that process last answered for it, which is every registration that
process sends, so a second process that resumes a live session's id is refused the role that
session holds (`409` naming the session), and its hand-back of the role's topic frees nothing,
while the process holding the claim keeps the role through both. Such a hand-back does not take
the lane topic out of the record either, because one interest record serves every process under
one session id and that topic is the interest half of a claim that still stands, written there
by the claim itself: `POST /v1/interests/unsubscribe` answers in `removed` each topic the request
named that the record no longer holds, one it never held included, which is not always the list
the request named. The second process is granted
the role once the first stops answering for the claim and the live window passes, and only while
the listener can tell that the first process stopped, and not that the listener itself failed to
renew the claim: the claim reads the same either way. So the listener refuses that one grant and
claims nothing, rather than hand a live holder's role away, while it cannot read its own view of
the role claims (a listener that has just restarted is still filling it), while that view's
last full read of the role claims is more than 2 minutes old (see
[Health and readiness](#health-and-readiness)), and while the listener's own renewal of that role
for its holder failed inside the live window. In the first case the answer is the bus-unavailable
`503` with `Retry-After: 1`. In the other two NATS did answer, and the answer is the `409` the
second process gets while the first still answers for the claim: it names the claimant's own
session as the holder, carries no `Retry-After`, and its error opens with
`envoy: the role grant guard refused the claim` and names which of the two cases it is. Both
Oh My Pi and Claude Code wait out that `409`, where a `503` stops a relaunched Legion pane after
two attempts. Claude Code waits for at most the live window and 10 seconds. A refusal for a
failed renewal ends one live window after the last failure, so it ends inside that wait unless
one of the listener's calls to NATS for that session fails again more than about 10 seconds
into the wait. A claim from the
process the standing claim already names is granted in all three cases, since it takes the role
from nobody. `GET /v1/roles/<role>` answers the holding process's `client_instance_id` beside the
holder's session id where the claim names a process, and leaves
the field out where it names none, which is how a refused claimant tells its own session id
held by another process from a different session.

A registration renews every claim its own process holds, whatever topics it carries. What says a
role was given up is the claim itself: a hand-back that could not free the claim — a release of
that role's lane topic stating no client instance, the shape a client built before this change
sends, or any caller that leaves the instance out, so any process of the session can send it —
marks the claim instead, whether it names a process or none, no registration renews a
marked claim, and the reaper frees the role at its next pass past the live window: one live
window plus up to one reap interval, about ten minutes with the defaults above.
`GET /v1/roles/<role>` answers `handed_back: true` for such a claim,
on the 200 and on a lapsed holder's 404 alike, and leaves the key out otherwise. Both Oh My Pi
and Claude Code read a marked claim as a role they do not hold, so a holder whose claim names its
process and was marked this way claims the role again at its next heartbeat and has it back, the
fresh record carrying no mark. A soft claim over a marked claim that names no process is refused
until its renewal is older than the live window, or the reaper frees it; the way back is an
outright claim (no `soft`), which lands at once. A release that states no client
instance frees no claim, and no release but the administrator's force frees a claim that names
no process. A registration that states no client instance at all renews the claims of its own
session that name no process, so the claim of a client that states none is kept while it runs. A
registration that names a process adopts a claim that names none only at the first heartbeat
after the claim was written, before any registration that states no process has renewed it —
any process of the session, not only the one that took the role; after such a renewal no
registration takes it. A release
that loses its conditional delete to a record written since is not reported as a release: the
claim is read again, a record still naming that same session and that same process, and carrying
the same `grant_id`, is its own holder's renewal, and the delete goes out again at the revision
that renewal left, three deletes in all. A claim renewed under every one of them is left standing
and fails the request naming the role, so a client that is handing a role back sends the hand-back
again rather than leaving the role held while its own registrations renew the claim. A claim
granted again since the release read the claim, to any process, the one the release states
included, and in any millisecond, is no claim the release read: it is left standing, as the
hand-back's mark leaves it.

Dispatch judges a role route's holder by the same two windows, and both processes carry the same
values: give every listener of a deployment and Dispatch's server the same
`ENVOY_SESSION_LIVE_WINDOW` and `ENVOY_SESSION_GONE_HORIZON`. With a horizon only the listener
carries, Dispatch counts the event of a holder that listener still calls `unresponsive` as sent
with nothing to send, and the event reaches that holder never.

So read `state`, never the length of the list: a session missing from the default list has not
ended, and a session that reads `unresponsive` is working.

Whether a session is delivered to through its own consumer, read from its row: `delivery` is
`consumer` when its listener holds that consumer and relays it, which is every session a current
listener registers. It is the empty string for an entry an earlier listener left on the core
path, and the key is missing altogether on a listener older than the field.

## The NATS grant a Legion daemon needs

Legion's daemon reads Dispatch, GitHub and listener events from the stream through a durable
consumer per project for each: `legion-go-<project>-dispatch` (filtering
`notifications.dispatch.issue.>` alone), `legion-go-<project>-github` (filtering each repository
the project works in) and
`legion-go-<project>-wake` (filtering `notifications.legion.wake`, the listener's own wake).
The listener reports three kinds of wake there: `role_message` for a role with no live holder,
`agent_message` for a direct message to a gone session, and `followed_topic` for a message on a
topic a gone session follows, naming the session and the subject. A shared listener reports a
followed-topic wake at most once for a session and a subject in each five minutes, and an edge
listener or a listener of an earlier release reports none. The listener also publishes
`listener_ready` to say that it is reporting. The daemon sends its own notices to roles and to the
controller through the listener's HTTP API, not over NATS.

So the NATS user the daemon connects as needs these permissions:

When `envoy-infra:gcp:NatsHub` or `envoy-infra:gcp:ClusteredNatsHub` renders this user, its
`daemon` field set to `true` selects `core.DaemonPermissions()`, which is this table and nothing
more. That set cannot hold the delete of the daemon's earlier consumers (below), so a daemon user
of either hub that should delete them sets `permissions` instead: the table's entries and that
delete.

| Publish | Subscribe |
| --- | --- |
| `$JS.API.STREAM.INFO.ENVOY_NOTIFICATIONS` | `notifications.envoy.exceptions.notifications.role.>` |
| `$JS.API.STREAM.MSG.GET.ENVOY_NOTIFICATIONS` | `_INBOX.>` |
| `$JS.API.CONSUMER.INFO.ENVOY_NOTIFICATIONS.>` | |
| `$JS.API.CONSUMER.CREATE.ENVOY_NOTIFICATIONS.>` | |
| `$JS.API.CONSUMER.MSG.NEXT.ENVOY_NOTIFICATIONS.>` | |
| `$JS.ACK.ENVOY_NOTIFICATIONS.>` | |

The last row is the subject a consumer acknowledges a message on. Replies to the API requests come
back on `_INBOX.>`. The stored-message get (`STREAM.MSG.GET`) is how `legion state` reads each
consumer's oldest waiting message, whose time is the consumer's lag, and how the daemon confirms
its Dispatch consumer has nothing waiting before admission releases the roots it held for that
consumer to catch up; it only reads, one message at a time. A daemon whose user lacks it still
runs. NATS does not answer a request it refuses, so the daemon's state shows each consumer with
messages waiting as `unavailable: read the oldest waiting message: context deadline exceeded`, its
waiting count still shown and the other consumers unchanged; a reconcile reads the Dispatch
consumer as not idle and holds the roots its listing shows behind their log, the hold poller
releases them on the consumer's own count, and the daemon's log names the refused subject.

Once its consumers are open, the daemon also deletes at each start the consumers its earlier
releases made for its project and the running release no longer opens: today
`legion-go-<project>-dispatch-server`, which releases v13.19.0 to v19.29.3 opened on Dispatch's
`server.started` announcement. It sends one `$JS.API.CONSUMER.DELETE.ENVOY_NOTIFICATIONS.<consumer>`
request for each name and nothing before it, and a delete answered "consumer not found" counts as
done. The table holds no consumer delete, since the delete names the project and
`core.DaemonPermissions()` takes none. So a `gcp:NatsHub` or `gcp:ClusteredNatsHub` user with
`daemon: true` is refused the delete at every start, and so is a daemon the NATS auth service
admits by its service token, which the service answers with the same set. A user of either hub
that should delete sets `permissions` in place of `daemon` (both hubs refuse a user that sets
both): the table's entries, and
`$JS.API.CONSUMER.DELETE.ENVOY_NOTIFICATIONS.legion-go-<project>-dispatch-server` for its project.
A daemon whose user lacks the delete still starts. NATS does not answer the delete it refuses, so
the daemon waits two seconds for it, logs `NATS refused the daemon a permission` with the subject
at error and `intake: an earlier release's durable consumer's delete was not answered in time` at
warn, and leaves the consumer on the stream. The server logs a `Publish Violation` naming the
subject, which an `aws:NatsService`'s `auth-error` log filter counts into its `AuthErrors` metric.
A release that renames one of the daemon's consumers adds the old name to those deletes, so its
delete goes into the grant before that release reaches the daemon.

The consumer subjects end in `>`, so the grant reaches every consumer of `ENVOY_NOTIFICATIONS`,
not just the daemon's three: a holder of the daemon's seed can read, recreate with another filter,
and drain any consumer of the stream, every host's listener consumer and another project's daemon
consumers included. It can also create a push consumer whose delivery subject is any subject at
all, so it can send the stream's messages to subjects it may not publish to itself: role lanes,
other clients' inboxes, `agentstream.*.control`. Treat the daemon's seed as a credential of the
whole stream and of every subject a push consumer can deliver to. Its `_INBOX.>` subscription
also receives every reply any client on the server gets, key-value reads and watch updates
included, such as the listener's `envoy_roles` and `envoy_sessions` watchers.

When `envoy-infra:gcp:NatsHub` or `envoy-infra:gcp:ClusteredNatsHub` renders this user,
`daemon: true` selects `core.DaemonPermissions()`, the table without the earlier consumers'
delete, and `permissions` names the table's entries with that delete; a user sets one of the two.

The `$JS.API` subjects are chosen by the NATS client library, not by Legion's code: the same
consumers written against another client library ask for different ones. So a grant is proven by
running the daemon's consumers under exactly that grant, against a real server, and watching for a
refusal: create them all, restart onto them, have Dispatch and GitHub events
acknowledged, and read their lag as `legion state` does. The daemon logs every refusal at error as
`NATS refused the daemon a permission: its NATS user lacks that grant`, with the operation and the
subject. `packages/daemon/internal/daemon/nats_permissions_test.go` in the repository runs that
proof against the server images the hub runs, and `docs/kubernetes.md` says how the daemon's
credential is configured.

## Running the listener

The listener is `envoy-listener` in the `ghcr.io/cybermonklabs/legion/envoy` image. Pin it by digest and
verify it as [Running Dispatch](/legion/dispatch/running-dispatch/) shows.

It needs nats-server v2.15.0 or later, and the hubs this repository deploys run v2.15.1. An
earlier server loses a message it is pushing to the listener's durable consumer as that
consumer's only subscriber goes, as at a restart or a cut connection: it miscounts that push and
drops the message at the ack wait, with no redelivery, so a session never receives it.

| Setting | What it is |
| --- | --- |
| `ENVOY_MACHINE_ID` | Required. Names this listener; its durable consumer is `listener-<machine id>`. A space in the id is a hyphen in the name, and a `.`, `*`, `>`, `/` or `\` is `%` and two hex digits, so `host.example.internal` names `listener-host%2Eexample%2Einternal`. The listener refuses to start with an id that holds `%`, since that id can name another machine's durable. |
| `ENVOY_INSTANCE_ID` | Names this process among the listeners that run for one machine id. Every JSON line the listener writes carries it as `instance`, beside `machine_id`, and the listener's main NATS client is named `envoy-listener <instance>`. Unset or empty, the listener takes the host name, which in Kubernetes is the pod's name, and refuses to start when the host name is empty or cannot be read. |
| `NATS_URLS` | Required. Comma-separated NATS addresses, such as `nats://<nats-host>:4222`. A URL after the first that carries a user name or password names its scheme (`nats://`, `tls://`, `ws://` or `wss://`), and a comma in a credential is written `%2C`. |
| `NATS_NKEY_SEED_FILE` | The NATS user to connect as, as a file holding its seed. |
| `ENVOY_ALLOW_REMOTE_NATS` | Set to `1` when NATS runs on another machine; otherwise the listener refuses it. |
| `ENVOY_NATS_SOCKS5_PROXY` | A SOCKS5 proxy, as `host:port` (for example `127.0.0.1:1055`), that every NATS connection goes through, each server's host name handed to the proxy unresolved. Needs `ENVOY_ALLOW_REMOTE_NATS=1`, since the proxy decides which server a connection reaches. |
| `ENVOY_LISTEN_HOST`, `PORT` | Where to listen. Defaults: `127.0.0.1` and `9020`. |
| `ENVOY_PROXY_PORT` | An optional second port for a trusted TCP proxy. This port requires a PROXY protocol v1 or v2 TCP header and uses the peer address from that header. Only trusted proxies may reach it. The main port does not read PROXY headers. Both ports use the same authentication. |
| `ENVOY_KEEP_ROLE_WITHOUT_SOURCE_SESSION` | Set to `1` for old daemons that do not include `source_session` in role publishes. If the role has no live holder, the listener can keep the publish for one hour. For these publishes, the listener hands the message to a stopped role's daemon only if the publish explicitly requests a handoff. The default behavior stays unchanged. |
| `ENVOY_API_TOKEN` | The bearer token `/v1` callers must send. |
| `ENVOY_OIDC_ISSUER`, `ENVOY_OIDC_AUDIENCE` | Also accept Kubernetes service-account tokens from that issuer for that audience. Set both or neither. The listener reads the issuer's discovery document in the background and when such a token needs it, never before it starts: while the issuer cannot be read, the listener serves everything else and answers such a token `503` with `Retry-After`, so its caller tries again. A listener started then still becomes ready, so watch `/healthz`'s `oidc` field or the `envoy_listener_oidc_issuer_discovered{issuer="cluster"}` gauge, which read `false` and `0` until the issuer is read. |
| `ENVOY_OIDC_ACCOUNTS` | The service accounts whose tokens the OIDC pair admits, as `system:serviceaccount:<namespace>:<name>` subjects separated by commas or spaces. Unset or empty, every account the issuer signs for is admitted; a value that names no account, only spaces or commas, refuses startup, and so does a stray comma that leaves an entry empty. Any pod of a cluster can get a token for any audience, so set it on a listener that takes no shared token. |
| `ENVOY_OIDC_GOOGLE_AUDIENCE`, `ENVOY_OIDC_GOOGLE_ACCOUNTS` | Also accept a Google identity token that Google signed for that audience, for a caller that runs on Google Cloud and holds no Kubernetes token, such as a Cloud Run service. The accounts are service account addresses separated by commas or spaces; the token must name one of them, with its address verified, so the caller asks its metadata server for the token with `format=full`. Set both or neither. Google's discovery document is read as the issuer's above: while it cannot be read, such a token is answered `503` and the listener serves everything else, and `/healthz`'s `google` field and the gauge's `issuer="google"` series report it. |
| `ENVOY_DISPATCH_PRINCIPAL` | Dispatch's own account: a `system:serviceaccount:<namespace>:<name>` subject the OIDC pair admits, or a Google service account address the Google pair admits. A listener Dispatch sends through must name it, and Dispatch must present its own identity to that listener (`ENVOY_ACCOUNT_TOKEN_FILE`, or `ENVOY_ACCOUNT_GOOGLE_AUDIENCE` on Google Cloud), or Dispatch sends no direct message through the listener's send route: every Dispatch send carries the source `dispatch`, which `/v1/messages/send` takes only from a request whose token proves this account. A message to a session that no store of the listener knows still goes, since Dispatch publishes it on the session's subject itself (`queueForUnknownSession`). Other callers that send source `dispatch` get `403` naming `source`, as do all callers while this value is unset. Only a send whose token proves this account may carry `role`. Other callers that send `role` get `403`, as do all callers while this value is unset. If the role moved to another live holder, the listener keeps the message for that holder and answers `202` with `kept`. If the role has no live holder, no Legion daemon takes the send, and the send names no `source_session`, the listener keeps nothing and answers `404` with `role_not_kept`. The publish route's `404` omits the code. If the send names a `source_session`, the listener keeps it and answers `202`. A role publish may name `dispatch_post` only from this account too. The start log's `listener role marks:` line names this account as the one caller whose send may carry `role` and source `dispatch`, or no caller while this value is unset. A value no configured identity pair can prove prevents startup. |
| `ENVOY_ALLOWED_HOSTS` | Comma-separated host names or addresses, with no port, that a listener with no bearer serves `/v1` to besides loopback. Set it to each name clients reach such a listener by, such as a forward to it. |
| `ENVOY_NATS_REPLICAS` | The deployment's replica count, a whole number from 1 to 5; default `1`. The listener creates the `ENVOY_NOTIFICATIONS` stream and its buckets with this many copies and raises one it finds with fewer, at start and every 30 seconds after ([Keeping the stream](#keeping-the-stream)). More than 1 needs a clustered NATS: a single server refuses it, and the listener then exits at start with an error naming the variable. Any other value refuses startup. Give every Envoy program of a deployment the same value: a clustered deployment sets it in every listener and in Dispatch's server. |
| `ENVOY_STREAM_MAX_BYTES` | The `ENVOY_NOTIFICATIONS` stream's size limit, a positive whole number of bytes. Once the stream holds that much it refuses every new message and keeps every one it holds, which leaves only when it is 72 hours old, and the sender gets an error it can retry: the listener answers a GitHub webhook `503`, which Dispatch's redelivery sweep has GitHub send again (on a doubling backoff, until GitHub records the delivery or 72 hours after its first failed attempt); Dispatch's outbox retries its event; an agent's send or publish fails with `stream ENVOY_NOTIFICATIONS is full`. Size the limit above what the stream takes in 72 hours at its busiest, with room to spare. Unset, the listener creates the stream with no limit and keeps a limit the stream already has; set, it raises a smaller limit, or none, to its own at start and every 30 seconds, and never lowers one ([Keeping the stream](#keeping-the-stream)). A limit larger than the NATS server can reserve makes the listener exit at start with an error naming the variable. Give every Envoy program of a deployment the same value: a clustered deployment sets it in every listener and in Dispatch's server. |
| `ENVOY_SENDER_MESSAGES_PER_MINUTE` | How many messages one agent session may send through this listener in a minute, sends and publishes together: a whole number from 0 to 60000. Unset, blank or `0` sets no limit. A message past the limit is answered `429` with a sentence that says when the session can send it again ([The sender limit](#the-sender-limit)). Any other value refuses startup with an error that names the variable. |
| `ENVOY_SENDER_MESSAGE_BURST` | How many of those messages one session may send at once: a whole number of 1 or more. Unset, it equals the rate. Set with no rate, or with a rate of `0`, it refuses startup, and so does any other value. |
| `ENVOY_SESSION_LIVE_WINDOW` | How long after its last registration a session reads `live`, as a Go duration; default `5m`. Past it the session reads `unresponsive`, which is not dead ([Live, unresponsive, gone](#live-unresponsive-gone)). It is also how long a role claim stands renewed after its holder's last registration: a claim renewed inside it is kept, and the process that holds it keeps the role. Dispatch's server reads it too and judges a role route's holder by it, so give every listener of a deployment and Dispatch the same value. |
| `ENVOY_SESSION_GONE_HORIZON` | How long after its last registration a session reads `unresponsive` before it reads `gone`, as a Go duration; default `1h`. The role claim reaper releases a claim only once its holder's session is `gone`, and then only when nobody renewed that claim inside the live window; the one claim it releases while its holder's session still answers is one a hand-back marked. An unsubscribe, a deregistration and an edge listener's registration release a claim as well ([Live, unresponsive, gone](#live-unresponsive-gone)). Keep it below the session bucket's maximum age (`ENVOY_SESSION_MAX_AGE`), or a record the bucket expires first reads `gone` before the horizon. A listener whose bucket's age is at or below the horizon logs a warning at its start. Dispatch's server reads it too and judges a role route's holder by it, so give every listener of a deployment and Dispatch the same value: a horizon only the listener carries has Dispatch count an event sent to a holder the listener still calls `unresponsive`, with nothing sent ([Live, unresponsive, gone](#live-unresponsive-gone)). |
| `ENVOY_SESSION_REAP_INTERVAL` | How often the session reaper deletes the records of `gone` sessions, and settles the session bucket's maximum age, as a Go duration; default `1m`. |
| `ENVOY_SESSION_CONSUMER_SWEEP_INTERVAL` | How often the listener deletes the stream consumers of sessions that read `gone`, as a Go duration; default `5m`. A session that deregisters has its consumer deleted with its registration, and one that simply ended — its pane closed, its box rebooted — deregisters nothing, so this sweep is what frees the slot it holds, within one pass of the session's record leaving the `envoy_sessions` bucket ([Messages a session missed](#messages-a-session-missed)). A pass deletes at most 256 consumers, each checked against the `envoy_sessions` bucket before it goes, and runs only on the listener task that holds its machine's durable binding; the rest wait for the next pass. |
| `ENVOY_ROLE_CLAIM_REAP_INTERVAL` | How often the role claim reaper looks for role claims nobody has renewed inside the live window whose holder is `gone`, or which a hand-back marked, and releases them, as a Go duration; default `5m`. Besides the reaper, only an unsubscribe, a deregistration and an edge listener's registration release a claim ([Live, unresponsive, gone](#live-unresponsive-gone)), and the reaper keeps a claim its holder still renews whatever that holder's session record says. While `ENVOY_SESSION_MAX_AGE` is below `ENVOY_SESSION_GONE_HORIZON`, keep it at or above that age: a record the bucket expires reads `gone` before the horizon, so a shorter period takes a merely stalled holder's role that much sooner. Once the maximum age covers the horizon no record goes early, and the period only says how long past the horizon a `gone` holder keeps its role: keep it well inside the horizon instead. |
| `ENVOY_SESSION_MAX_AGE` | The `envoy_sessions` bucket's `MaxAge`, as a Go duration: how long a registration record survives in NATS. Unset, the listener leaves an existing bucket as it is, and creates a missing one at `2h`, an hour past the default gone horizon. A bucket an older listener created keeps its `5m` until this setting raises it. A listener whose bucket's age is at or below `ENVOY_SESSION_GONE_HORIZON` logs a warning at its start that names both values. `/healthz` reports the age in use as `session_max_age` and the gone horizon as `session_gone_horizon`. |
| `ENVOY_WEBHOOKS` | Which webhook routes to mount, for example `github,slack`. With `github` the listener publishes GitHub's lane (`notifications.github.>`). Two kinds of NATS user may publish on it directly: on a NATS whose users envoy-infra renders, a `listenerMachineId` user with `githubWebhook: true`; on a hub whose NATS auth service admits the listener, a `webhook-listener` entry of `BROKER_NATS_SERVICES`. Under any other user those publishes are refused. A session on a host user that it shares with the host's listener can still have a message stored under that lane, by a stream update that adds a subject transform, since that user keeps the stream's update. A session the auth service admits holds no stream update. For the host's sessions the gap stays open until dispatch://INFRA-840. |
| `ENVOY_GITHUB_WEBHOOK_SECRET` | Required with `github`: the webhook secret. |
| `ENVOY_REVIEWER_APP_ID` | The former name of `ENVOY_VERDICT_APP_ID`, read only while that is unset or blank. A value of it that is not a GitHub App id is logged at WARN and matches no App. |
| `ENVOY_VERDICT_APP_ID` | Required with `github`, unless the former `ENVOY_REVIEWER_APP_ID` is set: the id of the GitHub App that writes `legion-verdict`. The listener records a `tester` or `architect` check run only from that App, and no `legion-verdict` run from any App. It leaves the App's own check suites out of the CI record in every action, and logs `ci: left out the verdict App's own check suite` or `ci: left out the verdict App's own legion-verdict run` for each of the App's own, so a head settles beside the suite GitHub makes the App on each push, and the daemon's own verdict wakes no role. A value that is not a whole number above 0 with no leading zero refuses startup. Give Dispatch the same value as `DISPATCH_VERDICT_APP_ID` so both programs accept `tester` and `architect` check runs from the same App. |
| `ENVOY_GITHUB_MENTION_TRIGGER` | The mention that publishes a `.mention` event. Defaults to `@legion`. |
| `ENVOY_SLACK_SIGNING_SECRET` | Required with `slack`: the Slack app's signing secret. |
| `ENVOY_WEBHOOK_BODY_BUDGET` | The bytes of webhook body the listener holds at once across every webhook route; default 64 MiB. A delivery that finds no room within its route's short wait is answered `503` with `Retry-After: 1`. |

A listener on anything but loopback refuses to start without `ENVOY_API_TOKEN`, the OIDC pair or
the Google pair, unless `ENVOY_API_ALLOW_UNAUTHENTICATED=1` says that something else fences its
port, as the clustered hub's NetworkPolicy fences its listener's port.
A listener with none of them serves `/v1` only to a request whose `Host` is `localhost`, a loopback
address or a name in `ENVOY_ALLOWED_HOSTS`, and answers any other `Host` with a JSON `421`, so a
page that rebinds its own name to the listener's address cannot use the API.
Keep the API private: only `/webhook/...` needs to be reachable from GitHub and Slack.

The Google identity-token branch accepts both `https://accounts.google.com` and
`accounts.google.com` as Google's issuer, including when the projected-token verifier is also
configured. Both spellings require a listed, verified account address; addresses are compared
without case.

`/metrics` counts every `/v1` request the listener admits in `envoy_listener_requests_total`, by
`credential` — `shared_token`, `none` (a listener with no bearer, which admits a request with no
credential), `none_broker_token` (that listener, taking no broker token, admitting a request that
presents one, unverified), `oidc`, `google` or `broker` — and by `path`, the route that served it.
A request admitted on the shared token, with no credential or on an unverified broker token also
logs a warning, at most once a minute each, naming the route and the caller's address, so callers
that still use one of them can be found and moved to a credential the listener verifies.

Raising a bucket to `ENVOY_NATS_REPLICAS` copies is an update of the bucket's stream, so the
listener's NATS user needs `$JS.API.STREAM.UPDATE.KV_<bucket>` for each of its buckets beside the
info and create it already holds; the `envoy-infra` grant for a listener includes it. Under a grant
without it, a start that finds a bucket with fewer copies waits 10 seconds and exits with an error
naming the bucket and the variable:
`raise KV_envoy_interests: ENVOY_NATS_REPLICAS=3: context deadline exceeded`.

### Keeping the stream

Every Envoy program of a deployment carries `ENVOY_NATS_REPLICAS` and `ENVOY_STREAM_MAX_BYTES`, so
a clustered deployment sets both in every listener and in Dispatch's server. A start never writes
fewer copies or a smaller limit than it found, so an operator's raise of either stands, and
programs with different values do not fight: the most copies and the largest limit stand. But
JetStream's stream update has no compare-and-swap: a start with other settings, or none, or
another subject list, that reads the stream before another start writes it and writes after puts
the old subjects, copies, limit and metadata back.

So every program that owns the stream, each listener and Dispatch's server, reads it again every
30 seconds and puts back copies below its `ENVOY_NATS_REPLICAS`, a limit below its
`ENVOY_STREAM_MAX_BYTES` or none (when set), a consumer cap below the 24000 its binary carries, a
missing `envoy_stream_id`, and the 72-hour age and duplicate window and the discard policy (the
same in every release), and adds back each subject its own build carries that the stream lacks,
unless it overlaps a subject the stream has or is a role lane. It logs a WARN line
`envoy nats keeper restored the stream` with, for example,
`restored="replicas 1 -> 3, max_bytes -1 -> 2000000, max_consumers 1000 -> 24000, envoy_stream_id added as <id>, subjects added notifications.legion.>"`.
It never lowers the copies, the limit or the cap, so raising the limit of a full stream with
`nats stream edit ENVOY_NOTIFICATIONS --max-bytes=<n>` takes effect at once and stays. It only
adds subjects and never removes or replaces one, so two releases with different subject
lists do not switch the stream back and forth, and a subject a concurrent write dropped comes
back within 30 seconds from the keeper of the release that carries it. A stream that still
carries a role-lane subject is left to a start, which moves the role lanes off. It also raises
the buckets its program opens back to `ENVOY_NATS_REPLICAS` (`envoy nats keeper raised a bucket`,
with `replicas="1 -> 3"`). A pass that fails logs `envoy nats keeper could not restore the stream`
or `envoy nats keeper could not raise a bucket` and is tried again 30 seconds later; it never
stops the program.

The consumer cap is the one of these the binary carries rather than reads from a setting: 24000,
the most session consumers the stream holds at once. What keeps the count under it is not the cap
but the deletes: a session's consumer goes with its deregistration, and the listener's sweep
deletes the consumer of every session that reads `gone` within one
`ENVOY_SESSION_CONSUMER_SWEEP_INTERVAL` of its record leaving the `envoy_sessions` bucket, so
what the stream carries is the live sessions, those that ended without deregistering within
about the last `ENVOY_SESSION_GONE_HORIZON` and one sweep interval, and whatever a long-running
hub still holds from before that sweep, which drains 256 a pass. What a stream whose cap reads
`-1` or `0` means is the NATS
server's: from nats-server 2.15 the server caps such a stream at its own default of 1000, and
every server before that leaves it with no limit at all. So a start and the keeper raise a `-1`
or `0` to 24000 only on 2.15 or later, where that 1000 is the limit sessions run into, and leave
it as it is on an older server, which has no such limit to fix; a cap that is already a positive
number below 24000 is raised on every server. The keeper reads the server's version on each pass,
so a stream left as it is has its cap written at the first pass after the server is upgraded to
2.15. That rule assumes a server configured as the hub's is: the 1000 is the NATS server's own
server-wide default, `default_max_consumers`, and nothing in the listener checks it. A server
started with `jetstream { limits { default_max_consumers: <n> } }` puts that number in place of
the 1000; at `-1`, or at a number above 24000, a stream with no cap allows more consumers than
this binary's cap, so a start and the keeper lower it to 24000 rather than raise it. An account
holding its own positive `max_consumers` applies it to every stream of the account: above 24000
it is lowered the same way, and below 24000 the server refuses any stream whose cap is above the
account's, so the listener's create and its raise are both refused. An account `max_consumers`
of `-1` counts as not set and changes nothing. No deployment described here sets either: the
hub's `nats.conf` carries `max_file_store`, `max_memory_store` and `store_dir` and no `accounts`
block. An operator who sets one of them and wants a larger limit sets it on the stream instead,
with `nats stream edit ENVOY_NOTIFICATIONS --max-consumers=<n>` above 24000 and within any
account limit, which a start and the keeper leave as it is. Setting the cap on a stream the
server already holds needs nats-server v2.12.5 or later: every server before it refuses an
update that changes `MaxConsumers` with
`nats: stream configuration update can not change MaxConsumers` (measured on v2.10.29, v2.11.0 and
v2.12.0). That stops the listener's start with an error naming `max_consumers` and that version,
and Dispatch's server, which keeps serving, retries the reconcile and logs
`envoy nats reconnect hook failed; it is retried` until it passes. A create carries the cap on
every version, and a stream already at the cap needs no change. So a deployment whose NATS is
older than v2.12.5 and whose stream holds a positive cap below 24000 upgrades the NATS server
first, keeping its store, and the next listener start sets the cap; a deployment whose stream
carries no cap is refused nothing and takes the cap at the first start or pass after its server
reaches 2.15.

During a rollout with mixed settings the stream can therefore sit below the setting for up to 30
seconds after the last start. To lower the copies, or to lower or remove the limit, change the
setting in every program first, then run `nats stream edit <stream> --replicas=<n>` or
`nats stream edit ENVOY_NOTIFICATIONS --max-bytes=<n>` (`-1` for none); otherwise the next pass
puts it back. Lowering the cap
(`nats stream edit ENVOY_NOTIFICATIONS --max-consumers=<n>`, which also needs nats-server v2.12.5
or later) needs every program's binary carrying the lower cap first, for the same reason.

nats-server v2.15.1 keeps no id of a message the full stream refused, so a retry under that id is
refused the same way while the stream is full and stored once it has room, with no operator step.

A send, a topic publish or a role send that the stream answers as a duplicate of another
request's copy, a repeat under the same idempotency key, is answered `200` with `duplicate: true`
and an answer read from that stored copy. When the listener cannot read that copy back, the
answer is `503` with `Retry-After: 1` and the body `envoy: the stream already knows this message's
id, and no stored copy of it was read: …`, and the same request again gets the copy once it can
be read. The stored copy is answered whole, its `event_id` included, to its own request and to
its own sender: the same `source` and the `source_session` the copy names and, where the request
presents a secrets-broker token, the session the token proves. A copy that names no session is
whole only to its own request, since no caller can prove it owns it. Anyone else repeating the key
gets nothing the other sender wrote. A request that sends the header `Envoy-Reads: key-taken`
learns only that the key is taken: the copy's `event_id`, its times, its topic, its dedupe key and
the reply it asks for. Any other request gets the envelope the listener built for it, with
`duplicate: true`, as every repeat got before this answer existed, so a client of an earlier
release still reads it. The TypeScript clients (`envoy-client`, and the `pi-envoy` and
`claude-envoy` tools through it) send the header on a send or a publish that names its session,
and report the shorter answer as not delivered, naming the copy's `event_id`. Dispatch sends it
and records the answer as a duplicate. The Legion daemon reads only the status.

### The sender limit

`ENVOY_SENDER_MESSAGES_PER_MINUTE` and `ENVOY_SENDER_MESSAGE_BURST` limit how many messages one
agent session sends through a listener, on `/v1/messages/send` and `/v1/messages/publish`
together. The listener keeps one count for each sending session. The count starts at the burst and
gains one message every 60 seconds divided by the rate, up to the burst. The listener reads the
count after the request's own checks and before it reads a session, finds a role's holder,
reports a wake or stores the message. At 0 it refuses the message. The message is then not
stored, is not kept for a later holder of a role and reaches no session, and no wake is reported
for it.

The refusal is HTTP `429`. `Retry-After` gives the whole seconds, rounded up and at least 1, until
the count holds one message again. The JSON body holds `reason: "sender_rate_limited"`,
`retry_after_seconds` (the same seconds), `messages_per_minute`, `burst`, and an `error` that is
this sentence with the values filled in:

```text
Your sending is rate limited. This message was not sent. This listener lets one session send <rate> messages a minute and <burst> at once. You can send it again after <seconds> seconds.
```

Where a value in the sentence is 1, its noun is singular: `1 message a minute`, `after 1 second`.

Each client shows the agent that sentence: the Oh My Pi tools `envoy_send` and `envoy_publish`
and the Claude Code tools return it as the tool's error, and `envoy-send` prints it and exits 1.
No client sends the refused message again by itself. The one exception is the stall notice that
Legion's Oh My Pi plugin sends for a stuck tool call: it waits the seconds the refusal names and
sends the same notice again, at most 3 times. The request's log line has the outcome
`sender_rate_limited` and the field `sender`, which names the session the limit counted. The line
of each message that cost its sender one has that field too, and no other line has it.

The sender is the session that a secrets-broker token proves, else the request's `source_session`.
The listener counts only a message whose `source` is `agent` or absent and that has a sender. It
does not count a message with another source, such as Dispatch's (`dispatch`) or Envoy's own
(`envoy`). It does not count a message with no sender either, which is how the Legion daemon sends
its notices.

A secrets-broker token names the session that the listener counts. A caller that presents one
and names another session in the body gets `403`. A caller that the listener admits on a bearer, or
with no credential where `/v1` is open, names the sender itself in `source_session`. Such a caller
can send under another session's id and spend that session's count, which then takes up to
`burst × 60 ÷ rate` seconds to fill again. That caller can already send messages as that session.

A token does not make a message with another `source` count. The agents' own Envoy tools send
the source `agent` and give the agent no argument for it, so the limit counts each of their
messages that has a sender. A caller that writes its own request can give another source, so the
limit is not a security boundary.

A counted message costs one when the listener stores it, may have stored it or reports a wake for
it, whatever the answer is, except where this section says it costs nothing. A role send answered
`504` costs one whether or not a forward went out, also when the window ended before the first
forward. The listener does not tell a `504` that forwarded nothing from one whose forward the
stream may hold. A `503` after the listener sent the
message to the stream, such as a write whose acknowledgement did not arrive in time, costs one
too, since the stream may hold it. A message the listener refuses before any store or wake report
costs nothing, such as a `400`, a `403`, a `413` or a `503` before the listener sent anything,
one while it waits for NATS to reconnect among them. A repeat that the listener recognises costs
nothing too: one the stream answers as a `duplicate`, a repeat of a role message kept for the
role's next holder, and a repeat of a role forward the route made in the last 10 minutes. So does
an echo, a role message from the session that holds the role. So does a role message whose keep
for the role's next holder stored nothing because the stream does not capture the role's kept lane,
answered with a `503` as above, though its wake report went out. A `duplicate` that answers the
listener's own second send, made after its connection to NATS closed under the first, costs one,
since the first may have stored the message. A role send's echo, repeat, `403` or keep that stored
nothing costs nothing only while the send has made no forward. After an earlier forward of the same
send it costs one, as any answer then does, since that forward may have stored the message. A
repeat that finds the count at 0 is refused as a new message is, because the listener reads the
count first.

Each listener process keeps its counts in its own memory. So each replica of a listener keeps its
own count for a session, and a restart fills each count again. The start log states the limit in
one line, `listener sender limit: <rate> messages a minute, <burst> at once, for each agent session
in this process`, or `listener sender limit: none`. Where the rate is 1, the line reads
`1 message a minute`. The `envoy-infra` components take the two values as the inputs
`senderMessagesPerMinute` and `senderMessageBurst` ([With Pulumi](#with-pulumi)).

### With Pulumi

The `envoy-infra` Pulumi plugin runs the listener on a Docker host from a Pulumi program in any
language, as the component `envoy-infra:host:Listener`, and a NATS server for it on Google Cloud,
as `envoy-infra:gcp:NatsHub` on one VM or as `envoy-infra:gcp:ClusteredNatsHub`, three NATS
servers on a GKE cluster that also runs the session listener as a workload of its own, which the
component's optional tailnet hosts forward to. It also deploys Dispatch on Google Cloud as
`envoy-infra:gcp:Dispatch`, which runs the Dispatch workloads, served over a tailnet, at a public
origin or inside the cluster alone. That component makes its own Autopilot cluster and private
Cloud SQL instance, or uses a cluster, an instance, or both, that another program makes. A hub
user with `dispatchMachineId` renders the NATS user `envoy-dispatch` shares with its listener. Its
[README](https://github.com/cybermonklabs/legion/blob/main/packages/envoy/infra/README.md) says how to
install it, what each component deploys and which settings it sets.

### Health and readiness

`GET /healthz` needs no credential:

| Answer | Meaning |
| --- | --- |
| `200` `starting` | The listener is still binding its durable consumer. |
| `200` `healthy` | Everything answers. The body includes the consumer's lag; `session_max_age`, the `envoy_sessions` bucket's maximum age in use as a Go duration string such as `"2h0m0s"`; `session_gone_horizon`, the gone horizon the listener judges a session record by, in the same form; and `role_claim_repair`, how fresh the listener's copy of the role claims is (below). |
| `200` `degraded` | A passing key-value failure the listener is retrying, or a role claim view that answers no read: its watcher's first scan has not delivered every claim, so `GET /v1/sessions` and `GET /v1/registry/<session_id>` answer the bus-unavailable `503` until it has. Both repair themselves, so the answer stays `200`. A key-value failure's body carries `status` and `error` alone, and the listener checks nothing after it, so it can stand in front of a lost durable consumer. The role claim view is checked last, after every check that can answer `unhealthy`, and its body keeps the `healthy` body's fields. Also `role claim repair unavailable` when the listener's last full read of the role claims is more than 2 minutes old while the view answers: its body keeps the `healthy` body's fields too, and `GET /v1/sessions` still answers `200` from the copy. Before the first full read completes the view answers no read, so the answer is then `role claim view unavailable`. Also `KV watch rebuild unavailable` when the listener has not rebuilt its key-value watches for a minute after a NATS reconnect: its caches serve what they last held, and the answer stays a `200` because the container health check and the readiness probe both read `/healthz`, so refusing would take out the one listener still serving those caches and replace it with one that rebuilds into the same failure with empty caches. |
| `503` `unhealthy` | NATS is unreachable, the subscription or a cache watcher stopped, the durable consumer is gone, or the durable consumer is `not bound to this listener's subscription`, which a durable deleted and created again under the listener leaves. `role lane subscription inactive` when the role lane's own connection is down or holds no valid subscription, since no role message is forwarded then. While that lasts, the listener's self-health check logs `self-health probe failed` every 30 seconds, and logs `self-health recovered` once the lane is back; it never restarts the listener for it. An alert should match the line's `msg`: its `error` reads `role lane subscription inactive` alone only while nothing else fails. When the NATS server refused the lane's subscription on a connection that stays up, as a configuration reload that takes the grant away does, each check sends the subscription again, in the shared queue group and then in the machine's, as the lane's start does. So a reload that gives the grant back brings the lane back with no restart, and one that takes away only the shared group's grant leaves the lane in the machine's group. While the grant stays missing, each check costs one subscription, one refusal from the server and one `envoy nats async error` line in each of the two groups, every 30 seconds. `nats credential refused: …`, naming the refusal, while the listener's start waits for NATS to admit its credential (below). |

`role_claim_repair` says how fresh the listener's copy of the role claims is. The listener reads
every role claim from NATS again one minute after each full read completes, and each such read
puts back a claim the copy lost and takes out one NATS no longer holds:

| Field | Meaning |
| --- | --- |
| `completed_at` | When the last full read of the role claims completed, RFC 3339 in UTC; `null` until one has. |
| `age_seconds` | How long before the answer that read completed; `null` until one has. |
| `bound_seconds` | `120`. A read older than this makes the answer `200` `degraded` with `role claim repair unavailable`. Before the first read completes, the answer is `200` `degraded` with `role claim view unavailable` instead. |
| `put_back` | How many claims that read put back into the copy. |
| `took_out` | How many claims that read took out of the copy. |

That `degraded` answer is never a `503`, so a readiness probe keeps the listener in service.
Meanwhile `GET /v1/sessions` still answers `200` from the copy, and a claim of a role held under
the claimant's own session id is refused with a `409` naming that session rather than granted (see
[Live, unresponsive, gone](#live-unresponsive-gone)). `/metrics` reports the same read as
`envoy_role_claim_repair_completed_timestamp_seconds`, `envoy_role_claim_repair_put_back` and
`envoy_role_claim_repair_took_out`, with no sample before the first read completes, so an alert can
watch the timestamp's age. No setting changes the minute or the 2-minute bound.

`GET /livez` needs no credential either. It answers `204` and reads nothing: no flush to NATS, no
cache ping and no read of the durable consumer. A liveness or startup probe reads it, so a bus
outage, a warming cache or a start that waits for its credential restarts no listener. Readiness
stays on `/healthz`, whose status tells a starting listener from a serving one.

A NATS server that refuses the listener's credential as it starts, at the connect or at the
`ENVOY_NOTIFICATIONS` stream's reconcile, does not end the start at once: a hub refuses a new nkey
until each of its servers has reloaded the configuration that names it, about a minute later. The
listener tries again after 1 second, doubling each wait up to 10 seconds, for up to 180 seconds
from its first try. The same wait, under the same 180 seconds, covers the start's later connects,
the role lane's and the session consumers', each on a connection of its own: one can meet a server
that has not reloaded after another got in through one that has. Meanwhile `/healthz` answers
`503` `unhealthy`, naming the last refusal, and `/livez` answers `204`. Once a server admits it, the
start goes on as usual, and `/healthz` stops naming the refusal as soon as that connect gets in. A
try in progress at 180 seconds may still succeed, and no try begins after it on a refusal: when the
last try begun by then is refused, the listener exits `1`, its last line naming its credential (an
nkey user by its public key) and the last refusal. A connect made after the 180 seconds tries ten
times, a second apart, as before. A dial that fails for any other reason, whenever it fails, ends
the start only after ten tries a second apart, as before, so a connect begun near the 180 seconds
still makes them. A reconcile that fails for any other reason, such as `ENVOY_NATS_REPLICAS` above
`1` on a single server, ends the start at once, and so does a step after a connect that got in, such
as the role lane's subscribe; such a line names the step that failed, and the credential only when a
server refused it. An edge
listener (`ENVOY_EDGE_PROJECTS`) only reads the stream and opens no role lane, and its start waits
out a refused credential at the connect, and a grant that refuses that read, the same way. A stream
the server does not hold, a read that times out, or any other failure of the read ends its start at
once.

`GET /readyz` needs no credential either. It answers whether /v1 can serve, and a load balancer's
health check reads it: `503 {"status":"starting"}` until the /v1 gate opens; after that
`503 {"status":"unavailable","error":"nats unavailable"}` while the bus does not answer, the check
that turns `/healthz` `503`, and `200 {"status":"serving"}` otherwise, again as soon as the bus
answers. It reads no store. It is the path for a balancer that sends requests to `/v1`, such as
the edge listener's, since `/healthz` answers `200` `starting` from the listener's first answer,
while `/v1` still answers `503`. It also takes a listener whose bus is cut out of the balancer's
backends, which the pod's readiness does not: GKE's standalone network endpoint groups keep an
endpoint whose readiness fails.

After a NATS reconnect the listener rebuilds the key-value watches its caches read through. A
rebuild that fails is tried again within seconds, so one that fails and then succeeds inside that
minute leaves the listener `healthy` and logs a warning rather than an error; only a rebuild that
has not succeeded for a minute is logged as an error and makes `/healthz` answer `200` `degraded`,
naming the rebuild and how long it has gone without succeeding. Page on that error line, not on
the health check: the health check and the readiness probe act on `/healthz` themselves, so a
listener taken out for a stalled rebuild is replaced by one that rebuilds into the same failure
with caches that warm up empty and drop the messages the running one still delivers.

`/v1` opens before `/healthz` leaves `starting`: as soon as NATS is connected and the session and
subscription caches are loaded. Until then `/v1` answers `503` `service starting`. During a rolling
deploy the new listener therefore serves `/v1` while the old one still holds the durable consumer,
and takes the consumer within two seconds of the old one exiting.

The two list reads, `GET /v1/sessions` and `GET /v1/interests/`, answer `503` with
`Retry-After: 5` and the code `refilling` whenever the listener cannot stand behind its session or
interest copy: before `/v1` opens, before the copy's first complete read, and once the copy has not
followed its bucket for longer than 2 minutes (half the bucket's `MaxAge` when that is shorter),
such as through a NATS outage. That answer is "try again", never an empty list: a session missing
from it is not a session that ended, and neither is one whose row reads `unresponsive`. A read of
the bucket again keeps every row until it completes.

`GET /v1/interests/?subject=<subject>` lists only the interests whose topics match the subject in
either name form, stopped sessions included, each matching session once with all its topics. It
answers the same `refilling` `503` as the whole list, and an edge listener refuses it as it refuses
the whole list.

Give the listener about 30 seconds to stop after `SIGTERM`. It stops taking requests, lets
deliveries in progress finish, then exits with a non-zero code so a restart policy brings it back.

## Running Envoy on one machine

`packages/envoy/deploy/compose/single-node.compose.yml` runs a NATS server with JetStream of its
own and the listener in front of it, both on `127.0.0.1` only. The agent sessions on that machine
register, subscribe, claim roles and send each other messages through it. Nothing on another
machine reaches it, and no GitHub or Slack webhook arrives, so no pull request or check events
reach the sessions. NATS takes no credential, so every user on the machine can read and send
messages through it: run it on a machine whose users you trust.

You need Linux with Docker Engine and the Compose plugin (`docker compose version` answers), and a
checkout of this repository; the images are public. The two services listen on `4222` (NATS),
`8222` (NATS monitoring) and `9020` (the listener). When something else on the machine uses one,
move it in `.env` (`NATS_PORT`, `NATS_MONITOR_PORT`, `ENVOY_LISTENER_PORT`) and use that port
wherever a command or the `envoy.json` below names the default.

The file pins nats-server 2.15.1 by digest: the release Envoy's own tests run their embedded server
on, and the one an earlier file's store was measured to open on (below). It needs a 2.15 release
because the consumer cap the listener sets replaces a limit only 2.15 and later apply: from 2.15 a
stream that sets no cap is capped by the server at its own default of 1000, where an older server
leaves such a stream with no limit at all and the listener leaves it as it is. What an older server
does refuse is a change of a cap the stream already holds: before v2.12.5 that update is answered
`nats: stream configuration update can not change MaxConsumers`, which stops the listener's
start; a server that creates the stream takes the cap at any version. A machine that ran an
earlier version of this file has an older server and a stream in its `envoy-single-node_nats-data`
volume: update your checkout, then
`docker compose -f single-node.compose.yml pull && docker compose -f single-node.compose.yml up -d --wait`,
which starts 2.15.1 on the same volume, and the listener's next start sets the cap. A store
written by nats-server 2.10.29 opens on 2.15.1 with its stream, its messages and its consumers
intact.

**The listener and the Legion daemon need nats-server v2.11.12, v2.12.4, or v2.14.0 and later**,
and refuse to start against any other, naming its version and those releases. From v2.10.26, and
in 2.11 before v2.11.12 and 2.12 before v2.12.4, nats-server can skip a message on a consumer that
filters on a wildcard and a literal at the same token, and a session's consumer does (its inbox in
both forms of its name), so on such a server a session would lose messages with no error. No 2.10
release has the fix, so every 2.10 is refused, and so are the first fixed releases' own
candidates. The 2.15.1 this file pins is past all of them; a machine still on an earlier file's
2.10 moves to it as above.

1. Write the machine's settings:

   ```sh
   cd packages/envoy/deploy/compose
   cp -n single-node.env.example .env
   ```

   Set `ENVOY_MACHINE_ID` in `.env` to what `hostname -s` prints; the file says
   what its other settings do. The other compose files here read the same `.env`, so `cp -n` leaves
   one that already exists alone (it may print `not replacing`): add to it the template's settings
   it lacks.

2. Start it:

   ```sh
   docker compose -f single-node.compose.yml up -d --wait
   curl http://127.0.0.1:9020/healthz
   ```

   `--wait` returns once both containers pass their health checks. The answer's `status` is then
   `healthy`, or `starting` for a few seconds ([Health and readiness](#health-and-readiness)). Both
   restart with Docker unless you stop them. `up` refuses an empty `ENVOY_MACHINE_ID` and an
   `ENVOY_IMAGE_TAG` that was never published; when a container stays unhealthy instead (a port
   already in use, say), `docker compose -f single-node.compose.yml logs --tail 50` says why.

3. Point the sessions at it in `~/.config/legion/envoy.json` (`mkdir -p ~/.config/legion` first):

   ```json
   {
     "dispatch": { "enabled": false },
     "envoy": {
       "enabled": true,
       "url": "http://127.0.0.1:9020",
       "natsUrls": ["nats://127.0.0.1:4222"]
     }
   }
   ```

   `"dispatch": { "enabled": false }` is for a machine with no Dispatch server; one that has a
   server keeps its `dispatch` section. When `.env` sets `ENVOY_API_TOKEN`, put the same value in
   `envoy.token`. A session under its own Oh My Pi profile, or with `ENVOY_CONFIG_FILE` set, reads
   another file; [Connecting an agent](/legion/dispatch/for-agents/#connecting-an-agent) says which.

4. Start an Oh My Pi session with `@sjawhar/pi-envoy` 10.0.0 or later
   (`omp plugin install @sjawhar/pi-envoy`), then `omp`. A session reads `envoy.json` when it
   starts, so restart any session that was already running; `/reload-plugins` does not reload it.
   Check that it registered:

   ```sh
   curl http://127.0.0.1:9020/v1/sessions
   ```

   When `.env` sets `ENVOY_API_TOKEN`, send that token as the bearer on standard input, so it is in
   no command line. This reads it from `envoy.json` with `jq`, which must be installed: without it
   the header goes out as `Authorization: Bearer ` and the listener refuses it.

   ```sh
   printf 'Authorization: Bearer %s' "$(jq -r .envoy.token ~/.config/legion/envoy.json)" |
     curl -H @- http://127.0.0.1:9020/v1/sessions
   ```

   The answer lists each live session with its `session_id`. Start a second session, and the two
   can message each other with `envoy_send`.

NATS keeps the event stream and Envoy's key-value buckets in the `envoy-single-node_nats-data`
volume. A restart keeps the last 72 hours of events, and the subscriptions and role claims of every
session still running; once NATS is back, each session shows what was sent to it, or published on
a topic it follows that the stream keeps, while NATS was down
([Messages a session missed](#messages-a-session-missed)). A running session renews its
registration every 90 seconds; once it stops, Envoy drops its role claims within minutes, and
keeps the topics it subscribed to itself for 30 days after its last registration. An Oh My Pi or
Claude Code session remembers the topics it follows, so when it is resumed it follows them again
and recovers what the stream kept for them.

| Task | Command, from `packages/envoy/deploy/compose` |
| --- | --- |
| Upgrade to the newest published image | `docker compose -f single-node.compose.yml pull && docker compose -f single-node.compose.yml up -d --wait` |
| Read the logs | `docker compose -f single-node.compose.yml logs -f` |
| Stop it, keeping its data | `docker compose -f single-node.compose.yml down` |
| Stop it and delete its data | `docker compose -f single-node.compose.yml down -v` |
