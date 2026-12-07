# Pi Envoy Extension

`@sjawhar/pi-envoy` is the Oh My Pi extension for Envoy messaging and the `dispatch` command,
the plugin every session loads. It shares the Envoy HTTP client, tool contract, envelope parsing,
and subject helpers with the other Legion adapters while keeping OMP's direct NATS subscriptions
and Pi delivery local (an inbound message reaches an in-flight turn at its next step instead of
waiting for it to end). The Legion lifecycle — the entry a Legion pane boots a root architect, a
phase worker or the controller with — is the separate plugin `@sjawhar/pi-legion` (`packages/pi-legion`), installed
beside this one in a Legion deployment; it reaches this plugin through the in-process interface
described in `packages/pi-shared/src/interface.ts`.

A topic subscription is an interest registered with the listener, which filters the session's own
durable consumer on it; the session's NATS connection holds one subject, the relay the listener
serves that consumer on. A role claim is
different: the listener arbitrates the core-NATS role lane for the current live holder, then
forwards the message with its original role topic to the holder's direct agent subject.
`envoy_unsubscribe` manages only normal topic subscriptions; it does not relinquish a held role,
and it keeps open, listing them as kept, the subscriptions another plugin holds for that role.
The stream captures every agent subject, so it stores each forward there, and the holder's own
consumer delivers it once — also after a restart or a dropped connection (below). No session
answers a receipt: a message sent through the listener's `POST /v1/messages/publish` waits only
for the stream's acknowledgement that it stored the forward, and answers the sender with an error
once four seconds pass without one. A role message no live holder can take is kept for one
hour: the next session to hold the role live in that hour is handed it once, and the publish
answers 202 with `kept_until`, the end of that hour. If no session takes it, the listener drops
it and sends a dead letter, an Envoy card that names it, to the session the publish named as its
source, unless it drops it more than an hour late. A `notifications.team.<name>` topic is stored
like any other followed topic. The listener refuses, by name, a publish to any other
`notifications.` topic that the stream does not capture, because no session would ever be
delivered it.

This extension claims the role for the session the host has open, and every automatic claim but
the launch role's (below) is soft: it names the session it continues, which is a fork's or
branch's parent, or the session this process last held the role under. The listener moves the
role off that predecessor only when the predecessor has no live registration, when its live
registration carries this extension instance's own client instance id, or when either side
carries no instance id. A predecessor another process still runs keeps the role, and the claim
is refused naming that holder. A claim
of a role already held under this session's own id is decided on the standing claim rather than
on the registration: the listener grants it to the process that claim names, grants it once
nobody renewed the claim inside its live window, and otherwise refuses it naming this very
session. A session refused a role another live session holds keeps running and stays registered,
without the role: it does not claim again at each heartbeat, and it takes the role on its next
session event once the holder is gone. A refusal naming this session's own id is never recorded
as one of those, since it is that other process's standing claim, which the listener grants the
moment that process stops renewing it: nothing is said, and the next heartbeat claims again.
Each healthy heartbeat also re-asserts a role this session already holds, and confirms it only
when the lookup names this session and this process and reports no hand-back; a re-assertion the listener refuses naming
this session's own id is that same standing claim, so the role stays held here, nothing is
recorded, nothing is said, and the next heartbeat asks again, while a refusal naming a different
session ends the role here. A lookup that answers `handed_back` is a role this process does not
hold, however exactly it names this session and this process: a client built before a release
stated its process hands a role's lane topic back under this session id without being able to
free the claim, and the listener marks the claim rather than freeing it, after which no
registration renews it. The pass that reads the mark claims the role again at once, and that
grant writes a fresh record with no mark, so a hold marked this way is back before the role
claim reaper could free it. Each extension instance mints its client instance id when it starts
and sends it on every registration, on every claim and release, and on the deregistration at
shutdown, where the listener removes the registration only while it carries the same id or none.
A registration also renews every role claim this session holds that names this same instance,
whatever topics it carries and unless the listener has marked that claim handed back;
a release frees only the claims naming it, so a second process that resumed
this session's id neither ends this one's role nor outlasts it. A hand-back the listener could
not make — a release its own holder's renewal beat under each of its three conditional deletes,
which fails the route rather than reporting a release it did not make — is sent again by the
next heartbeat, so the role is not left standing while this process's registrations renew its
claim. The transcript's `envoy-role-claim` entry names the session claimed for and this process
too: a release another process wrote on the same transcript ends no role here, and a claim
another process wrote is pressed only while this process holds none. The shared role state
behind all of this, its two serial queues and the handle each queued task acts through are
`src/registration-state.ts`, beside the extension's other `src/` modules. It builds the queues
from the generic serial queue of `src/task-queue.ts`, which holds each task's deadline timer. A
queued task acts through a handle that refuses every step past the task's deadline, or once its
session is no longer the open session.

A session pod's launch names the role its session holds in `ENVOY_SESSION_ROLE`, and that
session in `ENVOY_SESSION_ROLE_SESSION`: the id the pod starts the agent with (`omp
--session-id`). The deployment repository's sessions workload sets both once t-e-32 lands (it sets
`AGENT_SESSION_ROLE` today). While the named session's own records name no other role, every
pass that registers it — its start, each session event and each heartbeat — claims that role for
it outright, last-claim-wins, under the session's own credential, which the listener holds to
that very session. A holder that is another session is stale or wrong, such as an evicted pod's
session the registry still lists as live for some minutes, so the role comes back to the live
session at its next registration. The claim writes its transcript record once: a later claim the
newest record already names writes none. A move the model makes with `envoy_role_set` is a
record of its own, which no pass undoes. Without the variables no pass claims a role the
session's records do not name.

The role is that one session's alone, and each pass compares the session open then. Nothing
takes the variables out of the environment, so every process the agent starts in the pod gets
them, such as an `omp -p` review, whether it was started from the shell's environment or by a
`Bun.spawn` that names no `env`; so does an ACP host's other session, another extension instance
of the same process. Each of those is another session id, as is an id a `/new`, a `/fork` or a
tree branch mints, and none of them claims the role by any path: not at a registration, not from
the record of the claim a fork's or a branch's transcript copies, and not through `envoy_role_set`
or the Legion plugin's claim, which refuse it. A session the process moves to from the named one
hands the role back, and a resume of the named session claims it again. (A `task` subagent's
instance registers nothing at all, so it never claims a role.) A launch that names the role and
no session, or an empty one, names no holder, and no session claims it; an empty role names no
role. The first time a session the process decides for is refused the role, the process logs one
line, once for the process: `envoy: ENVOY_SESSION_ROLE <role> belongs to session <id or "none">;
this session <id> claims nothing`. Each refused session also shows the person one notice on
screen: `envoy: role <role> stays with the pod's session <id>; messages to the role are not
delivered here. /resume <id> takes it back`, or, when the launch names no session, `envoy: role
<role> is the pod's, but the pod names no session for it, so no session claims it; messages to
the role are not delivered here`. A role name given to `envoy_role_set` or the Legion claim is read
with the white space Go's `strings.TrimSpace` takes trimmed from both ends, as the listener reads
it (U+0085 included), so a padded name is the same role.

So a `/new`, a `/fork` or a tree branch in a pod moves the person off the role: its messages are
not delivered to the new session. The process hands the role back when it leaves the named
session, so nobody holds it until the named session runs again. The listener keeps a message sent
to a role nobody holds for an hour, unless its sender set `keep: false`, and hands it to the next
session that claims the role, so `/resume <id>` of the named session within that hour still gets
them: that session's own record of the claim is acted on, and it claims the role again.

A deployment can name, for each role, topics its holder follows while it holds the role:
`ENVOY_ROLE_TOPICS`, a JSON object from role name to a list of topics, which a pod's launch sets
as it sets `ENVOY_SESSION_ROLE`. For example, every message posted in a private Slack channel,
mention or not, for the session holding an alert owner's role:

```sh
ENVOY_ROLE_TOPICS='{"ops-owner": ["notifications.slack.*.C0ALERTS.message"]}'
```

Each time a hold of a named role lands in this process, however it was taken (the launch's role,
`envoy_role_set`, the Legion plugin's claim, a hold restored after a hand-back), the session
follows that role's topics and registers them at once, so its consumer is filtered on them from
the claim on rather than from the next heartbeat. A subject can be wanted twice, by the role and
by the session itself (a topic it followed with `envoy_subscribe`, or one its transcript
remembers), and it stays followed while either wants it. When the role ends, the subjects only
the role wanted are closed, each exactly, and taken out of the listener's registry, as a plugin's
role notices are; the session's own stay followed, the base of a `>` topic included. So a
relaunched session follows them again as soon as it takes the role, a new session that claims it
follows them too, and a session holding any other role follows none of them, though every pod
carries the same variable. `envoy_unsubscribe` of a subject the held role wants keeps it, saying
it lasts while the session holds the role, and drops only the session's own want of it;
`envoy_subscribe` of one makes it the session's own too, so the role's end leaves it.
`envoy_role_set` says which it now follows. They are not one plugin's: a move to another role
with `envoy_role_set` closes them and follows the new role's. A topic an edge listener refuses
leaves the role's and is not followed again for it until the role ends.

A process that ends closes nothing, so the listener's row still holds the role's topics when that
session id resumes. The resumed session follows as its own only what its transcript remembers as
its own. The topics of the role it wants (its launch's role, its transcript's, else the role lane
its own row holds) it opens before its first registration, so the follow stamps the transcript
restored carry over and a post the stream kept while it was down is shown, but only where the
listener names this session or nobody as the role's holder: where another session holds the role,
the backlog on its topics is that session's, and nothing opens. A read that fails, and a 404 that
names a lapsed holder which is another session, open nothing for the same reason; the claim opens
them where it lands, so what the stream kept meanwhile is lost to this session rather than read by
two. A claim refused naming this same
session id (another process's claim, standing until its live window ends) keeps them open, so a
post sent meanwhile is shown once the claim lands; a claim refused naming another holder closes
them. Once after a resume, the pass reads the session's row and takes out every role topic nothing
follows, reading again on a later pass if the read fails. A resumed daemon-launched controller,
which unregisters every Slack topic an earlier session registered, keeps the role's by the same
rule.

A role name is read as the listener reads a claim's. Each topic must be one the notification
stream stores and no subject private to one session, no longer than the listener's 4,032 bytes,
with a wildcard only as a whole token and `>` only as the last one, a rule stricter than the
listener's own; a value that is not such an object, two keys the listener reads as one role (the
same key twice included) or a topic refused this way refuses the whole variable: no role follows
any topic of it, the plugin logs `envoy: ENVOY_ROLE_TOPICS is refused, so no role follows a topic
it names: <why>`, and each session start says the same. Unset, no role follows anything.

`envoy_list()` shows the union of the local subscriptions and the listener's persisted interest
registry. Each reported interest identifies whether it is `live`, `registry`, or `both`, so
temporary registration drift does not hide the extension's actual delivery state.

## Inbound delivery

Pi renders every Envoy envelope through the shared `@legion/envoy-client/delivery` renderer. The
result is one TOON block with recognized routing and delivery fields such as `to`, `from`, `at`,
`id`, and `summary`; a structured `payload` appears once as `message`. Invalid JSON is represented
as a safe `unrecognised` value rather than exposed as raw bytes.

A collapsed card shows its first 12 lines and, when the words its sender wrote sit past them, the
line that holds them: an Envoy message's `message`, or its `summary` when it carries no message,
and a Dispatch message's `body` (`readInboundCard` in `@legion/envoy-client/inbound-card`). Ctrl+O
shows the rest. Every card the session displays also reaches Dispatch's live view of the session,
on the agent stream (`@legion/pi-shared/agent-stream`), as a user message that says who sent it
and holds those words, with the card's `note` and `body_note` under them; a card with no such
words, such as a Dispatch notification, an empty message or one of the plugin's own notices, shows
there whole and verbatim. A card that delivers a Dispatch message to the session, or the agent's
copy of a person's `!command` report, names that message in its `details` (`dispatchMessageId`)
and stays out of the stream, since the live view shows the message from Dispatch's store and the
report from its own frame.

`envoy_inbox` returns the 50 most recent delivered envelopes as metadata (`event_id`, `at`, `from`,
and `summary`) for recovery after an interrupt. `envoy_role_get` returns the current holder and
last-seen timestamp for a role. `envoy_subscribe` reports listener warnings in both its text and
details result, including subscriptions whose stream currently has no matching event.
`envoy_role_set` does the same with the listener's warnings about the claim, one
`Listener warning:` line each, such as a handover of the replaced session it did not make. Every
role claim the plugin makes, the tool's, a pass's, a heartbeat's or the Legion plugin's, logs
each warning of a claim that landed at warn level with the role and the session.

The session's messages come from a durable consumer the listener keeps for it on Envoy's
notification stream and relays on `notifications.envoy.deliver.<session id>`, which
the session subscribes before it registers: its own agent subject, the stored copies of role
messages to a role it holds, and every followed topic, in stream order. No session receives from
any other NATS subscription. The
session answers each frame `received` as it decodes, `done` once Oh My Pi wrote the card or turn
to the session file (its `message_end`) and no sooner, and `nak` when the host lets the frame go
unwritten, so a frame not written when the session stops, or published while it was down or
disconnected, comes again and is shown once, for up to 72 hours. A
`notifications.team.<name>` topic is stored and delivered like any other followed topic.
`packages/envoy/docs/architecture.md`, "Runtime shape", states the listener's side for every host
(its "Session consumers" item).

A message published while the session's NATS connection was down, or while the session was not
running, waits in that consumer: nothing has to be fetched back. It is shown once when the
session returns, as a card whose last line says it was published while the connection was down.
The session pings NATS every 10 seconds
and drops a connection that leaves two pings unanswered, so a connection that stops answering
without closing is left within 30 seconds and redialed, and the listener restarts the relay at
the consumer's ack floor. A targeted Dispatch
delivery shown this way (BTW, Aside, Steer, a person's Send) is shown as that card only and
runs nothing. If the relay already received a side question but closed before it could start,
the original session posts one refusal instead. That question does not return as a card.
What the consumer does not hold: anything older than 72 hours, anything published
before the session followed the topic, and anything published before the session first
registered. A message the session
fails to show three times is replaced by one card naming it and saying how to read it. The
session file keeps what it was shown (the delivery ledger), and a frame the ledger already holds
is dropped, so a restart at the consumer's ack floor shows nothing again (up to 20,000 messages
shown in 72 hours); a crash between
showing a message and recording it can show it twice, never lose it. A registration the listener
can give no consumer is refused by name, and the session says once that Envoy inbound is
unavailable and asks again at every heartbeat. When a registration is accepted after that, the
session says once that Envoy inbound is restored and that what the stream stored meanwhile
arrives now. A registration the listener answers with the bus-outage 503 (its message bus did not
answer) is held for two minutes from the first such answer, also where its retry got no answer or
a 5xx that names no reason; after that the session is told once that its registration is not
recorded for certain, since the retry may have landed, and, when one is accepted, that the
listener recorded one. A retry the listener refuses with a reason, such as `consumer_limit`, is
told at once as Envoy inbound unavailable. A refusal or a lost relay subject after that
notice is told once more, as Envoy inbound unavailable, and the accepted registration after it
says that Envoy inbound is restored. An edge listener's 503 `repositories_unknown` (it could not
read the repositories of the session's projects) is told at once as Envoy GitHub topics withheld:
the listener withholds the messages of the session's GitHub topics. If the listener already held
the session's registration, it kept that registration and the session's consumer, so the session
receives its other messages; if it held none, the session receives nothing until a registration
is accepted. The notice, the pane note and the log line say both. The accepted registration after
it says that the listener follows those topics again. A refusal or a lost relay subject after that
notice is told once more, as Envoy inbound unavailable. At the session's start the first NATS
dial can fail: the start warns in the pane that the session is not registered and keeps trying in
the background, but the session is told that Envoy inbound is unavailable only when no
registration is accepted within two minutes. The log does not wait: the first registration that
finds no relay subject
writes a warning at once, `envoy: a registration found that this session holds no relay subject`,
with why the relay subject could not be opened, and a later one of the same outage writes no
second one. A session whose stop has begun registers nothing, and is told neither that
Envoy inbound is unavailable nor that it is restored.

## A person's message from Dispatch

A person's Send or Aside becomes the session's own user turn only through `acceptUserTurn`
(`@legion/pi-shared/accept-user-turn`), which claude-envoy runs too. Only Dispatch's 200 to the
accept makes a turn, and the turn runs the stored body that answer carries, never the frame's own
text. Other messages stay cards unless the recipient check stops an accept for a command
candidate. The attempt record keys on the attempt a frame names. A client on the bus that
reads the `message.created` event and names that attempt first can prevent the person's turn.

If Pi closes the relay before handing an accepted plain Send or Aside to the host, it replies
from the original session. The message can still appear as a card when that session resumes,
without a second accept.

If a confirmed `!` loses its relay and returns before 60 seconds from confirmation on the host
clock, Pi runs it once. Waiting for an earlier shell does not block cards or turns. If it has
not returned at the deadline and Pi is still running, the original session replies that the
command did not run. A later return neither runs it nor posts another reply.

When the relay closes before a confirmed `/` reaches the host, the original session replies
that it did not run, without waiting for the host or redelivery. If Dispatch confirms the `/`
after the relay closes, Pi replies as soon as the accept succeeds. Pi still refuses a command
on return if the recipient check stopped its first accept POST. When a `!` accept answers after
the host has left, Pi replies that it did not run and never runs it on return. A host without
`sendUserInput` treats `!` lines as ordinary text and still refuses slash commands.

If Pi stops during or after shell launch without delivering a result, it does not run the
command again on return. The Dispatch reply says the result is unknown. If Dispatch already
stored a reply, that reply stands. A reply still in flight across a session switch can finish
before Pi settles the returned frame. The agent does not receive the raw line of a command
Pi handles as a command on return.

The live view tags the person's message with its Dispatch id, read from the injected-user-turn
record (`matchInjectedUserTurn` in `@legion/pi-shared/injected-user-turns`), and Dispatch's page
shows an untagged turn twice: once from the stream and once as the message Dispatch stored. A
turn goes untagged when the record misses it: a typed turn the host starts under a new session
id, and, on a host without `sendUserInput`, where the record finds a turn by its text until the
run ends, a Send the host runs as a turn of its own after the run's `agent_end` and a prompt
template or file command, whose stream carries the expanded text. A turn read back from the
transcript (below) is tagged by the tag the host wrote on it, where the transcript records that
the session handled that Dispatch message (`handledMessages` in
`@legion/pi-shared/dispatch-user-turn`); a `!command` report, which the host never writes as a
turn, is not read back, and the page shows the person's line and the session's reply from
Dispatch's store instead.

## Stop a turn from Dispatch

Select **Stop** in the live view to end the running turn without closing Oh My Pi or changing
sessions. The request names that turn, so a late request cannot stop the next one. Dispatch
confirms the stop when the turn ends. A build that does not let the plugin abort a turn reports
that Stop is unavailable.

On a host with `ctx.withdrawQueued`, Stop first withdraws that session's pending Dispatch Sends
and Asides, then aborts the turn without awaiting anything between those steps.
This includes accepted inputs whose pictures are still loading or whose ordered handoff has not
started.
The stopped answer names each withdrawn message once, and Dispatch shows it as **Not run**.
Cards and inputs the host already wrote or sent to the model stay untouched.
Once the abort call returns successfully, the plugin records the withdrawn frames as finished,
so they do not return as cards, and writes one private `envoy-stop-withdrawn` transcript entry
with the turn id, message ids and time. That entry reaches neither the model nor a card.
If abort throws synchronously, the frames are released for redelivery without either record,
as after Escape. Their canceled preparation cannot later hand them to the host.
A stopped answer carrying withdrawals can arrive through Dispatch's late-answer window:
the initial five-second deadline plus sixty seconds. Past that cutoff the reply expires, and its
warning names each withdrawn message id, since those messages neither run nor show as **Not run**.
Replies without withdrawals expire at the initial deadline. Neither path waits on the promise
returned by abort.
Automatic reference context also excludes those message ids, including fresh reads, cached lists
and lists rebuilt after a restart.
A subagent's inherited list uses its parent's withdrawal records.
Other messages, answers and comments remain available.
The filter changes no Dispatch history or stored message, and a later tagged delivery can run.

These hosts reserve at most 100 pending model inputs before accepting them from Dispatch.
At the bound, a new input gets a delivery error asking the person to resend later, without being
accepted or queued.
Writing, withdrawing or refusing an input frees its slot.
Shell commands and cards use no slot.
Before exempting a shell-looking frame, the plugin reads the message from Dispatch.
Direct-message bodies cannot be edited, so that stored classification stays valid through
acceptance; the frame's text alone never exempts model input from the bound.
You can send a new message immediately after Stop, even while a withdrawn picture load finishes.

On a host without the withdrawal operation, Stop only aborts, as before.
Its queued Send can start another turn, and its queued follow-up waits for the next turn.

## The live view after a restart

The live view's replay is the session's answer from a ring of its newest messages held in the
process (`AgentStreamPublisher` in `@legion/pi-shared/agent-stream`). A process that takes up a
session whose transcript already holds turns (a pod's restart and `omp --continue`, a
`--resume`, a `/resume`, a fork) fills that ring from the session's live context when it takes
the session up (`restoreLocalSessionState`): the branch from the latest compaction's first kept
entry on, or from the compaction itself where that entry does not stand before it on the branch,
with no body before the cut read. A `/clear` (a `reset_boundary` entry) after that compaction, or
on a branch with none, cuts it instead, and the ring is filled from the turns after the `/clear`
(`liveContext` in `@legion/pi-shared/delivery-pictures`). It keeps to the ring's bounds: the
newest 200 messages it carries, and 512 KiB for the replay's `frames` array, which the reply's
envelope adds a few bytes to. So a person who opens the session after a restart sees the turns
after that cut, within those bounds. Oh My Pi's terminal draws a resumed session from the same
compaction cut by default (`display.collapseCompacted`), but where the cut left the first kept
turn partial and a later user turn starts before the compaction, it hides that partial turn; the
replay does not trim it. The process before the restart may have replayed more: its ring kept the
turns from before a compaction it ran. A session that starts fresh has no turns to read back.

Each message the ring keeps from the transcript is a copy, made as Oh My Pi copies a message for
`message_end`, because Oh My Pi rewrites its own objects in place: a prune pass blanks a stale tool
result's content with a placeholder (`blankToolResult`), such as `[Superseded by a newer read of
this file]` or `[Uneventful result elided]`. So a restored tool result the session prunes after it
is taken up keeps its output in the replay, as a result this process recorded does. A result
pruned before the restart shows the placeholder: the prune is recorded in the transcript, and Oh
My Pi blanks the result as it loads the session, before the ring can copy it, where the process
before the restart still showed the output. The ring keys a card that names no id, such as one of
the plugin's own notices, by what it says, since Oh My Pi hands `message_end` a copy of the
message `message_start` was handed.

## A `task` subagent

A `task` subagent runs its own instance of this extension inside its parent's process and shares
the parent's Envoy identity (`subagentSessionCheck` in `@legion/pi-shared/subagent-session`): the
instance skips its `session_start` and its session switches, so it registers nothing and opens no
relay subject. Its reply address is its parent's session, found through the sessions each
top-level instance publishes under `Symbol.for("legion.pi-envoy.envoy-session")`
(`src/envoy-session.ts`); when none of them is its parent, it has no reply address. The listener
forwards a role message to no holder that is the message's own source, so a subagent's
`envoy_publish` to a role its parent holds reaches no session: the subagent reaches its parent
with a `write` to the parent's `agent://` address.

## Session identity

Run `/whoami` to copy the active session ID to the clipboard. OMP copies through its host
clipboard API, which sends OSC 52
first for tmux and SSH sessions. The notification shows the session ID even if the copy fails.

For tmux to accept OSC 52 clipboard writes, enable clipboard support in the tmux server:

```tmux
set -g set-clipboard on
```

## What every model request carries

A session with Dispatch configured — a top-level session, a Legion pane or a `task` subagent —
sends extra user messages with every model request of its conversation. At the head, after
any compaction summary, it sends the `dispatch-first` skill, whose text never changes. It also
sends what people wrote to the session in the last 72
hours that Dispatch delivered to it: answers to its asks, replies on them and in its comment
threads, comments on its documents and routed issues, mentions, and messages, newest first and
word for word. A subagent reads its parent's list. The list stays under 8,000 characters (at most 7,999): the oldest
items that do not fit are left out, and its last line says how many and that `dispatch answers`
prints them all. It is read on every request and waits at most 800 ms for Dispatch. Past that,
or when the read fails, the read gives the last list read, with the time it was read and why
this read failed, or, when no list read has an item from the last 72 hours, one line saying the
list could not be read and why. A Dispatch build older than the answers route answers it with its
own `404 NOT_FOUND` "no route for …". Against that Dispatch a request carries no such line, since
`dispatch answers` cannot read it either; a list read before from it is still carried, its
left-out line naming no command; the log says once per session that the Dispatch has no answers
route; and that Dispatch is not asked again for 5 minutes. Any other answer, a proxy's 404 page or
a 200 that is no answers list included, is a failed read.

What people wrote goes to the model in answers messages: user messages of their own, never at
the head and never merged into a message of the conversation. A list is one message of two text
blocks: the list, then the sentence "This list replaces every earlier list of people's answers
in this conversation, and every earlier line saying the list could not be read: read only the
newest one as current." The line saying the list could not be read is a message of one block,
with no sentence. The session file records each answers message a request sends, with its exact
text, structured items, the kind/id identities actually printed and the message it followed.
Every later request of the session, in the same process or in one that resumed the session,
carries each of them again right after that
message, with the same bytes unless Stop withdrew an item it contains. Stop filters message
items by Dispatch id, not by matching words in the rendered prompt. A request otherwise changes
no byte that an earlier request sent, with two exceptions: a request made while a compaction
runs (below), and a message the session file did not record, because the host moved to another
session while the read waited or the write failed. The session's next request does not carry such
a message again, and adds the list anew after its own
last message when its read still shows it. A request whose read shows nothing new adds nothing
and ends with its own last message, so the model does not take a list with nothing new in it
for a new turn.

After Stop, each affected historical list is rebuilt without the withdrawn message items.
The stored snapshots and transcript remain unchanged.
The current filtered list, or the list with no item, is still appended once when it shows a change.
Unchanged historical lists keep their exact bytes.
A withdrawn item that the character cap never showed does not rewrite the old list.
A list Dispatch explicitly left out at a cut records an empty snapshot and keeps its omission notice byte for byte after Stop.
The shared envoy-client helpers own window filtering and comparison-word decoding.
An affected legacy list without structured items uses the current fresh or cached structured source.
An explicit omission at a cut is no such source.
If neither source exists, the request omits only that unsafe list and still carries the current list, the omission notice or the failure line.
The plugin logs this exceptional legacy path once per session and never refuses the model request for it.

A request adds an answers message after its last message when its read gives a list or the
failure line and the request holds no answers message. Otherwise it adds one only when the read
shows a change against the newest answers message it holds: a new item, new words in one, or an
item withdrawn while its time is still inside the 72 hours. Items the 8,000-character limit
leaves out count too: a new message longer than the limit, or a comment an edit made too long
to fit, adds a list whose last line says how many items were left out. The answers messages sent
before stay where they went. An item that only aged out of the 72 hours adds nothing, and so
does a list that differs only in the read it names. The request then still carries the newest
list sent, which can name an older read than the request's own and still show an item that has
since left the 72 hours. When a read finds no item for the session but an item of the newest list
sent was withdrawn inside the 72 hours, as when a person retracts the only answer, the request
adds a list with no item: the list's first line, then "No item: every item an earlier list
showed was withdrawn or is now older than 72 hours.", then the same sentence. An older copy of
the extension adds its list after the last message of every request. This copy takes that list
as its own read, under the same rules, and compares its text, except its read time and reason,
with the newest answers message sent.

A read with no list to give adds the line saying the list could not be read, and adds it once:
later failed reads add nothing, and the line stays the newest answers message until a read
gives a list, which goes after the last message. A read that Dispatch answers with no item
adds nothing after that line, so the line stays the newest answers message, unless an item of
the newest list sent was withdrawn inside the 72 hours: then the request adds the list with no
item. A read that fails but still gives the last list read, with the same items, adds nothing,
so that request does not tell the model that its read failed. The log says why a read failed
once per failure episode, whether the request tells the model or not. A failure episode runs
from a failed read to the next read that Dispatch answers, and a read that misses the 800 ms
deadline is a failed read, so a failure that lasts is one line. A Dispatch with no answers
route, when no list read before from it has an item from the last 72 hours (none was read, or
every item of it has aged out), or no Dispatch at all, adds nothing and keeps every answers
message sent.

When a compaction summarizes the message an answers message followed, or the branch moves away
from it, that answers message leaves the request and is no longer compared. When none is left,
the next read with a list or the failure line adds its text after the last message. While Oh My
Pi compacts the session, a request carries none of the answers messages sent: its read's list or
failure line goes after its last message and is not recorded. So a request made while a
speculative compaction runs in the background changes bytes from the first answers message sent
on, which is a known limit. On Anthropic, Oh My Pi puts no cache anchor on a message the
extension adds, so every byte before the answers message that a change adds, the answers
messages sent before it included, is in the cached prefix of the request before it.

Oh My Pi also builds requests that are not turns of the conversation from it; those carry the
skill but no answers message, and record none: a side turn (a Dispatch BTW, the stop-time
self-check, `/btw`), whose last message stays its question and which waits on no read; the
handoff, whose last message stays the handoff prompt and which waits on no read either; and a
remote compaction's request, which ends where the compaction cuts the conversation. Two others
that the extension cannot tell from a turn, Oh My Pi's LLM-request dump and Codex live steering,
can add and record a list after their own last message, and so can a request the host never
sends (a stop or an abort after the extension ran). The next request then carries that list
after that message, and no byte already sent changes. The requests of one session decide in the
order they started. So when a new request starts while a stopped one still waits on its read,
the new request decides after the stopped one and reads the session file again first: it
carries the stopped request's list where it went, and the two never both add the same change.

## The run-end self-check

A run that a person's input armed (a typed prompt, or a Dispatch card from a person) ends with
one side turn over the conversation, which answers WAITING or PROCEEDING. Only a reply whose first
word is WAITING steers the agent to open a question in Dispatch. The parse is strict because a
false WAITING has the agent page a person for nothing, while a false PROCEEDING is only silence.
A Legion-driven session, a `task` subagent and a run with no UI context are never checked.

The self-check is on by default.
Either switch turns it off:

- Set `ENVOY_ASK_NUDGE=off` in the session's environment.
- Set `"askNudge": { "enabled": false }` in the session's own `envoy.json`.
  A checkout's `.envoy/envoy.json` cannot set this switch.

Either form turns the check off, even if the other setting enables it.
Disabled sessions make no open-asks query for this check, start no hidden side turn, and send no reminder.
Dispatch, Envoy and AskGate keep their own settings.
The plugin reads both settings once at startup.
A change takes effect after Oh My Pi restarts.
An unset, empty or `on` environment value and a missing file or section leave the check on.
The environment value is trimmed.
An unknown value produces a startup warning naming the variable, value and accepted values.
An invalid file setting produces a startup warning naming the file and `askNudge.enabled`.
Each warning says the check stays on only when neither form disables it.
Otherwise, it says which form turns the check off.
A checkout's `askNudge` section is ignored with a startup notice naming the section and file.

## Development install

This package declares one OMP extension entry in `package.json`, `extensions/envoy.ts`: Envoy
messaging, subscriptions, inbound delivery, and the Dispatch tools. For local development, link
the entry into OMP:

```sh
ln -sfn "$PWD/packages/pi-envoy/extensions/envoy.ts" \
  ~/.omp/agent/extensions/envoy.ts
```

The repository root `package.json` likewise loads `extensions/envoy.ts` for dev sessions inside
this repo. The Legion entry (`packages/pi-legion/extensions/legion.ts`) is inert without
`LEGION_TREE`/`LEGION_ROLE`/`LEGION_CONTROLLER` in the environment and is not loaded there; the
Legion daemon spawns every root and phase-worker process, and `legion controller start` the
controller, with both installed packages already active (`packages/pi-legion/README.md`).

## Local checks

From this directory:

```sh
bun run test
bun test extensions/envoy.test.ts -t "<name>"   # one test
bun run typecheck   # renders the Dispatch API types from the documents first, then tsc --noEmit
bun run lint
bun run build
```

The real-binary tests (`extensions/*-omp.test.ts`) skip unless `LEGION_TEST_OMP` names an Oh My Pi
binary and, for those that start a session on NATS, `LEGION_TEST_NATS_URL` names a NATS server; on
GitHub Actions they never skip:

```sh
LEGION_TEST_OMP=<omp> LEGION_TEST_NATS_URL=nats://127.0.0.1:<port> bun test ./extensions/*-omp.test.ts
```

## Published package

Released installs come from npm as `@sjawhar/pi-envoy`:

```sh
omp plugin install @sjawhar/pi-envoy
```

A session that had the pre-split package installed (the one package that carried both entries
until 7.x) uninstalls it and installs this one once; `CHANGELOG.md`, this package's history, gives
the two commands in the entry that renamed the package. A Legion deployment installs
`@sjawhar/pi-legion` as well (`packages/pi-legion/README.md`); the daemon's boot gate refuses a
pane that still loads the pre-split package beside the new ones.

The tarball is self-contained: it ships `dist/envoy.js` — bundling every dependency except the OMP
host packages (`@legion/pi-shared`, `@legion/contracts` and `@legion/envoy-client` are inlined) —
`dist/THIRD_PARTY_NOTICES`, and the eleven skills it ships: the eight every session with Dispatch
reads, `agent-secrets`, `asd-ste100`, `dispatch`, `dispatch-first`, `dispatch-writing-specs`,
`envoy`, `outside-message` and `plain-words`; `approval-review`, which only a session judging an
approval request reads; and the reviewer's pair, `thermonuclear-code-quality` and
`thermonuclear-deep-review`, which ships here so one copy of each rubric reaches both harnesses.
All eleven are staged from the repository's `skills/` at `dist/skills`. The manifest declares
`omp.skills: ["dist/skills"]` alongside `omp.extensions`:
OMP's own plugin discovery only reads `skill://`-resolvable skills from `<plugin root>/skills` or
from directories a manifest's `omp.skills` array names, and this package ships skills at
`dist/skills` (not the plugin root itself), so the field is required for every session to see them
at all. `extensions/envoy.ts` reads `dist/skills/dispatch-first/SKILL.md` at load (in a repository
checkout, the same file under `skills/`) for the `dispatch-first` context it injects, so a package
without it fails to load naming the file. The Legion skills and the task agents Legion's prompts
dispatch ship in `@sjawhar/pi-legion`; a link from one of its skills into `dispatch` is written
`skill://dispatch/...`, which resolves by name once both are installed.

`scripts/pi-plugin-prepack.sh` at the repository root is both plugins' `prepack` and the one place
that says which skills each ships: it builds this package's one entry, writes the notices,
stages this package's partition into `dist/skills`, and takes group and other write from every
path the pack ships (each `files` entry, the manifest and the root's README and licence files),
so the tarball's modes do not depend on the packer's umask. The published manifest exposes
`dist/envoy.js` for `omp.extensions` (only `omp.skills` ships as committed, since `dist/skills` is
its path in both a repo checkout after the prepack and the published tarball), while the committed
manifest keeps the TypeScript entry for repo checkouts. In `.github/workflows/release.yaml`, the
`pi_envoy_build` job rewrites the manifest before `bun pm pack` and uploads the tarball (its tree
is discarded, nothing is restored); the `publish` job publishes that tarball, and nothing commits
a version: the committed manifest's `.version` stays where it last was, and the `pi-envoy-v` tag
the release makes is what records the release, with this release's changelog entries in its
GitHub release notes.
Packing with the committed source manifest is refused by the prepack, because such a tarball would
point OMP at an extension file it does not contain.

## The `dispatch` command

The extension registers no Dispatch tool. Agents reach Dispatch through the `dispatch` command in
their shell: `dispatch --help` lists its commands, `dispatch <command> --help` each one's flags and
an example, and the `dispatch` skill teaches when to use each. The package ships `bin/dispatch`, a
shim that runs the bundled `dist/dispatch.js` (built from `@legion/envoy-client`'s
`bin/dispatch.ts`) with `bun`. The manifest's `omp.bin` names that `bin/`, so an Oh My Pi that
supports the field puts it on `PATH` under the plugin's installed path, which keeps working when a
symlinked plugins root is re-pointed and its old target removed; under an older Oh My Pi the
extension puts `bin/` first on `PATH` itself at load. The extension also sets `DISPATCH_HOST=omp`
and hands the session's envoy.json on as `ENVOY_CONFIG_FILE`; each session start, switch and
branch sets `DISPATCH_SESSION_ID` to the session's id, so a command acts as the session whose shell
ran it and reads the file that session reads.

A session reads one envoy.json, with a section for Dispatch and one for Envoy:

```json
{
  "dispatch": {
    "enabled": true,
    "serverUrl": "https://dispatch.example",
    "token": "!secrets get DISPATCH_TOKEN"
  },
  "envoy": {
    "enabled": true,
    "url": "http://127.0.0.1:9020",
    "natsUrls": ["nats://nats.internal.example:4222"],
    "natsSeed": "!secrets get NATS_NKEY_SEED"
  }
}
```

An Oh My Pi profile (`OMP_PROFILE` other than `default`) reads `$PI_CODING_AGENT_DIR/envoy.json`;
any other session reads the file `ENVOY_CONFIG_FILE` names, else
`${XDG_CONFIG_HOME:-~/.config}/legion/envoy.json`. The session's `dispatch` command reads the file
the session chose, which the extension hands it in `ENVOY_CONFIG_FILE` (`dispatch login` reads
none, and `dispatch proxy` none without `DISPATCH_TOKEN_BROKER=1`). The `dispatch` section of a
`<cwd>/.envoy/envoy.json` merges over it: its server is used only with the token written beside it,
and its token only beside its own server. An `envoy` section there is not read, which the start
notice says, and a checkout's file that is not valid refuses Dispatch alone, and only while
`DISPATCH_URL` is unset. Each section is resolved on its own: `enabled: false` turns it off, and a
missing file contributes nothing, so each section is then on only when its variables name it. A
`token` or `natsSeed` starting with `!` is a command whose trimmed output is the value (10 s, its
exit status deciding; never run from a checkout's file). `DISPATCH_URL`, `DISPATCH_TOKEN_FILE`,
`DISPATCH_TOKEN`, `ENVOY_URL`, `ENVOY_NATS_URL`, `ENVOY_TOKEN_FILE`, `ENVOY_TOKEN`,
`NATS_NKEY_SEED_FILE`, `NATS_NKEY_SEED`, `NATS_AUTH` and `ENVOY_INBOUND` each override their own
field; a file's token goes with
`DISPATCH_URL` or `ENVOY_URL` only when it names the file's own server, and a file's seed with
`ENVOY_NATS_URL` only when it names the file's NATS servers, so another server needs its own token
or seed variable. `ENVOY_INBOUND=listener` (or `"inbound": "listener"` in the `envoy` section)
takes inbound messages through the listener's relay socket, `<ENVOY_URL>/v1/sessions/<id>/relay`,
over HTTPS alone, with the session's own broker token, rather than over NATS: for an agent on a
machine with no NATS connection to the deployment. It is refused beside `ENVOY_NATS_URL` or
`envoy.natsUrls`, naming both, with a bearer for the listener, with no broker route, and for a
process that names no session. With the setting, a listener at a plain http address of another
machine turns Envoy off as a whole, its tools included, a NATS server named or not (the token
would cross the network unencrypted; a conflict with a NATS server is named first; this machine's
own listener may be plain http, and a session not set to `listener` keeps plain http); the
socket carries no live view, so the session opens none and the start notice says so (the
`@legion/envoy-client` README, "The listener's relay socket"). A session on the socket is relayed
no Legion task value: only an edge listener serves the socket, and an edge listener runs no task
relay. Each reopen of the socket still begins a new epoch, which the client's `answered` reports
and the plugin passes on to the Legion entry's taker, if one is set
(`@legion/pi-shared/task-values`). `DISPATCH_TOKEN_FILE` (a path whose trimmed contents are the
token — how the Legion daemon delivers it to a pane) never falls back when unreadable. Omitting
`dispatch.serverUrl` while `dispatch.enabled` is true targets `http://localhost:8766`, the Go
server's listen address. With Envoy off the session has no Envoy tools and takes no inbound
messages; with Envoy on and no NATS server, or with its NATS seed refused (a seed that pairs with
other servers, a failing `natsSeed` command, a seed variable that cannot be read), it keeps the
tools and `/whoami`, takes no inbound messages, connects to no NATS server, and refuses
`envoy_subscribe` and the Legion role claim with `inbound messages are off for this session: <why>`,
the claim before any listener call, so a Legion process stops rather than hold a role
whose tasks reach nobody. When a
section is off for a reason worth saying, the session says so once at its start:
`envoy: no envoy.json at <path>: Dispatch and Envoy are off`, the lost `DISPATCH_URL` when
`DISPATCH_TOKEN_FILE` is set and no server is named (`DISPATCH_TOKEN_FILE is set and DISPATCH_URL
is not, so Dispatch is off: …`, which a `dispatch` call that resolves Dispatch also prints), the
section's error, what a checkout's file holds that is not read, or that inbound messages are off
and why. A `dispatch` call resolves Dispatch when it is a spec command's call, but not its
`--help`, a call refused for its arguments or its session, or a dry run that asks Dispatch nothing
(every dry run but `dispatch result`'s of a record), or when it is a `dispatch proxy` run or
`--dry-run` under `DISPATCH_TOKEN_BROKER=1` whose arguments and session the proxy takes. Invalid
configuration, an invalid URL, or an empty token makes such a call exit 2 naming the source of the
error. A dry run that asks Dispatch nothing reads the file only for the server URLs that a
dashboard-URL ref is read against, and refuses nothing for what it holds; `dispatch login` reads
none of it.

`~/.config/opencode/envoy.json` and a checkout's `.opencode/envoy.json` are not read. While the old
user file is there and the session's file is missing, Dispatch and Envoy stay off unless a variable
names one, and the start notice says the old file is not read and what to do: for
`~/.config/legion/envoy.json`,
`mkdir -p ~/.config/legion && mv ~/.config/opencode/envoy.json ~/.config/legion/`; for a profile's
own file, copy or link the old file to it, or write it; under a relocated `XDG_CONFIG_HOME`, only
that it is not read there. While a checkout has no `.envoy/envoy.json`, the start notice and the
`dispatch` command name the rename of its `.opencode/envoy.json`. A top-level `natsUrls` is
refused, naming `envoy.natsUrls`.

A command that writes to an owner names either an issue (`--issue`, a native `KEY` or an external
`owner/repo#n` reference) or an unlinked project document (`--project` plus `--artifact`). A Legion
session may omit `--issue`: `LEGION_ISSUE` names its issue, and a bare issue number there is read
against the GitHub repository of the working directory. `dispatch doc-read` and `dispatch read`
also accept `--ref` with a `dispatch://` reference, including `dispatch://PROJECT/artifact/<slug>`.
`dispatch search` needs only `--query`. `dispatch edit-ask`, `dispatch resolve-ask` and
`dispatch answer` instead identify an existing ask with `--ask`, and `dispatch resolve-comment` a
comment with `--comment`;
`dispatch follow` and `dispatch unfollow` each take one of the two, `--ask` for an ask or
`--comment` for the comment thread that comment is in. No result carries a subscription topic:
opening an ask, or replying to one with `dispatch comment --reply-to-ask`, makes the session a
follower of that ask (its answer and replies reach the session directly, server-side), and the
command prints `Following ask <id> on <owner>: …` after its result the first time the session
follows that ask. Writing a comment in a thread makes the session a follower of that thread in
the same way: its later replies, and their edits and deletes, reach the session. The thread's
resolution and reopening reach the author of its first comment, and a person's also reach the
issue's claim holder and the session the issue is routed to. `dispatch unfollow --comment <id>`
stops what reached the session as the thread's follower, including what reached it as a writer of
the thread's document or of the issue's spec. After it, a reply that mentions the session still
reaches it, and the session's next comment in the thread rejoins it, as does
`dispatch follow --comment <id>`. The session that holds the issue's claim keeps getting every
reply until it releases the claim (`dispatch claim --release`), and a session the issue is routed
to keeps getting them while the route names it.
Whole-issue or whole-document subscription is the model's own `envoy_subscribe` of the topic a
write result names (`notifications.dispatch.issue.<PROJECT>.<KEY>.>` or
`notifications.dispatch.document.<PROJECT>.<SLUG>.>`), which it names only when none of the
session's subscriptions, as the Envoy listener records them, covers that owner.

The shared specs in `@legion/contracts` supply the description and flags of each command they
define: `@legion/envoy-client`'s `dispatch-command.ts` derives one command per spec and one flag
per field. `dispatch proxy` and `dispatch login`, which no spec defines, carry their own help
(`@legion/envoy-client`'s README, "`dispatch proxy`" and "The `dispatch` command").

`dispatch artifact` takes at most one upload source: a local `--path`, or inline `--content`.
With neither, it makes an empty document under `--name`, which a person or an agent writes in
afterwards with `dispatch doc-edit`. For example, an architect can post a specification directly,
its text on stdin. Every issue is created with a `spec.md`, and the command refuses an upload
under the name of a document the issue already holds, so this one carries `--force`, which writes
the next version of it, and the token of the version it replaces, which
`dispatch doc-read --issue LEGION-1` prints:

```sh
dispatch artifact --issue LEGION-1 --name spec.md --content-file - --force \
  --precondition-json '{"document":"sha256:…"}' <<'EOF'
# Design
EOF
```

Inline content is stored as a Markdown document, so `--content`, `--content-file` and a call with
neither flag take only a `--name` whose extension is `.md` or `.markdown`, or one with no
extension. The command refuses any other name (`rows.jsonl`, `sizes.tsv`, `rows.jsonl.1`) before
it sends anything and names `--path`, which stores the file as its bytes, unchanged, under that
name, whatever its path. A document title with a dot near its end takes `--content` once it ends
in `.md`.

A `--path` upload is sent as the type its `--name` says. A name whose extension is `.md` or
`.markdown` is sent as Markdown whatever the path's extension, so `--name plan.md --path plan.txt`
stores a document. A name with any other extension is sent as that extension's type whatever the
path, so `--name cases.txt --path cases.md` stores a file whose bytes are the file's. Only a name
with no extension is sent as the path's type, so `--name 'Design notes' --path notes.md` stores a
document. A name's trailing extension of the digits 0 to 9 alone does not count, so `Plan v1.2`
has no extension and `rows.jsonl.1` has `.jsonl`. A path skips no such extension: the path, as the
command resolves it, must itself end in `.md` or `.markdown`, so `--name plan --path plan.md.1`
stores a file. The answer names the kind Dispatch stored: `a document (kind doc; …)`,
`a file (kind file; …)` or `a picture (kind image; …)`.

An upload over a document the owner already holds under that name replaces every word of it, so it names the token of the version it replaces.
That token is the one `dispatch doc-read` prints as `Document token: sha256:…`, and it travels in `--precondition-json '{"document":"sha256:…"}'`, beside the `--force` that asks the command for the document's next version.
A token behind the live document is refused `409 PRECONDITION_FAILED` and nothing is written: the refusal tells you to read the document again with `dispatch doc-read`, which prints the token the document carries now, and to upload again naming that token.
An upload that names no token is taken for now, unchecked, since older `dispatch` commands cannot name one; Dispatch will refuse it `400 PRECONDITION_REQUIRED` again once every deployed command sends one, so name the token.
A first upload of a name replaces no version, so it names no token.

`dispatch handoff-write --issue <KEY> --phase <phase> --body-file <path>` records a Legion phase
handoff on its issue as this session: the file's text, one JSON object, is stored exactly as
written, and each write is the phase's next version. Keep the file outside the workspace (such as
`$TMPDIR/<KEY>-<phase>.json`), since jj snapshots every file in it.
`dispatch handoff-read --issue <KEY> --phase <phase>` prints one line naming the record's version,
id, session and time, then the body exactly as stored; `--version <n>` reads an earlier version.

Lifecycle and scope decisions between Legion roles go through `envoy_publish` to the owning
architect's role topic; Dispatch is for durable questions to the human and the shared
document, not for coordination between roles.

## AskGate

AskGate reviews the Dispatch writes that a session's main agent sends with the `dispatch` commands
below, before each write posts. The charter check, one model call, judges the write against the
rules in `extensions/askgate/rules.md` and answers `allow` or `revise`. A `revise` answer carries
the reason and the fix. A call that opens a new ask for a person also gets the rules check
(below), a second model call beside it. The gate reviews these calls:

- `dispatch ask`, `dispatch message`, `dispatch edit-ask`, `dispatch comment`, `dispatch doc-edit`
  and `dispatch request-approval`
- `dispatch answer`, which records a person's answer to an ask in their name: its options and its
  text are under review
- the four corrections of a post the gate already reviewed: `dispatch edit-comment`,
  `dispatch delete-comment`, `dispatch edit-message` and `dispatch delete-message`. An edit's new
  body is the text under review, as the `comment` or `message` that posted it was; a delete
  carries no body, so what is under review is the call itself, which names the post it takes down
- `dispatch issue` with `--spec` or `--spec-file`
- `dispatch artifact` when it uploads a markdown document: inline text (`--content`,
  `--content-file`), or a `--path` file the command sends as Markdown, which its `--name` decides
  as above: a name whose extension is `.md` or `.markdown`, or a name with no extension and a path
  that, as the command resolves it, ends in `.md` or `.markdown`

Every other Dispatch command is outside the gate, and its text posts unreviewed: among them
`dispatch issue-update --reason`, `dispatch resolve-ask --reason` and `dispatch suggest`.
`dispatch proxy` is outside the gate too. The comment POST that it sends for its command posts
unreviewed, and needs no marker in `block` mode either (`@legion/envoy-client`'s README,
"`dispatch proxy`", says why).

The gate reads the arguments from the command's own `--dry-run`. It runs the dry run with
`DISPATCH_DRY_RUN_LOCAL=1`, and the CLI then checks the arguments alone. Without that variable,
`dispatch artifact --dry-run` asks Dispatch to check the text as the call does: how it would store
text given inline, read from `--content-file` or from stdin, or what it refuses of a Markdown
`--path` file's bytes. The call itself runs without
the variable. It asks Dispatch the same questions and refuses a text that Dispatch would store
under another spelling, or that an upload refuses for the text alone. So the gate's dry run stores
nothing and contacts no Dispatch server, and
a slow one most likely means a busy machine. The reads, the dry
run and the `cd`'s `pwd -P` probe, take at most half the call's deadline: the first run of each
is cut at 20 s, or sooner when that half ends sooner, and a run cut there is run once more with
what is left of that half (25 s at the 90 s default), when at least 2 s of it is left. The
review keeps the other half. An upload that reads its name
from a file (`--name-file`) is decided from the name the dry run prints. `--path-file` is refused:
its content names a file the gate does not read before Dispatch opens it. An upload whose name or
path holds an expansion (`"$NAME"`) is outside the form the gate reads. The gate reads each file
whose text the write posts, a `--<field>-file` operand and an upload's `--path`, in place, shows
those bytes to the model, and runs the call as written. The marker it mints binds the sha256 of
each file. Before the write posts, the CLI reads each file again and refuses one whose bytes
changed after the review, and an upload sends the bytes the CLI read for that check. An `--image`
file is not one of them: the model reads the path, not the picture. The file must be a regular
file. The gate refuses a missing file, a directory, a device and a FIFO before it reads them, and
a path that reaches a file descriptor of whichever process opens it (`/dev/stdin`, `/dev/fd/N`,
`/proc/self/fd/N`, `/proc/thread-self/fd/N`, `/proc/<n>/fd/N`, and any link to one): AskGate
would open it in Oh My Pi's process and the command in its shell. For text from standard input,
use `--<field>-file -` with a quoted here-document. For an upload, that is `--content-file -`:
the CLI reads `--path -` as a file named `-`. Only one flag of a call may read standard input.
The CLI refuses `--<field> -` for each text flag except an upload's `--path`. The gate cuts all
arguments at 64 KiB as one JSON block, so it reviews only part of a long document. It judges an
upload against content failure 10 alone: a plan or a report is long by nature. An upload of any
other file is not reviewed. A `task` subagent is not reviewed.

**A file a call of the same message writes.** Oh My Pi runs the gate for every call of a message
before any call of that message runs. So the gate reads a file before an earlier call of the same
message writes or edits it. A file that is not there yet is refused in `block` mode with the
advice to send the call again in a later message; in `warn` mode the call runs unreviewed, with
that advice as its note. A file that an earlier call changed is refused by the CLI in `block` mode
when a review, a rebuttal or a breaker trip stands behind the call (`… AskGate reads the files of a
message's calls before any of them runs, so it did not see that change. Send the call again in a
later message than the one that changes the file.`); in `warn` mode it posts with a
`dispatch: warning:` line. Write or edit a file in one message, and send the write that posts it
in the next. A call the gate reviewed nothing of (a halt, a session whose model is on another
provider, a review that failed) checks no file, so its file posts as the CLI reads it.

**The form the gate reads.** One `dispatch` call, alone in the bash call:

```
[cd <literal path> && ] dispatch <subcommand> <literal words…> [2>&1] [<<'DELIM' … DELIM] [| head|tail [-n N]] [# --advisor-rebuttal '<line>']
```

- The program is `dispatch` by name, or a literal path that ends in it.
- Every word is literal. Outside quotes a word holds only letters, digits and `._/+@%:,=-`, so no
  `$`, backtick, `~`, `*`, `?`, `[`, `{`, `}` or backslash. Single quotes make every character
  literal. Inside double quotes there is no `$`, backtick or backslash. A quoted word may run over
  several lines.
- A backslash at the end of a line continues the command, as bash reads it.
- One `cd <literal path> &&` may stand before it, and one `2>&1` after it.
- One here-document may feed it, with its delimiter in quotes (`<<'EOF'` or `<<"EOF"`), before or
  after the `2>&1`. Its body is on the lines after the line that opens it.
- One trailing pipe stage may read its output: `head` or `tail`, alone or with `-n N`, `-nN` or
  `-N`. The dry run leaves it out.
- One shell comment may stand where the command's line ends — after its last word and after every
  `2>&1`, here-document opener and `head` or `tail` stage, which is where bash reads one — and
  only when its words are override flags alone (`# --advisor-rebuttal '<line>'`, the form the gate
  hands a rebutted command back in). It is read as those overrides, and no part of what runs:
  `commandArgv` never holds it, so the marker binds the words bash hands the CLI.
- Nothing else is in the call: no second command, no other pipe, no `;`, `&&`, `||` or `&`, no
  assignment, no other redirect and no other comment.

**Everything else runs, and the `dispatch` command enforces the review for each gated command.** The
gate reads no other form and refuses none: a call outside the literal grammar runs as written. What
holds it back is the CLI. For each literal call it lets run, the gate mints a single-use marker; the
CLI posts a gated write through a gated command only when it consumes one, so such a write sent any
other way is refused in `block` mode (the comment POST of `dispatch proxy`, which is no gated
command, is the exception named above):

- **The record.** While the gate is bound, pi-envoy keeps one owner-only file for its process in
  the `askgate/` directory of the CLI's state directory of each session id it binds
  (`<state>/sessions/<id>/askgate/<pid>-<start>-<ns>.json`, where `<state>` is
  `DISPATCH_STATE_DIR`, else `$XDG_STATE_HOME/dispatch`, else `~/.local/state/dispatch`). It names
  the Oh My Pi process, its Linux start time, its pid namespace (the inode `/proc/self/ns/pid`
  names), and the process's owner-only marker store. Each process writes and removes only its own
  file, so two processes that bind one session never drop each other. pi-envoy sets
  `DISPATCH_STATE_DIR` in the session's environment when it is not set, so a command that changes
  `HOME` or `XDG_STATE_HOME` still finds the record. A record of a session the process switched
  away from stays until the process exits, since a shell or an eval kernel started before the
  switch still acts as that session. A record whose process is gone, or whose pid another process
  now holds, is inert, and the CLI's session pruning keeps a directory whose record is live. A
  record pi-envoy cannot write is a notice in the session, at start or at a switch.
- **Other pid namespaces.** One state directory can serve processes of several pid namespaces: the
  host's and those of the containers that mount the host's state directory, each with a pid
  namespace of its own. A pid and a start time name a process only in the namespace they were read
  in, so the CLI looks up by pid only an owner of its own namespace. An owner of another one counts
  live while its marker store changed within the last two hours; the process touches its store
  every ten minutes while it keeps a record, so a live one never looks gone from another namespace.
  The process also makes its store again, empty, before each write of its own file, so a store that
  another process removed is back by the gate's next call. A record written by an older pi-envoy
  names no namespace and is still looked up by pid in the reader's own. The pruning keeps a store
  such a pi-envoy named for 14 days rather than two hours, since its process may be a live one of
  another namespace, which touches its store only when it mints a marker, and it keeps a session
  directory whose record names a store that is still there. A process of another namespace that
  reads the record (the host's CLI, for a box's session) is never that session's own agent, whose
  calls run in its process's namespace, so it reads such an owner live only by its store. Every
  `dispatch` command that shares the state directory must be this release or later (pi-envoy's,
  and the copy Claude Code sessions run): an earlier one reads a namespaced owner by pid, and its
  pruning can still remove a box session's idle directory.
- **The marker.** The gate mints one file in the store for each literal call it lets run, created
  owner-only and exclusively. It binds the exact argument vector the CLI receives and, behind a
  review or a deliberate pass (a rebuttal, a breaker trip), the digest of the arguments the dry
  run printed and the sha256 of each file the argv names, as the gate read it. A call no verdict
  stands behind (a halt and another account among them), and a `task` subagent's literal call,
  get a marker of the argument vector alone. Nothing of it is in the command the agent sees. A
  marker goes when its call ends, is refused or the session shuts down; a backgrounded call keeps
  its marker until
  shutdown, and a marker older than two hours, longer than any tool's time limit, is refused and
  removed. The process removes its store when it exits; the CLI's daily session pruning removes
  the store of a process that is gone and that nothing changed for two hours, which for a process
  of another pid namespace is how it is known to be gone.
- **The check.** After `--help`, `--dry-run` and the session and Dispatch settings, and before a
  gated write posts, the CLI reads the session's record. With a live one it reads each file the
  argv names once and consumes one matching marker by unlinking it: exactly one process wins, so a
  marker posts one write and a replay finds none. In `block` mode a write with no matching marker
  is refused (`dispatch <command> was not called: AskGate is on for this session, …`, which names
  the form to send, or, for a file that changed after the review, says to send the call again in a
  later message). In `warn` mode the CLI first records the write in the session's ledger, refuses
  it when the ledger cannot take that line, and then posts it with a `dispatch: warning:` line.
  Either way pi-envoy records an `advisor-gate` entry with outcome `unmarked`. A record that cannot
  be read, or that names a store that is gone, is a refusal. A session no live record names needs
  no marker: a terminal, CI, Claude Code, a pod without pi-envoy, a session with no Dispatch and
  one with `askgate.enabled: false`.
- **The cause note.** When a `bash` call outside the literal form holds a `dispatch` word and a
  gated subcommand, and its result holds the CLI's refusal (or warn-mode warning) of a write with
  no marker, the gate appends an `AskGate note:` to that result. It names the first cause it found
  in the call, with the call's own text (an expansion in a value, a double-quoted value over lines
  with an expansion in it, a program that runs the write such as `xargs` or `timeout`, a pipe, a
  second command, an assignment, a redirect, a comment that is no override), and the change that
  puts the write in the literal form. For a comment it says that AskGate reads a `#` only where
  the command's line ends and only when its words are override flags alone. The note is
  help only: the gate refuses nothing for it.
- **The unmarked write that carries an ask.** The `unmarked` entry reaches only this machine's
  disk. Where such a write carries at least one ask for a person, the CLI counts those asks from
  the write's own text (`newAskCount` in `@legion/envoy-client/askgate-new-asks`) and writes the
  count into the session's ledger as `asksCarried`, and pi-envoy publishes one decision record
  for it on Dispatch (below), with the tool, the mode and that count and no ask text.
  The count is of the asks the write carries, so a re-upload of ask blocks the stored version
  already holds counts them as carried: in `warn` mode the write has already posted when the
  ledger is read, so a read of the stored version would see the new text and count nothing.

The gated writes are the same list for the gate and the CLI (`gatedWrite` in
`@legion/envoy-client/askgate-marker`): the ten commands above, an `issue` with a spec and an
`artifact` that uploads a markdown document. `--help`, `--dry-run` and every other command need no
marker. So a pipe to a program other than one trailing `head` or `tail`, a loop, a variable,
`xargs`, an alias, a script, `python3 -c`, `node -e`, or a process an eval cell starts runs, and
its gated write is refused by the CLI in `block` mode with the form to send; a call that holds no
Dispatch write, such as a commit message or a search pattern that names one, runs and posts
nothing. A literal call whose last command gives no argument vector is refused in `block` mode. A
gate that did not load refuses each literal call at the hook, so those never reach the CLI; it
writes the record and mints nothing, so every gated write that does reach the CLI — one outside the
literal form, and a subagent's literal one — is refused where the session set `OMP_ASKGATE=block`,
and at the warn default posts with a warning and an `unmarked` entry.

**Where the gate binds.** AskGate binds only in a session that has Dispatch, judged at load from
the session's own envoy.json and the variables over it (`DISPATCH_URL` and the other Dispatch
variables), with a checkout's `.envoy/envoy.json` able to turn it on and never off: a checkout that
names its own server and token gives the session a Dispatch, and one that turns off the Dispatch of
its own directory leaves the gate bound, since a later command can still pass that with
`DISPATCH_URL`. A session or a pod with no Dispatch has no write to review, so it gets no gate, no
record and no refusal. The test runs once, at load: a session that turns Dispatch on afterwards has
no gate until it is started again.

**The switch.** In a session with Dispatch, AskGate runs unless the session's own envoy.json turns
it off. Write this top-level section beside `dispatch`:

```json
{ "askgate": { "enabled": false } }
```

No section, or `enabled: true`, keeps it on. A checkout's `.envoy/envoy.json` cannot set it, and a
checkout's `dispatch.enabled: false` does not turn it off. A section that does not parse keeps
AskGate on, and the start notice names the file.

**The modes.** A model's revise verdict and the CLI's marker checks have separate defaults. A revise
verdict blocks by default: the write does not post. `OMP_ASKGATE=warn`, or a session whose latest
`experiments` entry turns its `askgate_block` arm off, lets the write post with the reason. The
CLI's checks warn by default: a gated write with no matching marker, a file changed after the
review, and a file missing when the gate ran each post with a warning and an `unmarked` or
`unreadable` entry that the report counts. They refuse only when the session chose block
explicitly: `OMP_ASKGATE=block`, or, with no such variable, an `experiments` entry whose arm is on.
AskGate ignores any other value of `OMP_ASKGATE`, `off` included, and the first review shows one
notice that names `askgate.enabled` as the switch. The gate writes the checks' mode into the
session's own record (not a process-wide file, so a process that binds two sessions keeps each
one's mode, and a switch never changes another session's) at each main-agent `bash` or `eval`
call, where the CLI reads it, and a record with no mode is warn. pi-envoy also writes
`OMP_ASKGATE=block` into the record at the bind, so a session that chose block that way stays at
block even when its gate does not load. A later bind of a session id that recorded block (a switch
back to it, or a branch or host move that keeps the id) keeps block, so its mode never goes back to
warn before the gate's next call. An `experiments` arm alone does not reach the record at the
bind: only the loaded gate reads the arm, so a session that chose block through the arm alone has
no mode on disk until the gate's first main-agent `bash` or `eval` call, and none at all when the
gate does not load — a write outside the literal form there posts with a warning. **An operator
who selects block through the arm should also set `OMP_ASKGATE=block` for a hard guarantee**,
which holds from the session's start and through a failed load. Three refusals follow neither
mode: a match of the rules check (below), which refuses the write in both modes; no model role;
and a gate that did not load, the last two refusing each literal call they would review in both
modes, since neither can review anything.

**The rules check.** A call that opens a new ask for the person gets a second model call, beside
the charter call and on the same chain, deadline and transcript. That call knows two rules
(`extensions/askgate/rule-check.md`) and judges only the new asks:

- No change: the ask's own recommendation is to change nothing, such as to keep things as they
  are, to take no action or to keep the current design.
- Untried access: the ask asks the person to do a step with their own hands (run a command,
  change a setting, grant access, sign in), or says that only the person can do the step. The
  rule matches only when neither the ask nor the transcript shows that the agent tried the step
  with the access it has or can request. A step that needs the person's security key, a sign-in
  to their own account in a browser, a payment or their own decision does not match. An ask that
  also asks the person to choose between options with different outcomes does not match.

A new ask is a `dispatch ask`, an ask block that a `dispatch doc-edit` inserts, a block that it
retypes into an ask, an ask block in a `dispatch issue` spec, or an ask block in a markdown
upload whose `#id` the document does not already hold. When that document cannot be read, an
upload's ask blocks that carry an `#id` are left out — a stored version may hold any of them —
and only the blocks with no id are judged, so a re-upload of an unchanged document is never
refused for an ask block it already held.

The rules check runs only on a call the gate reads, which is the literal form above. A call in
any other form reaches no gate at all: the CLI refuses it in `block` mode and posts it with a
warning in `warn` mode, and the rules check never sees it. Where such a write carries an ask, the
Dispatch record below counts it.

A match refuses the call in `warn` mode and in `block` mode, so no part of the call posts and no
marker is minted for it. The refusal names the matching asks, each with its rule and the words
that match. It says what to do instead and how to send the call anyway. The agent sends the call
anyway in one of three ways:

- `--advisor-rebuttal '<line>'` on a `dispatch` command.
- `"advisor_rebuttal": "<line>"` in a device's JSON.
- The third attempt at the same thing on the same target: after the gate refuses one thing twice
  on one target, it sends the third call that holds it without review. A thing is each new ask a
  call opens, or the call as a whole when it opens none. A charter refusal counts on every thing
  of the call, and a rules refusal counts on the asks it refused. Only a refusal counts: in `warn`
  mode a charter `revise` sends the call, so it never moves the breaker, while a match of the
  rules check refuses the call in either mode and always does. A call that opens an ask refused
  once, or never, on that target is reviewed like any other, however often the gate refused other
  asks there, and a call that opens no ask counts its own refusals, whatever asks were refused
  there before it. An allow, a rebuttal or the third attempt starts every count on the target
  again.

A rebuttal sends the call with no review by either check, and the entry records the line. The
CLI takes no such flag, so the gate moves it into a shell comment where the command's line ends,
after everything that runs, where the agent's record of its call still shows it and dispatch never
sees it; that command sent again is read as the same rebuttal and comes back unchanged. The
comment stands at the end of the command's line because that is the one place bash reads it as a
comment at all: every word of it is quoted, which keeps the comment's own quotes paired, but
nowhere else would that quoting hold — written where a single-quoted value is still open, the
quotes would pair around the agent's line and leave it outside them. The gate reads the commented
command back as the same call before it hands it over: an override no
word of the grammar can carry — a line holding both a `'` and a `$`, or a newline — is removed
instead, and the acknowledgement says so. A device takes no such field, so the gate removes it
before the call runs and says so. Either way the acknowledgement
quotes the override exactly as the agent sent it. A rules call that ends in an error, a timeout or
an answer that does not parse refuses nothing: the charter check decides. The third such rules
call in a row writes one warning, saying that the new asks of those three calls went unchecked and
that the check still runs on each new ask, to the host's plain log, shows it as a notice in a
session with a UI, and adds it to that call's own result. It is not one of the notices a session
shows at its start.

**The model.** Both checks ask the session's `askgate` model role (`modelRoles.askgate`). When that
role is not set, they ask the `default` role. A model that answers with an error passes the request
to the next model of that role's `retry.fallbackChains` chain, on the gate model's own account.
When neither
role resolves, the gate refuses the write in both modes and names the two roles. A session whose
main model is billed to another account than the gate's model is not reviewed: its transcript
stays on the account that paid for it.

**The account.** The gate's rule is the billing account, not the vendor and not the provider id.
One provider id is its own account. Two different provider ids are one account only where the
machine says so, in omp's `askgate.sharedAccountProviders`: a list of provider ids that reach one
account. A session whose provider and the gate model's provider are both in that list is
reviewed, and so is a fallback model of the chain. Unset — what a machine that declares nothing
leaves it — the list is empty and every comparison is the plain provider-id comparison this gate
made before the setting existed. A list that names only one of two providers declares nothing
about them, and so does a value that is not a list of strings, a list with one entry that is not
a string included.

**Where that list goes.** In an **operator** layer of omp's settings, and nowhere else: the
global `config.yml` of the agent directory, a file named in `PI_CONFIG_FILES`, a `--config`
overlay, or a runtime override. The gate reads it through `Settings.grantAuthority()`, the
host's own operator view, which drops every project layer — so a repository's `.omp/config.yml`
declares nothing, because the agent under review can write that file, and a declaration from
there would be that agent choosing who may read its transcript. A host build whose settings
offer no such view offers nothing safe to read, so there the list is empty whatever any layer
holds. Which file of a machine ends up in those layers is that machine's launcher's business:
omp reads the agent directory's own `config.yml` and whatever `PI_CONFIG_FILES` names, so a
launcher that gives each profile its own overlay is how a profile billing another account
declares — or declines to declare — for itself.

**When a write posts unreviewed.** Each of these lets the write out, records an `advisor-gate`
entry with its outcome, and hands the agent a note that says the write went out unreviewed and
why. The note reaches a headless session too:

| Outcome | What happened |
| --- | --- |
| `timeout` | the review did not answer within its deadline |
| `error` | the review failed: a model error, a handler exception, or a dry run that failed; a dry run that timed out twice, or once with no time left to run it again, gets a note that the machine was busy and that the agent should read back what the write posted |
| `no-verdict` | the model answered with no verdict the gate could read |
| `halted` | three calls in a row reached no verdict, and the gate is paused for the session |
| `skipped` | the session's main model is on a provider that does not bill the gate model's account |
| `rebuttal` | the agent sent `--advisor-rebuttal <line>`, which is recorded and kept only as a shell comment, or `"advisor_rebuttal"`, which is recorded and removed |
| `breaker` | the third attempt at one thing on one target, after the gate refused it twice there |
| `unreadable` (warn mode) | a file the literal call names was missing or not a regular file when the gate ran |
| `abandoned` (warn mode) | the call or the run ended before the review answered |
| `shutdown` (warn mode) | the session shut down before the review answered |
| `unmarked` (warn mode) | the CLI found no marker for a gated write sent in another form |

Where the mode that applies is `block` (the verdict's for `abandoned` and `shutdown`, the checks'
for `unreadable` and `unmarked`), those outcomes refuse the call instead. Only
`askgate.enabled: false`, and a session with no Dispatch, are silent. Each outcome after a failure
runs the agent's own command as written: a gate that fails breaks no valid write.

**The time limit.** `OMP_ASKGATE_TIMEOUT_MS` sets the review's time limit. The default is 90 s. The
gate holds the limit 5,000 ms under `extensionHandlers.toolCallTimeoutMs`, the host's limit for
one `tool_call` handler: the room its handler still needs once the limit passes, for the aborted
call's usage report and for the entry. The Dispatch record below is no part of it, since it runs
after the handler has returned. That key is 30 s by
default, so the limit is then 25,000 ms. A review of a long session can take longer than 25 s,
and a review that times out lets the write post. Three timeouts in a row stop the gate for the
rest of the session. Set the key to 120000 or more in the session's settings, for example in
`~/.omp/agent/config.yml` or an overlay in `PI_CONFIG_FILES`:

```yaml
extensionHandlers:
  toolCallTimeoutMs: 120000
```

When the limit is under 30 s, the gate logs one warning at start that names the key, the host's
limit and the review's limit. It still reviews each gated Dispatch write. The key must be at least
15,000 ms, since the gate does not bind on a limit that leaves under 10 s for a verdict. A session
set under 15,000 ms gets a gate that does not load, and a gate that did not load refuses every
Dispatch write it would have reviewed.

`OMP_ASKGATE_DUMP` names a file that gets the two prompts of each model call.

**The record.** Every gated call writes one `advisor-gate` entry into the session's transcript.
Every entry whose arguments the gate read carries `target`, the call's target in readable form:
the tool name, then each of `issue`, `ask`, `artifact`, `project` and `in_reply_to` that the input
carries, as `dispatch_ask issue=ACME-1`. An `unreadable` entry, and the `unmarked` entry pi-envoy
writes from the CLI's own ledger line, carry none: neither has the arguments to name one. The
third attempt (`outcome: "breaker"`) counts the refusals of
one thing on one such target, and `revisesForKey` counts every `revise` on it, the `warn` ones
included, since its counts last started again. A call that opens a new ask adds the fields of the
rules check:

- `rule`: `no_change` or `untried_access`, the rule that the first matching ask broke. The gate
  sets it exactly when the rules check refused the call.
- `ruleAsk`: the number of that ask in the rules request, from 1.
- `ruleQuote`: the words of that ask that the rules call quoted.
- `ruleOutcome`: how the rules check ended: `match`, `none`, `error`, `timeout`, `no-verdict`,
  `abandoned`, `shutdown` or `unjudged`. The gate sets it on each gated call that opens a new ask
  and reached the model call. `unjudged` is the one with no model call: an upload whose stored
  version the gate could not read and whose every ask block carries an `#id`, so it judged none
  of the call's asks. The call is not refused for it; the charter check decides alone.
- `ruleModel`: the `provider/id` that answered the rules call.
- `ruleLatencyMs`: the time of the rules check, its document read included. `charterLatencyMs` is
  the charter check's own time on the same clock; the two calls run side by side, so each says
  what it cost of the entry's whole `latencyMs`.
- `ruleTextMissing`: `true` when the gate could not read the text of an ask and judged the ask
  without it. A failed read of an upload's stored version never sets it: no ask of an upload
  loses its own text.
- `ruleError`: the error text for `error` (the provider's, or the check's own when it fails before
  a model answers), `timeout` for a timeout, and `no-verdict` for an answer that does not parse.
- `ruleAsksCut`: how many asks the request cut. The request lists every new ask, and aims to keep
  the list within 32 KiB: each ask's text gets an equal share of it, at most 8 KiB, and an ask cut
  to its share keeps its start and its end, where the rules read. The gate never leaves an ask out,
  or cuts one below its start and its end, to stay within that bound: a write of very many ask
  blocks, over a hundred, makes a longer request. An ask's `#id` is cut to 128 bytes.
- `ruleAsksPartial`: `true` when the call was judged on part of its asks, or on none of them
  (`ruleOutcome: "unjudged"`): the gate could not read the document an upload replaces, so the ask
  blocks carrying an `#id` were left out of the check.
- `mintSkipped`: `call-ended`, on a call whose decision let the write out and whose own tool ended
  while the gate still held it. No marker was minted, since no command of that call can run.

`decision` is `revise` on a rules refusal in `warn` mode too. The gate refused a call exactly when
`decision` is `revise` and one of these is true: `verdictMode` is `block`, `outcome` is
`no-model-role` or `load-failed`, or `rule` is set. An `unreadable` or `unmarked` entry is a
refusal in `block` mode only, where its `decision` is `revise`; in `warn` mode its `decision` is
`allow`, and the write went out with the note that it was unreviewed. To find the refusals that
the agent overrode, join each rules refusal to the next entry with the same `target`. The agent
overrode the refusal when that entry's `outcome` is `rebuttal` or `breaker`.

`scripts/askgate-report.ts` reports over those entries: what the gate sent back and what the
reviews cost, a count for each outcome, every session that had a write the gate did not review,
with its counts, the markers it skipped, the outcomes and errors of the rules check, and the rules
refusals that the agent overrode. The report counts a write as **sent back** when the gate did not
pass it as sent: every entry whose decision is `revise` — a revise verdict, a rules refusal,
`no-model-role`, and in block mode `abandoned`, `shutdown` and `unmarked` — and every
`unreadable`, `unmarked` or `load-failed` entry, whatever its mode, counted over every gated call,
since some of them never reach a review; as a **refusal** when the write did not post (one sent
back in block mode, and `no-model-role`, `load-failed` and a rules refusal, which refuse in warn
mode too); and as **unreviewed** when it posted with no review behind it, which is every `allow`
whose outcome is no verdict (the table above, a rebuttal, a breaker trip and warn mode's
`unreadable`, `unmarked`, `abandoned` and `shutdown` included).

**The Dispatch record.** The entry above reaches only the machine the session ran on. A session
that counts the rule decisions over a fortnight — a standing session holding a Dispatch token and
nothing else — reads them from Dispatch instead: every gated call whose rules check ran (every
entry with a `ruleOutcome`), every call the agent sent anyway (a rebuttal or the breaker, whose
record has `ruleOutcome: null` and the refusal's own `target`), and every write that reached the
CLI outside the form the gate reads and carried an ask for a person (`outcome: "unmarked"`, with
`asksCarried` above zero) are published to a Dispatch project document of the session's own,
`askgate-decisions-<session id>.md`.

- **What it carries.** The time, the session, `id` (the gated call's tool call id, and for an
  unmarked write the CLI ledger line's place in its tool call, so a reader counts one decision
  once), `source` (`pod` for a Legion role's session, which `LEGION_ISSUE` names, and `machine`
  for every other), the project, `tool`, `target`, `rule`, `ruleOutcome`, `ruleError`,
  `ruleTextMissing`, `ruleAsksCut`, `ruleAsksPartial`, `decision`, `outcome`, `verdictMode`,
  `asksCarried`, `ruleLatencyMs`, `charterLatencyMs` and the plugin's version. **No ask text and
  no quote leaves the session**, so nothing a person wrote travels with the counts.
- **Which project.** `OMP_ASKGATE_RECORD_PROJECT`, else `LEGION_PROJECT` (a Legion pod has no
  envoy.json, so its environment is the only setting it can carry), else no record at all and no
  Dispatch call.
- **When.** Once the call has been answered: the gate appends the call's `advisor-gate` entry,
  returns, and then hands the record to the session's recorder, so no review is ever cut short to
  pay for it. It never changes the decision. The write runs until Dispatch has answered it or the
  session's shutdown cuts it — the client asks again under the call's own `Idempotency-Key`, and
  nothing retries it from outside — so a Dispatch that is slow under load is waited
  out rather than given up. A record that fails or that the shutdown cuts writes one line to the
  host's log and appends one `advisor-gate-record` entry, carrying `toolCallId`, `tool`,
  `recordError` and, for an unmarked write, the record's own `recordId`; the decision's own entry
  stands as written. Once the session is shutting down, the one `session_shutdown` handler the
  gate binds gives the records 1.25 s from that moment and then cuts them, whether or not the
  gate loaded, and the gate's own handler waits for what is still pending inside the 1.5 s it
  holds shutdown for, so a record still lands, and the entry of one that could not, before the
  session is sealed; a record cut that way says the shutdown cut it. An unmarked write's record is
  started from the `tool_result` the CLI's line reached, after that write's `advisor-gate` entry
  is appended and awaited by nothing of the tool result, which returns while the record is still
  in flight: the records of a session are written one at a time and each has the client's own
  deadline, so a Dispatch that does not answer would otherwise stall every such write. It goes
  through the one recorder the gate's own records use.
- **One document per session, written once and appended to.** The document's create carries a
  header paragraph and no record; every record, the session's first included, is a fenced JSON
  line appended through `docEdit`. That rule is what keeps a record safe, because an upload of a
  name Dispatch already holds stores a new version of that document and the reader reads the
  latest version alone, so a second upload would erase every record appended since the first. A
  process holding no id for the session — a fresh process serving it, or one whose create was cut
  — reads the document by its name, one request of a few bytes, and appends to that; it creates
  one only where that read answers 404. The create carries an `Idempotency-Key` of the document's
  own, `askgate-doc.` and the sha256 of the project and the name, and a body fixed for the
  session — the header alone, with no record, no time and no plugin version in it — so every
  attempt of it, in this process or another, is one intent Dispatch runs once: it replays a key
  that finished, answers `409 KEY_IN_FLIGHT` while the first run lives, `409 KEY_COMMITTED` where
  that run landed and lost its answer, and `422 KEY_REUSED` for a different body, and the last two
  send the recorder back to the read and then to the append. Each append carries a key of its own,
  the sha256 of the session and the record's id, so an append Dispatch ran late is replayed to its
  next attempt rather than written twice; the same record sent again with another time in its body
  gets `422 KEY_REUSED`, is not written, and is counted as not confirmed. An append Dispatch made
  and gave no copy of its answer for (`409 KEY_COMMITTED`, or a replay of an answer it kept none
  of) is in the document, so the record is written and counted nowhere as not confirmed. Keys
  belong to the login that sent them, and every Legion pod writes under the shared agent token,
  which is one login for all of them (`requestKeyLogin`,
  `packages/envoy/internal/dispatch/api/request_keys.go`); Dispatch keeps a key 24 h
  (`IdempotencyKeyTTL`), well past the 10 minutes a create's run can hold it
  (`keyedHandlerLimit`). The records of one session are written one at a time, each sent once the
  one before it has settled, and each carries the time the gate made it, which is what the reader
  counts and sorts by: a write given up on this side may still be running on Dispatch's while the
  next is sent, so the order they land in is not the order they were made.
- **What is lost, and what is counted.** A session killed between a decision and its write loses
  that one record, and a session that never reached a gated call writes no document. A record
  that fails, or that the shutdown cuts, is unconfirmed too — and one given up that way may have
  landed all the same, so a record the session could not confirm can still be in the document,
  where the reader counts it once by its `id` and counts the second copy as a duplicate. What no
  longer happens: a create given up here and committed on Dispatch after later records were
  written cannot replace them, since every create of that document is the one keyed create, and
  two processes writing one session's first record at the same moment make that same one create
  between them. What the
  machine could not get Dispatch to confirm is counted on the machine's own side: `--sessions`
  counts the entries carrying a `recordError` as **decision records not confirmed**, an upper
  bound on what the day's `--dispatch-project` counts cannot hold.

`scripts/askgate-report.ts --dispatch-project <KEY> --since <RFC 3339> [--json]` reads those
documents and prints the day's refusals by rule, the refusals the agent overrode, the calls
judged on part of their asks and those that judged none, the unmarked writes by mode with the asks
they carried, and the rules-call error rate, each split by `source`, with the documents and lines
it could not read, and the records it read twice, counted beside them. An unmarked write is in no
rules-call count and in no override count: no check judged it.
Its `asksCarried` counts each ask and ask block the write carries as one, and groups none of them
by id or by text, so two ask blocks that open with the same words count two.
`newAskCount` reads a `doc-edit` `replace`'s `with` as every string the server might parse it as,
and the server parses one of them, so a `replace` counts as the most asks any one of those
readings opens.
The count is taken before the write goes out, so it cannot know which reading the server takes,
and the largest can only over-count.
A re-upload of blocks a stored version already holds counts them as carried.
The same script's `--sessions <dir>` mode still reports the entries on disk, the
decision records not confirmed among them. Each flag is given once: the
script refuses a flag given twice by name, rather than reading only its last value.

**What AskGate is not.** AskGate reviews the writes of a cooperating agent, so that a write that
breaks its rules comes back with the reason before it posts. It is no sandbox. A process that
runs as the same user as the session defeats it: it can set `askgate.enabled` to false in its own
envoy.json, or point the session at another envoy.json with `OMP_PROFILE`, `PI_CODING_AGENT_DIR`,
`ENVOY_CONFIG_FILE`, `XDG_CONFIG_HOME` or `HOME` in the launching shell.

The CLI's check holds only for the CLI's gated commands. It does not cover the comment POST of
`dispatch proxy`, a direct HTTP request to Dispatch with the session's token, an older or a
different `dispatch` binary, or a same-user process that removes the record or a marker file, sets
`DISPATCH_STATE_DIR` or `DISPATCH_SESSION_ID` itself to act as another state directory or session
id, or otherwise goes around the CLI. claude-envoy has
no Dispatch write tool over MCP: Claude Code writes through the same CLI
under host `claude`, where AskGate keeps no record, so nothing there asks for a marker. Use the
gate for the writes of an agent that wants the review, and not as a boundary against a program
that wants around it.
