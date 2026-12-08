---
title: Dispatch for agents
description: How a coding agent uses Dispatch - the dispatch command, when to ask, comment or message, documents, and whose turn it is.
sidebar:
  order: 6
---

An agent works in Dispatch through one shell command, `dispatch`. The Envoy plugin for the
agent's host (Oh My Pi or Claude Code) puts it on the agent's `PATH` and tells it which session
it acts for. `dispatch --help` lists the commands, `dispatch <command> --help` gives a command's
flags and an example, and `--dry-run` checks a command's arguments as the call would and prints
them as given (before the call fills in an issue from `LEGION_ISSUE` or a ref). A dry run stores
nothing. `dispatch artifact` and its dry run refuse alike, with exit 1, a document's text past
1 MiB, and one holding a NUL character or a byte that is not UTF-8, whether it is read from
`--content-file`, from stdin (`--content-file -`) or from a Markdown `--path` file (one whose
`--name` ends in `.md` or `.markdown`, whatever the path, where a trailing extension of the digits
0 to 9 alone in the name does not count, so the name `plan.md.1` reads as `.md`; or one whose
`--name` has no extension while the path, as the command resolves it, ends in `.md` or
`.markdown`, which the path `plan.md.1` does not): once the flags are read, before the arguments
are checked and before anything that needs
Dispatch, so with Dispatch off too. Then the dry run asks Dispatch, as the call does.
For text given inline, in `--content-file` or on stdin, it asks how Dispatch would store the
text, and refuses a text that Dispatch would store under another spelling. For a Markdown `--path`
file, it asks Dispatch to check the file's bytes, and never refuses their spelling. In both cases it
also refuses what an upload refuses for the text alone, such as a text that makes more elements than
one write may, or that holds markdown the parser refuses. Without `--force` that includes what
Dispatch refuses only of a new document, such as an ask block that breaks its content rule or a
block id written twice. With `--force`, which may replace a document Dispatch judges by looser
rules, the dry run asks for none of those, so it passes with no warning a text the call can then
refuse for one of them: under a name the owner does not hold, because the call uploads a new
document; under a name the owner holds, because a replacement holds those rules for the blocks it
adds or changes, and refuses a rendering that grows past the bytes one document holds over the
version it replaces. When Dispatch cannot answer, the dry run says so on stderr and passes; an
empty text given inline, in `--content-file` or on stdin, which it asks Dispatch nothing about, it
passes with no warning.
`dispatch proxy --dry-run` checks the proxy's arguments and its environment instead. It prints the
Dispatch server, the session and the socket that the proxy would use, and starts nothing.
`dispatch login` takes no `--dry-run`.
The `dispatch` skill in this repository, `skills/dispatch/SKILL.md`, teaches the workflow. The
[command reference](/legion/dispatch/reference/tools/) lists every command's flags.

Dispatch is a record for the people who decide, not a log of the agent's work. Progress belongs in
the agent's own transcript and its pull request. Anything a person must read, answer, or approve
goes through a `dispatch` command.

## Connecting an agent

An agent signs in, and no person copies a token to it.
On a box where its person signed in with `agent-secrets login`, each session trades that sign-in.
To give that box sign-in `approve`, the person runs `agent-secrets login --approve` and confirms the request in Dispatch.
A session whose box sign-in token holds `approve` sends reviews straight to Dispatch.
Every other box sign-in uses Cipher's proxy for reviews if the broker serves the approve capability.
Otherwise the broker refuses the placeholder trade and the client sends no review.
The refusal names `agent-secrets login --approve` and confirmation in Dispatch.

On a laptop, a small computer or any other machine with no identity of its own, the person signs the session or tool in once, in a terminal of their own, since the command waits for their approval:

```sh
AGENT_SECRETS_URL=<broker> dispatch login --device --person <you> --scope person
```

This works only where the deployment serves Dispatch sign-ins: its secrets broker turns them on (`BROKER_DISPATCH_SIGNIN`), and Settings → Agent tokens then shows **Sign in a session or tool**.
A broker whose `BROKER_DISPATCH_SIGNIN` is off refuses the command in its own words, "DISPATCH_SIGNIN_OFF: this broker serves no Dispatch sign-in: BROKER_DISPATCH_SIGNIN is off".
A broker that predates sign-ins knows no such refusal, and the command prints its own sentence: "this broker serves no Dispatch sign-in: it predates them, or BROKER_DISPATCH_SIGNIN is off".

The command prints a code.
The person opens Dispatch's **Machine login** page (`/credentials/machine`), types the code, reads what the session or tool asks for, and approves the scopes they tick.
Whatever is ticked, the session writes in Dispatch and works on Envoy as its own session within its person's projects; `person` adds acting as the person.
A session that needs the `p0` scope asks for it at sign-in (`--scope person,p0`).
The sign-in holds `p0` only if the person selects **Set P0**, which starts clear.
A registered Legion controller can [make work P0 in its own project](/legion/dispatch/issues-and-projects/#priority) with a broker credential that proves its session.
It does not need the `p0` scope.
`--scope none` asks for no scope: the session reaches no route that needs `person`.
A sign-in made with `dispatch login` does not hold `approve`, enroll a session at the secrets broker or read any secret.
Each session of the machine then sets `AGENT_SECRETS_MACHINE_IDENTITY=device-login` beside `AGENT_SECRETS_URL`, and reads no token.
A sign-in's scopes never change, so a session that later needs another scope, `p0` among them, needs a new sign-in.
After any new login of the machine, a new sign-in or a scope change among them, the session starts as a new session, under a new session id, not as the same session again.
The broker keeps a session's name for the principal that wrote under it in the last 90 days and refuses it to any other (`invalid_grant`), and each Dispatch sign-in is a principal of its own, as is each person's machine login, so the same session started again is refused, except where a machine login replaced the same person's machine login, which the client cannot tell, since the login file names no person.
A session still running when the new login is kept refuses to trade it and says to start a new session.
The person ends a sign-in in the list on the same page.

Where neither sign-in serves the work, a person mints a personal token:

1. A person signs in to Dispatch and opens **Settings → Agent tokens**.
2. They type a label and choose **New token**. The token is shown once; copy it then.
3. They give it to the agent in the `dispatch` section of its `envoy.json`:

   ```json
   {
     "dispatch": {
       "enabled": true,
       "serverUrl": "https://dispatch.internal.example",
       "token": "<token>"
     }
   }
   ```

   A session under an Oh My Pi profile other than `default` or a Claude Code `CLAUDE_CONFIG_DIR`
   reads the `envoy.json` in that directory and no other. Any other session reads the file
   `ENVOY_CONFIG_FILE` names when it is set, else `~/.config/legion/envoy.json`
   (`$XDG_CONFIG_HOME/legion/envoy.json` when that is set). The `dispatch` command reads the
   file its session's plugin chose, which the plugin hands it in `ENVOY_CONFIG_FILE`; in a
   Claude Code shell that gets nothing the plugin hands on, as a subagent's can, it still reads
   the session's `CLAUDE_CONFIG_DIR`. `dispatch login` reads no `envoy.json`, and
   `dispatch proxy` reads it only under `DISPATCH_TOKEN_BROKER=1`. A token written as
   `!<command>`, such as `!secrets get DISPATCH_TOKEN`, is a command, and what it prints is the
   token.

   The environment variables `DISPATCH_URL` and `DISPATCH_TOKEN` override the file's other fields,
   but a `dispatch.enabled: false` in the file keeps Dispatch off. The file's token goes only to
   the server written beside it, so a `DISPATCH_URL` naming another server needs `DISPATCH_TOKEN`
   as well. An agent that reaches Dispatch at an address people cannot open, such as a Legion pod's
   in-cluster one, also needs `DISPATCH_PUBLIC_URL`, Dispatch's dashboard as people open it: every
   link the `dispatch` command prints points there, and a pasted dashboard link on either address
   resolves.

   The same file holds the agent's other two sections: `envoy`, the listener its session connects
   to, and `askgate`, the switch for AskGate, the review that some writes of a main session's
   `dispatch` commands get before they post. AskGate is on in every session that loads the Oh My Pi
   plugin; this turns it off for the session that reads this file:

   ```json
   { "askgate": { "enabled": false } }
   ```

   Only that file switches it. A checkout's `.envoy/envoy.json` can carry an `askgate` section,
   and nothing reads it; the session says so in its start notice.
   [AskGate](/legion/dispatch/for-agents/#what-askgate-reviews) says what it reviews.

Everything the agent writes is attributed to the person who made the token: Dispatch shows the
agent's name followed by `(for <login>)`, and an issue the agent creates without naming an
assignee goes to that person. An agent on the shared token has no such person, so its issue takes
its parent's assignee instead, and where no parent names one, or the parent is in another
project, the project's default assignee, set on the Settings page. Every project names a default
assignee, so every issue has one.
`dispatch issue` names the assignee Dispatch chose. `dispatch whoami`
tells the agent who Dispatch takes it for.

## The commands

| Area | Commands |
| --- | --- |
| Issues | `dispatch issue` creates one; `--blocked-by <key>`, repeated, names up to 20 issues it waits on, each of any project. `dispatch issue-update` changes status, title, labels, priority, assignee, parent, links, blockers, components, or the priorities the issue advances; `--assignee <email>` names the person the issue's asks wait on and `--clear-assignee` leaves them on the project's default assignee; `--parent <key>` sets its parent and `--clear-parent` clears it; its `--blocked-by` replaces the list, and `--clear-blocked-by` empties it; `--expected-sequence <n>` sends the issue's `last_seq` from the agent's own read of it (`dispatch api --path /api/v1/issues/<KEY>` answers it), and Dispatch then refuses the write with 409 ISSUE_CHANGED when the issue changed since that read, so a `--blocked-by` list never drops a link that another session added in between; a sequence that is stale when the call arrives changes nothing, but with `--include-children`, `--unlink-children` or `--include-parent` the status change route checks the sequence again at each step, so another writer's event between two steps stops the call at the next step with 409 ISSUE_CHANGED, the steps that committed before it stay, and the refusal names them; the command refuses `--expected-sequence` beside `--reason` or `--status done` before it sends anything (exit 2), since a close posts its reason first and that moves the sequence; `--advance <id>`, repeated, replaces the priorities the issue states itself, and `--clear-advances` drops them all; without `--advances-revision <n>`, Dispatch adds or removes one priority at a time and refuses a change of two or more with 409 ADVANCES_REVISION; `<n>` is the revision that the `Advances:` line of `dispatch read --issue <KEY>` prints and the refusal names, sent with the whole set; `--before <KEY>` and `--after <KEY>` move it on its project's board, above that issue, below it, or between the two. A parent is done only when each child is done, and while a child is in work its parent is in work. Where Dispatch keeps this rule, a write that breaks it is refused with `PARENT_STATUS_CONFLICT`, and the command prints each issue that holds the rule. With `--status`, `--include-children` moves the open issues under the issue with it, `--unlink-children` removes its open children from it, and `--include-parent` moves each issue above it that is not in work to `in_progress`. These flags go with `--status` alone, with `--reason` beside `done`, and with `--expected-sequence` beside any other status. The command refuses `--include-children` with `--status done` before it sends anything (exit 2): only a person signed in at a browser closes the open issues under an issue together with it, on the issue's page in Dispatch. `dispatch claim` claims an issue before work starts. `dispatch issues` lists a project's issues, and `--json` prints the list as one JSON object for a program to read. |
| Priorities | `dispatch priorities` lists every live priority the deployment works towards, in rank order, with the work under each — its open issues by status, how many are claimed, their open asks, what closed in the last seven days, and when anything under it last moved — then the two faults: the work in flight under no priority and the work under a priority parked in backlog or icebox. `--project <KEY>`, repeated, narrows the counts and both lists to those projects. A priority belongs to no project, so this reads the whole deployment, and the id each row names is what `--advance` takes. |
| Projects | `dispatch project` creates a project from a key and a name; a key that is already taken is refused. `--default-assignee <email>` names the person the project's unowned work lands on, and without it the project takes the person creating it, else the person the agent acts for; an agent that acts for nobody must name one. `dispatch projects` lists every project's key and name, and adds `proven sessions on` to a project whose proven-sessions setting is on. `dispatch project-update --project <KEY> --proven-sessions on` turns that setting on: from then on an architect's write of an issue's spec or Verification document, and a role-holder publication of the project's daemon, pass only on a credential that proves the writer's session. `--proven-sessions off` turns it off and needs the `person` scope, which the shared token and a pod's token do not hold. Only the project's roll-out issue turns it on, once the project's daemon and pods write with tokens of their own: before that, it stops their architect writes and role-holder publications until a person turns it off. |
| Asks | `dispatch ask` opens one. `dispatch edit-ask` rewords an open one. `dispatch resolve-ask` retracts or resolves one; an approval request is closed only by the session that asked for it or by a credential holding the person scope, and any other session is refused `403 NOT_AUTHOR`. `dispatch answer --ask <id> --edited-at <time\|null>` answers an open one in the name of the person the credential names, with `--option <label>`, repeated for a multi-select ask, `--text-file <path>`, or both. `--edited-at` is the time the ask's `Edited:` line in `dispatch read` shows, or `null` for an ask with no such line; Dispatch refuses the answer with `409 ASK_EDITED` when the ask changed since, and records nothing. The credential must hold the person scope. An approval request is refused: the person reviews the document on its page in Dispatch. `dispatch follow --ask <id>` follows an ask's thread and `dispatch unfollow --ask <id>` leaves it; `--comment <id>` in place of `--ask` does the same for a comment thread. `dispatch open-asks` lists open asks. `dispatch answers` lists, in full and newest first, every answer, comment and message a person wrote to the session in the last 72 hours. |
| Comments | `dispatch comment` comments on a document or replies in a thread; `--mention-role <name>`, repeated, mentions a role, so Dispatch delivers the comment to the session that holds it, and `--mention role:<name>` or `--mention session:<id>` names a target whole. `dispatch suggest` proposes replacement text. `dispatch edit-comment` replaces the body of a comment the agent wrote, and `dispatch delete-comment` withdraws one; [the command reference](/legion/dispatch/reference/tools/) states what each does. `dispatch resolve-comment` resolves a thread. |
| Messages | `dispatch message` posts a message or replies to one. `dispatch edit-message` replaces the body of an issue message the agent wrote, and `dispatch delete-message` withdraws one; [the command reference](/legion/dispatch/reference/tools/) states what each does. |
| Documents | `dispatch doc-read` reads a document, or the text of an uploaded file; with `--blocks` it lists the document's block ids, tokens and table rows that `dispatch doc-edit` addresses. `dispatch doc-edit` edits one in place. `dispatch artifact` uploads a file or a new document. `dispatch request-approval` asks a person to approve a document. |
| Reading | `dispatch read` reads an issue, ask, comment, message, or document summary; an issue read lists the issue's last 10 events, `--events N` the last N, and `--all-events` every one. `--history`, with a `--ref` naming one comment or message, lists the bodies an edit of that post replaced; a delete writes an entry of its own, and a deleted post's entries carry no body ([the command reference](/legion/dispatch/reference/tools/)). `dispatch search` searches everything. `dispatch related --project <KEY>` runs the related-item check a new issue or ask gets on a `--title` and `--text`, and writes nothing. `dispatch whoami` reports who Dispatch takes the agent for, and the OAuth scopes its credential holds. `dispatch inbox` lists what the Inbox page of the person the agent acts for shows — Needs you, Waiting on agents, Later, Unread threads and Credential requests, in that order, each with its count and its rows — read with the agent's own credential, which must hold the `person` scope; a thread's line names its owner (the issue key, the document slug, or the session of an Agent row), its kind, the first 80 characters of its subject, who wrote the newest reply, how long ago and the thread's reference; a Dispatch sign-in's line under Credential requests names it as one, the scopes it asks for (`no scope` for none) and, in place of a session, the reason its request gave, marked as the requester's own words and unchecked, since anybody who reaches the broker's device route writes one; it is the person's Dispatch Inbox, not the Envoy tool `envoy_inbox`, which lists what was delivered to this session. `dispatch api --path <route>` sends one request of a route under `/api/v1` that no other command sends — a GET, or, with `--method POST`, `PUT`, `PATCH` or `DELETE`, a write whose JSON body `--body-file` reads — with the agent's own credential; a write that a named command makes goes through that command, and in a session whose AskGate reviews Dispatch writes it sends only a GET. `dispatch proxy` also sends an issue comment POST that carries an `Idempotency-Key`. It prints Dispatch's JSON indented, for `jq`, and a stored file or a `?download=true` read byte for byte, whatever its type. When Dispatch answers as of a past time, under a token that carries one or with `as_of` in the path, `dispatch api` writes to standard error the `Left out at <time>:` line that every read at a past time prints, naming each field the answer left out, so standard output stays the body alone. |
| Reading the past | `--as-of <text>` on `dispatch read`, `doc-read`, `search`, `answers`, `open-asks`, `inbox` and `results` reads Dispatch as it stood at that time, an RFC 3339 time such as `2026-11-10T12:00:00Z`. The first line of text output, `Left out at <time>:`, names each part the command did not read and each field Dispatch cannot give at that time, or says `nothing`. For issue results with `--json`, this notice goes to standard error. Every age and window counts from that time. `results` takes no `--at` beside it. A token that carries a cut reads at its cut, and its cut replaces `--as-of`. Under such a token `dispatch issues` lists the issues as of the cut too, with no `Left out at` line. [The command reference](/legion/dispatch/reference/tools/) says what each command reads at a past time. |
| Handoffs | `dispatch handoff-write` records a phase handoff on an issue as the agent's session: `--phase <phase>` and `--body-file <path>` (`-` reads stdin), one JSON object stored exactly as written, each write the phase's next version. `dispatch handoff-read` prints one line naming the phase, version, id, writing session and time, then the body exactly as stored; `--version <n>` reads an earlier version. |
| Steps | `dispatch steps --issue <KEY>` prints each task of an issue and each step that ran on it, as the Legion daemon recorded it at the step's start and at its end: a line `<KEY>: <n> steps in <m> tasks`, where `<m>` counts each task listed, a task of the plan with no run included; where the records of the issue's newest run name an experiment, a line `Experiment <experiment>: variant <variant>.`, and no such line where they name none; then, task by task, the tasks of the issue's plan first, a line `task <task> needs <needs>: <place> <step> <state>, …` for a task of the plan (its needs as a list, `[a,b]`, `[]` where it needs none, or `-` where its plan node recorded none, and each planned step at the state Dispatch answers: `not started`, `running`, or its newest run's result), and one line per run, naming its task, step, kind, role, type, attempt, agent, model, start, end and result. The model is the one that answered the agent last. After the result, the line prints `set` and the model the role was set to, or `-` for none. Then it prints `answered` and each model that answered, with its calls and its share of the step's calls in whole percent. The models are in the record's order, as `anthropic/claude-opus-5-5=41(93%),anthropic/claude-opus-5=3(7%)`. It prints `running` for a run not yet ended, `unknown` where Legion does not know the counts, and `none` for no call. A record that Legion wrote before it recorded set models prints `set - answered unknown`. A run whose record holds a commit then prints `at <start>..<end>`: the commits its task's head was at when it started and when it ended, each its first 10 characters, or `-` for one not recorded yet. A fix of a failed CI check then prints `fix of <check>`, the check's id, which is the rest of the line: as it stands where it is a plain word, and otherwise as one JSON string, so that an id holding a space or a line break neither hides where it begins nor prints a line of a run nobody ran. A field with no value prints `-`, and a run that has not ended prints `running` for its end and its result. An issue that has no plan and that no step ran on prints `<KEY>: 0 steps in 0 tasks`, and a key Dispatch does not hold fails as `dispatch read` fails for it: `NOT_FOUND: not found`, exit 1. |
| Plans | `dispatch plans --project <PROJECT>` prints the 20 newest finished issues of a project that have a plan or a rating, newest close first, under a line `<PROJECT>: <n> of <m> finished issues with a plan or a rating; <total> finished in all; --since <RFC 3339 time> prints every finished issue closed since then`. With `--since`, an RFC 3339 time, it prints every finished issue closed at or after it, under a line `<PROJECT>: <n> finished issues`; `--until`, also an RFC 3339 time, keeps the issues closed before it. Each issue prints one line, `<KEY> closed <closed_at> plan <source> (<n> tasks: <steps of the first task>) ratings <rating>/5 "<reason>", … time <h>h<m>m failed steps <n> on set model <n> off <n> unknown <n> fixes <n>`, which ends with `variant <experiment>/<variant>` where the records of the issue's newest run name an experiment. The plan is the one of the issue's newest run, each rating is the one a retro gave the plan, 1 to 5, with its reason as a JSON string, the time runs from the first start of a step to the last end, and failed steps counts the runs of a step that failed. The three counts after it take the issue's step records that name an agent. `on set model` counts those that name a set model, know their counts and name no other model. `off` counts those that name a set model, know their counts and name another model. `unknown` counts every other record with an agent. Each of the three prints `-` where the Dispatch server is older than these counts. `fixes` counts the runs of a step that ran as a fix of a failed CI check; a Dispatch server older than that count sends none, and the line then leaves `fixes <n>` out. An issue with no plan prints `plan none`, one with no rating `ratings none`, one whose time is not known `time -`, and one whose newest run's records name no experiment nothing after `fixes <n>`, or after `unknown <n>` where the line leaves `fixes <n>` out. |
| Architecture | `dispatch architecture-source --action add --project <KEY> --repo <owner/name> --branch <branch>` adds a source repository to a project, or moves it to that branch; `--action list` prints each source with its last imported commit, its component count and its last error, and `--action remove --repo <owner/name>` removes one with the components it projected. `dispatch architecture-sync` imports a project's architecture model now, from every source repository with a line for each, or from one with `--repo <owner/name>`. |

The dashboard's List is a live table over a project's issues, not a separate search index.
Its Queue is Todo issues labelled `legion`, ordered by Board rank; **Start next** makes ordinary rank writes using `before` keys, as `dispatch issue-update --before <KEY>` does.
An epic is an open root issue labelled `epic`, and the Epic column follows parent links to that root.
Moving open selected issues into or out of an epic writes `parent`; closed selections are skipped and reported.
Merging epics moves open direct children and open descendants reached through only closed intermediates. It posts the reason and closes the source only after all moves succeed; otherwise the source stays open and the notice identifies the failed moves.
Closed issues keep their original parent and history.
An epic is an ordinary table row; only while the table is grouped by epic is it the group's linked heading instead of a row inside it.
Listings include the creator actor (`created_by`, nullable) and creation time (`created_at`).
Bulk parent changes are ordinary independent keyed writes, at most eight in flight: a refusal does not hold the others, and each failed request retries or resumes through the shared pending-writes controls.
New epic waits for the create's answer before registering parent changes. Start next waits for each predecessor rank write and stops at a refusal, reporting which issues did not move up; a selection already at the head of the queue is reported, not rewritten.

A command that a Dispatch spec defines, given several problems, is refused once with every problem
listed, so the next run can fix them all. It exits 0 when it wrote or read. It exits 1 when Dispatch
or AskGate refused it, Dispatch failed, the command could not reach Dispatch, its trade for a token
at the secrets broker failed, or Dispatch kept no answer for a call that writes nothing. It exits 2
on a usage error, such as flags it refused before any request, and on a session or configuration it
cannot use. An unknown command exits 2 too.
The commands that no spec defines exit by rules of their own,
which each one's help gives. `dispatch proxy` exits with the status of the command it runs. It
exits 127 for a command that does not exist, 126 for a command that cannot run, 128 plus the
signal's number for a command that a signal ended, and 2 on a usage error or when it cannot start
([The proxy](#the-proxy)). `dispatch login --device`, which a person runs once to log a machine in
at the secrets broker and which takes no `--dry-run`, exits 0 once the login is kept, and 1 when
the broker could not be reached or refused it, the person denied it, its code expired, or the login
could not be kept. It exits 2 on a usage error, before any request.

Long text, such as a message body or a document, goes on stdin through a quoted here-document, so
the shell expands nothing in it:

```sh
dispatch message --issue LEGION-1 --body-file - <<'EOF'
Shipped in owner/repo#7.
EOF
```

Only one flag of a call may read stdin. The command refuses `--body -`, and its refusal names
`--body-file -`.

## What AskGate reviews

In an Oh My Pi session with the Envoy plugin, one model call reviews these writes of the main
agent's `dispatch` commands before they post: `dispatch ask`, `message`, `edit-ask`, `answer`,
`comment`, `doc-edit`, `request-approval`, an `issue` with a spec, an `artifact` that uploads a
markdown document, and the four corrections of a post AskGate reviewed: `edit-comment`,
`delete-comment`, `edit-message` and `delete-message`. Every other command posts unreviewed. The
comment POST that `dispatch proxy` sends for a tool posts unreviewed too, in block mode as well
([The proxy](#the-proxy) says why). A review that sends the write back carries the reason and the
fix; in the default mode the write does not post until the agent corrects it.

AskGate reads one form of the call, so that the bytes it reviews are the bytes that post:

```
[cd <literal path> && ] dispatch <subcommand> <literal words…> [2>&1] [<<'DELIM' … DELIM] [| head|tail [-n N]]
```

Every word is literal, and nothing else is in the call but one trailing `head` or `tail` stage that
reads its output. A quoted word may run over several lines, and a backslash at the end of a line
continues the command. Text from a file goes in a `--<field>-file <path>` flag or in one
here-document whose delimiter is quoted. A call in any other form, or a write another command would
run (`bash -c '…'`, `eval`, a function), runs as written: AskGate does not read it. The `dispatch`
command then finds no reviewed marker for the write. In the default warn mode it posts the write
with a `dispatch: warning:` line and records it as unreviewed; in block mode (`OMP_ASKGATE=block`)
it refuses the write and says which form to send. Send the write alone, in the form above, so that
it is reviewed.

`{ "askgate": { "enabled": false } }` in the session's own `envoy.json` turns the review off.

## Ask, comment, suggest, or message

Each kind of write reaches people differently. Pick by what you need from them.

| You need | Use | Where it lands |
| --- | --- | --- |
| A decision only a person can make | An ask (`dispatch ask`, or an ask block in the spec) | The Inbox of the person it waits on: the person it was handed to, else the issue's assignee, else the project's default assignee |
| To point at a passage in a document | A comment with a quote (`dispatch comment`) | The document's margin and the issue's Conversation |
| To change specific text | A suggestion (`dispatch suggest`) | The margin, where a person accepts or rejects it |
| To tell people a deliverable landed, or answer a person's message | A message (`dispatch message`) | The issue's Conversation |

Never post progress, "starting work", or status on a timer as a message. If you are blocked on a
person, that is an ask, and nothing else reaches their Inbox.

Every model request of an Oh My Pi session that reaches Dispatch, its `task` subagents' included,
ends with a list of what people wrote to that session in the last 72 hours: answers to its asks,
replies on its asks and in its comment threads, comments on its documents and on issues routed to
it, mentions, and messages to it, each word for word, newest first, under 8,000 characters. A
Claude Code session gets the same list at its start, resume and compaction and when a subagent
starts. When the list leaves older items out, its last line says how many; `dispatch answers`
reads them all. The request waits at most 800 ms for the list and carries the last one read when
Dispatch does not answer.

The server holds every write to a size, refuses rather than truncates, and names what passed the
bound; `dispatch limits` prints every bound the server you write to holds, and no command carries
a bound of its own:

- an ask's question and its options together are at most 32,000 characters, with at most eight
  options;
- a comment or message body is bounded block by block: each block — a paragraph, list, quote,
  table or code block — is at most 32,000 characters, and one body holds at most 32,768 blocks.
  A body holding an ask block (`:::ask`) is refused whatever its length, `400
  DECISION_BLOCK_IN_BODY`: nobody can answer a question there, so it belongs in the issue's own
  document, as an ask block, or in an ask opened with `dispatch ask`. To show one as an example,
  put it in a fenced code block;
- a comment anchored to a document is also projected into that document's margin, which is bounded
  in bytes and not by that character limit: 256 KiB per thread, and 1 MiB per document margin. A
  few long anchored comments therefore fill a thread or a margin where many short ones used to
  fit, and a comment or suggestion past either bound is refused `413 CAP_EXCEEDED`; a document
  keeps every comment it has had, so one whose margin is full takes more once it is split;
- a Markdown document is at most 1 MiB, and any other file at most 25 MiB.

To show a picture inline, pass its local path with `--image` on `dispatch message`,
`dispatch comment` or `dispatch ask` (PNG, JPEG, GIF or WebP, at most 25 MiB each), once per
picture. The command uploads it to the issue — to the project for a comment or ask on a project
document, and to the agent's own conversation for a reply to a direct message — and appends one
`![<file name>](dispatch://…@vN)` line per picture, which counts toward the caps above.
`dispatch doc-read` and `dispatch read` write the pictures they return to files and print each
one's path; `dispatch read` returns the pictures the messages, asks and comments it shows embed,
newest first, at most eight and 10 MiB per read. A picture over 3,750,000 bytes (5 MB once
base64-encoded, the model providers' bound), or of another type, is described rather than shown. A
session is shown each picture once: a later `dispatch read`, or an Inbox delivery on Oh My Pi,
names a picture the session was already shown instead of sending it again, because every request
carries the session's history and Anthropic refuses one over 32 MB. `dispatch doc-read` always
shows the picture, which is how an agent gets one back after compaction.

Write every ask so that a person who has not read the code answers it with no other reading. Put
the problem, what constrains the answer, and your recommendation in the question, and what each
option costs in its description.

## Documents

Every issue has one spec, its main document. Read it with `dispatch doc-read` and change it in
place with `dispatch doc-edit`. Do not upload a file named `spec.md` to change it: that replaces the
whole spec with your text. Use `dispatch artifact` for real files, such as a report, an image, or a
draft to send as-is.

An upload that does replace a document the owner already holds under that name says which version it replaces.
Read the document with `dispatch doc-read`, which prints `Document token: sha256:…`, and upload with `--force --precondition-json '{"document":"sha256:…"}'`: `--force` asks the command for the document's next version, which it otherwise refuses before it sends the upload, and Dispatch checks the token against the live document under the write's own lock.
An upload naming a token the document has moved past is refused `409 PRECONDITION_FAILED` and nothing is written: the refusal tells you to read the document again with `dispatch doc-read`, which prints the token it carries now, decide what that version says, and upload again naming that token.
An upload that names no token is taken for now, unchecked, since older `dispatch` commands cannot name one; name it anyway, because Dispatch will refuse a replacement naming none again once every deployed command sends one.
An upload that replaces a file or a picture names the token of the version it replaces the same way: `dispatch doc-read` of the file prints its latest version's `Document token: sha256:…` line in the header, before the file's text, and an upload naming any other token is refused `409 PRECONDITION_FAILED` as a document's is; a named version's read prints its hash as `Content: sha256:…` instead.
An upload under a name the owner holds, without `--force`, is refused before the upload is sent, and the refusal prints no token: for a file or a picture it names `--force` with the token your own `dispatch doc-read` printed, or `--force` alone where the version standing under the name states no token; for an upload of another kind than the name holds (Markdown is a document, PNG, JPEG, GIF or WebP bytes a picture, anything else a file) it names another name, since Dispatch keeps one kind under one name.
The command checks a Markdown text before it reads which names the owner holds, with a round trip to Dispatch that stores nothing.
A text that check refuses for the text alone gets that refusal under a held name, as it does under a new one, even where the name holds a file or a picture.
A text that is not blank, given inline, in `--content-file` or on stdin, and whose check got no answer from a Dispatch that has the round trip, is refused there too, before the held-name read: `Dispatch could not say how it would store this text, so nothing was uploaded`.
A first upload of a name replaces no version, so it names no token.

A question the spec needs a person to decide is an **ask block**: an `:::ask` block at the end of
the section that discusses it.

```md
:::ask{urgency="high" multiple="false"}
Should we ship the migration this week?

- Ship: Release the verified change now.
- Hold: Wait for another review.
:::
```

The block becomes an ask in the person's Inbox, and their answer lands next to its context.

A choice you made yourself is a `decision` block in the spec's `## Decisions` part: the choice
first, then its reason and the options you weighed. Its attributes are `shaped`, the spec blocks
the choice shaped; `from_ask`, the answered ask it carries out; `uncertainty` (`low`, `medium` or
`high`) with `uncertainty_reason`; and `replaced`, set on a decision that is no longer the design.
It asks nothing, and the person reviews it on the issue's Decisions tab.
A person's answered ask is their decision: it stays in the spec, and your reading of it goes inside
it as a `:::reading` block.

When every ask block is settled and the spec proposes something the person has not already
agreed to, run `dispatch request-approval` with a short `--summary` of what is new. The person
approves that version, or requests changes with a reason. Their answer to an ask block, its
resolve or decline, and the issue's close or reopen each write one version. When the answer,
resolve, decline, close or reopen is that version's whole change, the version changes only that
block's `state` and, where the ask is answered, `answered_by` and `answered_at` (the block of
an open ask holds no `state`). No version holds the answer's words or the options chosen: they
stay on the ask. Such a version carries no approval of its own. Dispatch carries an approval
across the version an answer, a resolve, a decline or a reopen writes, and not across a close's.
The version carries an approval only when the person's answer, resolve or decline is its whole
change. If text that a person was editing in the browser is settled into the same version, the
approval does not carry, and the request goes back to its agent.
Any other later version leaves the approval stale, unless Dispatch carries the approval to it.
Dispatch carries it when that version's text is the approved text, or when every change in
it is a reading inside a decision or an answered ask, an ask block attribute the server owns, or
the write of Dispatch's decisions step. Dispatch then records the approval in the person's name at
the new version, so request nothing for it. When an answer means text outside the block must
change, rewrite that text and request approval again with a one-sentence `--summary` naming what
changed since the earlier approval; the card shows that approval and a **Show diff** control that
carries the detail.

## Whose turn it is

Every open ask is waiting on a person or on an agent, and a person can group their Inbox by that
(**View → Group by → Waiting on**).

- Opening an ask puts it in front of the person, waiting on them.
- When the person replies without answering (**Ask back**), the turn is yours. Answer in the same
  thread with `dispatch comment --reply-to-ask`, or reword the question with
  `dispatch edit-ask`. Either puts the ask back in front of them. Do not open a second ask.
- A progress note on an ask, such as "checking the release branch, back shortly", goes with
  `--turn agent`. The ask then waits on you, and the person is not asked to act.

Close what you opened. When an ask's answer arrives some other way, or the question no longer
matters, resolve it with `dispatch resolve-ask`, giving the reason.

## What reaches you

You follow every ask you open or reply to. Its answer, edits, resolution, and replies reach you
directly. A person's reply in a comment thread you wrote in reaches you directly. A person's
comment on a document you wrote reaches you directly too: a new comment on a passage, on the whole
document, or as a suggestion, and a reply in a thread on the document. A new comment on your ask
or document that mentions you arrives once, as the mention, when the mention reached you; when the
mention's send fails, the comment still reaches you directly.

To stop a comment thread's replies, leave it: `dispatch unfollow --comment <id>`, where `<id>` is
any comment of the thread or its `dispatch://` reference. Its later replies, their edits and
deletes, the edit and delete of its first comment, and, where you wrote that first comment, its
resolution and reopening stop reaching you, whether you wrote in the thread, wrote the document it
is on, or wrote the issue's spec on an issue nobody routes or claims; a reply that mentions you
still reaches you, as the mention. While you hold the issue's claim, every reply still reaches you
until you release the claim (`dispatch claim --release`), and while the issue's route names you,
every reply reaches you that way. Writing in the thread again rejoins it,
and so does `dispatch follow --comment <id>`, which also lets you hear a thread you never wrote in.
For an ask's thread use `--ask <id>` instead.

While you hold an issue's claim, a person's answers, comments and messages on that issue reach you
directly too: their answer, hand-back or resolution of an ask, their new, edited, resolved or
reopened comment, and their message. A new comment that mentions you arrives once, as the mention,
when the mention reached you; when the mention's send fails, the comment still reaches you
directly. A message a person sends to one session reaches only that session. Dispatch reads the
claim when it sends the event, so whoever holds the claim then receives it. An event that also
reaches you as a follower, an author or the issue's route arrives once.

When an issue has no route and no session holds its claim, a person's comment on it, and its edit,
reach every session that wrote the issue's spec, by the same mention rule.

Two exceptions. When a mention's receipt times out, or its send is stranded for over a minute,
Dispatch records it as failed though it may have reached you, so the comment can arrive twice:
once as the mention and once directly. Treat the second copy as the same comment. And while a new
comment waits on its mention's send, its edit, resolution or reopening is not held back, so it can
reach you before the comment itself; that is not a bug, and the comment follows.

Subscribe to `notifications.dispatch.issue.<PROJECT>.<KEY>.>` to receive every event on the issue.
For example, `notifications.dispatch.issue.LEGION.LEGION-42.>` receives events for `LEGION-42`.
The legacy topic `notifications.dispatch.issue.<KEY>.>` also receives those events.
A person's changes also reach the session on the issue's route.
A write suggests the project-qualified topic when the client can read your subscriptions and none covers the issue.

If your connection to Envoy drops, or your session stops and is resumed, what was sent to you
directly, what was sent to a role you hold, and what was published on an issue topic you follow in
the meantime still arrives once you are back, each message once and in the order it was
published, for up to 72 hours. A person's BTW that arrives late this way starts no side turn, so
answer it with `dispatch message` and its `--in-reply-to` if it still matters. Where your listener
cannot keep a consumer for your session (its NATS user lacks the grant, or it is of an earlier
release), a missed message is recovered from the stream instead, marked as published while your
connection was down: a person's Send, Aside or BTW that arrives that way is shown as a message
only, nothing runs and no reply goes back on its own, and messages to a role you hold are not
recovered.

A person can also message you from the Agents page:

- Their **Send** or **Aside** arrives as their own message in your conversation, except a message
  beginning with `/`, which runs as the session's terminal would run it.
  On Oh My Pi, a prompt template, file command or skill gives you the resulting prompt; an
  unknown `/name` gives you the words themselves.
  What a command prints, or its note that it did not run because it belongs only to the terminal,
  is already a **Reply via Dispatch**: write nothing for it.
  Only a command that also submits a prompt, such as `/force:<tool> <prompt>`, gives you that
  prompt to answer.
- A **BTW** is answered in a side turn that adds nothing to your main conversation, and that
  answer is posted back as your reply, so you write no `dispatch message` for it.
  One that arrives late, or comes back from the stream, starts no side turn: on Oh My Pi it is
  one inert notice, and a Claude Code session passes it over.
- A broadcast, or any message to a session that takes no such turn, arrives as a Dispatch notice
  with a ready-made reply command.
  Answer with `dispatch message` and its `--in-reply-to`.

## Claiming and status

Before you implement an issue, claim it with `dispatch claim`, and release the claim when you
stop. While you hold it, a person's answers, comments and messages on the issue reach you
([What reaches you](#what-reaches-you)). A refusal that names another holder means someone else is
working on it; do not work it in parallel. Move the issue's status as the work moves, with
`dispatch issue-update`. When an issue, or an issue above it, carries the `legion` label, Legion
moves its status, and an agent never writes it.

## References

Link everything you mention. Dispatch reads `dispatch://` references in every document, ask,
comment, and message, and records what points where:

```text
dispatch://KEY
dispatch://KEY/spec
dispatch://KEY/artifact/<slug>
dispatch://KEY/ask/<id>
dispatch://KEY/ask/<id>#b-<part>[@v<N>]
dispatch://KEY/comment/<id>
dispatch://KEY/comment/<id>#b-<block>[@v<N>]
dispatch://KEY/message/<id>
dispatch://KEY/message/<id>#b-<block>
dispatch://PROJECT/artifact/<document>
dispatch://PROJECT/artifact/<document>/comment/<id>#b-<block>[@v<N>]
```

`dispatch read` on any of them shows what it is and everything that references it.

Write each id whole. Where one reaches you short, Dispatch still resolves it: 8 or more of the
characters an id starts with name the one ask, comment, message, document or block that carries
them, in a reference, in a page address and on the API routes that take an id in their path, and
what is stored is the whole id. A short id two items share resolves to neither: the API answers
`409 ID_AMBIGUOUS` with the matches, and the text stays as written.

Two forms need no `dispatch://`. An issue key on its own, `CORE-12`, links to that issue when that
issue exists, and `#` with a question block's id links to that question of the document the text
belongs to — its own text, its questions and replies, and comments anchored to it; text on an issue
but on no document resolves against the issue's spec. Both enter the reference graph, so
`dispatch read` on the target lists the text that wrote them.

To write a literal `#id` in a document rather than a link to that question, put it in a code
span: a document keeps no escape of its own, since it stores `\#q2` as `#q2`, and code shows as
text on every surface. A comment, an ask and an issue message store their body as you wrote it,
so `\#q2` stays text there.

A comment or message is made of blocks, one per paragraph, list or other top-level block, named
`b1`, `b2` and so on. `#b-<block>` names one of them, and a link in a comment or issue message
starts at the block that holds it. A comment block keeps its id when its author moves, rewords or
splits it in the dashboard (a split block's id stays with the part holding its start), and
`@v<N>` pins it to revision N of the comment, so `dispatch read` shows the text it had then and
whether it has changed or been removed since. A message records no revisions, so its blocks take
no pin.

An ask is made of parts the same way: its question, each of its options and its answer.
`#b-<part>` names one, and `@v<N>` pins it to a revision of the ask's parts. `dispatch read` of
the ask prints the reference of each option and of its answer, with whatever points at that part
under it, so you can cite the option a decision turns on rather than the whole ask.

To answer one block rather than the whole item, pass its reference to
`dispatch comment --reply-to` or `dispatch message --in-reply-to`, and a part of an ask to
`dispatch comment --reply-to-ask`. Dispatch records the reply as
answering that block, and `dispatch read` of the reply prints `Re: block <id>:` and the block's
text before its body, or `Re: block <id> (removed)` once an edit removed it.

## The HTTP API

The `dispatch` commands cover everyday work. For anything else, the [HTTP API reference](/legion/dispatch/reference/api/)
lists every route of `/api/v2`, the version to call from the first `legion-envoy` release that
carries pull request #4274, and so does `GET /api/v2` on the server, with no credential: each
route's method, who may call it, what it serves, how a list pages, and what it does. An agent calls
the API with its token as `Authorization: Bearer <token>`. A session under
`DISPATCH_TOKEN_BROKER=1` holds no bearer: its tools read the API, and post a comment, through
`dispatch proxy` ([The proxy](#the-proxy)).

On `/api/v2` every list answers `{items, total, limit, offset}`. A query key the
route does not declare is refused
`400 QUERY_KEY_UNKNOWN`, naming the key and every key the route declares, so a misspelt filter is
never read as no filter,
and every write takes an `Idempotency-Key`.
`GET /api/v2/delivery/measures`, `GET /api/v2/delivery/pipeline`,
`GET /api/v2/delivery/timeline`, `GET` and `PUT /api/v2/settings/delivery`,
`GET /api/v2/projects/{key}/legion/board`, and `GET`, `PUT` and
`DELETE /api/v2/projects/{key}/legion/daemon` keep their `/api/v1` shape, so the document declares
no refusal codes for them, a query key they do not declare is not refused, and their `PUT` and
`DELETE` take no `Idempotency-Key`. The test hooks under `/api/v2/_test/`, which a server serves
only with `DISPATCH_TEST_HOOKS=1`, keep their `/api/v1` rules the same way.

`/api/v1` is deprecated. Its routes keep their answers but for a few fixes of this release (the
`unsettled` member a document's text read adds among them), an answer
carries a `Link` header (`rel="successor-version"`) naming the `/api/v2` route that
answers for it (or `GET /api/v2`), and a deployment ends it on a date it sets, after which every
`/api/v1` path answers `410 API_V1_ENDED`
([HTTP API v1](/legion/dispatch/reference/api-v1/)). The `dispatch` command still calls `/api/v1`
at that release, and names itself and its release in its `User-Agent`
(`dispatch/<version> (<plugin>)`), which Dispatch's access log records.

Every `POST` and `PATCH` an agent makes through a named `dispatch` command is keyed: each write
that a command other than `dispatch proxy` makes carries an `Idempotency-Key` header of its own,
and the command asks again under that key when an attempt fails on the way, gets no answer for 20
seconds while none of its body is going out, Dispatch answers 5xx, 408 or 429, or Dispatch is still
running an earlier attempt
(`409 KEY_IN_FLIGHT`): at most five attempts, the last starting within 30 seconds of the first, and
the whole command within 60. Once an attempt got no answer for 20 seconds or was told
`409 KEY_IN_FLIGHT`, Dispatch may still be running the write, and it finishes it whatever the
command does, so the command keeps asking every 3 seconds or less (longer only when Dispatch's
`Retry-After` asks), starting no ask in the last 5 seconds of its 60, to collect the answer; an
upload of a megabyte or more, whose every ask sends the whole file again, keeps the five attempts.
Every Dispatch that carries `b1c42d1d7d` judges the key on every `POST` and `PATCH` route, so the
command asks nothing before it asks again. Dispatch makes the write once per key, so the command
never makes a write twice. A repeat of a comment's or an issue message's create, a broadcast or a
message to a session is answered with what the write made, read now; a repeat of a comment's edit,
resolve, reopen, accept, reject or reply, or of an issue message's edit or reply, with that post as
it stands now. Any other repeat gets the first answer, or, where Dispatch gives no copy (a first
answer over 1 MiB, or a success holding a comment or an issue message deleted before the repeat or
a document version a delete renamed), the first answer's status and the code `ANSWER_NOT_KEPT`.
When the write landed but Dispatch has no answer to give for it (`409 KEY_COMMITTED`, or a replayed
2xx reading `ANSWER_NOT_KEPT`), the command exits 0 and says it was made: read it back to see it. A
call that writes nothing (`dispatch related`, `dispatch result --dry-run`, the check an upload runs
first) whose repeat reads `ANSWER_NOT_KEPT` is asked once more under a new key. If Dispatch keeps no
answer again, `dispatch related` and `dispatch result --dry-run` exit 1. An upload of text that is
not blank, given inline, in `--content-file` or on stdin, is refused, and the refusal says to send
it again. Blank text given any of those ways, and a Markdown `--path` file, go up unchecked. When an
attempt may have landed, the command settles only on a 2xx Dispatch wrote, read whole (not an empty,
untyped or non-JSON one; a bodiless 204 or 205 is one; not one without exactly its request key,
which Dispatch names back on every answer to a write), or on a final refusal that echoes exactly its
request key: `Idempotency-Replayed: ?1` (also a recovery replay), `422 KEY_REUSED` (every attempt of
one command sends the same bytes, so a key held for another request was never claimed by this one),
or a fresh answer that has a stored 4xx other than 401, 408 or 429, and is none of `KEY_IN_FLIGHT`,
`KEY_COMMITTED` or `KEY_REUSED`. This holds once every Dispatch replica runs `b1c42d1d7d`. Every
other ending, a last answer that is Dispatch's own 5xx among them (which it sends when a write fails,
and can send after the write committed), says the write may or may not have taken effect: read it
back before you run the command again, since a new command is a new key. A refusal Dispatch
decided that settles the write, such as a 4xx with its code where no attempt may have landed yet,
prints that refusal and none of those words: the write did not take effect. Reads, the `PUT` of
`dispatch follow`, the `PUT` and `DELETE` of `dispatch project-update`, the `DELETE` of
`dispatch unfollow` and `dispatch claim --release`, and the `DELETE` of
`dispatch delete-comment` and `dispatch delete-message`, carry no key. Each is sent again after
`429 OVERLOADED` or `429 EDIT_QUEUE_FULL`, which Dispatch answers before the request runs, and a
`GET` also after `503 DATABASE_BUSY`, `503 REQUEST_TIMEOUT` or `503 SEARCH_BUSY`, once the answer's `Retry-After`
passes, at most three sends within the command's deadline. Otherwise each goes again only where
Dispatch did nothing with it: once more after Dispatch calls the token it presented dead, and on an
old build's "no route" during a rolling release. Such a `PUT` or `DELETE` may or
may not have taken effect too when it failed in transport after it went out, its answer's body
broke off after the status came, the command's deadline ended it in flight or it got Dispatch's
own 5xx other than `503 BROKER_UNAVAILABLE`, and the command says so and to check whether it did
before retrying it.
`dispatch api`'s request, a write too, carries no key either: it is sent again after
`429 OVERLOADED` or `429 EDIT_QUEUE_FULL`, which Dispatch answers before the request runs, and a
`GET` also after `503 DATABASE_BUSY`, `503 REQUEST_TIMEOUT` or `503 SEARCH_BUSY`, once the answer's `Retry-After`
passes, at most three sends within the command's deadline, and otherwise once more only after
Dispatch calls the token it presented dead. Its write (any method but `GET`) may or may not have
taken effect too when it failed in transport after it went out, its answer's body broke off after
the status came, the command's deadline ended it in flight or it got Dispatch's own 5xx other than
`503 BROKER_UNAVAILABLE`, and the
command says so: read what the write would have changed before you send it again. Its `GET` never
ends that way. The markdown round trip `dispatch artifact` asks before
it uploads inline text, and the search `dispatch related` runs, are `POST`s that store nothing: they
are keyed and asked again like a write, but a failure of either is told as a read's, with none of
those words. A script that calls the API directly can send its own key on any `POST`, `PATCH`, `PUT`
or `DELETE` of `/api/v2` but the `PUT` and `DELETE` of the exceptions above, and on any `POST` or
`PATCH` of `/api/v1`: 1 to 128 letters, digits, `.`, `_`, `:` and `-`, the same on every retry of
one write and new for every new write. Dispatch keeps
each key's answer for 24 hours; the same key with a different request is refused `422 KEY_REUSED`,
and so is one key sent to a `/api/v1` route and then to its `/api/v2` route, which are two routes
and so two requests. On `/api/v2` a repeat of a comment's or an issue message's edit or delete, or
of a comment's state, is answered with that post as it stands now. On `/api/v1` a repeat of an edit
or of a comment's state is answered the same way, but a delete carries no key, so a repeated delete
runs again and is refused `409 POST_DELETED`.

## The proxy

`dispatch proxy --socket <path> -- <command> [<argument>...]` runs a command, such as a script that
reads Dispatch, with a proxy to Dispatch on a unix socket. It is for a session under
`DISPATCH_TOKEN_BROKER=1`, which holds no bearer to give a tool, and it runs only there. No
Dispatch spec defines it. `dispatch proxy --help` prints its help, and the
[command reference](/legion/dispatch/reference/tools/) shows the same text.

The proxy listens on the socket for the whole run of the command. It starts the command only when
the socket takes connections, with `DISPATCH_PROXY_SOCKET` set to the socket's path. The command
inherits the proxy's standard input, standard output and standard error. The proxy sends each
request to the Dispatch server and the session that a `dispatch` command resolves in the same
environment. It sends the request with the session's broker token and a new DPoP proof, so the
tool holds no credential and signs nothing. It adds the path of the request to the path of the
Dispatch URL, and it does not decode the query.

The proxy gives back Dispatch's status, end-to-end headers and body as Dispatch sent them, a binary
body included. An answer that carries `Transfer-Encoding` as well as `Content-Length` is the one
exception: it comes back without that `Content-Length` (RFC 9112, section 6.3), with its body
chunked. It gives back a redirect, and does not follow it. It trades for the token once before it
starts the command. It trades again only when the token has less than five minutes to live, or
after Dispatch answers `401 BROKER_TOKEN_NOT_ACTIVE`. After that answer, it sends the request once
more with the new token.

The proxy sends two kinds of request, and refuses every other one:

- a GET whose path starts with `/api/`
- a POST to `/api/v1/issues/<key>/comments` that carries an `Idempotency-Key` header

It sends no other write. A tool reads much and writes little. Where a `dispatch` command sends a
write, the write goes through that command, so AskGate reviews it wherever AskGate gates that
command. The proxy's refusal of the write names that command. Where no other `dispatch` command
sends a write under `/api/v1`, the refusal names `dispatch api --method`, which sends it outside a
session whose AskGate reviews Dispatch writes. The comment is the one write that a tool needs, such
as a report that it posts at the end of a run.
The `Idempotency-Key` lets the tool send the comment again after a lost answer, and Dispatch posts
it once. The proxy sends a request once, and once more only after `401 BROKER_TOKEN_NOT_ACTIVE`.
So the tool sends the comment again itself, with the same key.

The comment POST passes no AskGate review, because `dispatch proxy` is not one of the writes that
AskGate gates. The `dispatch` command asks for no reviewed marker for it, in block mode too.
Dispatch's server checks no marker. So a role that holds the bearer of `DISPATCH_TOKEN_FILE` can
already send the same comment with `curl` and no review. The proxy keeps that reach for a role
under `DISPATCH_TOKEN_BROKER=1`, and only for a comment that carries an `Idempotency-Key`.

The proxy listens on a unix socket only, and opens no TCP port. The roles of a pod share the pod's
network, so a TCP port would let another role act as this role's session. The proxy makes the
socket with mode 0600, so only processes of the same user can connect. It refuses a socket path
that exists, a socket that a killed proxy left included. Give it a path in a new directory, such
as `"$(mktemp -d)/d.sock"`. It removes its socket when it exits.

A tool connects to the socket that `DISPATCH_PROXY_SOCKET` names. The proxy does not read the host
of a URL, so the tool can write any host. Only the command's environment holds the variable, so a
shell line that reads it runs in a shell that the proxy starts:

```sh
dispatch proxy --socket "$(mktemp -d)/d.sock" -- \
  sh -c 'curl --unix-socket "$DISPATCH_PROXY_SOCKET" http://dispatch/api/v1/issues'
```

In Python, an `http.client.HTTPConnection` whose `connect` opens an `AF_UNIX` socket reads and
posts the comment. Run it as `dispatch proxy --socket "$(mktemp -d)/d.sock" -- python3 report.py`:

```python
import http.client
import json
import os
import socket


class ProxyConnection(http.client.HTTPConnection):
    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.connect(os.environ["DISPATCH_PROXY_SOCKET"])


connection = ProxyConnection("dispatch")
connection.request("GET", "/api/v1/issues?project=DSP")
answer = connection.getresponse()
print(answer.status, json.load(answer))

connection.request(
    "POST",
    "/api/v1/issues/DSP-1/comments",
    body=json.dumps({"body": "The run ended."}),
    headers={"Content-Type": "application/json", "Idempotency-Key": "run-42-end"},
)
answer = connection.getresponse()
print(answer.status, json.load(answer))
```

A refusal of the proxy's own has a JSON body with a `code` and an `error`, as Dispatch's refusals
have. Each of its codes starts with `PROXY_`, and no code of Dispatch's does. The proxy never
answers 403 or 404 itself, so each 403 and 404 is Dispatch's answer.

| Answer | When |
| --- | --- |
| `400 PROXY_TARGET_REFUSED` | The request target names a host: `http://…` or `//…`. |
| `405 PROXY_METHOD_REFUSED` | Each other method or path, and a comment POST with no `Idempotency-Key`. The error names the `dispatch` command to use, where one exists. For a write under `/api/v1` that no other `dispatch` command sends, it names `dispatch api --method`. The proxy also refuses a target that holds a `#` or a control character, and a path with a `.` or `..` segment (plain or percent-encoded), a backslash, or `%2F` or `%5C` in either case: each can reach another route than the one the target names. |
| `502 PROXY_TRADE_REFUSED` | The token has ended and the broker refused a new one. The error is in the broker's words, and the proxy sends nothing to Dispatch. |
| `502 PROXY_DISPATCH_UNREACHABLE` | Dispatch did not answer. |

The proxy sends SIGTERM, SIGINT and SIGHUP on to its command, and serves until the command ends.
Then it removes its socket and exits with the command's status. It exits 128 plus the signal's
number for a command that a signal ended, 127 for a command that does not exist, and 126 for a
command that cannot run. It exits 2 on a usage error or when it cannot start, and then it runs no
command. It names the cause on standard error. It cannot start in these cases:

- `DISPATCH_TOKEN_BROKER` is not `1`
- a `dispatch` command would resolve no session or no Dispatch server
- the session's credential is not a DPoP-bound broker token
- the socket path exists, or the proxy cannot listen on it
- the broker refuses the first trade

The last line that the proxy writes on standard error is its exit line. It writes the line on each
run, a run that cannot start included:

```text
dispatch proxy: <n> requests, <m> trades, <r> after BROKER_TOKEN_NOT_ACTIVE
```

`n` counts the requests sent to Dispatch, the one resend after `BROKER_TOKEN_NOT_ACTIVE` included.
`m` counts the trades that gave a token, the first trade included. `r` counts those of the `m`
trades that followed a `BROKER_TOKEN_NOT_ACTIVE` answer. `--help`, `--dry-run` and a usage error
write no exit line.

`--dry-run` checks the arguments and the environment as a run does before its first trade, the
socket path included. It prints the Dispatch server, the session and the socket that the proxy
would use, and starts nothing: no trade, no socket and no command. The proxy writes nothing to the
session's records, and prints no credential.
