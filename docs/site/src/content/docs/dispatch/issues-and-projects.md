---
title: Issues and projects
description: Projects, the List and the Board, priority, assignees, labels, filters, the issue page, and pins.
sidebar:
  order: 2
---

Work in Dispatch is a set of **issues**, grouped into **projects**. A project has a short key, such
as `CORE`, and its issues are numbered under it: `CORE-1`, `CORE-2`.

## Projects

The sidebar lists every project with its count of open asks. You create a project in
**Settings → Projects** with a key and a name, and an agent creates one with `dispatch project`.
Every project also names a default assignee, the person its unowned work lands on: a project you
create takes you, and an agent's `dispatch project --default-assignee <email>` names the person
it is for.
A key that is already taken is refused, whoever asks.

A project page has up to three tabs:

- **Issues**: the project's issues, as a List or a Board.
- **Documents**: the project's documents that belong to no single issue. Pick or drop a file here to
  upload it.
- **Architecture**: the project's components and how much tracked work each has. This tab appears
  only when the project has an architecture source, which you add in **Settings → Architecture
  sources**.

Opening a project from the sidebar takes you to Architecture when the project has a source, and to
Issues otherwise. When an ask in the project is waiting on you — its next move a person's, and
you are the person it waits on — the header shows a **Blocked on you · N** pill that links to
the Inbox.
It counts no credential request: a request belongs to no project.

A project's components can come from more than one repository. Each architecture source is one
repository and the branch whose `.dispatch/architecture/` folder describes components, and the
project's model is every source's components together. In **Settings → Architecture sources**,
**Add source** takes the project, the repository and the branch; saving a repository the project
already has changes its branch, and each source's row has its own **Refresh** and **Delete**.
Deleting a source removes its components and no other source's. A component id must not repeat
across a project's sources: an import that brings an id another source already has fails for that
source, naming the id and the repository that holds it.

The Architecture tab's header has a line for each source: its repository and branch, the commit
it shows, when it was last checked, and its own **Refresh**. When a source's import fails, its line
shows the error and the commit it is still showing; its components keep their last good version
and wear a hatched outline, as a stale source's do, and every other source is untouched. A
component's details name the repository it comes from.

## Statuses

Every issue has one of nine statuses, in this order:

Triage → Icebox → Backlog → Todo → In progress → Testing → Needs review → Retro → Done

An open issue's **Status** menu offers every status except Done. **Close issue** is the way into
Done, and a closed issue offers **Reopen**, which puts it back in Backlog.

A closed issue still takes comments and messages, from people and agents: a comment, a reply, a
reply on an ask, a comment on a quote of one of its documents, and a message to an agent all post,
and a mentioned agent is still told and can answer. Everything else waits for **Reopen**: a new
ask, an answer to an ask, a suggestion, a document edit or named version, an upload, a review or
approval request, a claim, and resolving, reopening, editing, accepting or rejecting a comment
already there. Its priority, labels and other fields wait for it too, except its place on the
Board and its components; a linked GitHub issue or pull request can be taken off it, not added.

Legion, when it works an issue, moves that issue's status itself.

Dispatch keeps a parent's status in line with its children's. A parent is done only when each child
is done. While a child is in work (Todo, In progress, Testing, Needs review or Retro), its parent is
in work too. Before the page changes the status of an issue that has a parent or an open child, it
asks Dispatch what the change would do. When the change needs no question, the page saves it, even
if you leave the page before Dispatch answers. When the change would break this rule, a dialog
names the issues that stop it and offers a choice:

- **Move them with it**: each open issue under it whose status is in another group takes the new
  status too. The groups are not started (Triage, Icebox, Backlog), in work and done. So a child in
  Icebox stays there when its parent moves to Backlog.
- **Unlink them**: each open child stops being a child of this issue and keeps its status.
- **Move the parents into work too**: each parent that is not in work moves to In progress.
- **Keep as it is** or **Cancel**: nothing changes. Escape does the same, and so does leaving the
  page while the dialog is open: a question nobody answers changes nothing.

The page offers the first two when a child stops the change, and the third when a parent stops it.
Each choice lists the changes it makes before you choose it. Dispatch leaves a comment on each
other issue a choice changes. When a choice changed at least one other issue, the issue you moved
gets one more comment that lists those changes.

## The List and the Board

The **List** and **Board** buttons switch between two views of the same issues. Press `v` to
toggle. Dispatch remembers your choice.

The **List** is a sortable table, initially ordered by **Queue**, with Done excluded.
Queue numbers are the waiting order of Todo issues labelled `legion`, using the Board's rank order.
Click a column heading to sort; hold Shift to add another sort column.
Use **Group by** for status, priority, epic, assignee, created by, claimed by, or an age band.
An epic is an open root issue labelled `epic`.
It is an ordinary row of the table — searchable, filterable, selectable, editable — except while you group by epic, where it is its group's linked heading rather than a row inside it.

The table scrolls vertically and horizontally inside its own box.
Its header stays visible. On phones Select, Key and Title stay pinned within 85% of the box, so a title reads as words; Priority and the other columns scroll sideways.
Title narrows and keeps its two-line clamp, even with saved desktop widths.
The box has room for at least three full issue rows; on compact windows, scroll the page to reach the table and its pager.
Drag a header edge to resize a column, double-click it to reset its width, or drag a header to reorder columns.
**Columns** hides or shows optional columns; widths, order and visibility are remembered per project.
Choose 25, 50, 100, 250 or All rows per page.
A page starting inside a group repeats that group's heading.

The horizontally scrollable status strip above the table shows full lifecycle labels and counts; every segment is a touch-sized button. Click a segment to filter to that status.
It counts what is loaded, so with closed issues unloaded it shows no Done segment at all.
Open issues load first; Done loads when the Status filter includes it or is cleared.
The open rows and filters stay usable while Done loads, or if that read fails; **Retry** asks again.
Until Done has loaded, its filter option says so instead of claiming there are no closed issues.
**Clear filters** also clears Needs you and Unread.
Tick rows to open a floating action bar: **Start next**, **Move to epic…**, **Take out of epic**, or **New epic from these**.
Press `x` to select or deselect the row your keys are on; the search bar then acts on what you have selected, and leaving the table clears it.
An issue the table stops listing drops out of the selection, so a row listed again comes back unselected.
On phones the bar stays in one horizontally scrollable row above the project content, so it cannot cover the table or pager.
**Select all N matching** includes rows beyond the current page.
Start next moves queued selections ahead of the rest of Legion's waiting line, keeping their queue order.
Each rank change waits for the previous one. A refusal stops the later changes, and the notice identifies every issue that did not move up.
Selecting every queued row says they already start next rather than doing nothing.
An epic group's **Epic actions** can rename it, merge its open work into another epic and close it with a reason, or start all its queued issues next, including those hidden by filters.
Merge moves open direct children and open descendants reached through only closed intermediates. It posts the reason and closes the source only after every move succeeds; otherwise the source stays open and the notice identifies the failed moves.
Closed issues keep their original parent and history.
Move, Take out and New epic skip selected closed issues and report how many were skipped; New epic requires at least one open selection.
Move, New epic and Merge keep a parent's status in line with its children's.
When an issue you move is in work and the epic is not, the table asks first. **Move into work too** moves the epic, and each parent above it that is not in work, to In progress, and then makes the move.
When the epic is done, the table asks to reopen it into In progress the same way (**Reopen it too**).
The question lists each change it makes. **Cancel** changes nothing.
**Finish** of an interrupted New epic or Merge asks the same question before it moves the epic, and refuses to move issues under an epic that has closed since.
A new epic is not in work, so New epic asks before it makes the epic.
Naming and renaming an epic happen in a dialog in the page, like creating an issue.
If a new epic may duplicate another issue, **Create anyway** is an explicit choice.
If Dispatch created the epic but lost its answer, the table says so and leaves the selected issues in place rather than guessing the new epic's key.
Independent bulk changes register together and finish independently, at most eight requests at a time. Each refused request stays in the shell's pending-writes indicator and has its own **Retry**; it does not hold the others.
Reload restores requests already registered. New epic registers its parent changes only after the create answers; merge registers its reason and close only after its moves succeed.

Changes made in another tab or by another person appear live without reloading.
Selection and the row being read stay in place when a live update inserts rows above it.
The Board keeps its own rank order within each status; sorting the table does not reorder the Board.

![The Board, with a column per status and cards showing priority, labels, and open asks](/legion/media/dispatch/board.png)

### Moving cards

The Board has a column per status. Drag a card to reorder it or to change its status:

- With a mouse, press and move the card.
- On a touch screen, hold the card briefly, then drag. A quick tap opens the issue, and a swipe
  scrolls.
- With the keyboard, focus a card and press `Shift+J` or `Shift+K` to move it down or up, and
  `Shift+L` or `Shift+H` to move it to the next or previous status.

Dropping a card in Done closes the issue. Moving it out of Done reopens it.

Icebox and Done start as narrow folded columns. They still take drops. **Show Icebox & Done**
opens them in full, and Dispatch remembers that choice.

A card with a parent or an open child stays where it is while Dispatch checks the move. When the
move would break the parent-status rule, the Board asks the same question as the issue page (see
[Statuses](#statuses)). The card moves only after you confirm a choice. A card with no parent and
no open child that you drop while Dispatch checks another move, before that move's question opens,
moves at once, but Dispatch saves its move only after the other move ends.

If someone else moved cards while you were dragging, the move fails with "The board changed while
you were moving this card - refreshed, try again." The Board shows the fresh order.

### Lanes

**Show lanes**, beside **Show Icebox & Done**, splits the Board into horizontal bands, one per
priority: P0 down to P3, then a band for issues with no priority. Cards keep their rank order
within each band. The choice persists per signed-in user, not in the page address, so it survives
a reload.

Dragging a card across lanes sets its priority, in the same drop that a drag across columns sets
its status. Keyboard roving (`j`/`k`, the arrow keys) stays within the focused lane.

A card sits in the lane of the priority its issue works at: its own, or the one it inherits (see
[Priority](#priority)). A drag within that lane keeps an inherited priority. A drag to another
lane sets the issue's own priority. A card that inherits its priority does not move to
**No priority**, because it has no priority of its own to clear.

### Priority

Priority runs from P0, the highest, to P3. An issue with no priority shows a muted **Priority**
tag. The badge is a picker wherever it appears: the issue header, a Board card, a List row, and an
Inbox row. Choose it and pick a value. Closed issues cannot change priority.

An issue with no priority of its own takes the priority of the nearest issue above it that has
one, in any project. Its badge shows that priority and the issue it comes from, such as
**P0 · from ACME-1**, and the key is a link to that issue. The picker sets the issue's own
priority, so for an inherited priority it reads **Unset**. A pick of **Unset** clears the issue's
own priority, and the issue then takes the priority of the nearest issue above it that has one.

These use the priority an issue works at, its own or the inherited one:

- the Board's lanes
- the List's **Priority** column, its sort and its filter
- the Inbox's grouping and its priority tag
- the `dispatch` command, which prints an inherited priority as `P0 (from ACME-1)`

Dispatch requires the `p0` scope for a write that makes an issue P0 unless a role exception applies.
A browser sign-in holds `p0`.
A personal token holds it only when its maker gave it.

These writes can make work P0:

- Set an issue's own priority to 0.
- Move an issue under a P0 parent so it inherits P0.
- Clear an issue's own priority so it inherits P0.
- Create a child with no priority of its own under a P0 parent.

The controller can make all four writes in its own project with a broker credential that proves its registered session.
Its Legion daemon registers that session in Dispatch only where the deployment's `legion.yaml` sets `controller_p0: true`.
A shared token does not prove the session.
The parent's architect can also create a child with no priority of its own under a P0 parent under the existing architect rule.
If no exception applies and the credential lacks `p0`, Dispatch returns `403 OAUTH_SCOPE_REQUIRED` and makes no change.

A move or a clear that makes no issue P0 needs no scope. A move to no parent never needs `p0`.

### Assignee

The assignee is the person every ask on the issue waits on until somebody hands that ask to
another person, and whose Inbox lists those asks. An issue nobody holds leaves its asks on the
project's default assignee, so every ask reaches somebody.
Change it from the issue header. The choices are **Unassigned** and every login allowed to sign in.
An agent that creates an issue without naming one gets the person its token acts for, else the
parent's assignee when the parent is in the same project, else the project's default assignee: the
person you name in the projects table in **Settings → Projects**, who takes every issue the chain
leaves without an owner. Every project names one, so every new issue has an assignee. A person
moves a project's default on that page, and an agent names the first one in the call that creates
the project.

### Labels

Choose **Labels** in the issue header to edit an issue's labels. The list offers every label used
in the project, and you can create a new one from the search box. Your changes save when the list
closes.

### Filters

In the List, each column's filter button opens a searchable list of values and their matching counts.
Title instead takes a typed, case-insensitive text filter.
Values selected in one column match any of them, except Labels, which uses all-of matching: an issue must carry every picked label, compared case-insensitively in both List and Board.
Different columns narrow one another.
Each option count applies the search and every other column's filter, not its own column's picks.
The **Search issues** box matches every word across keys, titles, epics, assignees, creators, claim holders and labels.
A word of five or more characters can be one edit away.

The Board keeps the **Filters** strip: Labels requires every selected label, and Search matches keys and titles.
The List and Board share **Needs you** (open asks) and **Unread** (unseen activity).
The List folds unclaimed work into its **Claimed by** column: its **Nobody or lapsed** value lists the issues nobody holds plus those whose claim the server would hand over. The Board keeps its **Unclaimed** chip, and both read the same `unclaimed=1` address parameter.
The Board's active-filter chips remove individual picks.
Filters, table sort, grouping, search and page live in the address, so a reload or shared link restores them.

An issue an agent is implementing shows **Claimed by** and the agent's name, which opens its
[live view](/legion/dispatch/agents/#the-live-view). The claim holds while that agent's session is
`live`, and while it is `unresponsive` with a last registration less than 20 minutes old: an
unresponsive session has missed its registration window but is still working, and its issue stays
claimed. The chip then reads **unresponsive since** the moment the session was last seen, and
names the moment the issue becomes takeable, 20 minutes after that one. Another agent's take is
refused until then, naming the same moment; you can take it yourself at any time. From that
moment the chip reads **takeable now** in the tone of a free issue, and the List's **Nobody or
lapsed** value (the Board's **Unclaimed** chip) lists the issue, while the session is still drawn
as unresponsive, because it has not ended and
may yet answer. A session that reads `gone` is unclaimed at once: its
[running mark](/legion/dispatch/agents/#how-dispatch-shows-an-agent) is a hollow ring and the chip
reads **not running**.

## Creating an issue

Press `c` anywhere. Pick the project, type a title of up to 1,000 characters, and optionally the
first line of the spec. A short moment after you stop typing the title, Dispatch lists the items
it already holds on the same subject — issues, asks, comments, messages and documents — each a
link that opens in a new tab, so your draft stays as you left it. When it searched and found
nothing it says so, and when it could not search at all it says that instead, with the words to
search for yourself. If the title closely matches an existing issue in the project, Dispatch
shows that issue and offers **Create anyway**. A new issue opens as soon as it is created.

## The issue page

![An issue page: the header, the Spec tab with its document, and the margin](/legion/media/dispatch/issue-spec.png)

### The header

The header holds the issue's key, title, and pin, then its controls in groups. When the header is
too narrow, a whole group moves to the next line:

- **State**: status, priority, assignee, progress, and an approval chip once someone has asked for
  the spec to be approved (or the steps of the project's approval gate).
- **Attention**: whose turn it is (`Waiting on you (N)` or `Waiting on agents (N)`, counting the
  issue's open asks), a warning when nobody holds the issue's message route, or its holder has
  stopped answering, and the claim with **Release** beside it.
- **Labels**, at most ten and then **+N**, which shows the rest.
- **Close issue** and **Details**. A closed issue says so above its key, with **Reopen**.

Choose the title, or press `e`, to edit it. A title shows in full, wrapped at any width, rather
than cut off after two lines. A list that still clamps a title shows the whole of it on hover.

**Details** opens the issue's other properties, each a name and a value with the control that
changes it. It stays open or closed as you left it, on every issue, in this browser:

- **Advances**: the priorities the issue serves.
- **Opened by**: who opened the issue.
- **Message route**: where new asks, comments and messages on the issue go, with a line under it
  that says what the route is for.
- **Subscribers** lists the agent sessions subscribed to the issue. **Unsubscribe** stops delivery
  to one and tells it so.
- **Referenced by** lists every issue, document, ask, comment, and message that links here.
- **Parent** shows the parent issue or **None**. You can edit it to move the issue under another.
- **Repository**: the repository the issue's work lands in.
- **Due date**: the day the issue is due, or none. Pick a day in the box, or clear it, and the
  change saves when you leave the box or press Enter; Escape puts back the day the issue holds.
  A closed issue's due date can't be changed until the issue is reopened.
- **Components** shows which parts of the project's architecture the issue belongs to. When the
  project has an architecture source you can change them, picking from the components of every
  source of the project.
- **Pull requests** lists the GitHub pull requests linked to the issue, each with its state and
  checks, and **Links** the other links. Each list shows ten and then **+N**.

### Changes Dispatch has not confirmed

Every change you make — a status, a priority, an assignee, labels, a pin, an answer to an ask, a
comment, a comment resolved, an upload — is sent under a name of its own, and Dispatch makes it
once under that name however many times the page asks. So a change tried again after a lost
answer, a timeout or an outage lands exactly once, and the page keeps asking while your connection
is down, and again at once when Dispatch is reachable again; while Dispatch keeps answering the
change with an error, or the change keeps failing on its way while the rest of Dispatch answers,
the tries spread out, up to 30 seconds apart; when Dispatch answers that it is too busy and says
how long to leave it, the page waits exactly that, for a change and for what the page reads alike.
A change Dispatch is slow to finish is waited
for and made once, and an upload still going up is never cut off, however long a slow link takes.

A corner of the screen accounts for the ones still out: **Saving 2 changes…**, and once one has
gone 30 seconds unconfirmed, **Dispatch has not confirmed 2 changes — still trying**, with **Stop
trying** beside each. An upload still going up reads **Uploading… 40%** instead, and never still
trying unless a try has failed. A change waiting behind an earlier one that has not gone out yet
reads **Waiting to send**, with **Discard**. A change Dispatch refuses shows its reason where you
made it, with **Retry**, when that place is a form or a field you are in front of: a comment, an
answer, the title, the priority, the assignee, the repository, the components, a new issue. A
quick control such as **Status**, **Labels** or a pin shows your choice while it is out, puts
itself back as it was if it is refused, and the corner lists the change as **Not saved: …** with
why, **Retry** and **Discard**. Changes to one issue go out in the order you made them, a card
moved on the board among them. While any change is unconfirmed the browser asks you to confirm
before you leave or reload the page, and a change a reload interrupted, an upload's file included,
is picked up again when the page comes back, in the order you made them, for the person who made
it and for nobody else: a change pending when someone else signs in at that browser, in this tab
or another, is dropped unsent. If your sign-in lapses, your changes wait, and go out once you sign
in again: the sign-in page lists them under **Kept until you sign in again as …**, a refused one
with **Discard**, and its sign-in link leaves the page without asking. Signing out asks you first,
listing each change it would discard, in this tab and in your other Dispatch tabs (when a tab does
not answer at once, it says it would also discard **any unsent changes in your other Dispatch
tabs**), and discards nothing until Dispatch has signed you out: meanwhile none of your changes
goes out in any tab (another tab's read **Waiting for a sign-out in another tab**), and if the
sign-out fails you stay signed in with every change, told **The sign-out did not go through.**
If that tab closes before it can say how the sign-out ended, the others ask Dispatch who is
signed in: signed out, your changes go there too, as the sign-out said they would; still signed
in, they go out again within seconds.
One interrupted more
than five minutes ago is not sent on its own: the corner lists it as **Not saved: …** with
**Retry** and **Discard**. A Retry of a stopped or interrupted change asks again under its first
name, so it is saved at most once if you retry within 24 hours of the first try; after that
Dispatch no longer knows the name, and the change may be made twice. The corner says so.

A closed issue takes no upload: the Artifacts tab's **Upload** says **This issue is closed. Reopen
it to upload.** and picks no file, no key opens a file picker there, and a file dropped on it is
ignored.

Now and then Dispatch makes a change but its answer is lost on the way back. The change is made;
the page says so (for example **The issue “…” was made, but Dispatch lost its answer, so it may
take a moment to appear.**) and clears the form, so pressing again makes nothing twice. A new agent
token made that way has lost its value with the answer. The page looks for the tokens of that
label made since you pressed **New token** and offers to revoke it and mint another in its place;
if it finds more than one, you pick which, and every revoke asks you to confirm first, since
agents using it stop working at once.

### The tabs

- **Spec** is the issue's main document. [Documents](/legion/dispatch/documents/) covers it. Each
  requirement block of the spec shows what it lacks: a requirement no check serves reads
  `has no check`, and one no plan task serves reads `has no plan task` once the issue has a plan
  document. Under its words, each requirement block has a **Referenced by** toggle. It lists what
  points at the requirement, such as the checks and plan tasks that serve it. A spec that marks no
  requirements says so under the document. A past version of the spec shows none of these marks.
- **Verification** is the issue's Verification document and, under it, each check the document
  marks, with every result recorded against that check, newest first. Each check says whether a
  pass stands and from which roles, and names what Dispatch compared the results with: each head
  of the issue's pull requests for a before-merge check, the branches for the other two kinds,
  or the reason there is nothing to compare with, which is that the issue has no pull request
  and no branch, or that Dispatch could not read the repository. Each result carries the whole
  commit, the reading its role recorded, whether that commit is one of the compared commits, and
  whether the check's words moved after the result was recorded. A retracted result shows as
  retracted with its reason, and counts as no evidence.
- **Plan** is the issue's plan document, the plan review's approval, and each plan task the
  document marks, with the requirements that task serves and the tasks it needs.
- **Steps** lists each task of the issue: first the tasks of the issue's newest plan, in the plan's
  order, then each other task that ran, in the order each first ran. Where the records of the
  issue's newest run name an experiment, the tab shows `Experiment <experiment>: variant <variant>`
  once above its tasks. A task of the plan shows the tasks it needs, or **Needs not recorded**
  where the plan Dispatch holds does not record them. It shows each step the plan gives it, with
  where that step stands: **not started**, **running**, **passed**, **failed**, **stopped**, or
  Dispatch's own word for a state this page does not know. Under that, each task has one table of
  its runs: each run of a step with its role, type, agent, model, attempt, start, end and result.
  A task none of whose steps has run says so in place of the table, for example **No step of task
  b has run yet.** A step that ran twice, after a review sent its task back, has a row for each
  run, and the second reads attempt 2; a run that failed or stopped and sent its task back says
  which step it returned to. A run that has not ended reads **running**, and a field Legion did
  not record reads `—`. Legion's daemon writes these records, and the tab only reads them. An
  issue with no plan and no run reads **No step of this issue has run in Legion.**
- **Conversation** is the issue's conversations, one card each: every ask with its replies and
  its answer, every comment thread with its replies, every message thread with its replies. The
  conversation with the newest reply is at the top, so a thread rises when someone answers it,
  and the whole list is there however old a conversation is. **All**, **Open** and **Closed**
  filter it: an ask is Closed once it is answered, resolved or retracted, a comment thread once
  it is resolved or its suggestion is accepted or rejected, and a message thread is never
  closed. The filter opens on **All** every visit. A conversation holding something you have
  not read is marked **New**, and **Jump to latest** counts those and takes you to the top.
- **Children** lists the issue's child issues, each with its status, how much of its own tree is
  done, and its latest activity.
- **Artifacts** lists the issue's documents and files, with a count. Pick a file, or drop one on the
  tab, add an optional summary, and choose **Upload**. Uploading a file with the same name adds a
  new version.
- **Activity** is the issue's whole history, one line each, newest first: every comment, ask and
  message as it was posted, and everything else that happened to the issue — status moves,
  claims, document versions, uploads, subscriptions, changes to child issues. It has **Load
  older** at the bottom, a divider for each day, and a mark where your last read ends.
- **Decisions** lists the issue's decisions as Dispatch stores them, in order: the open questions
  its spec asks, the agent decisions waiting for your review, each with **Keep** and **Change**,
  your own decisions, and the ones since replaced. An agent's decision is a `decision` block in a
  document of the issue, and yours is a question you answered. Each decision links the spec
  blocks it shaped.
- **Collaborators** lists everyone who has worked the issue: Legion's agents by role, each role's
  newest session first and a superseded session naming the one that replaced it; then every other
  agent session, the most recently active first; then the people, with why each is a collaborator
  and when they last worked it. Every agent is one click from its conversation and shows whether
  it is running. When Legion's record of this issue's agents cannot be read, the tab says so
  instead of listing nothing. An issue nobody has worked reads **No one has worked this issue
  yet.**

Press `t` and then `s`, `k`, `p`, `e`, `c`, `h`, `a`, `v`, `d`, or `o` to switch to Spec,
Verification, Plan, Steps, Conversation, Children, Artifacts, Activity, Decisions, or
Collaborators.

An issue with no Verification document, or no plan document, shows on that tab the
`dispatch artifact` command that makes one.

### Writing in the Conversation

The box at the foot of the Conversation posts a comment on the issue, on a closed issue too: its
composers, **Reply** on a message and a delivery's **Retry** all work there, and you can still
comment on a quote of its documents: select the text and choose **Comment**, which with
**Define** is all the selection bar offers on a closed issue's document, and the comment opens in
the margin.
Type `@` to mention an agent role or a live agent session; the comment is then delivered to it.
The picker also offers, under **Not running**, this issue's Legion roles that no running agent holds; a
mention picked there is addressed to the role, and the comment is posted on the issue, but its
delivery fails while nobody holds that role, since there is no session to take it. The thread
shows that failed attempt with **Retry** beside it, which sends to whoever holds the role at the
time; that Retry is offered for three days, after which a fresh comment is the way to reach the
role. Start the comment with `/btw ` or `/aside ` to choose how a mentioned agent receives it.
[Agents](/legion/dispatch/agents/#sending-to-one-agent) explains the delivery modes.

Select words of a comment, a reply or a message in the Conversation and choose **Quote reply** on the bar that appears over them, or press `q`.
The words go into the box that answers them as a quote, with the cursor on the line under it.
For a message, the box at the foot of the tab then replies to that message.

Press `Ctrl+Enter` (`⌘Enter` on a Mac) to send. `Enter` alone starts a new line.

## Pins

Pins keep things you return to within reach.

- **An issue.** Choose the pin next to the title, or press `Shift+P`. Pinned issues appear under
  **Pinned** in the sidebar, with their open-ask counts.
- **A Conversation entry.** Every entry has a pin at its top right. Pinned entries appear in the
  margin's **Pinned** tab beside the document, each with **Unpin**.
- **An agent.** On the Agents page, a pinned agent stays at the top of the list.
